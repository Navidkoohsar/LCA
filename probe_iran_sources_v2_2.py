#!/usr/bin/env python3
"""probe_iran_sources_v2_2.py - READ-ONLY supplementary probes for the Iran Bridge "selected symbol" project.

Standalone. Does NOT import/modify iran_bridge.py, does NOT touch any SQLite DB, LCA folder or bridge file.
Only HTTP GET. Writes into --out (default ./probe_out2):
  raw_*.json(.gz)        raw replies, untouched
  evidence_index.json    sha256 + size + URL of every raw file (so the evidence can be checked)
  enum_cache.json        prefix-enumeration cache (a re-run resumes and only retries failed prefixes)
  probe_report.txt       human report            probe_results.json   machine summary

What is new in v2.2 (vs v2.1)  - continues the v2.1 cache in ./probe_out2_1 (nothing already answered is re-sent)
  * --analyze-cache : OFFLINE (no HTTP). Explains the cache: length histogram per depth, the v2.1 depth-limit suspects, replies longer than the shortest
                      proven truncated length (why M != cap), replies the v2.1 rule did NOT flag but that have >= K rows (possible silent truncation).
  * --expand        : depth+1 children ONLY for the prefixes flagged NOT_EXPANDED_DEPTH_LIMIT (+ with --include-threshold-suspects every other
                      unexpanded reply with >= K rows). Budget = real HTTP requests incl. retries; per-parent result; unique insCode before/after.
  * suspect rule    : once a truncation length K is proven, every reply with >= K rows is a suspect (v2.1 used 'len == M' and ignored 40..M-1 when M>K).
  * cap status      : never says 'CAP_CONFIRMED' when a longer reply exists; says TRUNCATION_PROVEN_AT_LENGTH_K BUT replies longer than K exist.
  * audit           : pool = non-suspect prefixes of ANY depth (v2.1 only looked at depth-1 prefixes, all of which were suspects -> 0 checked);
                      exact counters selected / checked / failed / skipped / violations and the reason when fewer than N could be checked.
  * reports are timestamped (probe_report_<mode>_<time>.txt); older reports/results in the folder are never overwritten; evidence_index.json is merged.

What is new in v2.1 (vs v2)
  * --max-requests = REAL HTTP requests of the enumeration, retries included (hard limit, also inside a retry sequence). The control request
    and the other groups are counted separately; the final report lists HTTP requests by group (control / enumerate / types / ...), retries and logical queries.
  * own output + cache folder: default ./probe_out2_1. A cache not written by v2.1 (or for another --ts-base) is refused, never merged;
    --out probe_out2 (the v2 folder) is refused. A re-run with the same --out resumes from the v2.1 cache (cached answers cost 0 requests).
  * HTTP 200 whose body is not valid JSON is class BAD_JSON (body kept as raw evidence), valid JSON of the wrong structure is BAD_SHAPE;
    neither is ever reported as an empty list or as "0 exact matches".
  * enumeration truncation logic replaced (see probe_enumerate): explicit criterion, child-based PROOF, audit of non-suspects,
    exact accounting of partial coverage. The number of instruments found is a LOWER BOUND reachable through search,
    never the size of the market.

What is new compared with v1
  * every request ends in ONE outcome class, so "network error" is never confused with "endpoint does not exist":
      OK | EMPTY_200 | NOT_FOUND_404 | BLOCKED_403_429 | SERVER_5XX | CONN_CLOSED | TIMEOUT | DNS_TLS | BAD_JSON | OTHER
    Only NOT_FOUND_404 (on a group whose CONTROL request worked) is read as "endpoint probably absent".
    CONN_CLOSED / TIMEOUT / 5XX / DNS_TLS are INCONCLUSIVE and never mean "absent".
  * limited retry (default 3 attempts, back-off 2 s / 5 s / 12 s + jitter) for CONN_CLOSED, TIMEOUT, 5XX, 429.
  * a CONTROL request (GetInstrumentSearch/<control name>, known to work on your system) is run before each probe group.
    If the control itself fails, the group is reported NETWORK_DOWN and is not interpreted.
  * header profiles: A = plain client, B = browser-like (Referer/Origin main.tsetmc.com). The profile that worked is recorded.
  * --enumerate : prefix enumeration with GetInstrumentSearch (no list endpoint assumed).
  * --types     : instrument-type evidence for stocks / funds / rights (identity fields, ISIN prefix, name hints).
  * --daily, --intraday, --list (MarketWatch retried, classified).
Nothing here fabricates data: a failed request is reported as failed, never filled in.

Examples
  python probe_iran_sources_v2_2.py --enumerate            (about 10-25 minutes, resumable)
  python probe_iran_sources_v2_2.py --types --samples وبملت,اهرم,فولاد
  python probe_iran_sources_v2_2.py --daily --samples فولاد,اهرم,وبملتح
  python probe_iran_sources_v2_2.py --intraday --samples فولاد
  python probe_iran_sources_v2_2.py --list
"""
import argparse, gzip, hashlib, http.client, json, os, random, socket, ssl, sys, time, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone

sys.stdout.reconfigure(encoding="utf-8")
TEHRAN = timezone(timedelta(hours=3, minutes=30))
TS = "https://cdn.tsetmc.com/api"
OUT = "probe_out2_1"          # v2.1 has its own output + cache folder; v2 used probe_out2 and is never read or written by this script
DELAY = 0.6
ATTEMPTS = 3
BACKOFF = (2.0, 5.0, 12.0)
CONTROL_NAME = "فولاد"
PROFILES = {
    "A": {"User-Agent": "Mozilla/5.0 (LCA IranBridge probe)", "Accept": "application/json, text/plain, */*"},
    "B": {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36",
          "Accept": "application/json, text/plain, */*", "Accept-Language": "fa,en;q=0.8",
          "Referer": "https://main.tsetmc.com/", "Origin": "https://main.tsetmc.com"},
}
R = {"version": "2.1", "when": None, "control": {}, "list": {}, "enumerate": {}, "types": {}, "daily": {}, "intraday": {}}
LINES, EVIDENCE = [], {}
STATS = {"requests": 0, "by_class": {}, "by_group": {}, "retries": 0}
GROUP = ["setup"]          # current accounting group (control / enumerate / types / daily / intraday / list)
RETRYABLE = {"CONN_CLOSED", "TIMEOUT", "SERVER_5XX", "RATE_429"}      # BAD_JSON / BAD_SHAPE are NOT retried: a 200 page that is not the API reply will not heal


def say(s=""):
    print(s, flush=True); LINES.append(s)


# ------------------------------------------------------------------ transport
def classify_exc(e):
    """exception -> outcome class (never raises)"""
    if isinstance(e, urllib.error.HTTPError):
        c = e.code
        return "NOT_FOUND_404" if c == 404 else "RATE_429" if c == 429 else "BLOCKED_403_429" if c == 403 else "SERVER_5XX" if c >= 500 else "OTHER"
    inner = e.reason if isinstance(e, urllib.error.URLError) else e
    if isinstance(inner, (http.client.RemoteDisconnected, http.client.IncompleteRead, ConnectionResetError, ConnectionAbortedError, BrokenPipeError, http.client.BadStatusLine)):
        return "CONN_CLOSED"           # "Remote end closed connection without response" lands here
    if isinstance(inner, (socket.timeout, TimeoutError)) or "timed out" in str(inner).lower(): return "TIMEOUT"
    if isinstance(inner, (socket.gaierror, ssl.SSLError, ConnectionRefusedError)): return "DNS_TLS"
    s = str(inner).lower()
    if "remote end closed" in s or "connection reset" in s or "connection aborted" in s: return "CONN_CLOSED"
    return "OTHER"


def one_request(url, profile, timeout=25, maxbytes=40_000_000, expect_json=True):
    """-> (class, body, error, http_status, parsed_json). HTTP 200 + body that is not JSON -> BAD_JSON (body kept as evidence)."""
    try:
        req = urllib.request.Request(url, headers=PROFILES[profile])
        with urllib.request.urlopen(req, timeout=timeout) as f:
            body = f.read(maxbytes + 1)
            if len(body) > maxbytes: return "OTHER", None, f"reply larger than {maxbytes} bytes", f.status, None
            if expect_json:
                try: data = json.loads(body.decode("utf-8-sig"))
                except Exception as je:
                    return "BAD_JSON", body, f"HTTP {f.status} but body is not JSON ({type(je).__name__}); first bytes: {body[:100]!r}", f.status, None
                return "OK", body, None, f.status, data
            return "OK", body, None, f.status, None
    except Exception as e:
        code = e.code if isinstance(e, urllib.error.HTTPError) else None
        return classify_exc(e), None, f"{type(e).__name__}: {str(e)[:140]}", code, None


def get(url, profiles=("A",), attempts=None, timeout=25, budget=None):
    """-> dict(cls, body, err, status, attempts, profile, history). Limited retry for transient classes only.
    EVERY HTTP attempt (first try and each retry) is counted in STATS and in the current GROUP. `budget` = {"limit": N, "used": n}: when given,
    no attempt is made once used >= limit (a retry sequence can therefore be cut short: result carries budget_cut=True)."""
    attempts = attempts or ATTEMPTS
    hist = []; cls = "BUDGET_STOP"; body = err = st = data = None; prof = profiles[0]; cut = False
    for prof in profiles:
        for i in range(attempts):
            if budget is not None and budget["used"] >= budget["limit"]: cut = True; break
            time.sleep(DELAY if i == 0 else BACKOFF[min(i - 1, len(BACKOFF) - 1)] + random.uniform(0, 1.0))
            cls, body, err, st, data = one_request(url, prof, timeout)
            if budget is not None: budget["used"] += 1
            STATS["requests"] += 1; STATS["by_class"][cls] = STATS["by_class"].get(cls, 0) + 1
            g = GROUP[-1]; STATS["by_group"][g] = STATS["by_group"].get(g, 0) + 1
            if i > 0: STATS["retries"] += 1
            hist.append({"profile": prof, "attempt": i + 1, "class": cls, "status": st, "error": err})
            if cls == "OK" or cls not in RETRYABLE: break
        if cls == "OK" or cut: break
    return {"cls": cls, "body": body, "err": err, "status": st, "attempts": len(hist), "profile": prof, "history": hist, "json": data, "budget_cut": cut}


def need_key(r, key):
    """valid JSON reply must hold a list under `key`; otherwise the reply is BAD_SHAPE (changes r['cls'] in place). -> list or None"""
    d = r.get("json")
    if r["cls"] != "OK": return None
    rows = d.get(key) if isinstance(d, dict) else None
    if not isinstance(rows, list):
        r["cls"] = "BAD_SHAPE"; r["err"] = f"valid JSON but no list under '{key}'; top-level: {type(d).__name__} {list(d)[:8] if isinstance(d, dict) else ''}"
        STATS["by_class"]["BAD_SHAPE"] = STATS["by_class"].get("BAD_SHAPE", 0) + 1
        return None
    return rows


def save_raw(name, body, url=""):
    os.makedirs(OUT, exist_ok=True)
    p = os.path.join(OUT, name)
    if len(body) > 1_000_000:
        p += ".gz"
        with gzip.open(p, "wb") as f: f.write(body)
    else:
        with open(p, "wb") as f: f.write(body)
    EVIDENCE[os.path.basename(p)] = {"sha256": hashlib.sha256(body).hexdigest(), "bytes": len(body), "url": url}
    return p


def shape(x, depth=0):
    if isinstance(x, dict): return {k: (shape(v, depth + 1) if depth < 2 else type(v).__name__) for k, v in list(x.items())[:40]}
    if isinstance(x, list): return {"__list__": len(x), "first": shape(x[0], depth + 1) if x and depth < 2 else None}
    return type(x).__name__


def find_lists(x, path=""):
    out = []
    if isinstance(x, list) and x and isinstance(x[0], dict): out.append((path or "$", x))
    elif isinstance(x, dict):
        for k, v in x.items(): out += find_lists(v, f"{path}.{k}" if path else k)
    return out


def tehran_ymd(back=0): return int((datetime.now(TEHRAN) - timedelta(days=back)).strftime("%Y%m%d"))


def verdict(r, control_ok):
    """what a finished request lets us conclude about the ENDPOINT"""
    c = r["cls"]
    if c == "OK": return "WORKS"
    if c in ("BAD_JSON", "BAD_SHAPE"): return f"INCONCLUSIVE ({c}: server answered 200 but not with the expected API reply; see raw evidence)"
    if not control_ok: return "NETWORK_DOWN (control failed; not interpreted)"
    if c == "NOT_FOUND_404": return "ENDPOINT_PROBABLY_ABSENT"
    if c == "BLOCKED_403_429": return "BLOCKED (server refuses this client; endpoint may exist)"
    return f"INCONCLUSIVE ({c} after {r['attempts']} attempts; NOT evidence of absence)"


def control():
    GROUP.append("control")
    try: return _control()
    finally: GROUP.pop()


def _control():
    r = get(f"{TS}/Instrument/GetInstrumentSearch/{urllib.parse.quote(CONTROL_NAME)}", profiles=("A", "B"))
    rows = need_key(r, "instrumentSearch")
    ok = bool(rows)
    R["control"] = {"ok": ok, "class": r["cls"], "profile_used": r["profile"], "attempts": r["attempts"], "error": r["err"]}
    if r["body"] is not None and r["cls"] == "BAD_JSON": save_raw("raw_BADJSON_control.bin", r["body"], "control")
    return ok, r["profile"]


def group_header(title):
    name = title.split()[1].rstrip(":")
    say("=" * 100); say(title); ok, prof = control()
    GROUP[0] = name
    say(f"CONTROL (GetInstrumentSearch/{CONTROL_NAME}): {'OK' if ok else 'FAILED -> NETWORK_DOWN, results below are not interpreted'}  profile={prof}"); say("=" * 100)
    return ok, prof


def resolve(name, prof="A"):
    r = get(f"{TS}/Instrument/GetInstrumentSearch/{urllib.parse.quote(name)}", profiles=(prof,))
    if r["body"] is not None: save_raw(f"raw_search_{name}.json" if r["cls"] != "BAD_JSON" else f"raw_BADJSON_search_{name}.bin", r["body"], f"GetInstrumentSearch/{name}")
    rows = need_key(r, "instrumentSearch")
    if rows is None: return None, f"{r['cls']} ({r['err']})", None       # BAD_JSON / BAD_SHAPE / network class, never "0 matches"
    exact = [x for x in rows if str(x.get("lVal18AFC", "")).strip() == name]
    if len(exact) != 1: return None, f"{len(exact)} exact matches among {len(rows)} rows", rows
    return exact[0], None, rows           # the REAL code is search_row.insCode (identity.insCode is 0)


# ------------------------------------------------------------------ probes
def probe_list():
    ok, prof = group_header("PROBE list: MarketWatch candidates (retry + header profiles A,B)")
    q = "&".join(f"paperTypes[{i}]={i + 1}" for i in range(9))
    cands = [("marketwatch_all_types", f"{TS}/ClosingPrice/GetMarketWatch?market=0&industrialGroup=&{q}&showTraded=false&withBestLimits=false"),
             ("marketwatch_type1", f"{TS}/ClosingPrice/GetMarketWatch?market=0&paperTypes[0]=1&showTraded=false&withBestLimits=false"),
             ("marketwatch_plain", f"{TS}/ClosingPrice/GetMarketWatch?market=0&showTraded=false&withBestLimits=false")]
    for tag, url in cands:
        r = get(url, profiles=("A", "B"))
        info = {"url": url, "class": r["cls"], "status": r["status"], "attempts": r["attempts"], "profile": r["profile"], "history": r["history"], "verdict": verdict(r, ok)}
        if r["body"] is not None:
            save_raw(f"raw_list_{tag}.json" if r["cls"] != "BAD_JSON" else f"raw_BADJSON_list_{tag}.bin", r["body"], url); d = r["json"]; info["bytes"] = len(r["body"])
            ls = find_lists(d) if d is not None else []
            if ls: p, l = max(ls, key=lambda t: len(t[1])); info.update({"main_list": p, "n": len(l), "fields": sorted(l[0].keys())})
            else: info["shape"] = shape(d)
        R["list"][tag] = info
        say(f"- {tag}: {info['verdict']} | class={r['cls']} attempts={r['attempts']} profile={r['profile']} n={info.get('n')} fields={info.get('fields')}")


CACHE_VERSION = "2.2"
CACHE_ACCEPTED = ("2.1", "2.2")      # a v2.1 cache (probe_out2_1) is continued as it is: nothing already answered is sent again. v2 caches (no meta) are refused.


def load_cache(path):
    """v2.1 / v2.2 cache only. A cache without a v2.1+ meta header (e.g. written by v2) or written for another --ts-base is REFUSED, never merged."""
    if not os.path.isfile(path): return {"__meta__": {"version": CACHE_VERSION, "ts_base": TS}}
    try: c = json.load(open(path, encoding="utf-8"))
    except Exception as e: sys.exit(f"refusing to continue: {path} is not readable JSON ({e}). Use a fresh --out folder.")
    m = c.get("__meta__") if isinstance(c, dict) else None
    if not m or m.get("version") not in CACHE_ACCEPTED:
        sys.exit(f"refusing to continue: {path} was not written by v2.1/v2.2 (meta={m}). v2 caches are never mixed: use a fresh --out folder.")
    if m.get("ts_base") != TS:
        sys.exit(f"refusing to continue: {path} was written for ts_base {m.get('ts_base')}, now {TS}. Use a fresh --out folder.")
    return c


def save_cache(path, cache):
    cache["__meta__"] = {"version": CACHE_VERSION, "ts_base": TS, "previous_version": (cache.get("__meta__") or {}).get("version")}
    tmp = path + ".tmp"
    json.dump(cache, open(tmp, "w", encoding="utf-8"), ensure_ascii=False); os.replace(tmp, path)


LETTERS = list("ابپتثجچحخدذرزژسشصضطظعغفقکگلمنوهی") + ["آ"]          # 33
EXT = LETTERS + list("0123456789")                                   # first characters AND child extensions (43)
codes_of = lambda rows: {str(x.get("insCode")) for x in rows if x.get("insCode") is not None}


# ------------------------------------------------------------------ cache-driven analysis (pure, no network)
def children_state(replies, failed, p):
    """-> (verdict, n_children_answered, codes_outside_parent). Verdict from the children's replies only."""
    ks = [p + c for c in EXT]
    got = [k for k in ks if k in replies]
    if not got: return "NOT_EXPANDED", 0, set()
    outside = set().union(*[codes_of(replies[k]) for k in got]) - codes_of(replies[p])
    if outside: return "PROVEN", len(got), outside
    return ("NOT_CONFIRMED" if len(got) == len(ks) else "UNDECIDED"), len(got), outside


def analyze_cache(cache):
    """Everything the report needs, derived from the cache alone."""
    replies = {p: e["rows"] for p, e in cache.items() if p != "__meta__" and e.get("class") == "OK"}
    failed = {p: e.get("class") for p, e in cache.items() if p != "__meta__" and e.get("class") != "OK"}
    by_depth = {}
    for p in replies: by_depth.setdefault(len(p), []).append(p)
    A = {"n_replies": len(replies), "n_failed": len(failed), "failed": failed, "depths": {}}
    # histogram of reply lengths per depth
    for d, ps in sorted(by_depth.items()):
        hist = {}
        for p in ps: hist[len(replies[p])] = hist.get(len(replies[p]), 0) + 1
        A["depths"][d] = {"prefixes": len(ps), "max_len": max(hist), "hist_top": dict(sorted(hist.items(), reverse=True)[:12])}
    # suspects exactly as the v2.1 run judged them. v2.1 source (probe_enumerate, M = max(len(v) for v in replies.values()) evaluated after querying a level):
    # M is the CUMULATIVE maximum over ALL replies obtained up to and including that level - it is deliberately NOT reset per depth.
    # (on a fresh run this equals the running maximum over depths 1..d; verified against the real v2.1 script in the test report)
    run_m, legacy = 0, {}
    for d in sorted(by_depth):
        run_m = max(run_m, max(len(replies[p]) for p in by_depth[d]))
        legacy[d] = [p for p in by_depth[d] if len(replies[p]) == run_m]
    verdicts = {}
    for p in replies:
        v, n, out = children_state(replies, failed, p)
        verdicts[p] = (v, n, len(out))
    proven = [p for p, v in verdicts.items() if v[0] == "PROVEN"]
    proven_lens = sorted({len(replies[p]) for p in proven})
    K = min(proven_lens) if proven_lens else None          # shortest reply KNOWN to be truncated
    M = max((len(v) for v in replies.values()), default=0)
    legacy_all = [p for v in legacy.values() for p in v]
    # threshold rule (v2.2): once a truncation length K is proven, EVERY reply with at least K rows is suspect
    thr = [p for p, v in replies.items() if K is not None and len(v) >= K] if K else list(legacy_all)
    # informational ONLY (neither v2.1 nor v2.2 rule): replies that are the largest of their OWN depth but shorter than the global M and the threshold
    lvl_max = {d: max(len(replies[p]) for p in ps) for d, ps in by_depth.items()}
    thr_set = set(thr); leg_set = set(legacy_all)
    per_level_only = sorted(p for p in replies if len(replies[p]) == lvl_max[len(p)] and len(replies[p]) < M and p not in thr_set and p not in leg_set)
    A.update({"per_level_only": per_level_only, "level_max": lvl_max, "M": M, "proven": len(proven), "proven_lens": proven_lens, "K": K, "legacy_suspects": len(legacy_all),
              "legacy_not_expanded": sorted(p for p in legacy_all if verdicts[p][1] == 0),                       # no child answered at all
              "legacy_incomplete": sorted(p for p in legacy_all if verdicts[p][1] < len(EXT)),                   # 0..42 of 43 children answered (resumable)
              "legacy_list": sorted(legacy_all), "threshold_list": sorted(thr),
              "threshold_suspects": len(thr), "threshold_not_expanded": sorted(p for p in thr if verdicts[p][1] == 0),
              "threshold_incomplete": sorted(p for p in thr if verdicts[p][1] < len(EXT)),
              "verdicts": verdicts, "replies": replies, "unique_insCode": len(set().union(*[codes_of(v) for v in replies.values()])) if replies else 0,
              "longer_than_K": sorted(p for p, v in replies.items() if K and len(v) > K)})
    return A


def all_suspects(A):
    """EVERY suspect of the current cache, whatever the state of its children (complete, partial, none):
    all replies with len >= K (K = shortest proven-truncated length; v2.1 rule when no truncation is proven) UNION the v2.1 suspects."""
    return set(A["threshold_list"]) | set(A["legacy_list"])


def coverage_lines(A, depth_limit_note=""):
    """Explicit coverage statement. COMPLETE only if every suspect has all children answered and nothing failed."""
    sus = all_suspects(A)
    unexp = sorted(p for p in sus if A["verdicts"][p][1] < len(EXT))
    out = []
    deep = sorted(p for p in unexp if A["K"] and len(A["replies"][p]) >= A["K"] and len(p) >= 3)
    if deep:
        out.append(f"POSSIBLE TRUNCATION AT DEPTH >= 3: {len(deep)} replies with >= {A['K']} rows are NOT expanded yet: {deep[:30]}")
    if unexp:
        out.append(f"COVERAGE_NOT_COMPLETE: {len(unexp)} suspect prefixes without all {len(EXT)} children (instruments behind them may be missing): {unexp[:30]}")
    if A["n_failed"]: out.append(f"COVERAGE_NOT_COMPLETE: {A['n_failed']} failed prefixes")
    if A["K"] is None and A.get("per_level_only"):
        out.append(f"UNTESTED_PER_DEPTH_CAP: no truncation is proven, and {len(A['per_level_only'])} replies are the largest of their own depth (level maxima {A['level_max']}) but shorter than M={A['M']}. "
                   f"The cumulative v2.1 rule treats them as complete; if the cap were smaller at deeper levels they would be truncated and their children unqueried.")
    if not out: out.append("COVERAGE: every suspect prefix has all children answered (still a lower bound; the monotone-search assumption is only audited, not proven)")
    return out


def reply_detail(replies, p):
    """raw facts about one reply (to explain M vs cap)"""
    rows = replies[p]; names = [str(x.get("lVal18AFC", "")) for x in rows]
    in_sym = sum(1 for x in rows if p in str(x.get("lVal18AFC", "")))
    only_30 = sum(1 for x in rows if p not in str(x.get("lVal18AFC", "")) and p in str(x.get("lVal30", "")))
    neither = len(rows) - in_sym - only_30
    cs = [str(x.get("insCode")) for x in rows]
    d = {"prefix": p, "rows": len(rows), "unique_insCode": len(set(cs)), "duplicate_rows": len(cs) - len(set(cs)),
         "match_in_lVal18AFC": in_sym, "match_only_in_lVal30": only_30, "match_in_neither": neither, "first_names": names[:6]}
    par = replies.get(p[:-1]) if len(p) > 1 else None
    if par is not None: d["codes_not_in_parent_reply"] = len(codes_of(rows) - codes_of(par)); d["parent_rows"] = len(par)
    return d


def cap_status_text(A):
    pl, M, K = A["proven_lens"], A["M"], A["K"]
    n_longer = len(A["longer_than_K"])
    if not pl: return f"TRUNCATION_NOT_PROVEN (largest reply M={M}; no reply has a child outside it)"
    if len(pl) > 1: return f"TRUNCATION_PROVEN_AT_DIFFERENT_LENGTHS {pl} (no single cap)"
    if M > K:
        return (f"TRUNCATION_PROVEN_AT_LENGTH_{K} BUT replies longer than that exist (M={M}; {n_longer} replies with more than {K} rows): "
                f"a single server cap of {K} is NOT established; treat {K} as the shortest known truncated length only")
    return f"TRUNCATION_PROVEN (all {A['proven']} proven-truncated replies have exactly {K} rows and no reply is longer)"


def analysis_report(A, title, detail_n=12):
    say(f"--- {title}")
    say(f"cache: {A['n_replies']} answered prefixes, {A['n_failed']} failed, {A['unique_insCode']} unique insCode (LOWER BOUND, not the market size)")
    for d, v in A["depths"].items(): say(f"  depth {d}: prefixes={v['prefixes']} max_len={v['max_len']} top lengths(len:count)={v['hist_top']}")
    say(f"M (largest reply) = {A['M']};  proven-truncated replies: {A['proven']} with lengths {A['proven_lens']};  K (shortest proven truncated) = {A['K']}")
    say(f"STATUS: {cap_status_text(A)}")
    say(f"v2.1-rule suspects (len == M, M = CUMULATIVE max over all replies up to and including that depth, never reset per depth): {A['legacy_suspects']};  of them without children (NOT_EXPANDED_DEPTH_LIMIT): {len(A['legacy_not_expanded'])} {A['legacy_not_expanded']}")
    new = [p for p in A["threshold_not_expanded"] if p not in A["legacy_not_expanded"]]   # replies with >= K rows that the v2.1 rule did not flag
    part = [p for p in A["threshold_incomplete"] if p not in A["threshold_not_expanded"]]
    say(f"v2.2 threshold rule (" + (f"len >= K={A['K']}" if A['K'] else "no truncation proven -> same as the v2.1 rule") + f"): suspects={A['threshold_suspects']}; not expanded={len(A['threshold_not_expanded'])} of which NOT flagged by the v2.1 rule: {len(new)}; "
        f"PARTIALLY expanded (1..{len(EXT) - 1} children answered, resumable): {len(part)} {part[:10]}")
    say(f"  suspects with incomplete children in total: {len(A['threshold_incomplete'])}  (cost to complete: ~{sum(len(EXT) - A['verdicts'][p][1] for p in A['threshold_incomplete'])} requests)")
    if new: say(f"  prefixes the v2.1 rule did NOT flag but whose reply has >= {A['K']} rows (possible silent truncation): {new[:60]}{' ...' if len(new) > 60 else ''}")
    pl = A["per_level_only"]
    say(f"informational (not a v2.1/v2.2 rule): replies equal to the largest of THEIR OWN depth but shorter than M={A['M']} and below the threshold: {len(pl)}  level maxima {A['level_max']}"
        + (f"  e.g. {pl[:12]}" if pl else ""))
    if pl and A["K"] is None: say("  -> no truncation is proven, so by the cumulative rule these are treated as complete; if the cap were per-depth, they would be suspects. Not expanded by this tool; decide after the real analyze-cache.")
    say("raw facts of replies LONGER than K (explains M vs cap):")
    for p in A["longer_than_K"][:detail_n]: say("  " + json.dumps(reply_detail(A["replies"], p), ensure_ascii=False))
    ex = [p for p in A["legacy_not_expanded"]]
    say("raw facts of the v2.1 depth-limit suspects:")
    for p in ex[:detail_n]: say("  " + json.dumps(reply_detail(A["replies"], p), ensure_ascii=False))
    pr = [p for p, v in A["verdicts"].items() if v[0] == "PROVEN" and len(p) == 1][:3]
    say("sample of PROVEN depth-1 replies (is the length always the same?): " + json.dumps([{"prefix": p, "rows": len(A["replies"][p]), "unique_insCode": len(codes_of(A["replies"][p]))} for p in pr], ensure_ascii=False))


class Enum:
    """cache + budgeted querying. Budget = REAL HTTP attempts (retries included); cached answers are free."""
    def __init__(self, prof, limit):
        self.cache_p = os.path.join(OUT, "enum_cache.json"); os.makedirs(OUT, exist_ok=True)
        self.cache = load_cache(self.cache_p); self.prof = prof
        self.budget = {"limit": limit, "used": 0}
        self.st = {"queries_sent": 0, "cached_hits": 0, "retry_cut": 0}
        self.failed_now, self.not_queried = {}, []
        self.replies = {p: e["rows"] for p, e in self.cache.items() if p != "__meta__" and e.get("class") == "OK"}

    def query(self, pre):
        """True = reply available, False = failed (class recorded), None = budget exhausted (not queried)"""
        ent = self.cache.get(pre)
        if ent and ent.get("class") == "OK": self.st["cached_hits"] += 1; return True
        if self.budget["used"] >= self.budget["limit"]: return None
        r = get(f"{TS}/Instrument/GetInstrumentSearch/{urllib.parse.quote(pre)}", profiles=(self.prof,), budget=self.budget)
        self.st["queries_sent"] += 1
        rows = need_key(r, "instrumentSearch")
        if r.get("budget_cut"): self.st["retry_cut"] += 1
        if rows is None:
            if r["cls"] == "BAD_JSON" and r["body"] is not None and not any(k.startswith("raw_BADJSON_enum") for k in EVIDENCE):
                save_raw("raw_BADJSON_enum_first.bin", r["body"], f"GetInstrumentSearch/{pre}")
            self.failed_now[pre] = r["cls"]; self.cache[pre] = {"class": r["cls"], "err": r["err"], "rows": []}; return False
        self.failed_now.pop(pre, None); self.cache[pre] = {"class": "OK", "rows": rows}; self.replies[pre] = rows
        if self.st["queries_sent"] % 25 == 0: save_cache(self.cache_p, self.cache)
        return True

    def save(self): save_cache(self.cache_p, self.cache)

    def accounting_lines(self, max_requests):
        b, st = self.budget, self.st
        return [f"HTTP requests in this step (retries INCLUDED): {b['used']}/{max_requests} = {st['queries_sent']} logical queries + {b['used'] - st['queries_sent']} retries "
                f"(queries cut short by the budget during a retry: {st['retry_cut']}); control requests so far (separate, not in the budget): {STATS['by_group'].get('control', 0)}",
                f"answered from cache (no HTTP): {st['cached_hits']}   never queried (budget): {len(self.not_queried)}   failed now: {len(self.failed_now)} {dict(list(self.failed_now.items())[:6])}   cache: {self.cache_p}"]


def run_audit(E, n, suspect_set, A=None):
    """Audit of NON-suspect replies. Pool = every answered prefix of ANY depth that is not a suspect and has rows.
    For each sample one child is built from a real row name (the character after the prefix in lVal18AFC) and queried.
    Counters are exact; if fewer than n checks are possible the reason is stated."""
    au = {"requested": n, "pool_size": 0, "selected": 0, "checked": 0, "child_failed": 0, "skipped_no_row_with_extension": 0, "skipped_budget": 0,
          "assumption_violations": [], "row_missing_from_child": [], "reason_if_short": "", "audited_prefixes": [], "suspects_excluded": len(suspect_set)}
    pool = sorted(p for p, v in E.replies.items() if p not in suspect_set and len(v) >= 1)
    assert not (set(pool) & set(suspect_set))      # a suspect can never be audited as a non-suspect
    au["pool_size"] = len(pool)
    K = A["K"] if A else None
    random.seed(11); random.shuffle(pool)
    for p in pool:
        if au["checked"] >= n: break
        au["selected"] += 1
        nm = None
        for x in E.replies[p]:
            s_ = str(x.get("lVal18AFC", "")); i = s_.find(p)
            if i >= 0 and i + len(p) < len(s_): nm, row = s_, x; break
        if nm is None: au["skipped_no_row_with_extension"] += 1; continue
        child = nm[:nm.index(p) + len(p) + 1]
        res = E.query(child)
        if res is None: au["skipped_budget"] += 1; au["reason_if_short"] = "budget exhausted during audit"; break
        if res is False: au["child_failed"] += 1; continue
        au["checked"] += 1
        au["audited_prefixes"].append({"prefix": p, "rows": len(E.replies[p]), "child": child, "eligible_because":
            (f"reply has {len(E.replies[p])} rows < K={K} and is not a v2.1 suspect" if K else f"reply has {len(E.replies[p])} rows, below the v2.1 suspect length (no truncation proven)")})
        if codes_of(E.replies[child]) - codes_of(E.replies[p]): au["assumption_violations"].append({"parent": p, "child": child})
        if str(row.get("insCode")) not in codes_of(E.replies[child]): au["row_missing_from_child"].append({"parent": p, "child": child, "name": nm})
    if au["checked"] < n and not au["reason_if_short"]:
        au["reason_if_short"] = (f"pool exhausted: only {au['pool_size']} eligible non-suspect prefixes; {au['skipped_no_row_with_extension']} had no row name with a character after the prefix, "
                                 f"{au['child_failed']} child queries failed")
    return au


def audit_lines(au):
    return [f"audit pool: all answered prefixes MINUS {au.get('suspects_excluded', 0)} suspects (any state of their children)"] + [f"audit of NON-suspects: requested {au['requested']}, pool {au['pool_size']}, selected {au['selected']}, CHECKED {au['checked']}, child query failed {au['child_failed']}, "
            f"skipped (no extension char) {au['skipped_no_row_with_extension']}, skipped (budget) {au['skipped_budget']}, assumption violations {len(au['assumption_violations'])}, "
            f"row missing from child {len(au['row_missing_from_child'])}" + (f"   SHORT because: {au['reason_if_short']}" if au["checked"] < au["requested"] else "")] + \
           [f"  audited {i + 1}: {a['prefix']!r} -> child {a['child']!r}: {a['eligible_because']}" for i, a in enumerate(au.get("audited_prefixes", []))]


def probe_analyze_cache():
    """OFFLINE: no network, no control request. Reads <out>/enum_cache.json and explains the state (M vs cap, depth-limit suspects, possible silent truncation)."""
    say("=" * 100); say("ANALYZE-CACHE (offline, no HTTP)"); say("=" * 100)
    cache = load_cache(os.path.join(OUT, "enum_cache.json"))
    if len(cache) <= 1: say("cache is empty"); return
    A = analyze_cache(cache)
    analysis_report(A, "state of the cache")
    R["analyze_cache"] = {k: A[k] for k in ("n_replies", "n_failed", "unique_insCode", "M", "proven", "proven_lens", "K", "legacy_suspects", "legacy_not_expanded",
                                           "threshold_suspects", "threshold_not_expanded", "longer_than_K", "depths", "level_max")}
    R["analyze_cache"]["per_level_only"] = A["per_level_only"][:300]; R["analyze_cache"]["n_per_level_only"] = len(A["per_level_only"])
    R["analyze_cache"]["legacy_by_depth"] = {str(d): sum(1 for p in A["legacy_list"] if len(p) == d) for d in A["depths"]}
    R["analyze_cache"]["status"] = cap_status_text(A)
    R["analyze_cache"]["details_longer_than_K"] = [reply_detail(A["replies"], p) for p in A["longer_than_K"][:50]]
    R["analyze_cache"]["details_legacy_not_expanded"] = [reply_detail(A["replies"], p) for p in A["legacy_not_expanded"]]


def probe_expand(max_requests, include_threshold, audit_n):
    """Depth+1 children for suspects that have NO children yet. Default scope: ONLY the prefixes the v2.1 rule flagged as NOT_EXPANDED_DEPTH_LIMIT.
    --include-threshold-suspects adds every not-yet-expanded reply with >= K rows. Cached answers are not re-sent; budget = real HTTP incl. retries."""
    ok, prof = group_header("PROBE expand: children of the unexpanded suspects (cache is continued, nothing answered is re-sent)")
    if not ok: say("skipped"); return
    E = Enum(prof, max_requests)
    A0 = analyze_cache(E.cache)
    targets = list(A0["legacy_incomplete"])                  # v2.1 depth-limit suspects, including ones whose expansion was cut by an earlier budget
    extra = [p for p in A0["threshold_incomplete"] if p not in targets]
    if include_threshold: targets += extra
    say(f"targets: {len(A0['legacy_incomplete'])} v2.1 suspects with incomplete children {A0['legacy_incomplete']}" + (f" + {len(extra)} threshold suspects" if include_threshold else f"  (NOT included: {len(extra)} threshold suspects, cost ~{sum(len(EXT) - A0['verdicts'][p][1] for p in extra)} requests; use --include-threshold-suspects)"))
    before = A0["unique_insCode"]
    for p in targets:
        for c in EXT:
            if E.query(p + c) is None: E.not_queried.append(p + c)
    E.save()
    A1 = analyze_cache(E.cache)
    per = {}
    for p in targets:
        v, n, out = A1["verdicts"][p]
        per[p] = {"verdict": v, "children_answered": n, "children_expected": len(EXT), "codes_outside_parent_reply": out, "parent_rows": len(A1["replies"][p]),
                  "children_rows_total": sum(len(A1["replies"].get(p + c, [])) for c in EXT), "children_with_failed": [p + c for c in EXT if (p + c) in E.cache and E.cache[p + c].get("class") != "OK"]}
        say(f"- {p}: {json.dumps(per[p], ensure_ascii=False)}")
        # a child that itself fills the cap means the truncation continues one level deeper
        deep = [p + c for c in EXT if len(A1["replies"].get(p + c, [])) >= (A1["K"] or 10 ** 9)]
        per[p]["children_with_len_>=K"] = deep
        if deep: say(f"    children with >= {A1['K']} rows (truncation continues below them, depth {len(p) + 1} reached the limit again): {deep}")
    au = run_audit(E, audit_n, all_suspects(A1) | set(targets), A1) if audit_n else None
    if au: E.save()
    for ln in E.accounting_lines(max_requests): say(ln)
    say(f"unique insCode before: {before}  after: {A1['unique_insCode']}  (new from these expansions: {A1['unique_insCode'] - before})")
    if au:
        for ln in audit_lines(au): say(ln)
    analysis_report(A1, "cache state AFTER expansion")
    cov = coverage_lines(A1)
    for ln in cov: say(ln)
    R["expand"] = {"targets": targets, "per_target": per, "unique_before": before, "unique_after": A1["unique_insCode"], "budget_http": max_requests,
                   "http_used": E.budget["used"], "logical_queries": E.st["queries_sent"], "cached_hits": E.st["cached_hits"], "not_queried": E.not_queried[:200],
                   "n_not_queried": len(E.not_queried), "audit": au, "status": cap_status_text(A1), "coverage": cov}
    raw = {}
    for v in A1["replies"].values():
        for x in v:
            if x.get("insCode") is not None: raw[str(x["insCode"])] = x
    save_raw("raw_enumerated_rows.json", json.dumps(list(raw.values()), ensure_ascii=False).encode("utf-8"), "union of cached GetInstrumentSearch replies (LOWER BOUND)")


def probe_enumerate(max_requests, depth_limit, audit_n):
    """Prefix enumeration with GetInstrumentSearch. No list endpoint and no server cap is assumed.

    SUSPECT RULE (v2.2):
      * while no truncation is proven yet:  suspect <=> reply length == M (M = largest reply seen so far; a truncated reply has exactly the cap length K>=M).
      * as soon as a truncation IS proven (a child returned an instrument missing from the parent's reply) the shortest proven-truncated
        length K becomes the threshold:  suspect <=> reply length >= K.   (v2.1 kept using 'len == M' and could miss replies of 40..M-1 rows
        when a longer reply (M>K) appeared; the cap is not assumed constant.)
    PROOF: children p+c are subsets of p's matches. A child row outside p's reply proves p was truncated (PROVEN); all children answered and none
      outside -> NOT_CONFIRMED; some children missing/failed -> UNDECIDED; suspect at the depth limit -> NOT_EXPANDED_DEPTH_LIMIT.
    AUDIT: --audit N non-suspect prefixes of ANY depth, one real-name child each (exact counters, reason if fewer than N could be checked)."""
    ok, prof = group_header("PROBE enumerate: GetInstrumentSearch prefix enumeration (no list endpoint assumed)")
    if not ok: say("skipped"); return
    E = Enum(prof, max_requests)
    levels, suspects_by_depth, children_of = {}, {}, {}
    level = list(EXT)
    for depth in range(1, depth_limit + 1):
        lv = levels[depth] = {"prefixes": len(level), "queried_ok": 0, "failed": 0, "not_queried_budget": 0}
        for pre in level:
            res = E.query(pre)
            if res is True: lv["queried_ok"] += 1
            elif res is False: lv["failed"] += 1
            else: lv["not_queried_budget"] += 1; E.not_queried.append(pre)
        A = analyze_cache(E.cache)                      # proofs of the previous level exist now (its children are this level)
        K, M = A["K"], A["M"]
        thr = K if K else M
        sus = [p for p in level if p in E.replies and len(E.replies[p]) >= 1 and len(E.replies[p]) >= thr]
        lv.update({"M": M, "K_proven_truncated_len": K, "threshold_used": thr, "suspects": len(sus)})
        suspects_by_depth[depth] = sus
        if depth < depth_limit:
            nxt = []
            for p in sus:
                children_of[p] = [p + c for c in EXT]; nxt += children_of[p]
            level = nxt; lv["expanded"] = len(sus)
        else: lv["expanded"] = 0
        if not level: break
    E.save()
    A = analyze_cache(E.cache)
    sus_all = {p for v in suspects_by_depth.values() for p in v}
    verdict_counts = {}
    for p in sus_all:
        v = A["verdicts"][p][0] if A["verdicts"][p][0] != "NOT_EXPANDED" else "NOT_EXPANDED_DEPTH_LIMIT"
        verdict_counts[v] = verdict_counts.get(v, 0) + 1
    sus_full = sus_all | all_suspects(A)
    au = run_audit(E, audit_n, sus_full, A) if audit_n else {"requested": 0, "pool_size": 0, "selected": 0, "checked": 0, "child_failed": 0, "skipped_no_row_with_extension": 0,
                                                       "skipped_budget": 0, "assumption_violations": [], "row_missing_from_child": [], "reason_if_short": ""}
    E.save()
    rows_by_code = {}
    for v in E.replies.values():
        for x in v:
            if x.get("insCode") is not None: rows_by_code[str(x["insCode"])] = x
    cnt = {}
    for x in rows_by_code.values(): n_ = str(x.get("lVal18AFC", "")).strip(); cnt[n_] = cnt.get(n_, 0) + 1
    dup = sorted(n_ for n_, c in cnt.items() if n_ and c > 1)
    save_raw("raw_enumerated_rows.json", json.dumps(list(rows_by_code.values()), ensure_ascii=False).encode("utf-8"), "union of GetInstrumentSearch prefixes (LOWER BOUND, not the market)")
    save_raw("raw_enum_unprocessed_prefixes.json", json.dumps(E.not_queried, ensure_ascii=False).encode("utf-8"), "prefixes not queried (budget)")
    reasons = []
    if E.not_queried: reasons.append(f"BUDGET_EXHAUSTED: {len(E.not_queried)} prefixes were never queried")
    if A["n_failed"]: reasons.append(f"FAILED_PREFIXES: {A['n_failed']} prefixes failed (re-run resumes them)")
    dl = [p for p in sus_all if A["verdicts"][p][0] == "NOT_EXPANDED"]
    if dl: reasons.append(f"DEPTH_LIMIT: {len(dl)} suspected-truncated prefixes at depth {depth_limit} not expanded: {sorted(dl)[:20]}")
    und = [p for p in sus_all if 0 < A["verdicts"][p][1] < len(EXT)]
    if und: reasons.append(f"INCOMPLETE_EXPANSION: {len(und)} suspects with only some children answered (re-run resumes them): {sorted(und)[:20]}")
    if A["K"] and A["M"] > A["K"]: reasons.append(f"CAP_NOT_CONSTANT: truncation proven at {A['K']} rows but replies up to {A['M']} rows exist ({len(A['longer_than_K'])} longer replies)")
    if au["assumption_violations"]: reasons.append(f"AUDIT_VIOLATION: {len(au['assumption_violations'])} non-suspect replies were truncated after all")
    if au["row_missing_from_child"]: reasons.append(f"SEARCH_SEMANTICS_UNEXPECTED: {len(au['row_missing_from_child'])} rows vanished from a longer query that should contain them")
    reasons += [ln for ln in coverage_lines(A) if ln.startswith(("POSSIBLE TRUNCATION", "UNTESTED_PER_DEPTH_CAP"))]
    if audit_n and au["checked"] < audit_n: reasons.append(f"AUDIT_SHORT: {au['checked']}/{audit_n} checked ({au['reason_if_short']})")
    coverage = "PARTIAL" if reasons else "COMPLETE_UNDER_ASSUMPTIONS"
    assumptions = ["results of a longer query are a subset of a shorter query's results", "a reply shorter than the proven truncation length is complete",
                   "an instrument is reachable only through a prefix of at most depth_limit characters from the letters/digits set",
                   "an instrument whose name contains none of those characters at the explored positions is invisible",
                   "the truncation length does not depend on the prefix depth (replies that are the maximum of their own depth but below the global M are treated as complete)"]
    R["enumerate"] = {"coverage": coverage, "reasons": reasons, "instruments_found_LOWER_BOUND": len(rows_by_code), "market_size_known": False,
                      "http_requests_enumerate_incl_retries": E.budget["used"], "logical_queries_sent": E.st["queries_sent"], "budget_http_requests": max_requests,
                      "queries_cut_short_by_budget_during_retry": E.st["retry_cut"], "control_http_requests_before_group": STATS["by_group"].get("control", 0),
                      "answered_from_cache": E.st["cached_hits"], "cache_file": E.cache_p, "M_max_reply_len": A["M"], "K_shortest_proven_truncated": A["K"],
                      "cap_status": cap_status_text(A), "levels": levels, "suspect_verdict_counts": verdict_counts, "suspect_total": len(sus_all),
                      "n_failed_prefixes": A["n_failed"], "n_unprocessed_prefixes": len(E.not_queried), "audit": au, "n_duplicate_names": len(dup),
                      "duplicate_display_names": dup[:100], "assumptions": assumptions}
    say(f"COVERAGE: {coverage}" + ("" if not reasons else "  <- " + " | ".join(reasons)))
    say(f"- instruments found: {len(rows_by_code)}  (LOWER BOUND of what search can reach; NOT the number of instruments in the market)")
    say(f"- STATUS: {cap_status_text(A)}")
    say(f"- suspects: {len(sus_all)}  verdicts: {verdict_counts}")
    for ln in E.accounting_lines(max_requests): say("- " + ln)
    say(f"- per depth: {json.dumps(levels, ensure_ascii=False)}")
    for ln in audit_lines(au): say("- " + ln)
    say(f"- duplicate display names: {len(dup)} {dup[:10]}")
    say("- ASSUMPTIONS (not proven): " + "; ".join(assumptions))
    analysis_report(A, "cache state after this enumeration", detail_n=6)


def probe_types(samples, n_auto):
    ok, prof = group_header("PROBE types: stock / fund / rights evidence (identity fields, ISIN, name hints)")
    if not ok: say("skipped"); return
    picks = {}
    for s in samples:
        row, err, _ = resolve(s, prof)
        if row: picks[s] = row
        else: say(f"- sample {s}: cannot resolve ({err})")
    try: enum_rows = json.load(open(os.path.join(OUT, "raw_enumerated_rows.json"), encoding="utf-8"))
    except Exception: enum_rows = []
    if enum_rows and n_auto:
        # stratified auto-sample using NAME HINTS ONLY (heuristic, reported as such): rights names usually end with ح and lVal30 starts with "حق", funds: "صندوق"
        hint = lambda x: "rights?" if str(x.get("lVal30", "")).startswith("حق") else "fund?" if "صندوق" in str(x.get("lVal30", "")) else "stock?"
        by = {}
        for x in enum_rows: by.setdefault(hint(x), []).append(x)
        random.seed(7)
        for h, l in by.items():
            for x in random.sample(l, min(n_auto, len(l))): picks.setdefault(str(x["lVal18AFC"]).strip(), x)
        say(f"- name-hint groups in enumeration: { {h: len(l) for h, l in by.items()} } (hints are heuristics, not classification)")
    groups = {}
    for name, row in picks.items():
        code = row["insCode"]
        r = get(f"{TS}/Instrument/GetInstrumentIdentity/{code}", profiles=(prof,))
        d_ = r["json"]; ident = d_.get("instrumentIdentity") if isinstance(d_, dict) else None
        if r["cls"] == "OK" and not isinstance(ident, dict): r["cls"] = "BAD_SHAPE"; r["err"] = "valid JSON but no 'instrumentIdentity' object"
        info = {"insCode": code, "search_row": row, "class": r["cls"], "verdict": verdict(r, ok)}
        if r["body"] is not None: save_raw(f"raw_identity_{code}.json" if r["cls"] != "BAD_JSON" else f"raw_BADJSON_identity_{code}.bin", r["body"], f"GetInstrumentIdentity/{code}")
        if r["cls"] == "OK":
            info["identity"] = ident
            isin = str(ident.get("cIsin", "") or ""); info["isin_prefix"] = isin[:4]; info["isin_suffix"] = isin[-1:] if isin else ""
            info["code_zero_in_identity"] = not ident.get("insCode")
        R["types"][name] = info
        hint = "rights?" if str(row.get("lVal30", "")).startswith("حق") else "fund?" if "صندوق" in str(row.get("lVal30", "")) else "stock?"
        info["name_hint"] = hint; groups.setdefault(hint, []).append(info)
        idn = info.get("identity", {})
        say(f"- {name} insCode={code} hint={hint} cIsin={idn.get('cIsin')} cSecVal={idn.get('cSecVal')} flow={idn.get('flow')} cgrValCot={idn.get('cgrValCot')} lVal30={str(row.get('lVal30'))[:30]}")
    # which identity fields separate the groups?
    for g in groups.values():
        for i in g:
            if "identity" in i: i["identity"] = dict(i["identity"], isin_prefix4=i.get("isin_prefix", ""))   # pseudo-field: first 4 chars of cIsin
    fields = sorted({k for g in groups.values() for i in g for k in i.get("identity", {})})
    sep = {}
    n_inst = sum(len(g) for g in groups.values())
    for f in fields:
        vals = {h: sorted({str(i["identity"].get(f)) for i in g if "identity" in i}) for h, g in groups.items()}
        distinct = len({v for l in vals.values() for v in l})
        if n_inst > 3 and distinct == n_inst: continue      # identifier-like field (all values unique): disjoint trivially, says nothing
        if len(groups) > 1 and all(vals.values()):
            allv = [set(v) for v in vals.values()]
            disjoint = all(not (allv[a] & allv[b]) for a in range(len(allv)) for b in range(a + 1, len(allv)))
            sep[f] = {"disjoint_between_groups": disjoint, "values": {h: v[:8] for h, v in vals.items()}}
    R["types"]["__separating_fields__"] = sep
    say("- fields whose value sets are DISJOINT between the name-hint groups (candidate classifiers; verify against your own knowledge of each sample):")
    for f, d in sep.items():
        if d["disjoint_between_groups"]: say(f"    {f}: {json.dumps(d['values'], ensure_ascii=False)}")
    if not any(d["disjoint_between_groups"] for d in sep.values()): say("    none found with this sample (add more known stocks/funds/rights to --samples)")


def notrade_check(rows):
    z = lambda r, k: r.get(k) in (0, None)
    sig = lambda r: (z(r, "zTotTran"), z(r, "qTotTran5J"), z(r, "qTotCap"), z(r, "priceMax"), z(r, "priceMin"))
    crit = [r for r in rows if all(sig(r))]
    mixed = [r for r in rows if any(sig(r)) and not all(sig(r))]
    return {"rows": len(rows), "no_trade_by_criterion": len(crit), "mixed_signal_rows": len(mixed), "mixed_dates": [r.get("dEven") for r in mixed[:10]],
            "criterion_rows_pClosing==priceYesterday": sum(1 for r in crit if r.get("pClosing") == r.get("priceYesterday")),
            "criterion_rows_priceFirst_nonzero": sum(1 for r in crit if not z(r, "priceFirst"))}


def probe_daily(samples):
    ok, prof = group_header("PROBE daily: GetClosingPriceDailyList (all days) + no-trade criterion")
    if not ok: say("skipped"); return
    for s in samples:
        row, err, _ = resolve(s, prof)
        if not row: say(f"- {s}: cannot resolve ({err})"); R["daily"][s] = {"error": err}; continue
        code = row["insCode"]
        r = get(f"{TS}/ClosingPrice/GetClosingPriceDailyList/{code}/0", profiles=(prof,), timeout=60)
        rows = need_key(r, "closingPriceDaily")
        info = {"insCode": code, "class": r["cls"], "attempts": r["attempts"], "verdict": verdict(r, ok)}
        if r["body"] is not None: save_raw(f"raw_daily_{code}.json" if r["cls"] != "BAD_JSON" else f"raw_BADJSON_daily_{code}.bin", r["body"], f"GetClosingPriceDailyList/{code}/0")
        if r["cls"] == "OK":
            if rows:
                ds = [x["dEven"] for x in rows if x.get("dEven")]
                info.update({"count": len(rows), "first_date": min(ds), "last_date": max(ds), "notrade": notrade_check(rows)})
            else: info["class"] = "EMPTY_200"; info["verdict"] = "WORKS_BUT_EMPTY"
        R["daily"][s] = info
        say(f"- {s} ({code}): {info['verdict']} count={info.get('count')} {info.get('first_date')}..{info.get('last_date')} attempts={r['attempts']}")
        if info.get("notrade"): say(f"    no-trade check: {info['notrade']}")


def probe_intraday(samples):
    ok, prof = group_header("PROBE intraday: real trade lists (retry; every day reported with its outcome class)")
    if not ok: say("skipped"); return
    say("Only REAL trade rows count. A failed or empty day is reported as such and nothing is filled in.")
    for s in samples:
        row, err, _ = resolve(s, prof)
        if not row: say(f"- {s}: cannot resolve ({err})"); continue
        code = row["insCode"]; res = {"insCode": code, "days": {}}
        urls = [("trade_today", f"{TS}/Trade/GetTrade/{code}"), ("chartdata_D", f"{TS}/ClosingPrice/GetChartData/{code}/D")]
        urls += [(f"trade_history_{tehran_ymd(b)}", f"{TS}/Trade/GetTradeHistory/{code}/{tehran_ymd(b)}/false") for b in (1, 2, 3, 4, 7, 14, 30, 90, 180, 365, 730, 1500, 3000)]
        for tag, url in urls:
            r = get(url, profiles=(prof,), timeout=40)
            info = {"class": r["cls"], "attempts": r["attempts"], "verdict": verdict(r, ok)}
            if r["body"] is not None and r["cls"] == "BAD_JSON": save_raw(f"raw_BADJSON_{tag}_{code}.bin", r["body"], url)
            if r["cls"] == "OK":
                d = r["json"]; ls = find_lists(d) if d is not None else []
                if ls:
                    p, l = max(ls, key=lambda t: len(t[1])); info.update({"n": len(l), "fields": sorted(l[0].keys()), "list": p})
                    t = [x.get("hEven") for x in l if x.get("hEven") is not None]
                    if t: info["first_last_time"] = [min(t), max(t)]
                    save_raw(f"raw_{tag}_{code}.json", r["body"], url)
                else: info["class"] = "EMPTY_200"; info["verdict"] = "WORKS_BUT_EMPTY (200, no trade rows for that day)"; info["shape"] = shape(d)
            res["days"][tag] = info
            say(f"  {s} {tag}: {info['class']} n={info.get('n')} {info['verdict'][:60]}")
        got = sorted(t.split("_")[-1] for t, i in res["days"].items() if t.startswith("trade_history") and i.get("n"))
        inconcl = [t.split("_")[-1] for t, i in res["days"].items() if t.startswith("trade_history") and i["class"] in RETRYABLE | {"DNS_TLS", "OTHER", "BLOCKED_403_429", "BAD_JSON", "BAD_SHAPE"}]
        res["oldest_day_with_real_trades"] = got[0] if got else None; res["inconclusive_days"] = inconcl
        R["intraday"][s] = res
        say(f"  -> {s}: oldest probed day WITH real trades = {res['oldest_day_with_real_trades']}; inconclusive (network) days = {inconcl}")


MODES = []


def finish():
    R["when"] = datetime.now(TEHRAN).isoformat(); R["stats"] = STATS; R["modes"] = MODES
    os.makedirs(OUT, exist_ok=True)
    stamp = datetime.now(TEHRAN).strftime("%Y%m%d_%H%M%S"); tag = "_".join(MODES) or "run"
    jp, rp = f"probe_results_{tag}_{stamp}.json", f"probe_report_{tag}_{stamp}.txt"
    json.dump(R, open(os.path.join(OUT, jp), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    ev_p = os.path.join(OUT, "evidence_index.json")
    try: ev = json.load(open(ev_p, encoding="utf-8"))
    except Exception: ev = {}
    ev.update(EVIDENCE); json.dump(ev, open(ev_p, "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    say(f"\nHTTP requests in this run (every attempt, retries included): {STATS['requests']}  of which retries: {STATS['retries']}")
    say(f"  by group: {STATS['by_group']}   (control = the GetInstrumentSearch/{CONTROL_NAME} check run before every group)")
    say(f"  by outcome class: {STATS['by_class']}")
    open(os.path.join(OUT, rp), "w", encoding="utf-8").write("\n".join(LINES) + "\n")
    print(f"written: {OUT}/{rp}, {jp}, evidence_index.json (merged), raw_* files; earlier reports in the folder are untouched")


def main():
    global TS, OUT, DELAY, ATTEMPTS, BACKOFF
    ap = argparse.ArgumentParser(description="read-only supplementary probes v2.2")
    for f in ("all", "list", "enumerate", "types", "daily", "intraday", "expand"): ap.add_argument("--" + f, action="store_true")
    ap.add_argument("--analyze-cache", action="store_true", help="OFFLINE analysis of <out>/enum_cache.json (no HTTP)")
    ap.add_argument("--include-threshold-suspects", action="store_true", help="with --expand: also expand every unexpanded reply with >= K rows (K = shortest proven truncated length)")
    ap.add_argument("--samples", default="فولاد,وبملت,اهرم", help="exact display names; add a known rights-issue name (e.g. وبملتح) and fund names")
    ap.add_argument("--out", default=OUT); ap.add_argument("--ts-base", default=TS)
    ap.add_argument("--delay", type=float, default=DELAY); ap.add_argument("--attempts", type=int, default=ATTEMPTS)
    ap.add_argument("--max-requests", type=int, default=700, help="budget of enumerate/expand = REAL HTTP requests, retries included (control requests are separate); cached answers cost 0")
    ap.add_argument("--depth", type=int, default=3, help="max prefix length for enumeration")
    ap.add_argument("--audit", type=int, default=30, help="how many non-suspect prefixes (any depth) are audited with one real-name child query")
    ap.add_argument("--auto-types", type=int, default=6, help="per name-hint group, how many enumerated instruments get an identity probe")
    a = ap.parse_args()
    TS, OUT, DELAY, ATTEMPTS = a.ts_base, a.out, a.delay, a.attempts
    if os.path.normpath(OUT) == "probe_out2": sys.exit("refusing: probe_out2 is the v2 folder. v2.1 uses its own folder (default probe_out2_1).")
    if DELAY == 0: BACKOFF = (0.0, 0.0, 0.0)
    samples = [s.strip() for s in a.samples.split(",") if s.strip()]
    sel = {"all": a.all, "list": a.list, "enumerate": a.enumerate, "types": a.types, "daily": a.daily, "intraday": a.intraday, "expand": a.expand, "analyze-cache": a.analyze_cache}
    if not any(sel.values()): a.all = True; sel["all"] = True
    MODES.extend(k for k, v in sel.items() if v)
    say(f"probe_iran_sources_v2.2  {datetime.now(TEHRAN):%Y-%m-%d %H:%M:%S} (Tehran)  READ-ONLY  attempts={ATTEMPTS}  samples={samples}  modes={MODES}")
    if a.analyze_cache: probe_analyze_cache()
    if a.expand: probe_expand(a.max_requests, a.include_threshold_suspects, a.audit)
    if a.all or a.enumerate: probe_enumerate(a.max_requests, a.depth, a.audit)
    if a.all or a.types: probe_types(samples, a.auto_types)
    if a.all or a.daily: probe_daily(samples)
    if a.all or a.intraday: probe_intraday(samples[:2])
    if a.all or a.list: probe_list()
    finish()


if __name__ == "__main__":
    main()
