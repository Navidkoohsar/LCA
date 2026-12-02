#!/usr/bin/env python3
"""probe_iran_sources_v2_1.py - READ-ONLY supplementary probes for the Iran Bridge "selected symbol" project.

Standalone. Does NOT import/modify iran_bridge.py, does NOT touch any SQLite DB, LCA folder or bridge file.
Only HTTP GET. Writes into --out (default ./probe_out2):
  raw_*.json(.gz)        raw replies, untouched
  evidence_index.json    sha256 + size + URL of every raw file (so the evidence can be checked)
  enum_cache.json        prefix-enumeration cache (a re-run resumes and only retries failed prefixes)
  probe_report.txt       human report            probe_results.json   machine summary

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
  python probe_iran_sources_v2_1.py --enumerate            (about 10-25 minutes, resumable)
  python probe_iran_sources_v2_1.py --types --samples وبملت,اهرم,فولاد
  python probe_iran_sources_v2_1.py --daily --samples فولاد,اهرم,وبملتح
  python probe_iran_sources_v2_1.py --intraday --samples فولاد
  python probe_iran_sources_v2_1.py --list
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


CACHE_VERSION = "2.1"


def load_cache(path):
    """v2.1 cache only. A cache without the v2.1 meta header (e.g. written by v2) or written for another --ts-base is REFUSED, never merged."""
    if not os.path.isfile(path): return {"__meta__": {"version": CACHE_VERSION, "ts_base": TS}}
    try: c = json.load(open(path, encoding="utf-8"))
    except Exception as e: sys.exit(f"refusing to continue: {path} is not readable JSON ({e}). Use a fresh --out folder.")
    m = c.get("__meta__") if isinstance(c, dict) else None
    if not m or m.get("version") != CACHE_VERSION:
        sys.exit(f"refusing to continue: {path} was not written by v{CACHE_VERSION} (meta={m}). v2 and v2.1 caches are never mixed: use a fresh --out folder (default probe_out2_1).")
    if m.get("ts_base") != TS:
        sys.exit(f"refusing to continue: {path} was written for ts_base {m.get('ts_base')}, now {TS}. Use a fresh --out folder.")
    return c


def save_cache(path, cache):
    cache["__meta__"] = {"version": CACHE_VERSION, "ts_base": TS}
    tmp = path + ".tmp"
    json.dump(cache, open(tmp, "w", encoding="utf-8"), ensure_ascii=False); os.replace(tmp, path)


LETTERS = list("ابپتثجچحخدذرزژسشصضطظعغفقکگلمنوهی") + ["آ"]          # 33
EXT = LETTERS + list("0123456789")                                   # first characters AND child extensions (43)


def probe_enumerate(max_requests, depth_limit, audit_n):
    """Prefix enumeration with GetInstrumentSearch. No list endpoint and no server cap is assumed.

    TRUNCATION CRITERION (explicit, reported):
      M = the largest reply length (rows) seen over ALL successful replies so far.
      If the server truncates at a cap K, every truncated reply has exactly K rows and K >= M. Therefore
        SUSPECT(prefix)  <=>  len(reply(prefix)) == M            (a reply shorter than M can never be at the cap)
      This is a superset of the truly truncated replies, never a subset. A reply is NEVER a suspect only because it set a new maximum
      earlier in the run: M is recomputed from all replies before each level is judged.
    PROOF (does not rely on a guessed cap): search results are monotone (a longer query matches a subset of what a shorter one
      matches). So if some child query p+c returns an instrument that is NOT in the reply of p, then p was truncated:
        PROVEN          : a child returned an insCode missing from the parent's reply
        NOT_CONFIRMED   : all children answered and none is outside the parent (suspect was a false alarm, or the parent exactly fills the cap)
        UNDECIDED       : some child failed / was not queried
        NOT_EXPANDED_DEPTH_LIMIT : suspect at the maximum depth - instruments beyond the cap below it are NOT reachable
    AUDIT: --audit N random non-suspect prefixes are checked with one child taken from a real row name; a child row outside the parent
      means the assumption 'replies shorter than M are complete' is false (reported as violation)."""
    ok, prof = group_header("PROBE enumerate: GetInstrumentSearch prefix enumeration (no list endpoint assumed)")
    if not ok: say("skipped"); return
    cache_p = os.path.join(OUT, "enum_cache.json"); os.makedirs(OUT, exist_ok=True)
    cache = load_cache(cache_p)
    replies, failed, unprocessed, st = {}, {}, [], {"net": 0, "cached": 0, "queries_sent": 0, "retry_cut": 0}
    budget = {"limit": max_requests, "used": 0}          # REAL HTTP attempts of this enumeration (retries included; the control request is separate)

    def query(pre):
        """-> True when `replies[pre]` is available, False when failed, None when the budget is exhausted (not queried)"""
        ent = cache.get(pre)
        if ent and ent.get("class") == "OK":
            replies[pre] = ent["rows"]; st["cached"] += 1; return True
        if budget["used"] >= budget["limit"]: return None
        r = get(f"{TS}/Instrument/GetInstrumentSearch/{urllib.parse.quote(pre)}", profiles=(prof,), budget=budget); st["queries_sent"] += 1; st["net"] = budget["used"]
        rows = need_key(r, "instrumentSearch")
        if r.get("budget_cut"): st["retry_cut"] += 1
        if rows is None:
            if r["cls"] == "BAD_JSON" and r["body"] is not None and not any(k.startswith("raw_BADJSON_enum") for k in EVIDENCE):
                save_raw("raw_BADJSON_enum_first.bin", r["body"], f"GetInstrumentSearch/{pre}")
            failed[pre] = r["cls"]; cache[pre] = {"class": r["cls"], "err": r["err"], "rows": []}; return False
        failed.pop(pre, None); cache[pre] = {"class": "OK", "rows": rows}; replies[pre] = rows
        if st["queries_sent"] % 25 == 0: save_cache(cache_p, cache)
        return True

    codes_of = lambda rows: {str(x.get("insCode")) for x in rows if x.get("insCode") is not None}
    levels, suspects_by_depth, verdicts, children_of = {}, {}, {}, {}
    level = list(EXT)
    for depth in range(1, depth_limit + 1):
        lv = levels[depth] = {"prefixes": len(level), "queried_ok": 0, "failed": 0, "not_queried_budget": 0, "from_cache_total_so_far": st["cached"]}
        for pre in level:
            res = query(pre)
            if res is True: lv["queried_ok"] += 1
            elif res is False: lv["failed"] += 1
            else: lv["not_queried_budget"] += 1; unprocessed.append(pre)
        M = max((len(v) for v in replies.values()), default=0)
        n_at_M = sum(1 for v in replies.values() if len(v) == M)
        sus = [p for p in level if p in replies and M >= 1 and len(replies[p]) == M]
        lv.update({"M_max_reply_len_now": M, "replies_at_M": n_at_M, "suspects": len(sus)})
        suspects_by_depth[depth] = sus
        if depth < depth_limit:
            nxt = []
            for p in sus:
                children_of[p] = [p + c for c in EXT]; nxt += children_of[p]
            level = nxt
            lv["expanded"] = len(sus)
        else:
            lv["expanded"] = 0
        if not level: break
    # ---- verdict per suspect (needs the children's replies)
    for depth, sus in suspects_by_depth.items():
        for p in sus:
            kids = children_of.get(p)
            if kids is None: verdicts[p] = "NOT_EXPANDED_DEPTH_LIMIT"; continue
            got = [k for k in kids if k in replies]
            outside = set().union(*[codes_of(replies[k]) for k in got]) - codes_of(replies[p]) if got else set()
            verdicts[p] = "PROVEN" if outside else ("NOT_CONFIRMED" if len(got) == len(kids) else "UNDECIDED")
    M_final = max((len(v) for v in replies.values()), default=0)
    # ---- audit of NON-suspects
    audit = {"requested": audit_n, "checked": 0, "assumption_violations": [], "row_missing_from_child": []}
    sus_all = {p for v in suspects_by_depth.values() for p in v}
    random.seed(11)
    pool = [p for p, v in replies.items() if p not in sus_all and 1 <= len(v) < M_final and p in EXT]
    for p in random.sample(pool, min(audit_n, len(pool))):
        row = next((x for x in replies[p] if p in str(x.get("lVal18AFC", "")) and str(x["lVal18AFC"]).index(p) + len(p) < len(str(x["lVal18AFC"]))), None)
        if row is None: continue
        nm = str(row["lVal18AFC"]); child = nm[:nm.index(p) + len(p) + 1]
        res = query(child)
        if res is None: break
        if res is False: continue
        audit["checked"] += 1
        if codes_of(replies[child]) - codes_of(replies[p]): audit["assumption_violations"].append({"parent": p, "child": child})
        if str(row.get("insCode")) not in codes_of(replies[child]): audit["row_missing_from_child"].append({"parent": p, "child": child, "name": nm})
    save_cache(cache_p, cache)

    # ---- result accounting
    rows_by_code = {}
    for v in replies.values():
        for x in v:
            if x.get("insCode") is not None: rows_by_code[str(x["insCode"])] = x
    names = [str(x.get("lVal18AFC", "")).strip() for x in rows_by_code.values()]
    dup = sorted({n for n in set(names) if n and names.count(n) > 1})
    save_raw("raw_enumerated_rows.json", json.dumps(list(rows_by_code.values()), ensure_ascii=False).encode("utf-8"), "union of GetInstrumentSearch prefixes (LOWER BOUND, not the market)")
    vc = {}
    for v in verdicts.values(): vc[v] = vc.get(v, 0) + 1
    proven_lens = sorted({len(replies[p]) for p, v in verdicts.items() if v == "PROVEN"})
    at_M = [frozenset(codes_of(v)) for v in replies.values() if len(v) == M_final and M_final]
    plateau = len(set(at_M)) >= 2 and "NOT_CONFIRMED" not in verdicts.values()    # >=2 DIFFERENT row sets of the same size, and no suspect refuted by its children
    cap_status = ("CAP_CONFIRMED_BY_CHILD_PROOF (cap=%s)" % proven_lens[0] if len(proven_lens) == 1 else
                  "CAP_INCONSISTENT (proven truncated replies have different lengths %s)" % proven_lens if proven_lens else
                  "CAP_PLATEAU_UNPROVEN (>=2 different replies with exactly M=%d rows, no child proof yet)" % M_final if plateau else
                  "CAP_NOT_OBSERVED (no reply proven truncated; largest reply M=%d)" % M_final)
    reasons = []
    if unprocessed: reasons.append(f"BUDGET_EXHAUSTED: {len(unprocessed)} prefixes were never queried")
    if failed: reasons.append(f"FAILED_PREFIXES: {len(failed)} prefixes failed after retries (network/BAD_JSON/BAD_SHAPE); re-run resumes them")
    dl = [p for p, v in verdicts.items() if v == "NOT_EXPANDED_DEPTH_LIMIT"]
    if dl: reasons.append(f"DEPTH_LIMIT: {len(dl)} suspected-truncated prefixes at depth {depth_limit} were not expanded (instruments below them may be missing)")
    und = [p for p, v in verdicts.items() if v == "UNDECIDED"]
    if und: reasons.append(f"UNDECIDED: {len(und)} suspects whose children were not all answered")
    if audit["assumption_violations"]: reasons.append(f"AUDIT_VIOLATION: {len(audit['assumption_violations'])} non-suspect replies were truncated after all (cap assumption wrong)")
    if audit["row_missing_from_child"]: reasons.append(f"SEARCH_SEMANTICS_UNEXPECTED: {len(audit['row_missing_from_child'])} rows vanished from a longer query that should contain them")
    coverage = "PARTIAL" if reasons else "COMPLETE_UNDER_ASSUMPTIONS"
    save_raw("raw_enum_unprocessed_prefixes.json", json.dumps(unprocessed, ensure_ascii=False).encode("utf-8"), "prefixes not queried (budget)")
    R["enumerate"] = {"coverage": coverage, "reasons": reasons, "instruments_found_LOWER_BOUND": len(rows_by_code), "market_size_known": False,
                      "http_requests_enumerate_incl_retries": budget["used"], "logical_queries_sent": st["queries_sent"], "retries_in_enumerate": budget["used"] - st["queries_sent"],
                      "queries_cut_short_by_budget_during_retry": st["retry_cut"], "control_http_requests_before_group": STATS["by_group"].get("control", 0),
                      "answered_from_cache": st["cached"], "budget_http_requests": max_requests, "cache_file": cache_p, "depth_limit": depth_limit,
                      "M_max_reply_len": M_final, "cap_status": cap_status, "levels": levels, "suspect_verdict_counts": vc,
                      "suspect_total": len(sus_all), "failed_prefixes": dict(list(failed.items())[:100]), "n_failed_prefixes": len(failed),
                      "n_unprocessed_prefixes": len(unprocessed), "audit": audit, "duplicate_display_names": dup[:100], "n_duplicate_names": len(dup),
                      "row_fields": sorted({k for x in rows_by_code.values() for k in x}),
                      "assumptions": ["results of a longer query are a subset of a shorter query's results", "an instrument is reachable only through a prefix of at most depth_limit characters from the letters/digits set",
                                      "an instrument whose name contains none of those characters at the explored positions is invisible"]}
    say(f"COVERAGE: {coverage}" + ("" if not reasons else "  <- " + " | ".join(reasons)))
    say(f"- instruments found: {len(rows_by_code)}  (LOWER BOUND of what search can reach; this is NOT the number of instruments in the market)")
    say(f"- truncation criterion: suspect <=> reply length == M (max over all replies so far); M now = {M_final}; {cap_status}")
    say(f"- suspects: {len(sus_all)}  verdicts: {vc}")
    say(f"- HTTP requests in this enumeration (retries INCLUDED): {budget['used']}/{max_requests}  = {st['queries_sent']} logical queries + {budget['used'] - st['queries_sent']} retries"
        f"   (queries cut short by the budget during a retry: {st['retry_cut']}); control requests so far (separate, not in the budget): {STATS['by_group'].get('control', 0)}")
    say(f"- answered from cache (no HTTP): {st['cached']}   never queried (budget): {len(unprocessed)}   failed: {len(failed)} {dict(list(failed.items())[:6])}   cache: {cache_p}")
    say(f"- per depth: {json.dumps(levels, ensure_ascii=False)}")
    say(f"- audit of non-suspects: requested {audit_n}, checked {audit['checked']}, violations {len(audit['assumption_violations'])}, row-missing {len(audit['row_missing_from_child'])}")
    say(f"- duplicate display names: {len(dup)} {dup[:10]}   row fields: {R['enumerate']['row_fields']}")
    say("- ASSUMPTIONS: " + "; ".join(R["enumerate"]["assumptions"]))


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


def finish():
    R["when"] = datetime.now(TEHRAN).isoformat(); R["stats"] = STATS
    os.makedirs(OUT, exist_ok=True)
    json.dump(R, open(os.path.join(OUT, "probe_results.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    json.dump(EVIDENCE, open(os.path.join(OUT, "evidence_index.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    say(f"\nHTTP requests in this run (every attempt, retries included): {STATS['requests']}  of which retries: {STATS['retries']}")
    say(f"  by group: {STATS['by_group']}   (control = the GetInstrumentSearch/{CONTROL_NAME} check run before every group)")
    say(f"  by outcome class: {STATS['by_class']}")
    open(os.path.join(OUT, "probe_report.txt"), "w", encoding="utf-8").write("\n".join(LINES) + "\n")
    print(f"written: {OUT}/probe_report.txt, probe_results.json, evidence_index.json, raw_* files")


def main():
    global TS, OUT, DELAY, ATTEMPTS, BACKOFF
    ap = argparse.ArgumentParser(description="read-only supplementary probes v2")
    for f in ("all", "list", "enumerate", "types", "daily", "intraday"): ap.add_argument("--" + f, action="store_true")
    ap.add_argument("--samples", default="فولاد,وبملت,اهرم", help="exact display names; add a known rights-issue name (e.g. وبملتح) and fund names")
    ap.add_argument("--out", default=OUT); ap.add_argument("--ts-base", default=TS)
    ap.add_argument("--delay", type=float, default=DELAY); ap.add_argument("--attempts", type=int, default=ATTEMPTS)
    ap.add_argument("--max-requests", type=int, default=700, help="enumeration budget = REAL HTTP requests of the enumeration, retries included (control requests are separate); cached answers cost 0")
    ap.add_argument("--depth", type=int, default=3, help="max prefix length for enumeration")
    ap.add_argument("--audit", type=int, default=30, help="how many non-suspect prefixes are audited with one child query")
    ap.add_argument("--auto-types", type=int, default=6, help="per name-hint group, how many enumerated instruments get an identity probe")
    a = ap.parse_args()
    TS, OUT, DELAY, ATTEMPTS = a.ts_base, a.out, a.delay, a.attempts
    if os.path.normpath(OUT) == "probe_out2": sys.exit("refusing: probe_out2 is the v2 folder. v2.1 uses its own folder (default probe_out2_1).")
    if DELAY == 0: BACKOFF = (0.0, 0.0, 0.0)
    samples = [s.strip() for s in a.samples.split(",") if s.strip()]
    if not any((a.all, a.list, a.enumerate, a.types, a.daily, a.intraday)): a.all = True
    say(f"probe_iran_sources_v2.1  {datetime.now(TEHRAN):%Y-%m-%d %H:%M:%S} (Tehran)  READ-ONLY  attempts={ATTEMPTS}  samples={samples}")
    if a.all or a.enumerate: probe_enumerate(a.max_requests, a.depth, a.audit)
    if a.all or a.types: probe_types(samples, a.auto_types)
    if a.all or a.daily: probe_daily(samples)
    if a.all or a.intraday: probe_intraday(samples[:2])
    if a.all or a.list: probe_list()
    finish()


if __name__ == "__main__":
    main()
