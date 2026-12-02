#!/usr/bin/env python3
"""probe_iran_sources_v2.py - READ-ONLY supplementary probes for the Iran Bridge "selected symbol" project.

Standalone. Does NOT import/modify iran_bridge.py, does NOT touch any SQLite DB, LCA folder or bridge file.
Only HTTP GET. Writes into --out (default ./probe_out2):
  raw_*.json(.gz)        raw replies, untouched
  evidence_index.json    sha256 + size + URL of every raw file (so the evidence can be checked)
  enum_cache.json        prefix-enumeration cache (a re-run resumes and only retries failed prefixes)
  probe_report.txt       human report            probe_results.json   machine summary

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
  python probe_iran_sources_v2.py --enumerate            (about 10-25 minutes, resumable)
  python probe_iran_sources_v2.py --types --samples وبملت,اهرم,فولاد
  python probe_iran_sources_v2.py --daily --samples فولاد,اهرم,وبملتح
  python probe_iran_sources_v2.py --intraday --samples فولاد
  python probe_iran_sources_v2.py --list
"""
import argparse, gzip, hashlib, http.client, json, os, random, socket, ssl, sys, time, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone

sys.stdout.reconfigure(encoding="utf-8")
TEHRAN = timezone(timedelta(hours=3, minutes=30))
TS = "https://cdn.tsetmc.com/api"
OUT = "probe_out2"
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
R = {"version": 2, "when": None, "control": {}, "list": {}, "enumerate": {}, "types": {}, "daily": {}, "intraday": {}}
LINES, EVIDENCE = [], {}
STATS = {"requests": 0, "by_class": {}}
RETRYABLE = {"CONN_CLOSED", "TIMEOUT", "SERVER_5XX", "RATE_429"}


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


def one_request(url, profile, timeout=25, maxbytes=40_000_000):
    try:
        req = urllib.request.Request(url, headers=PROFILES[profile])
        with urllib.request.urlopen(req, timeout=timeout) as f:
            body = f.read(maxbytes + 1)
            if len(body) > maxbytes: return "OTHER", None, f"reply larger than {maxbytes} bytes", f.status
            return "OK", body, None, f.status
    except Exception as e:
        code = e.code if isinstance(e, urllib.error.HTTPError) else None
        return classify_exc(e), None, f"{type(e).__name__}: {str(e)[:140]}", code


def get(url, profiles=("A",), attempts=None, timeout=25):
    """-> dict(cls, body, err, status, attempts, profile, history). Limited retry for transient classes only."""
    attempts = attempts or ATTEMPTS
    hist = []
    for prof in profiles:
        for i in range(attempts):
            time.sleep(DELAY if i == 0 else BACKOFF[min(i - 1, len(BACKOFF) - 1)] + random.uniform(0, 1.0))
            cls, body, err, st = one_request(url, prof, timeout)
            STATS["requests"] += 1; STATS["by_class"][cls] = STATS["by_class"].get(cls, 0) + 1
            hist.append({"profile": prof, "attempt": i + 1, "class": cls, "status": st, "error": err})
            if cls == "OK" or cls not in RETRYABLE: break
        if cls == "OK": break
    return {"cls": cls, "body": body, "err": err, "status": st, "attempts": len(hist), "profile": prof, "history": hist}


def jload(body):
    try: return json.loads(body.decode("utf-8-sig"))
    except Exception: return None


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
    if not control_ok: return "NETWORK_DOWN (control failed; not interpreted)"
    if c == "NOT_FOUND_404": return "ENDPOINT_PROBABLY_ABSENT"
    if c == "BLOCKED_403_429": return "BLOCKED (server refuses this client; endpoint may exist)"
    return f"INCONCLUSIVE ({c} after {r['attempts']} attempts; NOT evidence of absence)"


def control():
    r = get(f"{TS}/Instrument/GetInstrumentSearch/{urllib.parse.quote(CONTROL_NAME)}", profiles=("A", "B"))
    ok = r["cls"] == "OK" and bool((jload(r["body"]) or {}).get("instrumentSearch"))
    R["control"] = {"ok": ok, "class": r["cls"], "profile_used": r["profile"], "attempts": r["attempts"]}
    return ok, r["profile"]


def group_header(title):
    say("=" * 100); say(title); ok, prof = control()
    say(f"CONTROL (GetInstrumentSearch/{CONTROL_NAME}): {'OK' if ok else 'FAILED -> NETWORK_DOWN, results below are not interpreted'}  profile={prof}"); say("=" * 100)
    return ok, prof


def resolve(name, prof="A"):
    r = get(f"{TS}/Instrument/GetInstrumentSearch/{urllib.parse.quote(name)}", profiles=(prof,))
    if r["body"] is None: return None, f"{r['cls']} ({r['err']})", None
    save_raw(f"raw_search_{name}.json", r["body"], f"GetInstrumentSearch/{name}")
    rows = (jload(r["body"]) or {}).get("instrumentSearch", [])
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
        if r["body"]:
            save_raw(f"raw_list_{tag}.json", r["body"], url); d = jload(r["body"]); info["bytes"] = len(r["body"])
            ls = find_lists(d) if d is not None else []
            if ls: p, l = max(ls, key=lambda t: len(t[1])); info.update({"main_list": p, "n": len(l), "fields": sorted(l[0].keys())})
            else: info["shape"] = shape(d)
        R["list"][tag] = info
        say(f"- {tag}: {info['verdict']} | class={r['cls']} attempts={r['attempts']} profile={r['profile']} n={info.get('n')} fields={info.get('fields')}")


ALPHA = list("ابپتثجچحخدذرزژسشصضطظعغفقکگلمنوهی") + ["آ"] + list("0123456789")


def probe_enumerate(max_requests, depth_limit):
    ok, prof = group_header("PROBE enumerate: GetInstrumentSearch prefix enumeration (no list endpoint assumed)")
    if not ok: say("skipped"); return
    cache_p = os.path.join(OUT, "enum_cache.json"); os.makedirs(OUT, exist_ok=True)
    try: cache = json.load(open(cache_p, encoding="utf-8"))
    except Exception: cache = {}
    rows_by_code, fails, cap, spent, levels = {}, {}, 0, 0, {}
    queue = [(a, 1) for a in ALPHA]
    seen_q = set()
    while queue and spent < max_requests:
        pre, depth = queue.pop(0)
        if pre in seen_q: continue
        seen_q.add(pre)
        ent = cache.get(pre)
        if ent is None or ent.get("class") != "OK":
            r = get(f"{TS}/Instrument/GetInstrumentSearch/{urllib.parse.quote(pre)}", profiles=(prof,)); spent += 1
            if r["body"] is None:
                ent = {"class": r["cls"], "err": r["err"], "rows": []}
            else:
                d = jload(r["body"]); rows = d.get("instrumentSearch") if isinstance(d, dict) else None
                ent = {"class": "OK" if isinstance(rows, list) else "BAD_JSON", "rows": rows or []}
            cache[pre] = ent
            if spent % 20 == 0: json.dump(cache, open(cache_p, "w", encoding="utf-8"), ensure_ascii=False)
        if ent["class"] != "OK": fails[pre] = ent["class"]; continue
        rows = ent["rows"]
        for x in rows:
            if x.get("insCode") is not None: rows_by_code[str(x["insCode"])] = x
        lv = levels.setdefault(depth, {"queries": 0, "rows_returned": 0, "max_rows_one_query": 0}); lv["queries"] += 1
        lv["rows_returned"] += len(rows); lv["max_rows_one_query"] = max(lv["max_rows_one_query"], len(rows))
        cap = max(cap, len(rows))
        # a query that returns the maximum seen so far may be truncated by the server -> go one letter deeper
        if depth < depth_limit and len(rows) >= max(cap, 1) and len(rows) >= 10:
            queue += [(pre + a, depth + 1) for a in ALPHA[:32]]
    json.dump(cache, open(cache_p, "w", encoding="utf-8"), ensure_ascii=False)
    names = [str(x.get("lVal18AFC", "")).strip() for x in rows_by_code.values()]
    dup = sorted({n for n in set(names) if n and names.count(n) > 1})
    save_raw("raw_enumerated_rows.json", json.dumps(list(rows_by_code.values()), ensure_ascii=False).encode("utf-8"), "union of GetInstrumentSearch prefixes")
    fields = sorted({k for x in rows_by_code.values() for k in x})
    info = {"requests_spent_now": spent, "queries_cached_total": len(cache), "failed_prefixes": fails, "unique_insCode": len(rows_by_code), "max_rows_in_one_reply": cap,
            "levels": levels, "duplicate_display_names": dup[:100], "n_duplicate_names": len(dup), "row_fields": fields, "queue_left_unprocessed": len(queue),
            "budget_exhausted": spent >= max_requests and bool(queue)}
    R["enumerate"] = info
    say(f"- unique instruments (by insCode): {len(rows_by_code)}   max rows in one reply (server cap?): {cap}   requests now: {spent}   cached total: {len(cache)}")
    say(f"- failed prefixes (network, re-run resumes them): {len(fails)} {dict(list(fails.items())[:8])}")
    say(f"- per depth: {json.dumps(levels, ensure_ascii=False)}")
    say(f"- duplicate display names: {len(dup)} {dup[:10]}   row fields: {fields}")
    if info["budget_exhausted"]: say("- BUDGET EXHAUSTED before the queue was empty: coverage is PARTIAL, re-run with a larger --max-requests (cache is reused).")
    say("- COVERAGE WARNING: search is not guaranteed to be a complete list. Compare the count with a trusted total (e.g. the number of symbols you see on tsetmc.com) before relying on it.")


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
        info = {"insCode": code, "search_row": row, "class": r["cls"], "verdict": verdict(r, ok)}
        if r["body"]:
            save_raw(f"raw_identity_{code}.json", r["body"], f"GetInstrumentIdentity/{code}")
            ident = (jload(r["body"]) or {}).get("instrumentIdentity", {})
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
        info = {"insCode": code, "class": r["cls"], "attempts": r["attempts"], "verdict": verdict(r, ok)}
        if r["body"]:
            save_raw(f"raw_daily_{code}.json", r["body"], f"GetClosingPriceDailyList/{code}/0")
            rows = (jload(r["body"]) or {}).get("closingPriceDaily")
            if isinstance(rows, list) and rows:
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
            if r["body"]:
                d = jload(r["body"]); ls = find_lists(d) if d is not None else []
                if ls:
                    p, l = max(ls, key=lambda t: len(t[1])); info.update({"n": len(l), "fields": sorted(l[0].keys()), "list": p})
                    t = [x.get("hEven") for x in l if x.get("hEven") is not None]
                    if t: info["first_last_time"] = [min(t), max(t)]
                    save_raw(f"raw_{tag}_{code}.json", r["body"], url)
                else: info["class"] = "EMPTY_200"; info["verdict"] = "WORKS_BUT_EMPTY (200, no trade rows for that day)"; info["shape"] = shape(d)
            res["days"][tag] = info
            say(f"  {s} {tag}: {info['class']} n={info.get('n')} {info['verdict'][:60]}")
        got = sorted(t.split("_")[-1] for t, i in res["days"].items() if t.startswith("trade_history") and i.get("n"))
        inconcl = [t.split("_")[-1] for t, i in res["days"].items() if t.startswith("trade_history") and i["class"] in RETRYABLE | {"DNS_TLS", "OTHER", "BLOCKED_403_429"}]
        res["oldest_day_with_real_trades"] = got[0] if got else None; res["inconclusive_days"] = inconcl
        R["intraday"][s] = res
        say(f"  -> {s}: oldest probed day WITH real trades = {res['oldest_day_with_real_trades']}; inconclusive (network) days = {inconcl}")


def finish():
    R["when"] = datetime.now(TEHRAN).isoformat(); R["stats"] = STATS
    os.makedirs(OUT, exist_ok=True)
    json.dump(R, open(os.path.join(OUT, "probe_results.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1, default=str)
    json.dump(EVIDENCE, open(os.path.join(OUT, "evidence_index.json"), "w", encoding="utf-8"), ensure_ascii=False, indent=1)
    say(f"\nrequests: {STATS['requests']} by outcome class: {STATS['by_class']}")
    open(os.path.join(OUT, "probe_report.txt"), "w", encoding="utf-8").write("\n".join(LINES) + "\n")
    print(f"written: {OUT}/probe_report.txt, probe_results.json, evidence_index.json, raw_* files")


def main():
    global TS, OUT, DELAY, ATTEMPTS, BACKOFF
    ap = argparse.ArgumentParser(description="read-only supplementary probes v2")
    for f in ("all", "list", "enumerate", "types", "daily", "intraday"): ap.add_argument("--" + f, action="store_true")
    ap.add_argument("--samples", default="فولاد,وبملت,اهرم", help="exact display names; add a known rights-issue name (e.g. وبملتح) and fund names")
    ap.add_argument("--out", default=OUT); ap.add_argument("--ts-base", default=TS)
    ap.add_argument("--delay", type=float, default=DELAY); ap.add_argument("--attempts", type=int, default=ATTEMPTS)
    ap.add_argument("--max-requests", type=int, default=700, help="enumeration budget (cache makes re-runs cheap)")
    ap.add_argument("--depth", type=int, default=3, help="max prefix length for enumeration")
    ap.add_argument("--auto-types", type=int, default=6, help="per name-hint group, how many enumerated instruments get an identity probe")
    a = ap.parse_args()
    TS, OUT, DELAY, ATTEMPTS = a.ts_base, a.out, a.delay, a.attempts
    if DELAY == 0: BACKOFF = (0.0, 0.0, 0.0)
    samples = [s.strip() for s in a.samples.split(",") if s.strip()]
    if not any((a.all, a.list, a.enumerate, a.types, a.daily, a.intraday)): a.all = True
    say(f"probe_iran_sources_v2  {datetime.now(TEHRAN):%Y-%m-%d %H:%M:%S} (Tehran)  READ-ONLY  attempts={ATTEMPTS}  samples={samples}")
    if a.all or a.enumerate: probe_enumerate(a.max_requests, a.depth)
    if a.all or a.types: probe_types(samples, a.auto_types)
    if a.all or a.daily: probe_daily(samples)
    if a.all or a.intraday: probe_intraday(samples[:2])
    if a.all or a.list: probe_list()
    finish()


if __name__ == "__main__":
    main()
