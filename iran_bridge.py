#!/usr/bin/env python3
"""
LCA Iran Bridge (prototype)
Pulls prices from Iranian market sources and exposes them to LCA through the SAME
file protocol as LCA_Bridge.mq5, so tab A works unchanged:
  status.txt / tick.txt / bar.txt / history.csv / meta.txt / symbols.txt
and answers requests written by LCA to lca_ready.txt (REQ_HISTORY|sym|tf|bars, REQ_SYMBOLS).

Run on the same Windows user as LCA. Do NOT run together with LCA_Bridge.mq5 on the
same folder (they would overwrite each other's files) -- use --folder to separate.

  python iran_bridge.py --source fake                      # test without internet
  python iran_bridge.py --source iranmarket --symbols USD_IRR_FREE,GOLD_18K_IRR
  python iran_bridge.py --source iranmarket,tsetmc --symbols USD_IRR_FREE,TSE:فولاد,TSE:وبملت
  python iran_bridge.py --probe فولاد                      # print raw TSETMC replies (to verify endpoints)
  python iran_bridge.py --probe-daily فولاد [--probe-top 0]   # raw daily-history endpoint: count, fields, samples
  python iran_bridge.py --probe-adjust فولاد               # GetPriceAdjustList (price-adjustment events)
  python iran_bridge.py --probe-sharechange فولاد          # GetInstrumentShareChange (capital increases)
  python iran_bridge.py --probe-all فولاد                  # the three above, one after another
  python iran_bridge.py --verify-adjust فولاد             # stage 2: analysis + report + two DBs (NOT read-only); applies NO price adjustment
  python iran_bridge.py --verify-adjust فولاد --verify-files daily.json,adjust.json,share.json   # same, offline from saved probe files
  (probe commands only read and print; each also saves the raw JSON to probe_<kind>_<InsCode>.json)

Symbols: plain names go to iranmarket; "TSE:<name>" or "TSE:<name>=<InsCode>" go to tsetmc
(the name part is what LCA shows).
"""
import argparse, hashlib, json, os, random, sqlite3, sys, time, urllib.error, urllib.parse, urllib.request
from datetime import datetime, timedelta, timezone

TF_SEC = {"M1": 60, "M5": 300, "M15": 900, "M30": 1800, "H1": 3600, "H4": 14400, "D1": 86400}
TEHRAN = timezone(timedelta(hours=3, minutes=30))
BRIDGE_VERSION = "0.3.4"   # 0.3.4: pass TSETMC daily OHLCV through CompositeAdapter to the live D1 bar; prior history, tick storage and other timeframes unchanged

# ---------------------------------------------------------------- adapters
class FakeAdapter:
    """Random walk, for testing the whole chain offline."""
    def __init__(self, symbols): self.p = {s: 100000.0 + 1000 * i for i, s in enumerate(symbols)}
    def fetch(self):
        for s in self.p: self.p[s] *= 1 + random.gauss(0, 0.0005)
        return dict(self.p)

class IranMarketAdapter:
    """https://iran-market.github.io/ static JSON, refreshed upstream every ~30 min.
    NOTE: the field names below are an ASSUMPTION - open latest-toman.json once and
    adjust _extract() to its real structure before relying on it."""
    URL = "https://iran-market.github.io/data/latest-toman.json"
    def __init__(self, symbols):
        self.symbols = set(symbols)
        self.timestamps = {}

    def _extract(self, data):
        """Extract requested quotes from data.categories and retain source timestamps."""
        out = {}
        self.timestamps = {}

        root = data.get("data", {}) if isinstance(data, dict) else {}
        categories = root.get("categories", {}) if isinstance(root, dict) else {}
        if not isinstance(categories, dict):
            return out

        for rows in categories.values():
            if not isinstance(rows, list):
                continue

            for row in rows:
                if not isinstance(row, dict):
                    continue

                sym = row.get("symbol")
                price = row.get("price")
                if sym not in self.symbols or price is None or row.get("stale") is True:
                    continue

                try:
                    value = float(price)
                    if value <= 0:
                        continue
                except (TypeError, ValueError):
                    continue

                # Use the timestamp supplied by the source, not the polling time.
                raw_ts = row.get("timestamp")
                if raw_ts:
                    try:
                        parsed = datetime.fromisoformat(
                            str(raw_ts).replace("Z", "+00:00")
                        )
                        if parsed.tzinfo is None:
                            parsed = parsed.replace(tzinfo=timezone.utc)
                        source_ts = int(parsed.timestamp())
                    except (TypeError, ValueError, OverflowError):
                        continue
                else:
                    # Without a source timestamp we cannot safely create historical bars.
                    continue

                out[sym] = value
                self.timestamps[sym] = source_ts

        return out
    def fetch(self):
        with urllib.request.urlopen(self.URL, timeout=15) as f:
            return self._extract(json.load(f))


class TsetmcAdapter:
    """Tehran Stock Exchange (tsetmc.com) last-trade price, polled per symbol.
    Endpoints (from community libraries; NOT verified from this sandbox -> run --probe once):
      search : https://cdn.tsetmc.com/api/Instrument/GetInstrumentSearch/<name>
      price  : https://cdn.tsetmc.com/api/ClosingPrice/GetClosingPriceInfo/<InsCode>
    Used fields (confirmed in library docs): pDrCotVal (last trade price), pClosing, dEven (YYYYMMDD),
    hEven (HHMMSS, Tehran time), qTotTran5J (cumulative volume of the day).
    Gentle by design: sequential requests, small delay, User-Agent, back-off on errors
    (TSETMC blocks aggressive clients)."""
    BASE = "https://cdn.tsetmc.com/api"
    HEADERS = {"User-Agent": "Mozilla/5.0 (LCA IranBridge)", "Accept": "application/json"}
    def __init__(self, specs, cache_path="tsetmc_codes.json", delay=2.0):
        # specs: list of (display_name, InsCode or None)
        self.specs, self.delay, self.cache_path = specs, delay, cache_path
        self.timestamps, self.volumes, self.errors = {}, {}, []
        self.daily_bars = {}
        self._last_vol, self._fail, self._skip_until = {}, {}, {}
        try:
            with open(cache_path, encoding="utf-8") as fh:
                self.codes = json.load(fh)
        except Exception:
            self.codes = {}

    @staticmethod
    def normalize_symbol(value):
        # TSETMC often returns Arabic Yeh/Kaf while the database uses Persian forms.
        return "".join({"ي": "ی", "ك": "ک"}.get(ch, ch)
                       for ch in str(value or "").strip())

    @staticmethod
    def http_json(url, timeout=20):
        req = urllib.request.Request(url, headers=TsetmcAdapter.HEADERS)
        with urllib.request.urlopen(req, timeout=timeout) as f:
            return json.load(f)

    def save_codes(self):
        # Persist every resolved code immediately; a crash never loses earlier progress.
        tmp = self.cache_path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self.codes, fh, ensure_ascii=False, indent=1)
        os.replace(tmp, self.cache_path)

    def resolve(self, name, code=None):
        if code:
            return str(code)
        if name in self.codes:
            return self.codes[name]

        url = f"{self.BASE}/Instrument/GetInstrumentSearch/{urllib.parse.quote(name)}"
        last_error = None
        for attempt in range(3):
            try:
                data = self.http_json(url, timeout=20)
                break
            except (TimeoutError, urllib.error.URLError) as exc:
                last_error = exc
                if attempt == 2:
                    raise
                wait = (2, 5)[attempt]
                print(f"TSETMC search retry {attempt + 1}/2 for {name}: {type(exc).__name__}; wait {wait}s",
                      flush=True)
                time.sleep(wait)
        else:
            raise last_error

        self.last_search_response = data
        rows = data.get("instrumentSearch", []) if isinstance(data, dict) else []
        wanted = self.normalize_symbol(name)
        exact = [r for r in rows
                 if self.normalize_symbol(r.get("lVal18AFC", "")) == wanted]
        # Exact match after Arabic/Persian character normalization only;
        # never choose a fuzzy or first search result.
        if len(exact) != 1:
            raise ValueError(
                f"expected exactly one normalized exact match for {name!r}; "
                f"found {len(exact)}"
            )
        pick = exact[0]
        if not pick.get("insCode"):
            raise ValueError(f"exact match has no insCode: {name}")
        self.codes[name] = str(pick["insCode"])
        self.save_codes()
        return self.codes[name]
    @staticmethod
    def parse_time(d_even, h_even):
        d = str(int(d_even)); h = str(int(h_even)).zfill(6)
        dt = datetime(int(d[:4]), int(d[4:6]), int(d[6:8]), int(h[:2]), int(h[2:4]), int(h[4:6]), tzinfo=TEHRAN)
        return int(dt.timestamp())
    def fetch(self):
        out, self.errors = {}, []
        self.timestamps, self.volumes, self.daily_bars = {}, {}, {}
        now = time.time()
        total = len(self.specs)
        for index, (name, code) in enumerate(self.specs, 1):
            if index == 1 or index % 10 == 0 or index == total:
                print(f"TSETMC progress: {index}/{total} symbols | cached InsCodes: {len(self.codes)}",
                      flush=True)
            if now < self._skip_until.get(name, 0): continue
            try:
                ins = self.resolve(name, code)
                data = self.http_json(f"{self.BASE}/ClosingPrice/GetClosingPriceInfo/{ins}")
                info = data.get("closingPriceInfo", data) if isinstance(data, dict) else {}
                price = info.get("pDrCotVal") or info.get("pClosing")   # last trade, else closing
                if not price or float(price) <= 0: raise ValueError("no price")
                if not info.get("dEven") or info.get("hEven") is None: raise ValueError("no timestamp")
                out[name] = float(price)
                self.timestamps[name] = self.parse_time(info["dEven"], info["hEven"])

                # Keep the exchange's current daily OHLCV separate from tick observations.
                # Close follows the agreed LCA convention: pDrCotVal (last traded price).
                try:
                    o = float(info["priceFirst"])
                    h = float(info["priceMax"])
                    lo = float(info["priceMin"])
                    cl = float(info["pDrCotVal"])
                    if min(o, h, lo, cl) <= 0 or lo > h or not (lo <= o <= h and lo <= cl <= h):
                        raise ValueError("invalid daily OHLC")
                    self.daily_bars[name] = {
                        "date": int(info["dEven"]),
                        "open": o,
                        "high": h,
                        "low": lo,
                        "close": cl,
                        "volume": float(info.get("qTotTran5J") or 0),
                    }
                except (KeyError, TypeError, ValueError, OverflowError):
                    # A missing/invalid OHLC payload must not discard a valid live quote.
                    pass

                cum = info.get("qTotTran5J")
                if cum is not None:
                    cum = float(cum); last = self._last_vol.get(name)
                    # first poll -> 0 (do not dump the whole day's volume into one bar); new day -> restart
                    self.volumes[name] = 0.0 if last is None else (cum - last if cum >= last else cum)
                    self._last_vol[name] = cum
                self._fail[name] = 0
            except Exception as e:
                n = self._fail[name] = self._fail.get(name, 0) + 1
                self._skip_until[name] = now + min(300, 5 * 2 ** min(n, 6))   # exponential back-off per symbol
                self.errors.append(f"{name}: {str(e)[:60]}")
            time.sleep(self.delay)
        return out

class CompositeAdapter:
    """Runs several adapters; a failing adapter never blocks the others."""
    def __init__(self, adapters):
        self.adapters = adapters; self.timestamps, self.volumes, self.errors = {}, {}, []
        self.daily_bars = {}
    def fetch(self):
        out, self.timestamps, self.volumes, self.errors = {}, {}, {}, []
        self.daily_bars = {}
        for a in self.adapters:
            try: out.update(a.fetch())
            except Exception as e: self.errors.append(f"{type(a).__name__}: {str(e)[:60]}")
            self.timestamps.update(getattr(a, "timestamps", {}))
            self.volumes.update(getattr(a, "volumes", {}))
            self.daily_bars.update(getattr(a, "daily_bars", {}))
            self.errors += list(getattr(a, "errors", []))
        return out

# TODO adapters: IME (commodity exchange), broker APIs.

# ---------------------------------------------------------------- endpoint probes (read-only diagnostics)
def _probe_resolve(name):
    """Same exact-match rule as TsetmcAdapter.resolve, but nothing is cached."""
    t = TsetmcAdapter([], cache_path="__tsetmc_probe_no_cache__.json")
    search_data = t.http_json(f"{t.BASE}/Instrument/GetInstrumentSearch/{urllib.parse.quote(name)}")
    rows = search_data.get("instrumentSearch", []) if isinstance(search_data, dict) else []
    wanted = TsetmcAdapter.normalize_symbol(name)
    exact = [r for r in rows if TsetmcAdapter.normalize_symbol(r.get("lVal18AFC", "")) == wanted]
    if len(exact) != 1 or not exact[0].get("insCode"):
        raise SystemExit(f"Expected exactly one exact match for {name!r}; found {len(exact)} "
                         f"(search returned {len(rows)} rows). Nothing else was requested.")
    return t, str(exact[0]["insCode"])

def _find_records(data):
    """Return (key_or_None, list_of_dicts) for list-shaped replies, else (None, [])."""
    if isinstance(data, list): return None, [r for r in data if isinstance(r, dict)]
    if isinstance(data, dict):
        for k, v in data.items():
            if isinstance(v, list) and v and all(isinstance(r, dict) for r in v): return k, v
    return None, []

def probe_endpoint(t, label, url, code, outdir=".", samples=3):
    print("=" * 78); print(f"[{label}]"); print("URL:", url)
    try:
        data = t.http_json(url)
    except urllib.error.HTTPError as e:
        body = ""
        try: body = e.read(300).decode("utf-8", "replace")
        except Exception: pass
        print(f"HTTP ERROR {e.code} {e.reason}  body: {body!r}"); return False
    except Exception as e:
        print("REQUEST FAILED:", type(e).__name__, e); return False
    path = os.path.join(outdir, f"probe_{label}_{code}.json")
    with open(path, "w", encoding="utf-8") as fh: json.dump(data, fh, ensure_ascii=False, indent=1)
    print("saved raw JSON ->", path)
    print("top-level type:", type(data).__name__, "| top-level keys:" if isinstance(data, dict) else "", list(data.keys()) if isinstance(data, dict) else "")
    key, recs = _find_records(data)
    if not recs:
        print("no list of records found; raw reply (first 1500 chars):")
        print(json.dumps(data, ensure_ascii=False, indent=1)[:1500]); return True
    print(f"record list: {'<top-level list>' if key is None else repr(key)} | records: {len(recs)}")
    fields = {}
    for r in recs:
        for k, v in r.items(): fields.setdefault(k, type(v).__name__ if v is not None else "null")
    print("fields (name: type of first non-null seen):")
    for k, tname in fields.items(): print(f"   {k}: {tname}")
    def show(title, rows):
        print(title)
        for r in rows: print("   ", json.dumps(r, ensure_ascii=False))
    show(f"first {min(samples, len(recs))} records:", recs[:samples])
    if len(recs) > samples: show(f"last {min(samples, len(recs))} records:", recs[-samples:])
    for dk in ("dEven", "dEvenPersian", "date"):
        if dk in fields:
            vals = [r.get(dk) for r in recs if r.get(dk) is not None]
            if vals: print(f"{dk}: first={vals[0]} last={vals[-1]} order={'ascending' if vals[0] <= vals[-1] else 'descending'}"); break
    if "zTotTran" in fields:
        print("records with zTotTran == 0 (no trades):", sum(1 for r in recs if not r.get("zTotTran")))
    return True

PROBES = {
    "daily":       ("daily",       "{base}/ClosingPrice/GetClosingPriceDailyList/{code}/{top}"),
    "adjust":      ("adjust",      "{base}/ClosingPrice/GetPriceAdjustList/{code}"),
    "sharechange": ("sharechange", "{base}/Instrument/GetInstrumentShareChange/{code}"),
}

def run_probes(kinds, name, top=0, outdir="."):
    try: sys.stdout.reconfigure(encoding="utf-8")     # Persian text on cp1252 consoles
    except Exception: pass
    t, code = _probe_resolve(name)
    print(f"symbol {name!r} -> InsCode {code}")
    for i, kind in enumerate(kinds):
        if i: time.sleep(1.0)                        # polite: TSETMC blocks fast clients
        label, tmpl = PROBES[kind]
        probe_endpoint(t, label, tmpl.format(base=t.BASE, code=code, top=top), code, outdir)

# ---------------------------------------------------------------- stage 2: --verify-adjust (analysis only)
# Nothing here changes prices, serves history to LCA, builds adjusted candles, or touches the live tick database.
# Candle mapping (approved, informational here): O=priceFirst H=priceMax L=priceMin C=pDrCotVal V=qTotTran5J (volume is never adjusted).
# Boundary / direct ratio (approved): from the daily list itself: a row whose priceYesterday != previous row's pClosing;
#   direct_ratio = priceYesterday(boundary) / pClosing(previous row).
# adjust_list and share_change are NEVER a source of truth: they are only matched in time and then compared NUMERICALLY with the direct ratio.
from fractions import Fraction        # local to the Verify block on purpose (module imports above are untouched)
MICRO_PCT, REVIEW_PCT = 0.1, 1.0      # unlisted jump size |ratio-1| in percent: <0.1 ignored, 0.1..1 INCLUSIVE review, >1 warn
ADJUST_TOL_PCT = 0.1                  # adjust_list ratio (pClosing/pClosingNotAdjusted) must be within 0.1 % (relative) of the direct ratio
SHARE_TOL_PCT = 0.5                   # share ratio (numberOfShareOld/numberOfShareNew) must be within 0.5 % (relative) of the direct ratio
STATUS_ORDER = ("KNOWN", "REVIEW_COMBINED", "TEMPORAL_ONLY", "AMBIGUOUS_EVENT", "DATA_ERROR_NEARBY", "IGNORED_MICRO", "REVIEW", "WARN_LARGE")
STATUS_LEGEND = [
    ("KNOWN", "ALL of: (1) at least one time-matched list event agrees NUMERICALLY with the direct ratio (adjust_list within %.1f%%, share_change within %.1f%%); "
              "(2) EVERY time-matched event agrees (none disagrees); (3) at most ONE event per list (two lists agreeing with each other and with the direct ratio = "
              "one event corroborated by both lists, still KNOWN; two events of the same list = competing); (4) every time-matched event belongs to this boundary only; "
              "(5) no event with a data error carries a date at this boundary." % (ADJUST_TOL_PCT, SHARE_TOL_PCT)),
    ("REVIEW_COMBINED", "time match, at least one list agrees numerically BUT another time-matched event disagrees, or two events of the same list compete for the boundary: "
                        "possibly a combined boundary (e.g. capital increase + dividend) or a rights issue with premium. Ratios are NOT forced equal. Needs your decision."),
    ("TEMPORAL_ONLY", "time match only: no matched list agrees numerically with the direct ratio. NOT confirmed. Needs your decision."),
    ("AMBIGUOUS_EVENT", "a time-matched event also time-matches ANOTHER boundary (date equals this boundary's date and the next boundary's previous-row date). Ownership of the event is "
                        "undecided and is never resolved by numeric coincidence. No boundary touching such an event can be KNOWN. Needs your decision."),
    ("DATA_ERROR_NEARBY", "an event with a data error (missing/zero/non-numeric fields) carries a date at this boundary. The corrupt record might be the one that explains, "
                          "corroborates or contradicts it, so the boundary is NOT confirmed even if the other list agrees. Needs your decision."),
    ("IGNORED_MICRO", "no list matches and |ratio-1| < %.1f%%. Not applied, only recorded." % MICRO_PCT),
    ("REVIEW", "no list matches and %.1f%% <= |ratio-1| <= %.1f%% (both bounds included). Needs review." % (MICRO_PCT, REVIEW_PCT)),
    ("WARN_LARGE", "no list matches and |ratio-1| > %.1f%%. Warning; could be a real market move. Needs your decision." % REVIEW_PCT),
    ("DATA_ERROR", "(events, not boundaries) an event or row has missing / zero / non-numeric fields; listed in the data-error section and never used for matching. "
                   "An error event with a usable date also blocks every boundary it is dated at (DATA_ERROR_NEARBY); one without a usable date cannot be attached and is listed separately."),
    ("PRECEDENCE", "DATA_ERROR_NEARBY > AMBIGUOUS_EVENT > REVIEW_COMBINED > TEMPORAL_ONLY > KNOWN; boundaries without any time-matched event use the size classes."),
]

def _num(x, positive=False):
    """float or None. Rejects None, '', bool, nan/inf, non-numeric text; optionally requires > 0."""
    if x is None or isinstance(x, bool): return None
    try: v = float(x)
    except (TypeError, ValueError): return None
    if v != v or v in (float("inf"), float("-inf")): return None
    if positive and v <= 0: return None
    return v

def _date(x):
    """Strict YYYYMMDD as int, or None. Accepted: int; an integral float (20261201.0); a string of exactly 8 ASCII digits (surrounding ASCII whitespace ignored).
    Rejected (never truncated): fractional numbers (20261201.9), other strings (ISO, padded, non-ASCII digits), bool, nan/inf, non-calendar dates, years < 1900."""
    if x is None or isinstance(x, bool): return None
    if isinstance(x, int): d = x
    elif isinstance(x, float):
        if x != x or x in (float("inf"), float("-inf")) or not x.is_integer(): return None
        d = int(x)
    elif isinstance(x, str):
        x = x.strip(" \t\r\n")
        if len(x) != 8 or not all(c in "0123456789" for c in x): return None
        d = int(x)
    else: return None
    if not 19000101 <= d <= 99991231: return None
    try: datetime(d // 10000, d // 100 % 100, d % 100)
    except ValueError: return None
    return d

def _size_class(prev_close, price_yesterday):
    """Unlisted-jump class from the exact decimal values (no float rounding at the bounds): |py-pc|/pc < 0.1 % MICRO; 0.1 % <= . <= 1 % REVIEW; > 1 % WARN_LARGE."""
    pc, py = Fraction(repr(float(prev_close))), Fraction(repr(float(price_yesterday)))
    diff = abs(py - pc) * 100
    lo, hi = Fraction(repr(MICRO_PCT)), Fraction(repr(REVIEW_PCT))   # percent bounds as exact decimals
    if diff < lo * pc: return "IGNORED_MICRO"
    return "REVIEW" if diff <= hi * pc else "WARN_LARGE"

def _norm_code(v):
    """InsCode as a digit string, or None when absent / not exactly representable."""
    if v is None or isinstance(v, bool): return None
    if isinstance(v, int): return str(v)
    if isinstance(v, float): return str(int(v)) if v.is_integer() and abs(v) < 2 ** 53 else None
    if isinstance(v, str):
        t = v.strip(); return str(int(t)) if t.isdigit() else None
    return None

def _ymd_today():
    return int(datetime.now(TEHRAN).strftime("%Y%m%d"))

def _unwrap_strict(data, key, label):
    if isinstance(data, dict) and isinstance(data.get(key), list): return data[key]
    if isinstance(data, list): return data
    raise SystemExit(f"INPUT ERROR: {label} has no list under key {key!r} (top-level type {type(data).__name__}). Nothing was written.")

def validate_identity(daily, adjust, share, expected=None):
    """Every record must carry an InsCode and all three sources must be the SAME instrument; otherwise stop before anything is combined or written.
    Returns (code, notes)."""
    def codes(recs):
        found, missing = set(), 0
        for r in recs:
            c = _norm_code(r.get("insCode")) if isinstance(r, dict) else None
            if c is None: missing += 1
            else: found.add(c)
        return found, missing
    per = {"daily": codes(daily), "adjust": codes(adjust), "share": codes(share)}
    summary = "; ".join(f"{k}: codes={sorted(v[0]) or '-'} records_without_valid_insCode={v[1]} records={len(r)}"
                        for (k, v), r in zip(per.items(), (daily, adjust, share)))
    notes = []
    dc, dm = per["daily"]
    if not daily: raise SystemExit("IDENTITY ERROR: the daily file has no records, so the instrument cannot be identified. Nothing was combined or written.")
    if dm or len(dc) != 1: raise SystemExit(f"IDENTITY ERROR: daily file must carry exactly one InsCode in every record. {summary}. Nothing was combined or written.")
    code = next(iter(dc))
    if expected is not None and code != str(expected): raise SystemExit(f"IDENTITY ERROR: daily data InsCode {code} != requested {expected}. Nothing was written.")
    for k, recs in (("adjust", adjust), ("share", share)):
        found, missing = per[k]
        if not recs:
            notes.append(f"{k}: 0 records -> instrument identity of this file CANNOT be verified; it contributes no data to the analysis")
            continue
        if missing or found != {code}:
            raise SystemExit(f"IDENTITY ERROR: {k} file does not match the daily file's InsCode {code}. {summary}. Data from different or unverifiable instruments is never combined. Nothing was written.")
    return code, notes

def clean_daily(daily):
    """Never drops silently: invalid-date rows, identical duplicates and conflicting duplicates are all reported.
    Conflicting duplicate dates are EXCLUDED from analysis and from storage (we do not guess which copy is right)."""
    info = {"non_object_rows": 0, "invalid_date_rows": [], "duplicate_identical": {}, "duplicate_conflicting": {}}
    groups = {}
    for i, r in enumerate(daily):
        if not isinstance(r, dict): info["non_object_rows"] += 1; continue
        d = _date(r.get("dEven"))
        if d is None: info["invalid_date_rows"].append({"index": i, "dEven": r.get("dEven")}); continue
        groups.setdefault(d, []).append(r)
    rows = []
    for d in sorted(groups):
        g = groups[d]
        if len(g) == 1: rows.append(g[0]); continue
        variants = {json.dumps(x, sort_keys=True, ensure_ascii=False, default=str) for x in g}
        if len(variants) == 1: info["duplicate_identical"][d] = len(g); rows.append(g[0])
        else: info["duplicate_conflicting"][d] = {"records": len(g), "distinct_variants": len(variants)}
    return rows, info

def _validate_events(adjust, share):
    A, S, errors = [], [], []
    for i, e in enumerate(adjust or []):
        d = _date(e.get("dEven")) if isinstance(e, dict) else None
        pc = _num(e.get("pClosing"), True) if isinstance(e, dict) else None
        na = _num(e.get("pClosingNotAdjusted"), True) if isinstance(e, dict) else None
        bad = [n for n, v in (("dEven", d), ("pClosing", pc), ("pClosingNotAdjusted", na)) if v is None]
        if bad: errors.append({"kind": "adjust_list", "index": i, "dEven": e.get("dEven") if isinstance(e, dict) else None, "bad_fields": bad}); continue
        A.append({"id": i, "dEven": d, "pClosing": pc, "notAdj": na, "ratio": pc / na})
    for i, e in enumerate(share or []):
        d = _date(e.get("dEven")) if isinstance(e, dict) else None
        sn = _num(e.get("numberOfShareNew"), True) if isinstance(e, dict) else None
        so = _num(e.get("numberOfShareOld"), True) if isinstance(e, dict) else None
        bad = [n for n, v in (("dEven", d), ("numberOfShareNew", sn), ("numberOfShareOld", so)) if v is None]
        if bad: errors.append({"kind": "share_change", "index": i, "dEven": e.get("dEven") if isinstance(e, dict) else None, "bad_fields": bad}); continue
        S.append({"id": i, "dEven": d, "new": sn, "old": so, "ratio": so / sn})
    return A, S, errors

def analyze_daily(daily_rows, dinfo, adjust, share, today_ymd):
    """Pure analysis (no I/O, no mutation, no adjusted prices). daily_rows must come from clean_daily()."""
    R = daily_rows
    excluded = set(dinfo["duplicate_conflicting"])
    rep = {"rows": len(R), "first": int(R[0]["dEven"]) if R else None, "last": int(R[-1]["dEven"]) if R else None,
           "today_ymd": today_ymd, "provisional_today": bool(R and int(R[-1]["dEven"]) == today_ymd), "daily_info": dinfo}
    traded = [r for r in R if (_num(r.get("zTotTran")) or 0) > 0]
    rep["no_trade_rows"] = len(R) - len(traded)
    rep["no_trade_with_priceFirst"] = sum(1 for r in R if not ((_num(r.get("zTotTran")) or 0) > 0) and r.get("priceFirst"))
    bad = []
    for r in traded:
        o, h, l, c = (_num(r.get(k)) for k in ("priceFirst", "priceMax", "priceMin", "pDrCotVal"))
        if None in (o, h, l, c) or min(o, h, l, c) <= 0 or l > h or not (l <= o <= h) or not (l <= c <= h): bad.append(int(r["dEven"]))
    rep["invalid_candles"] = {"count": len(bad), "first_dates": bad[:5]}
    rep["pClosing_outside_range_info"] = sum(1 for r in traded if (lambda lo, hi, c: None not in (lo, hi, c) and not (lo <= c <= hi))(
        _num(r.get("priceMin")), _num(r.get("priceMax")), _num(r.get("pClosing"))))
    A, S, ev_errors = _validate_events(adjust, share)
    err_by_date, unattachable = {}, []
    for e in ev_errors:
        ed = _date(e["dEven"])
        if ed is None: unattachable.append(e)
        else: err_by_date.setdefault(ed, []).append(e)
    skipped, jumps = [], []
    for i in range(1, len(R)):
        a, b = R[i - 1], R[i]
        d, pd = int(b["dEven"]), int(a["dEven"])
        if any(pd < x < d for x in excluded):
            skipped.append({"d": d, "d_prev": pd, "reason": "a conflicting-duplicate date lies between these rows"}); continue
        pc, py = _num(a.get("pClosing"), True), _num(b.get("priceYesterday"), True)
        if pc is None or py is None:
            skipped.append({"d": d, "d_prev": pd, "reason": f"unusable pClosing(prev)={a.get('pClosing')!r} or priceYesterday={b.get('priceYesterday')!r}"}); continue
        if abs(py - pc) < 1e-9: continue
        direct = py / pc
        j = {"d_jump": d, "d_prev": pd, "prev_close": pc, "price_yesterday": py, "direct_ratio": direct, "pct": (direct - 1) * 100,
             "trades_on_jump_day": _num(b.get("zTotTran")) or 0, "adjust": [], "share": [], "notes": [],
             "err_near": err_by_date.get(d, []) + err_by_date.get(pd, [])}
        for e in A:
            if e["dEven"] in (d, pd):
                dp = (e["ratio"] / direct - 1) * 100
                j["adjust"].append({"kind": "adjust_list", "id": e["id"], "dEven": e["dEven"], "ratio": e["ratio"], "diff_abs": e["ratio"] - direct, "diff_pct": dp,
                                    "ok": abs(dp) <= ADJUST_TOL_PCT, "adj_equals_priceYesterday": e["pClosing"] == py, "notAdj_equals_prev_close": e["notAdj"] == pc})
        for e in S:
            if e["dEven"] in (d, pd):
                dp = (e["ratio"] / direct - 1) * 100
                j["share"].append({"kind": "share_change", "id": e["id"], "dEven": e["dEven"], "ratio": e["ratio"], "diff_abs": e["ratio"] - direct, "diff_pct": dp,
                                   "ok": abs(dp) <= SHARE_TOL_PCT, "shares_old": e["old"], "shares_new": e["new"]})
                if e["ratio"] > 1: j["notes"].append("share count DEcreased (old/new > 1)")
        jumps.append(j)
    # second pass: which boundaries does each event time-match? (an event is identified by list + record index, not by date)
    attach = {}
    for j in jumps:
        for c in j["adjust"] + j["share"]: attach.setdefault((c["kind"], c["id"]), set()).add(j["d_jump"])
    shared = {k: sorted(v) for k, v in attach.items() if len(v) > 1}
    for j in jumps:
        cands = j["adjust"] + j["share"]
        adj_ok, sh_ok = [c for c in j["adjust"] if c["ok"]], [c for c in j["share"] if c["ok"]]
        any_ok = bool(adj_ok or sh_ok)
        contradiction = any(not c["ok"] for c in cands)
        competing = len(adj_ok) > 1 or len(sh_ok) > 1       # two events of the SAME list; one adjust + one share agreeing = corroboration, not competition
        shared_here = [c for c in cands if (c["kind"], c["id"]) in shared]
        tags = (["capital_increase(share_change)"] if j["share"] else []) + (["adjust_list"] if j["adjust"] else [])
        j["label"] = "+".join(tags) or "unlisted"
        pct = abs(j["pct"])
        if j["err_near"]:
            j["status"] = "DATA_ERROR_NEARBY"
            for e in j["err_near"]: j["notes"].append(f"data-error {e['kind']} record #{e['index']} (bad fields {e['bad_fields']}) is dated {e['dEven']} at this boundary: other lists cannot confirm it")
        elif shared_here:
            j["status"] = "AMBIGUOUS_EVENT"
            for c in shared_here: j["notes"].append(f"{c['kind']} event {c['dEven']} (record #{c['id']}) time-matches several boundaries {shared[(c['kind'], c['id'])]}: ownership undecided")
        elif cands:
            if any_ok and not contradiction and not competing: j["status"] = "KNOWN"
            elif any_ok: j["status"] = "REVIEW_COMBINED"
            else: j["status"] = "TEMPORAL_ONLY"
            if competing: j["notes"].append("two events of the same list both agree numerically: cannot tell duplicate record from competing events")
        else:
            j["status"] = _size_class(j["prev_close"], j["price_yesterday"])
        if j["status"] == "KNOWN":
            if adj_ok and sh_ok: j["notes"].append("corroborated: adjust_list and share_change agree with each other and with the direct ratio (one event, two sources)")
            for c in adj_ok:
                if not c["notAdj_equals_prev_close"]: j["notes"].append("adjust_list pClosingNotAdjusted != previous raw pClosing (ratio still within tolerance)")
    rep["jumps"], rep["skipped_pairs"] = jumps, skipped
    rep["unmatched_adjust_events"] = [e for e in A if ("adjust_list", e["id"]) not in attach]
    rep["unmatched_share_changes"] = [e for e in S if ("share_change", e["id"]) not in attach]
    rep["event_data_errors"] = ev_errors
    rep["event_errors_unattachable"] = unattachable
    dates = {("adjust_list", e["id"]): e["dEven"] for e in A}; dates.update({("share_change", e["id"]): e["dEven"] for e in S})
    rep["events_matching_several_boundaries"] = [{"kind": k[0], "record": k[1], "dEven": dates[k], "boundaries": v} for k, v in sorted(shared.items())]
    prod = 1.0
    for j in jumps:
        if j["status"] == "KNOWN": prod *= j["direct_ratio"]
    rep["informational_product_of_known_ratios"] = prod      # NOT applied anywhere
    rep["counts"] = {k: sum(1 for j in jumps if j["status"] == k) for k in STATUS_ORDER}
    rep["counts"]["DATA_ERROR"] = len(ev_errors)
    return rep

def format_report(name, code, rep, id_notes=()):
    L = []; w = L.append
    w("=" * 124); w(f"VERIFY-ADJUST REPORT (IranBridge {BRIDGE_VERSION})  symbol={name}  InsCode={code}   *** ANALYSIS ONLY - NO PRICE OR CANDLE WAS ADJUSTED, LCA UNTOUCHED ***"); w("=" * 124)
    w("STATUS DEFINITIONS (nothing is KNOWN merely because dates are close):")
    for k, v in STATUS_LEGEND: w(f"  {k:16s} {v}")
    w("  direct ratio = priceYesterday(boundary)/pClosing(previous row); adjust ratio = pClosing/pClosingNotAdjusted; share ratio = numberOfShareOld/numberOfShareNew;")
    w("  diff% = (list ratio / direct ratio - 1) * 100.  Only the direct ratio could ever be applied (later stage, with your approval).")
    w("")
    for n in id_notes: w("IDENTITY NOTE: " + n)
    di = rep["daily_info"]
    w(f"daily rows used: {rep['rows']}  ({rep['first']} .. {rep['last']})   no-trade rows: {rep['no_trade_rows']}   no-trade rows with priceFirst!=0: {rep['no_trade_with_priceFirst']}")
    w(f"duplicate dates: identical copies {len(di['duplicate_identical'])} {dict(list(di['duplicate_identical'].items())[:10]) or ''} | CONFLICTING (excluded) {len(di['duplicate_conflicting'])} {di['duplicate_conflicting'] or ''}")
    w(f"rows with invalid date: {len(di['invalid_date_rows'])} {di['invalid_date_rows'][:5] or ''} | non-object rows: {di['non_object_rows']}")
    w(f"last row {'IS' if rep['provisional_today'] else 'is not'} today's ({rep['today_ymd']}) -> {'PROVISIONAL (kept apart from final rows)' if rep['provisional_today'] else 'final'}")
    ic = rep["invalid_candles"]
    w(f"candle sanity (O=priceFirst H=priceMax L=priceMin C=pDrCotVal): invalid={ic['count']} {ic['first_dates'] or ''}   | info: pClosing outside [priceMin,priceMax] on {rep['pClosing_outside_range_info']} traded days")
    c = rep["counts"]
    w("jumps (priceYesterday != previous pClosing): %d  -> " % len(rep["jumps"]) + " | ".join(f"{k} {c[k]}" for k in STATUS_ORDER) + f" | DATA_ERROR(events) {c['DATA_ERROR']}")
    if rep["skipped_pairs"]:
        w(f"row pairs where the jump test could NOT be done: {len(rep['skipped_pairs'])}")
        for s in rep["skipped_pairs"][:20]: w(f"   {s['d_prev']} -> {s['d']}: {s['reason']}")
    w("")
    w("jump_date prev_date  prev_close  price_yest direct    pct%   trades | source   list_ratio   diff_abs   diff%  ok | status")
    for j in rep["jumps"]:
        w(f"{j['d_jump']} {j['d_prev']} {j['prev_close']:>10.0f} {j['price_yesterday']:>10.0f} {j['direct_ratio']:.5f} {j['pct']:+7.3f} {j['trades_on_jump_day']:>7.0f} |"
          f" {'':8s} {'':>10s}   {'':>8s} {'':>7s}    | {j['status']} / {j['label']}")
        for tag, items in (("adjust", j["adjust"]), ("share", j["share"])):
            for x in items:
                extra = (f" adj==pY:{x['adj_equals_priceYesterday']} notAdj==prev:{x['notAdj_equals_prev_close']}" if tag == "adjust" else f" shares {x['shares_old']:.0f}->{x['shares_new']:.0f}")
                w(f"{'':56s}| {tag:8s} {x['ratio']:>10.5f}   {x['diff_abs']:+8.5f} {x['diff_pct']:+7.3f}  {'Y' if x['ok'] else 'N'} |{extra}  (event date {x['dEven']})")
        for n in j["notes"]: w(f"{'':56s}| note: {n}")
        if j["status"] in ("REVIEW_COMBINED", "TEMPORAL_ONLY", "AMBIGUOUS_EVENT", "DATA_ERROR_NEARBY"): w(f"{'':56s}| NOT confirmed ({j['status']}): needs your decision; nothing is forced or applied")
    w("")
    w(f"adjust_list events with no time-matching boundary: {len(rep['unmatched_adjust_events'])}")
    for e in rep["unmatched_adjust_events"]: w(f"   {e['dEven']} pClosing={e['pClosing']} pClosingNotAdjusted={e['notAdj']}")
    w(f"share_change events with no time-matching boundary: {len(rep['unmatched_share_changes'])}")
    for e in rep["unmatched_share_changes"]: w(f"   {e['dEven']} shares {e['old']:.0f} -> {e['new']:.0f}")
    w(f"events time-matching SEVERAL boundaries (ownership undecided -> those boundaries are AMBIGUOUS_EVENT, never KNOWN): {len(rep['events_matching_several_boundaries'])}")
    for e in rep["events_matching_several_boundaries"]: w(f"   {e['kind']} record #{e['record']} dated {e['dEven']} -> boundaries {e['boundaries']}")
    w(f"DATA_ERROR events (never used): {len(rep['event_data_errors'])}")
    for e in rep["event_data_errors"]: w(f"   {e['kind']} record #{e['index']} dEven={e['dEven']!r}: bad fields {e['bad_fields']}")
    w(f"DATA_ERROR events WITHOUT a usable date (cannot be attached to any boundary, so they block nothing automatically - REVIEW THEM): {len(rep['event_errors_unattachable'])}")
    w("")
    w(f"informational only: product of KNOWN direct ratios = {rep['informational_product_of_known_ratios']:.6f} (NOT applied)")
    w("Rule reminder: no status other than KNOWN is ever applied automatically, and even KNOWN rows are not applied in this stage (column approved=0 in the events DB). Only the direct ratio could ever be applied.")
    return "\n".join(L)

RAW_SCHEMA = """
create table if not exists daily_raw(code text, d integer, h_even integer, p_first real, p_max real, p_min real, p_last real, p_closing real,
  p_yesterday real, volume real, trades real, cap real, traded integer, fetched_at integer, primary key(code,d));
create table if not exists daily_provisional(code text, d integer, h_even integer, p_first real, p_max real, p_min real, p_last real, p_closing real,
  p_yesterday real, volume real, trades real, cap real, traded integer, fetched_at integer, primary key(code,d));
create table if not exists daily_audit(code text, d integer, old_json text, new_json text, fetched_at integer);
create table if not exists raw_adjust_list(code text, d_even integer, p_closing real, p_closing_not_adjusted real, fetched_at integer, primary key(code,d_even,p_closing));
create table if not exists raw_share_change(code text, d_even integer, shares_new real, shares_old real, fetched_at integer, primary key(code,d_even,shares_new));
create table if not exists raw_reply(code text, kind text, sha256 text, fetched_at integer, body text, primary key(code,kind,sha256));
"""
ADJ_SCHEMA = """
create table if not exists jump_events(code text, d_jump integer, d_prev integer, prev_close real, price_yesterday real, ratio real, pct real,
  trades_on_jump_day real, status text, label text, list_ratio real, list_ratio_diff real, notadj_eq_prev integer, shares_ratio real,
  analyzed_at integer, approved integer default 0, primary key(code,d_jump));
"""
_ADJ_EXTRA_COLS = (("adjust_diff_pct", "real"), ("shares_diff_pct", "real"), ("detail", "text"))   # additive migration for DBs from the previous stage-2 build
_DAILY_COLS = ("h_even", "p_first", "p_max", "p_min", "p_last", "p_closing", "p_yesterday", "volume", "trades", "cap", "traded")

def _daily_tuple(r):
    return (r.get("hEven"), r.get("priceFirst"), r.get("priceMax"), r.get("priceMin"), r.get("pDrCotVal"), r.get("pClosing"),
            r.get("priceYesterday"), r.get("qTotTran5J"), r.get("zTotTran"), r.get("qTotCap"), 1 if (_num(r.get("zTotTran")) or 0) > 0 else 0)

def store_raw(path, code, rows, adjust_ok, share_ok, replies, today_ymd):
    """Raw DB (separate file). Final rows are insert-only: an existing row is never overwritten; a differing refetch goes to daily_audit.
    Today's row lives only in daily_provisional (replaceable until the day is final). rows = clean_daily() output (conflicting duplicates are not stored).
    Events with invalid fields are not stored as rows (they remain in raw_reply)."""
    now = int(time.time()); db = sqlite3.connect(path); db.executescript(RAW_SCHEMA)
    n_new = n_diff = 0
    db.execute("delete from daily_provisional where code=? and d<?", (code, today_ymd))   # days that became final leave the provisional table
    for r in rows:
        d = int(r["dEven"]); t = _daily_tuple(r)
        if d >= today_ymd:
            db.execute("insert or replace into daily_provisional values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (code, d, *t, now)); continue
        old = db.execute("select " + ",".join(_DAILY_COLS) + " from daily_raw where code=? and d=?", (code, d)).fetchone()
        if old is None:
            db.execute("insert into daily_raw values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (code, d, *t, now)); n_new += 1
        elif tuple(old) != t:
            db.execute("insert into daily_audit values(?,?,?,?,?)", (code, d, json.dumps(old), json.dumps(t), now)); n_diff += 1
    for e in adjust_ok: db.execute("insert or ignore into raw_adjust_list values(?,?,?,?,?)", (code, e["dEven"], e["pClosing"], e["notAdj"], now))
    for e in share_ok: db.execute("insert or ignore into raw_share_change values(?,?,?,?,?)", (code, e["dEven"], e["new"], e["old"], now))
    for kind, body in replies.items():
        txt = json.dumps(body, ensure_ascii=False, sort_keys=True)
        db.execute("insert or ignore into raw_reply values(?,?,?,?,?)", (code, kind, hashlib.sha256(txt.encode("utf-8")).hexdigest(), now, txt))
    db.commit(); db.close()
    return n_new, n_diff

def _detail(j):
    parts = []
    for tag, items in (("adjust", j["adjust"]), ("share", j["share"])):
        for x in items: parts.append(f"{tag} ratio {x['ratio']:.5f} diff {x['diff_pct']:+.3f}% {'ok' if x['ok'] else 'MISMATCH'} (event {x['dEven']})")
    return "; ".join(parts + j["notes"])

def store_events(path, code, rep):
    """Derived-events DB (separate file): analysis rows only. No adjusted candles exist in this stage. 'approved' is never touched by re-analysis."""
    now = int(time.time()); db = sqlite3.connect(path); db.executescript(ADJ_SCHEMA)
    have = {r[1] for r in db.execute("pragma table_info(jump_events)")}
    for col, typ in _ADJ_EXTRA_COLS:
        if col not in have: db.execute(f"alter table jump_events add column {col} {typ}")
    for j in rep["jumps"]:
        a = j["adjust"][0] if j["adjust"] else None; s = j["share"][0] if j["share"] else None
        db.execute("""insert into jump_events(code,d_jump,d_prev,prev_close,price_yesterday,ratio,pct,trades_on_jump_day,status,label,list_ratio,list_ratio_diff,notadj_eq_prev,shares_ratio,adjust_diff_pct,shares_diff_pct,detail,analyzed_at)
            values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
            on conflict(code,d_jump) do update set d_prev=excluded.d_prev, prev_close=excluded.prev_close, price_yesterday=excluded.price_yesterday, ratio=excluded.ratio,
              pct=excluded.pct, trades_on_jump_day=excluded.trades_on_jump_day, status=excluded.status, label=excluded.label, list_ratio=excluded.list_ratio,
              list_ratio_diff=excluded.list_ratio_diff, notadj_eq_prev=excluded.notadj_eq_prev, shares_ratio=excluded.shares_ratio,
              adjust_diff_pct=excluded.adjust_diff_pct, shares_diff_pct=excluded.shares_diff_pct, detail=excluded.detail, analyzed_at=excluded.analyzed_at""",
            (code, j["d_jump"], j["d_prev"], j["prev_close"], j["price_yesterday"], j["direct_ratio"], j["pct"], j["trades_on_jump_day"], j["status"], j["label"],
             a["ratio"] if a else None, a["diff_abs"] if a else None, (1 if a["notAdj_equals_prev_close"] else 0) if a else None,
             s["ratio"] if s else None, a["diff_pct"] if a else None, s["diff_pct"] if s else None, _detail(j), now))
    db.commit(); db.close()

def run_verify_adjust(name, files=None, raw_db="iran_daily_raw.sqlite", adj_db="iran_daily_adj.sqlite", report_dir=".", today=None):
    try: sys.stdout.reconfigure(encoding="utf-8")
    except Exception: pass
    today_ymd = int(today) if today else _ymd_today()
    expected = None
    if files:
        paths = [x.strip() for x in files.split(",")]
        if len(paths) != 3: raise SystemExit("--verify-files needs exactly: daily.json,adjust.json,share.json")
        raw = []
        for pth in paths:
            try: raw.append(json.load(open(pth, encoding="utf-8")))
            except (OSError, ValueError) as e: raise SystemExit(f"INPUT ERROR: cannot read {pth}: {e}")
    else:
        t, expected = _probe_resolve(name)
        raw = []
        for i, tmpl in enumerate((PROBES["daily"][1].replace("{top}", "0"), PROBES["adjust"][1], PROBES["sharechange"][1])):
            if i: time.sleep(1.0)                                     # polite: TSETMC blocks fast clients
            raw.append(t.http_json(tmpl.format(base=t.BASE, code=expected)))
    daily = _unwrap_strict(raw[0], "closingPriceDaily", "daily data")
    adjust = _unwrap_strict(raw[1], "priceAdjust", "adjust-list data")
    share = _unwrap_strict(raw[2], "instrumentShareChange", "share-change data")
    code, id_notes = validate_identity(daily, adjust, share, expected)         # stops here on any identity problem, before anything is written
    rows, dinfo = clean_daily(daily)
    if not rows: raise SystemExit("daily list has no usable rows - nothing to verify")
    rep = analyze_daily(rows, dinfo, adjust, share, today_ymd)
    A, S, _ = _validate_events(adjust, share)
    n_new, n_diff = store_raw(raw_db, code, rows, A, S, {"daily": raw[0], "adjust": raw[1], "sharechange": raw[2]}, today_ymd)
    store_events(adj_db, code, rep)
    text = format_report(name, code, rep, id_notes)
    text += f"\n\nWRITES (this command is NOT read-only): report files, raw DB and events DB below. Live tick DB (--db) and LCA communication files were not opened."
    text += f"\nraw DB    {raw_db}: new final rows {n_new}; rows differing from stored (old kept, logged in daily_audit) {n_diff}; today's row only in daily_provisional"
    text += f"\nevents DB {adj_db}: {len(rep['jumps'])} jump rows (approved column preserved on re-run)"
    print(text)
    os.makedirs(report_dir, exist_ok=True)
    base = os.path.join(report_dir, f"verify_adjust_{code}")
    with open(base + ".txt", "w", encoding="utf-8") as fh: fh.write(text + "\n")
    with open(base + ".json", "w", encoding="utf-8") as fh: json.dump(rep, fh, ensure_ascii=False, indent=1, default=str)
    print(f"report saved -> {base}.txt / .json")
    return rep

# ---------------------------------------------------------------- storage
class Store:
    """Ticks stored as (ts_utc, symbol, price). Candles are aggregated on demand."""
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("create table if not exists t(ts integer, sym text, p real)")
        if "v" not in [r[1] for r in self.db.execute("pragma table_info(t)")]:
            self.db.execute("alter table t add column v real")   # real traded volume per observation (optional)
        self.db.execute("create index if not exists ix on t(sym, ts)")
    def add(self, sym, price, ts, vol=None):
        self.db.execute("insert into t(ts,sym,p,v) values(?,?,?,?)", (ts, sym, price, vol))
        self.db.commit()
    def update_last_at_timestamp(self, sym, price, ts, vol=None):
        if vol is None:
            self.db.execute(
                "update t set p=? where rowid=(select rowid from t where sym=? and ts=? order by rowid desc limit 1)",
                (price, sym, ts),
            )
        else:
            self.db.execute(
                "update t set p=?, v=coalesce(v,0)+? where rowid=(select rowid from t where sym=? and ts=? order by rowid desc limit 1)",
                (price, vol, sym, ts),
            )
        self.db.commit()
    def last(self, sym):
        r = self.db.execute("select ts,p from t where sym=? order by ts desc, rowid desc limit 1", (sym,)).fetchone(); return r
    def symbols(self): return [r[0] for r in self.db.execute("select distinct sym from t")]
    def candles(self, sym, tf, bars):
        step = TF_SEC[tf]
        rows = self.db.execute("select ts,p,v from t where sym=? order by ts, rowid", (sym,)).fetchall()
        out = {}
        for ts, p, v in rows:
            k = ts - ts % step
            vv = 1 if v is None else v          # real volume when the source has it, else tick count
            c = out.get(k)
            if c is None: out[k] = [p, p, p, p, vv]
            else: c[1] = max(c[1], p); c[2] = min(c[2], p); c[3] = p; c[4] += vv
        keys = sorted(out)[-bars:]
        return [(k, *out[k]) for k in keys]

# ---------------------------------------------------------------- bridge
def to_server_time(utc_ts):  # LCA treats raw unix seconds as broker/server clock -> use Tehran clock
    return int(utc_ts + TEHRAN.utcoffset(None).total_seconds())

class Bridge:
    def __init__(self, folder, adapter, store, sym, tf, digits, daily_db="iran_daily_history.sqlite"):
        self.f, self.ad, self.st = folder, adapter, store
        self.sym, self.tf, self.digits = sym, tf, digits
        self.daily_db = daily_db
        os.makedirs(folder, exist_ok=True)
    def w(self, name, text):
        tmp = os.path.join(self.f, name + ".tmp")
        with open(tmp, "w", encoding="utf-8") as fh: fh.write(text)
        os.replace(tmp, os.path.join(self.f, name))
    def fmt(self, v): return f"{v:.{self.digits}f}"

    def daily_symbols(self):
        if not os.path.isfile(self.daily_db):
            return []
        con = sqlite3.connect(self.daily_db)
        try:
            return [r[0] for r in con.execute(
                "SELECT DISTINCT symbol FROM daily_candles ORDER BY symbol"
            )]
        finally:
            con.close()

    def available_symbols(self):
        return list(dict.fromkeys((self.st.symbols() or []) + self.daily_symbols()))

    def write_meta(self):
        self.w("meta.txt", f"{self.sym}|{self.tf}|1.0000|1.0000|1.0000|{self.digits}|USD|1.000000\n")
    def write_symbols(self):
        names = self.available_symbols() or [self.sym]
        self.w("symbols.txt", "\n".join(names) + "\n")
    def write_history(self, sym, tf, bars):
        cs = []
        # TSETMC daily candles come from the separately verified history DB.
        # Timestamp each daily candle at the Tehran market open (09:00).
        if tf == "D1" and os.path.isfile(self.daily_db):
            con = sqlite3.connect(self.daily_db)
            try:
                requested = int(bars)

                query = (
                    "SELECT d_even, open, high, low, close, volume "
                    "FROM daily_candles WHERE symbol=? ORDER BY d_even DESC"
                )
                params = (sym,)

                # bars <= 0 means all available daily candles.
                if requested > 0:
                    query += " LIMIT ?"
                    params = (sym, requested)

                rows = con.execute(query, params).fetchall()
            finally:
                con.close()

            rows.reverse()
            cs = [
                (TsetmcAdapter.parse_time(d_even, 90000), o, h, l, c, v)
                for d_even, o, h, l, c, v in rows
            ]

        # Keep the original tick aggregation for other symbols/timeframes.
        if not cs:
            cs = self.st.candles(sym, tf, bars)

        lines = [f"# symbol={sym} tf={tf}", "# time,open,high,low,close,volume"]
        for k, o, h, l, c, v in cs:
            lines.append(
                f"{to_server_time(k)},{self.fmt(o)},{self.fmt(h)},"
                f"{self.fmt(l)},{self.fmt(c)},{v}"
            )
        self.w("history.csv", "\n".join(lines) + "\n")
        return len(cs)

    def handle_requests(self):
        p = os.path.join(self.f, "lca_ready.txt")
        if not os.path.exists(p): return
        try: lines = open(p, encoding="utf-8").read().splitlines()
        except OSError: return
        for ln in lines:
            parts = ln.strip().split("|")
            if parts[0] == "REQ_HISTORY" and len(parts) >= 4:
                available = self.available_symbols()
                sym = parts[1] if parts[1].upper() != "AUTO" and parts[1] in available else self.sym
                tf = parts[2] if parts[2] in TF_SEC else self.tf
                self.sym, self.tf = sym, tf
                self.write_meta()
                n = self.write_history(sym, tf, int(float(parts[3] or 1000)))
                print(f"history {n} bars {sym} {tf}")
            elif parts[0] == "REQ_SYMBOLS": self.write_symbols()
        try: os.remove(p)   # same behaviour as LCA_Bridge: request consumed
        except OSError: pass
    def push_live(self):
        r = self.st.last(self.sym)
        if not r: return
        ts, price = r
        self.w("tick.txt", f"TICK|{self.sym}|{self.fmt(price)}|{self.fmt(price)}|{to_server_time(ts) * 1000}")
        # For TSETMC D1, publish the exchange's actual current-day OHLCV.
        # Other sources and timeframes keep the original tick aggregation.
        daily = getattr(self.ad, "daily_bars", {}).get(self.sym)
        if self.tf == "D1" and daily:
            k = TsetmcAdapter.parse_time(daily["date"], 90000)
            o, h, l, cl, v = (
                daily["open"], daily["high"], daily["low"],
                daily["close"], daily["volume"],
            )
            self.w("bar.txt", f"BAR|{self.sym}|{self.tf}|{to_server_time(k)}|{self.fmt(o)}|{self.fmt(h)}|{self.fmt(l)}|{self.fmt(cl)}|{v}")
            return

        c = self.st.candles(self.sym, self.tf, 1)
        if c:
            k, o, h, l, cl, v = c[-1]
            self.w("bar.txt", f"BAR|{self.sym}|{self.tf}|{to_server_time(k)}|{self.fmt(o)}|{self.fmt(h)}|{self.fmt(l)}|{self.fmt(cl)}|{v}")
    def run(self, poll_every):
        self.write_meta(); self.write_symbols()
        next_fetch = 0
        while True:
            now = time.time()
            if now >= next_fetch:
                next_fetch = now + poll_every
                try:
                    prices = self.ad.fetch()
                    for s, p in prices.items():
                        # IranMarketAdapter supplies the quote's own timestamp.
                        # Do not insert the same published snapshot on every poll.
                        source_times = getattr(self.ad, "timestamps", {})
                        ts = int(source_times.get(s, int(now)))
                        previous = self.st.last(s)
                        vol = getattr(self.ad, "volumes", {}).get(s)
                        if previous is None or ts > int(previous[0]):
                            # A newer source timestamp is a new published observation,
                            # even when the quoted price itself has not changed.
                            self.st.add(s, p, ts, vol)
                        elif ts == int(previous[0]):
                            # Multiple trades can share the same exchange-second timestamp.
                            # Keep one timestamp row, revise its price, and accumulate
                            # the volume delta instead of silently losing it.
                            if float(p) != float(previous[1]) or (vol is not None and float(vol) != 0):
                                self.st.update_last_at_timestamp(s, p, ts, vol)
                        # Older timestamps and identical snapshots are ignored.
                    errs = getattr(self.ad, "errors", [])
                    msg = f"IranBridge OK {datetime.now(TEHRAN):%H:%M:%S} {len(prices)} symbols"
                    if errs: msg += " | WARN " + "; ".join(errs)[:110]
                    self.w("status.txt", msg)
                except Exception as e:   # keep last data, tell LCA the source is stale
                    self.w("status.txt", f"IranBridge SOURCE ERROR: {str(e)[:100]}")
                self.push_live()
            self.handle_requests()
            time.sleep(0.25)

if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--folder", default=os.path.join(os.environ.get("APPDATA", "."), "MetaQuotes", "Terminal", "Common", "Files", "LCA_IR"))
    ap.add_argument("--source", default="fake", help="fake | iranmarket | tsetmc (comma separated)")
    ap.add_argument("--symbols", default="USD_IRR_FREE,GOLD_18K_IRR")
    ap.add_argument("--tf", default="M1"); ap.add_argument("--digits", type=int, default=0)
    ap.add_argument("--poll", type=float, default=5.0, help="seconds between source polls")
    ap.add_argument("--db", default="iran_ticks.sqlite")
    ap.add_argument("--daily-db", default="iran_daily_history.sqlite",
                    help="SQLite database containing verified TSETMC daily candles")
    ap.add_argument("--probe", metavar="NAME", help="print raw TSETMC search + price replies for NAME and exit")
    ap.add_argument("--probe-daily", metavar="NAME", help="probe the daily-history endpoint (count, fields, samples) and exit")
    ap.add_argument("--probe-adjust", metavar="NAME", help="probe GetPriceAdjustList and exit")
    ap.add_argument("--probe-sharechange", metavar="NAME", help="probe GetInstrumentShareChange and exit")
    ap.add_argument("--probe-all", metavar="NAME", help="run the three probes above for NAME and exit")
    ap.add_argument("--probe-top", type=int, default=0, help="daily list size for --probe-daily/--probe-all (0 = all days)")
    ap.add_argument("--verify-adjust", metavar="NAME", help="stage 2: analyse daily history + adjust/share-change lists (applies NOTHING) and exit")
    ap.add_argument("--verify-files", metavar="DAILY,ADJUST,SHARE", help="use saved probe JSON files instead of the network (with --verify-adjust)")
    ap.add_argument("--raw-db", default="iran_daily_raw.sqlite", help="raw daily history DB (separate from the tick DB)")
    ap.add_argument("--adj-db", default="iran_daily_adj.sqlite", help="derived jump/adjustment-events DB (separate from the raw DB)")
    ap.add_argument("--report-dir", default=".", help="where verify_adjust_<InsCode>.txt/.json are written")
    ap.add_argument("--today", help=argparse.SUPPRESS)   # YYYYMMDD override for tests
    a = ap.parse_args()
    if a.verify_adjust:
        run_verify_adjust(a.verify_adjust, a.verify_files, a.raw_db, a.adj_db, a.report_dir, a.today); sys.exit(0)
    if a.probe_all or a.probe_daily or a.probe_adjust or a.probe_sharechange:
        if a.probe_all: run_probes(["daily", "adjust", "sharechange"], a.probe_all, a.probe_top)
        else:
            if a.probe_daily: run_probes(["daily"], a.probe_daily, a.probe_top)
            if a.probe_adjust: run_probes(["adjust"], a.probe_adjust)
            if a.probe_sharechange: run_probes(["sharechange"], a.probe_sharechange)
        sys.exit(0)
    if a.probe:
        t = TsetmcAdapter([], cache_path="__tsetmc_probe_no_cache__.json")
        search_url = f"{t.BASE}/Instrument/GetInstrumentSearch/{urllib.parse.quote(a.probe)}"
        search_data = t.http_json(search_url)
        print("SEARCH RESPONSE:")
        print(json.dumps(search_data, ensure_ascii=False, indent=2))
        rows = search_data.get("instrumentSearch", []) if isinstance(search_data, dict) else []
        wanted = TsetmcAdapter.normalize_symbol(a.probe)
        exact = [r for r in rows if TsetmcAdapter.normalize_symbol(r.get("lVal18AFC", "")) == wanted]
        if len(exact) != 1 or not exact[0].get("insCode"):
            sys.exit(f"Expected exactly one exact match for {a.probe!r}; found {len(exact)}. No price lookup performed.")
        code = str(exact[0]["insCode"])
        print("InsCode:", code)
        print("PRICE RESPONSE:")
        print(json.dumps(t.http_json(f"{t.BASE}/ClosingPrice/GetClosingPriceInfo/{code}"), ensure_ascii=False, indent=2))
        sys.exit(0)
    raw = [s.strip() for s in a.symbols.split(",") if s.strip()]
    plain, tse = [], []
    for s in raw:
        if s.upper().startswith("TSE:"):
            name, _, code = s[4:].partition("=")
            tse.append((name.strip(), code.strip() or None))
        else: plain.append(s)
    shown = plain + [n for n, _ in tse]            # first symbol = default chart symbol
    sources = [x.strip() for x in a.source.split(",")]
    ads = []
    if "fake" in sources: ads.append(FakeAdapter(shown))
    if "iranmarket" in sources and plain: ads.append(IranMarketAdapter(plain))
    if "tsetmc" in sources and tse: ads.append(TsetmcAdapter(tse))
    if not ads: sys.exit("no adapter selected: check --source and --symbols")
    Bridge(a.folder, ads[0] if len(ads) == 1 else CompositeAdapter(ads),
           Store(a.db), shown[0], a.tf, a.digits, a.daily_db).run(a.poll)
