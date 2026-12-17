#!/usr/bin/env python3
"""fetch_china_10y_snapshot.py

Outside fetcher for Justin's Quantwiter project: pulls the China 10Y
government bond yield series (cn-govt-bond-yield-10y) from china-snapshot.com
with the stored key (Authorization: Bearer) and writes a LEAN-ready CSV of
REAL observation dates only (no weekend/holiday fill, no 2040 shell; LEAN's
fill_forward=True handles continuity), plus a status/ready sidecar written last.

v3 adds --incremental (1 live call max by default) and --force.

v2 additions:
  --save-raw-dir DIR     save every live raw JSON page response locally
  --seed-raw-dir DIR     reuse saved raw pages (no credits); continue paging
                         from the oldest saved page's next / ?to= link
  --offline              never call the API; build outputs from seeded pages
  --max-live-pages N     hard cap on live (credit-spending) calls
  --start YYYY-MM-DD     explicit window start (overrides --days)
  --credits-remaining N  record the balance (checked separately, zero-credit)
  --historical-csv PATH --combined-output PATH
                         merge git history (before the API's first date) with
                         the API rows into one full-history CSV + status

API contract (openapi.json, getSeries):
  - rows oldest first; over the row ceiling (100 with a key) the newest rows
    are kept, "truncated" is true, and "next" (also Link: <...>; rel="next")
    is the OLDER page, shaped ?to=<date>.
  - history_window_start bounds the earliest readable period for the tier.

The API key is never printed, logged or written anywhere.
Standard library only.
"""

# ---------------------------------------------------------------------------
# 1. Imports
# ---------------------------------------------------------------------------
import argparse
import csv
import datetime as dt
import json
import math
import os
import re
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

try:
    from zoneinfo import ZoneInfo
    ET = ZoneInfo("America/New_York")
except Exception:  # pragma: no cover
    ET = dt.timezone(dt.timedelta(hours=-5))

# ---------------------------------------------------------------------------
# 2. Constants
# ---------------------------------------------------------------------------
BASE_URL = "https://china-snapshot.com/api/series/cn-govt-bond-yield-10y"
ALLOWED_HOST = "china-snapshot.com"
SERIES_ID = "cn-govt-bond-yield-10y"
SOURCE = "china-snapshot.com /api/series/cn-govt-bond-yield-10y (ChinaBond CCDC key-tenor yield curve)"
KEY_ENV = "CHINA_SNAPSHOT_API_KEY"
KEY_FILE = Path("/home/box/secrets/quantwiter/CHINA_SNAPSHOT_API_KEY")
WORK_DIR = Path("/workspace/quantwiter/work")
DATA_DIR = WORK_DIR / "data"
CSV_PATH = DATA_DIR / "china_10y_yield_snapshot.csv"
STATUS_PATH = DATA_DIR / "china_10y_yield_snapshot.status.json"
CSV_HEADER = ["date", "value", "release_date", "revised"]
COMBINED_HEADER = ["date", "value", "release_date", "source"]
ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
MDY_DATE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{4})$")
MAX_ATTEMPTS = 4
MAX_PAGES = 40
PAGE_PAUSE_SEC = 1.1  # polite pause: 60 requests/minute
TIMEOUT_SEC = 30


class FetchError(Exception):
    pass


def log(msg):
    print(msg, flush=True)


# ---------------------------------------------------------------------------
# 3. API key loading (value never printed)
# ---------------------------------------------------------------------------
def load_key():
    env = os.environ.get(KEY_ENV, "").strip()
    if env:
        return env, "env:" + KEY_ENV
    try:
        val = KEY_FILE.read_text(encoding="utf-8").strip()
    except OSError:
        val = ""
    if val:
        return val, "file:" + str(KEY_FILE)
    raise FetchError("No API key found in %s or %s" % (KEY_ENV, KEY_FILE))


# ---------------------------------------------------------------------------
# 4. HTTP with retry/backoff
# ---------------------------------------------------------------------------
def _retry_after_seconds(headers):
    if headers is None:
        return None
    ra = headers.get("Retry-After")
    if ra and ra.strip().isdigit():
        return min(int(ra.strip()), 60)
    return None


def get_json(url, key, page_no, page_log):
    """GET url, return (parsed_json, headers, raw_body_bytes). Retries 429/5xx."""
    host = urllib.parse.urlparse(url).hostname
    if host != ALLOWED_HOST or not url.startswith("https://"):
        raise FetchError("Refusing to fetch non-https or off-host URL on page %d" % page_no)
    last_status = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        req = urllib.request.Request(url, method="GET", headers={
            "Authorization": "Bearer " + key,
            "Accept": "application/json",
            "User-Agent": "quantwiter-fetch-china-10y-snapshot/2.0",
        })
        status = None
        body = None
        headers = None
        try:
            with urllib.request.urlopen(req, timeout=TIMEOUT_SEC) as resp:
                status = resp.status
                headers = resp.headers
                body = resp.read()
        except urllib.error.HTTPError as e:
            status = e.code
            headers = e.headers
            try:
                body = e.read()
            except Exception:
                body = b""
        except (urllib.error.URLError, TimeoutError, OSError) as e:
            status = None
            log("page %d attempt %d: network error (%s)" % (page_no, attempt, type(e).__name__))
        last_status = status
        if status == 200:
            try:
                data = json.loads(body.decode("utf-8"))
            except Exception:
                raise FetchError("page %d: HTTP 200 but body is not valid JSON" % page_no)
            page_log.append({"page": page_no, "status": 200, "attempts": attempt, "live": True})
            log("page %d: HTTP 200 (attempt %d, live)" % (page_no, attempt))
            return data, headers, body
        retryable = status is None or status == 429 or (status is not None and 500 <= status <= 599)
        if status is not None:
            code = ""
            try:
                j = json.loads(body.decode("utf-8"))
                code = str(j.get("code") or "") if isinstance(j, dict) else ""
            except Exception:
                code = ""
            log("page %d attempt %d: HTTP %s%s" % (page_no, attempt, status, (" code=" + code) if code else ""))
        if not retryable or attempt == MAX_ATTEMPTS:
            page_log.append({"page": page_no, "status": status, "attempts": attempt, "live": True})
            raise FetchError("page %d: giving up after %d attempt(s), last status %s" % (page_no, attempt, last_status))
        wait = _retry_after_seconds(headers)
        if wait is None:
            wait = 2 ** attempt
        log("page %d: retrying in %ds" % (page_no, wait))
        time.sleep(wait)
    raise FetchError("page %d: unreachable" % page_no)


# ---------------------------------------------------------------------------
# 5. Pagination + date helpers
# ---------------------------------------------------------------------------
def next_url_from(data, headers):
    """Prefer Link: <url>; rel="next" header, else body 'next'. None if absent."""
    link = headers.get("Link") if headers is not None else None
    if link:
        for part in link.split(","):
            m = re.match(r'\s*<([^>]+)>\s*;\s*(.*)$', part)
            if m and re.search(r'rel\s*=\s*"?next"?', m.group(2)):
                return urllib.parse.urljoin(BASE_URL, m.group(1).strip())
    nxt = data.get("next")
    if isinstance(nxt, str) and nxt.strip():
        return urllib.parse.urljoin(BASE_URL, nxt.strip())
    return None


def parse_iso(s):
    if not isinstance(s, str) or not ISO_DATE.match(s):
        return None
    try:
        return dt.date.fromisoformat(s)
    except ValueError:
        return None


def parse_mdy(s):
    m = MDY_DATE.match((s or "").strip())
    if not m:
        return None
    try:
        return dt.date(int(m.group(3)), int(m.group(1)), int(m.group(2)))
    except ValueError:
        return None


def page_span(data):
    periods = [p for p in (parse_iso(o.get("period")) for o in (data.get("observations") or [])
                           if isinstance(o, dict)) if p]
    if not periods:
        return None, None, 0
    return min(periods), max(periods), len(data.get("observations") or [])


def save_raw_page(save_dir, page_no, data, body):
    save_dir = Path(save_dir)
    save_dir.mkdir(parents=True, exist_ok=True)
    lo, hi, _ = page_span(data)
    name = "page_%02d_%s_to_%s.json" % (page_no, lo or "empty", hi or "empty")
    path = save_dir / name
    if path.exists():
        log("raw page %d: %s already exists; not overwriting" % (page_no, name))
        return path
    fd, tmp = tempfile.mkstemp(prefix="." + name + ".", suffix=".tmp", dir=str(save_dir))
    with os.fdopen(fd, "wb") as f:
        f.write(body)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    log("raw page %d saved: %s" % (page_no, path))
    return path


def load_seed_pages(seed_dir):
    seed_dir = Path(seed_dir)
    files = sorted(p for p in seed_dir.glob("page_*.json") if p.is_file())
    pages = []
    for p in files:
        data = json.loads(p.read_text(encoding="utf-8"))
        if not isinstance(data, dict) or "observations" not in data:
            raise FetchError("seed file %s is not a series response" % p.name)
        pages.append((p, data))
    return pages


# ---------------------------------------------------------------------------
# 6. Fetch loop: newest first, going backwards until start_date
# ---------------------------------------------------------------------------
def fetch_backwards(key, start_date, end_date, page_log, seed_dir=None, save_dir=None,
                    offline=False, max_live_pages=None):
    url = BASE_URL + "?" + urllib.parse.urlencode({"from": start_date.isoformat(), "to": end_date.isoformat()})
    raw = []
    meta = {"tier": None, "history_window_start": None, "pages": 0, "live_pages": 0,
            "seed_pages": 0, "raw_pages": [], "complete": False, "stop_reason": None}
    seen_urls = set()
    prev_earliest = None
    seeds = load_seed_pages(seed_dir) if seed_dir else []
    seed_iter = iter(seeds)

    while True:
        page_no = meta["pages"] + 1
        seeded = next(seed_iter, None)
        if seeded is not None:
            path, data = seeded
            headers = None
            meta["seed_pages"] += 1
            meta["raw_pages"].append(str(path))
            page_log.append({"page": page_no, "status": "seeded", "file": path.name, "live": False})
            log("page %d: seeded from %s (no API call)" % (page_no, path.name))
        else:
            if url is None:
                meta["stop_reason"] = "no next page"
                break
            if url in seen_urls:
                meta["stop_reason"] = "pagination loop detected"
                break
            if offline:
                meta["stop_reason"] = "offline: more pages needed but no seeded page left"
                break
            if max_live_pages is not None and meta["live_pages"] >= max_live_pages:
                meta["stop_reason"] = "max live pages (%d) reached" % max_live_pages
                break
            seen_urls.add(url)
            if meta["live_pages"] > 0:
                time.sleep(PAGE_PAUSE_SEC)
            data, headers, body = get_json(url, key, page_no, page_log)
            meta["live_pages"] += 1
            if save_dir:
                meta["raw_pages"].append(str(save_raw_page(save_dir, page_no, data, body)))
        meta["pages"] = page_no

        if meta["tier"] is None and data.get("tier"):
            meta["tier"] = data.get("tier")
        if data.get("history_window_start"):
            meta["history_window_start"] = data.get("history_window_start")
        obs = data.get("observations") or []
        earliest, latest, _ = page_span(data)
        log("page %d: %d observations, earliest %s, latest %s, truncated=%s, tier=%s"
            % (page_no, len(obs), earliest, latest, data.get("truncated"), data.get("tier")))
        raw.extend(o for o in obs if isinstance(o, dict))

        nxt = next_url_from(data, headers)
        if nxt is None and data.get("truncated") and earliest is not None:
            nxt = BASE_URL + "?" + urllib.parse.urlencode(
                {"from": start_date.isoformat(), "to": (earliest - dt.timedelta(days=1)).isoformat()})
            log("page %d: no next link; built ?to= fallback" % page_no)
        url = nxt

        if not obs or earliest is None:
            meta["stop_reason"] = "empty page"
            meta["complete"] = True
            break
        if earliest <= start_date:
            meta["stop_reason"] = "reached start_date"
            meta["complete"] = True
            break
        if prev_earliest is not None and earliest >= prev_earliest:
            meta["stop_reason"] = "page did not move further back"
            break
        prev_earliest = earliest
        hws = parse_iso(meta["history_window_start"]) if meta["history_window_start"] else None
        if hws and earliest <= hws:
            meta["stop_reason"] = "reached tier history_window_start %s" % hws
            meta["complete"] = True
            break
        if not data.get("truncated"):
            meta["stop_reason"] = "not truncated (no older page)"
            meta["complete"] = True
            break
        if meta["pages"] >= MAX_PAGES:
            meta["stop_reason"] = "MAX_PAGES reached"
            break
    if meta["stop_reason"] is None:
        meta["stop_reason"] = "ended"
    log("fetch stop: %s (pages=%d, seeded=%d, live=%d, complete=%s)"
        % (meta["stop_reason"], meta["pages"], meta["seed_pages"], meta["live_pages"], meta["complete"]))
    return raw, meta


# ---------------------------------------------------------------------------
# 7. Cleaning: ISO dates, window, dedupe, sort, release_date fallback
# ---------------------------------------------------------------------------
def clean(raw, start_date, end_date):
    stats = {"raw": len(raw), "bad_period": 0, "out_of_window": 0, "future": 0,
             "bad_value": 0, "duplicates": 0, "release_fallback": 0, "bad_release": 0}
    by_period = {}
    for o in raw:
        p = parse_iso(o.get("period"))
        if p is None:
            stats["bad_period"] += 1
            continue
        if p > end_date:
            stats["future"] += 1
            continue
        if p < start_date:
            stats["out_of_window"] += 1
            continue
        v = o.get("value")
        if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(float(v)):
            stats["bad_value"] += 1
            continue
        rd_raw = o.get("release_date")
        rd = parse_iso(rd_raw) if rd_raw else None
        if rd is None and rd_raw:
            stats["bad_release"] += 1
        rec = {"period": p, "value": float(v), "release": rd, "revised": o.get("revised"),
               "origin": o.get("origin")}
        if p in by_period:
            stats["duplicates"] += 1
            old = by_period[p]
            if old.get("origin") == "archive" and rec.get("origin") != "archive":
                continue
        by_period[p] = rec
    rows = [by_period[p] for p in sorted(by_period)]
    for r in rows:
        if r["release"] is None:
            r["release"] = r["period"]
            stats["release_fallback"] += 1
    return rows, stats


# ---------------------------------------------------------------------------
# 8. Validation before publishing
# ---------------------------------------------------------------------------
def validate(rows, start_date, end_date, prev_status):
    problems = []
    if not rows:
        return ["no rows"]
    dates = [r["period"] for r in rows]
    if any(b <= a for a, b in zip(dates, dates[1:])):
        problems.append("dates not strictly ascending/unique")
    for r in rows:
        if not math.isfinite(r["value"]):
            problems.append("non-finite value at %s" % r["period"])
            break
    if dates[-1] > end_date:
        problems.append("future date present")
    if dates[0] < start_date:
        problems.append("date before start_date present")
    if prev_status:
        pw = parse_iso(prev_status.get("watermark_date") or "")
        if pw and dates[-1] < pw:
            problems.append("watermark moved backwards: new max %s < previous %s" % (dates[-1], pw))
    return problems


def read_json_if_exists(path):
    path = Path(path)
    if not path.exists():
        return None
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except Exception:
        return None


# ---------------------------------------------------------------------------
# 9. Atomic writes
# ---------------------------------------------------------------------------
def atomic_write(path, write_fn, binary=False):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix="." + path.name + ".", suffix=".tmp", dir=str(path.parent))
    try:
        if binary:
            f = os.fdopen(fd, "wb")
        else:
            f = os.fdopen(fd, "w", encoding="utf-8", newline="")
        with f:
            write_fn(f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def fmt_revised(v):
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    return str(v)


def fmt_value(v):
    return repr(float(v))


def write_csv(path, header, records):
    def _w(f):
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        for rec in records:
            w.writerow(rec)
    atomic_write(path, _w)


def write_status(path, obj):
    atomic_write(path, lambda f: f.write(json.dumps(obj, indent=2) + "\n"))


def now_stamps():
    now_utc = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
    return now_utc.isoformat().replace("+00:00", "Z"), now_utc.astimezone(ET).isoformat()


# ---------------------------------------------------------------------------
# 10. Historical git CSV + combined full-history file
# ---------------------------------------------------------------------------
def read_historical(path):
    rows = []
    stats = {"rows": 0, "bad_date": 0, "bad_value": 0}
    with open(path, newline="", encoding="utf-8-sig") as f:
        rdr = csv.reader(f)
        header = next(rdr)
        for rec in rdr:
            if not rec or not rec[0].strip():
                continue
            d = parse_mdy(rec[0]) or parse_iso(rec[0].strip())
            if d is None:
                stats["bad_date"] += 1
                continue
            try:
                v = float(rec[1])
            except (ValueError, IndexError):
                stats["bad_value"] += 1
                continue
            if not math.isfinite(v):
                stats["bad_value"] += 1
                continue
            rows.append((d, v))
            stats["rows"] += 1
    stats["header"] = header
    return rows, stats


def build_combined(hist_rows, api_rows, end_date):
    api_first = api_rows[0]["period"]
    hist = sorted((d, v) for d, v in hist_rows if d < api_first)
    hist_map = {}
    dup = 0
    for d, v in hist:
        if d in hist_map:
            dup += 1
        hist_map[d] = v
    combined = [(d, hist_map[d], d, "historical_git") for d in sorted(hist_map)]
    for r in api_rows:
        combined.append((r["period"], r["value"], r["release"], "china_snapshot"))
    # seam check
    seam = {}
    if hist_map and api_rows:
        last_hist_d = max(hist_map)
        a = api_rows[0]
        hv = hist_map[last_hist_d]
        seam = {
            "historical_last_date": last_hist_d.isoformat(),
            "historical_last_value": hv,
            "api_first_date": a["period"].isoformat(),
            "api_first_value": a["value"],
            "calendar_gap_days": (a["period"] - last_hist_d).days,
            "value_change": round(a["value"] - hv, 6),
        }
        # git value on the API's first date, for comparison of the two sources
        git_same = [v for d, v in hist_rows if d == a["period"]]
        if git_same:
            seam["git_value_on_api_first_date"] = git_same[0]
            seam["git_minus_api_on_api_first_date"] = round(git_same[0] - a["value"], 6)
    # flat prefix in historical data
    prefix = None
    hs = sorted(hist_map)
    if hs:
        v0 = hist_map[hs[0]]
        i = 0
        while i < len(hs) and hist_map[hs[i]] == v0:
            i += 1
        prefix = {"value": v0, "rows": i, "from": hs[0].isoformat(), "to": hs[i - 1].isoformat(),
                  "weekend_rows": sum(1 for d in hs[:i] if d.weekday() >= 5)}
    # overlap stats: API vs git on API dates (informational)
    git_all = dict(hist_rows)
    overlap = [(r["period"], r["value"], git_all[r["period"]]) for r in api_rows if r["period"] in git_all]
    diffs = [abs(a - g) for _, a, g in overlap]
    overlap_info = {"api_dates_also_in_git": len(overlap),
                    "exact_matches": sum(1 for x in diffs if x < 1e-9),
                    "max_abs_diff": round(max(diffs), 6) if diffs else None}
    dropped_git_after = sum(1 for d, _ in hist_rows if d >= api_first)
    info = {"seam_check": seam, "historical_flat_prefix": prefix, "overlap_api_vs_git": overlap_info,
            "git_rows_on_or_after_api_first_dropped": dropped_git_after,
            "git_rows_dropped_after_end_date": sum(1 for d, _ in hist_rows if d > end_date),
            "historical_duplicates_removed": dup,
            "historical_weekend_rows_kept": sum(1 for d in hist_map if d.weekday() >= 5),
            "api_weekend_rows": sum(1 for r in api_rows if r["period"].weekday() >= 5)}
    return combined, len(hist_map), info


def validate_combined(combined, end_date):
    problems = []
    if not combined:
        return ["combined empty"]
    dates = [c[0] for c in combined]
    if any(b <= a for a, b in zip(dates, dates[1:])):
        problems.append("combined dates not strictly ascending/unique")
    if any(not math.isfinite(c[1]) for c in combined):
        problems.append("combined has non-finite values")
    if dates[-1] > end_date:
        problems.append("combined has future dates")
    return problems


# ---------------------------------------------------------------------------
# 10b. Incremental mode: at most 1 live call, merge into the combined CSV
# ---------------------------------------------------------------------------
def read_combined(path):
    """Read combined CSV -> list of (date, value, release_date, source). Raises on bad rows."""
    path = Path(path)
    if not path.exists():
        raise FetchError("combined CSV not found: %s" % path)
    rows = []
    with open(path, newline="", encoding="utf-8-sig") as f:
        rdr = csv.reader(f)
        header = next(rdr, None)
        if not header or [h.strip().lower() for h in header[:2]] != ["date", "value"]:
            raise FetchError("combined CSV header unexpected: %s" % header)
        for n, rec in enumerate(rdr, start=2):
            if not rec or not "".join(rec).strip():
                continue
            d = parse_iso(rec[0].strip())
            if d is None:
                raise FetchError("combined CSV line %d: bad ISO date" % n)
            try:
                v = float(rec[1])
            except (ValueError, IndexError):
                raise FetchError("combined CSV line %d: bad value" % n)
            if not math.isfinite(v):
                raise FetchError("combined CSV line %d: non-finite value" % n)
            rel = parse_iso(rec[2].strip()) if len(rec) > 2 and rec[2].strip() else d
            if rel is None:
                rel = d
            src = rec[3].strip() if len(rec) > 3 and rec[3].strip() else "china_snapshot"
            rows.append((d, v, rel, src))
    if not rows:
        raise FetchError("combined CSV has no data rows")
    return rows


def run_incremental(args):
    combined_path = Path(args.combined_output or (DATA_DIR / "china_10y_yield_combined.csv"))
    status_path = Path(args.combined_status_output or (str(combined_path.with_suffix("")) + ".status.json"))
    today = parse_iso(args.end) if args.end else dt.datetime.now(dt.timezone.utc).date()
    if today is None:
        log("ERROR: --end must be YYYY-MM-DD")
        return 2
    try:
        existing = read_combined(combined_path)
    except FetchError as e:
        log("ERROR: %s" % e)
        return 1
    dates = [r[0] for r in existing]
    if any(b <= a for a, b in zip(dates, dates[1:])):
        log("ERROR: existing combined CSV is not strictly ascending/unique; refusing to update")
        return 1
    watermark = dates[-1]
    log("incremental: %s has %d rows, watermark %s, today (UTC) %s" % (combined_path, len(existing), watermark, today))

    if watermark >= today and not args.force:
        log("incremental: watermark %s >= today %s; nothing to fetch (0 API calls). Use --force to re-check."
            % (watermark, today))
        return 0

    max_live = args.max_live_pages if args.max_live_pages is not None else 1
    if max_live > 1:
        log("incremental: --max-live-pages %d explicitly overrides the 1-credit default" % max_live)
    if max_live < 0:
        log("ERROR: --max-live-pages must be >= 0")
        return 2

    key = None
    if not args.offline:
        try:
            key, key_src = load_key()
        except FetchError as e:
            log("ERROR: %s" % e)
            return 2
        log("key loaded from %s (value not shown)" % key_src)
    else:
        log("offline mode: no API calls")

    start_date = watermark  # re-check the latest stored date for same-day revisions
    page_log = []
    try:
        raw, meta = fetch_backwards(key, start_date, today, page_log,
                                    seed_dir=args.seed_raw_dir, save_dir=args.save_raw_dir,
                                    offline=args.offline, max_live_pages=max_live)
    except FetchError as e:
        log("ERROR: %s" % e)
        return 1
    finally:
        key = None

    if not meta["complete"]:
        log("ERROR: incremental fetch incomplete (%s); combined CSV left unchanged" % meta["stop_reason"])
        return 1
    new_rows, stats = clean(raw, start_date, today)
    log("clean stats: " + json.dumps(stats))
    if stats["bad_period"] or stats["bad_value"]:
        log("ERROR: API returned unparseable rows; combined CSV left unchanged")
        return 1

    merged = {r[0]: r for r in existing}
    added, revised, unchanged = [], [], 0
    for r in new_rows:
        rec = (r["period"], r["value"], r["release"], "china_snapshot")
        old = merged.get(r["period"])
        if old is None:
            added.append(r["period"].isoformat())
        elif old[3] != "china_snapshot" or abs(old[1] - r["value"]) > 1e-12 or old[2] != r["release"]:
            revised.append({"date": r["period"].isoformat(), "old_value": old[1], "new_value": r["value"],
                            "old_source": old[3]})
        else:
            unchanged += 1
        merged[r["period"]] = rec  # new china_snapshot rows win on matching dates
    combined = [merged[d] for d in sorted(merged)]

    problems = validate_combined(combined, today)
    prev = read_json_if_exists(status_path)
    if prev:
        pw = parse_iso(prev.get("watermark_date") or prev.get("max_date") or "")
        if pw and combined[-1][0] < pw:
            problems.append("watermark moved backwards: %s < %s" % (combined[-1][0], pw))
    if combined[-1][0] < watermark:
        problems.append("watermark moved backwards vs existing CSV")
    if problems:
        for p_ in problems:
            log("VALIDATION FAILED: " + p_)
        log("combined CSV left unchanged")
        return 1

    changed = bool(added or revised)
    if changed:
        write_csv(combined_path, COMBINED_HEADER,
                  [[d.isoformat(), fmt_value(v), rel.isoformat(), s] for d, v, rel, s in combined])
    else:
        log("incremental: no new or revised rows; combined CSV not rewritten")
    hist_n = sum(1 for c in combined if c[3] == "historical_git")
    api_n = sum(1 for c in combined if c[3] == "china_snapshot")
    as_utc, as_et = now_stamps()
    status = {
        "ready": True,
        "as_of_utc": as_utc,
        "as_of_et": as_et,
        "mode": "incremental",
        "source": SOURCE,
        "series_id": SERIES_ID,
        "tier": meta["tier"],
        "history_window_start": meta["history_window_start"],
        "previous_watermark_date": watermark.isoformat(),
        "requested_start": start_date.isoformat(),
        "requested_end": today.isoformat(),
        "max_live_pages": max_live,
        "live_api_calls": meta["live_pages"],
        "pages_seeded_from_disk": meta["seed_pages"],
        "page_log": page_log,
        "rows_added": len(added),
        "dates_added": added,
        "rows_revised": len(revised),
        "revisions": revised,
        "rows_unchanged_on_overlap": unchanged,
        "changed": changed,
        "row_count": len(combined),
        "historical_rows": hist_n,
        "api_rows": api_n,
        "min_date": combined[0][0].isoformat(),
        "max_date": combined[-1][0].isoformat(),
        "latest_value": combined[-1][1],
        "watermark_date": combined[-1][0].isoformat(),
        "release_date_fallback_count": stats["release_fallback"],
        "credits_remaining": args.credits_remaining,
        "raw_pages_saved": meta["raw_pages"],
    }
    if prev and isinstance(prev.get("seam_check"), dict):
        status["seam_check"] = prev["seam_check"]
    write_status(status_path, status)  # LAST
    log("incremental: added %d, revised %d, unchanged-overlap %d -> %d rows, watermark %s"
        % (len(added), len(revised), unchanged, len(combined), combined[-1][0]))
    log("combined -> %s ; status -> %s" % (combined_path, status_path))
    return 0


# ---------------------------------------------------------------------------
# 11. Main
# ---------------------------------------------------------------------------
def main(argv=None):
    ap = argparse.ArgumentParser(description="Fetch China 10Y yield from china-snapshot.com into a LEAN-ready CSV.")
    ap.add_argument("--days", type=int, default=365, help="days back from --end (default 365)")
    ap.add_argument("--start", default=None, help="explicit start date YYYY-MM-DD (overrides --days)")
    ap.add_argument("--end", default=None, help="end date YYYY-MM-DD (default: today, box local)")
    ap.add_argument("--save-raw-dir", default=None)
    ap.add_argument("--seed-raw-dir", default=None)
    ap.add_argument("--offline", action="store_true", help="use seeded pages only; never call the API")
    ap.add_argument("--max-live-pages", type=int, default=None)
    ap.add_argument("--credits-remaining", type=int, default=None)
    ap.add_argument("--csv-output", default=str(CSV_PATH))
    ap.add_argument("--status-output", default=str(STATUS_PATH))
    ap.add_argument("--historical-csv", default=None)
    ap.add_argument("--combined-output", default=None)
    ap.add_argument("--combined-status-output", default=None)
    ap.add_argument("--incremental", action="store_true",
                    help="1-credit daily update: fetch from the combined CSV watermark to today and merge")
    ap.add_argument("--force", action="store_true",
                    help="incremental: fetch even if the watermark is already >= today")
    args = ap.parse_args(argv)

    if args.incremental:
        return run_incremental(args)

    end_date = parse_iso(args.end) if args.end else dt.date.today()
    if end_date is None:
        log("ERROR: --end must be YYYY-MM-DD")
        return 2
    if args.start:
        start_date = parse_iso(args.start)
        if start_date is None:
            log("ERROR: --start must be YYYY-MM-DD")
            return 2
    else:
        if args.days < 0:
            log("ERROR: --days must be >= 0")
            return 2
        start_date = end_date - dt.timedelta(days=args.days)
    log("window: %s .. %s" % (start_date, end_date))

    key = None
    if not args.offline:
        try:
            key, key_src = load_key()
        except FetchError as e:
            log("ERROR: %s" % e)
            return 2
        log("key loaded from %s (value not shown)" % key_src)
    else:
        log("offline mode: no API calls")

    page_log = []
    try:
        raw, meta = fetch_backwards(key, start_date, end_date, page_log,
                                    seed_dir=args.seed_raw_dir, save_dir=args.save_raw_dir,
                                    offline=args.offline, max_live_pages=args.max_live_pages)
    except FetchError as e:
        log("ERROR: %s" % e)
        return 1
    finally:
        key = None

    rows, stats = clean(raw, start_date, end_date)
    prev = read_json_if_exists(args.status_output)
    problems = validate(rows, start_date, end_date, prev)
    log("clean stats: " + json.dumps(stats))
    if not meta["complete"]:
        problems.append("backfill incomplete: " + str(meta["stop_reason"]))
    if problems:
        for p in problems:
            log("VALIDATION FAILED: " + p)
        log("nothing published (raw pages, if any, are kept)")
        return 1

    write_csv(args.csv_output, CSV_HEADER,
              [[r["period"].isoformat(), fmt_value(r["value"]), r["release"].isoformat(), fmt_revised(r["revised"])]
               for r in rows])
    as_utc, as_et = now_stamps()
    status = {
        "ready": True,
        "as_of_utc": as_utc,
        "as_of_et": as_et,
        "source": SOURCE,
        "series_id": SERIES_ID,
        "tier": meta["tier"],
        "history_window_start": meta["history_window_start"],
        "requested_start": start_date.isoformat(),
        "requested_end": end_date.isoformat(),
        "pages_fetched": meta["pages"],
        "pages_seeded_from_disk": meta["seed_pages"],
        "live_api_calls": meta["live_pages"],
        "page_log": page_log,
        "row_count": len(rows),
        "min_date": rows[0]["period"].isoformat(),
        "max_date": rows[-1]["period"].isoformat(),
        "latest_value": rows[-1]["value"],
        "watermark_date": rows[-1]["period"].isoformat(),
        "release_date_fallback_count": stats["release_fallback"],
        "duplicates_removed": stats["duplicates"],
        "credits_remaining": args.credits_remaining,
        "raw_pages_saved": meta["raw_pages"],
        "fill_policy": "real observation dates only; no weekend/holiday fill (LEAN fill_forward=True)",
    }
    write_status(args.status_output, status)  # written LAST = ready flag
    log("published %d rows %s .. %s -> %s" % (len(rows), rows[0]["period"], rows[-1]["period"], args.csv_output))
    log("status -> %s" % args.status_output)

    if args.historical_csv and args.combined_output:
        hist_rows, hstats = read_historical(args.historical_csv)
        log("historical git csv: " + json.dumps(hstats))
        if hstats["bad_date"] or hstats["bad_value"]:
            log("WARNING: historical parse problems; bad rows skipped")
        combined, hist_n, info = build_combined(hist_rows, rows, end_date)
        cprobs = validate_combined(combined, end_date)
        if cprobs:
            for p in cprobs:
                log("COMBINED VALIDATION FAILED: " + p)
            return 1
        write_csv(args.combined_output, COMBINED_HEADER,
                  [[d.isoformat(), fmt_value(v), rd.isoformat(), s] for d, v, rd, s in combined])
        cstatus_path = args.combined_status_output or str(Path(args.combined_output).with_suffix("")) + ".status.json"
        as_utc, as_et = now_stamps()
        cstatus = {
            "ready": True,
            "as_of_utc": as_utc,
            "as_of_et": as_et,
            "sources": {"historical_git": str(args.historical_csv), "china_snapshot": str(args.csv_output)},
            "row_count": len(combined),
            "historical_rows": hist_n,
            "api_rows": len(rows),
            "min_date": combined[0][0].isoformat(),
            "max_date": combined[-1][0].isoformat(),
            "latest_value": combined[-1][1],
            "seam_check": info["seam_check"],
            "historical_flat_prefix": info["historical_flat_prefix"],
            "overlap_api_vs_git": info["overlap_api_vs_git"],
            "git_rows_on_or_after_api_first_dropped": info["git_rows_on_or_after_api_first_dropped"],
            "git_rows_dropped_after_end_date": info["git_rows_dropped_after_end_date"],
            "historical_weekend_rows_kept": info["historical_weekend_rows_kept"],
            "api_weekend_rows": info["api_weekend_rows"],
            "credits_remaining": args.credits_remaining,
            "fill_policy": "historical_git rows kept as stored in the git CSV (includes its calendar-day fill); china_snapshot rows are real observation dates only",
        }
        write_status(cstatus_path, cstatus)  # LAST
        log("combined %d rows (%d historical + %d api) %s .. %s -> %s"
            % (len(combined), hist_n, len(rows), combined[0][0], combined[-1][0], args.combined_output))
        log("combined status -> %s" % cstatus_path)
        log("seam: " + json.dumps(info["seam_check"]))
    return 0


if __name__ == "__main__":
    sys.exit(main())
