"""Bitfinex public candles (1 minute, or what BAR says), one file per UTC day, numbers exactly as sent; used by fetch.py."""
import calendar
import decimal
import hashlib
import json
import os
import re
import time
import urllib.error
import urllib.request
from http.client import HTTPException

INTERVAL = os.environ.get("BAR", "1m")                  # one bar, here and in fetch.py; BAR sets another
STEP = {"1m": 60, "5m": 300, "15m": 900}[INTERVAL]      # its length in seconds
FIRST_DAY, LAST_DAY = "2022-01-01", "2026-11-19"
BASE = "https://api-pub.bitfinex.com/v2"
PAIRS_URL = BASE + "/conf/pub:list:pair:exchange"
CANDLES = BASE + "/candles/trade:" + INTERVAL + ":t%s/hist?start=%d&end=%d&limit=%d&sort=1"
MARKETS = {"gold": ("XAUT:UST", "XAUT-USDT"), "usdt": ("USTUSD", "USDT-USD")}   # part -> Bitfinex's name, folder
LIMIT = 5000                     # half the cap clients name (10000)
PAUSE = 2.5                      # seconds between requests (Bitfinex names 30 a minute for candles)
RETRY_PAUSES = (10, 20, 40, 80)  # after a lost connection, HTTP 429 or 5xx
HEADER = "time,open,high,low,close,volume"
PLAIN = re.compile(r"\d+(\.\d+)?\Z")


class Refused(Exception):
    pass


def day_start(day):
    return calendar.timegm(time.strptime(day, "%Y-%m-%d"))


def iso(sec):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(sec))


def gaps(times, start, end):
    """The absent bars from start up to end -> [[time of the first, how many in a row]]; times ascending, in seconds."""
    out, due = [], start
    for t in times + [end]:
        if t > due:
            out.append([iso(due), (t - due) // STEP])
        due = t + STEP
    return out


def http_get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "old-bars/1", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read(20 * 1024 * 1024)
    except urllib.error.HTTPError as e:
        return e.code, e.read(65536)


def get(http, url, sleep):
    """The body. A lost connection, 429 and 5xx are tried again, later each time; a refusal (403, 451) stops at once."""
    for pause in RETRY_PAUSES + (None,):
        try:
            status, body = http(url)
            what = "HTTP %d" % status
        except (OSError, HTTPException) as e:
            status, what = 500, type(e).__name__
        if status == 200:
            return body
        if status in (403, 451):
            raise Refused("the source refused this machine (%s) - stopping, never going round it" % what)
        if pause is None or not (status == 429 or 500 <= status < 600):
            raise Refused("%s for %s" % (what, url.rsplit("/", 1)[1]))
        sleep(pause)


def plain(s):
    """the number exactly as sent; an exponent as a plain decimal - never through a float; None if not a number"""
    if not isinstance(s, str):
        return None
    if "e" in s or "E" in s:
        try:
            s = format(decimal.Decimal(s), "f")
        except decimal.InvalidOperation:
            return None
    return s if PLAIN.match(s) else None


def check_pairs(body, pair):
    try:
        j = json.loads(body.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        raise Refused("the pair list is not JSON")
    if not (isinstance(j, list) and len(j) == 1 and isinstance(j[0], list) and j[0]
            and all(isinstance(p, str) for p in j[0])):
        raise Refused("the pair list is not a list of pair names")
    if pair not in j[0]:
        raise Refused("%s is not in Bitfinex's pair list; it has %s - stopping, never going round it"
                      % (pair, ", ".join(p for p in j[0] if p.startswith(pair[:3])) or "nothing like it"))


def parse_page(body, start_ms, end_ms, last_mts):
    """-> (rows as (sec, open, high, low, close, volume, anomaly), dropped at/after the end, last mts)"""
    try:
        j = json.loads(body.decode("utf-8"), parse_float=str, parse_int=str)
    except (ValueError, UnicodeDecodeError):
        raise Refused("a candle answer is not JSON")
    if not isinstance(j, list):
        raise Refused("a candle answer is not a list")
    rows, dropped = [], 0
    for r in j:
        if not (isinstance(r, list) and len(r) == 6 and isinstance(r[0], str) and r[0].isdigit()):
            raise Refused("a candle is not six numbers")
        mts = int(r[0])
        if mts % (STEP * 1000) or mts < start_ms:
            raise Refused("a candle time is off the grid or before the asked start")
        if mts >= end_ms:
            dropped += 1
            continue
        if mts <= last_mts:
            raise Refused("candle times are not strictly increasing")
        last_mts = mts
        op, cl, hi, lo, vol = (plain(x) for x in r[1:])
        if None in (op, cl, hi, lo, vol):
            raise Refused("a candle number is not a plain decimal")
        o, c, h, l = (decimal.Decimal(x) for x in (op, cl, hi, lo))
        if min(o, c, h, l) <= 0:
            raise Refused("a candle price is not positive")
        kind = ("low above open or close" if l > min(o, c) else
                "high below open or close" if h < max(o, c) else None)
        rows.append((mts // 1000, op, hi, lo, cl, vol, kind))
    return rows, dropped, last_mts


def fetch_rows(http, pair, start, end, limit, sleep):
    """start and end in seconds -> (all rows, dropped at/after the end, requests)"""
    check_pairs(get(http, PAIRS_URL, sleep), pair)
    rows, dropped, requests, nxt, last = [], 0, 1, start * 1000, -1
    while nxt < end * 1000:
        sleep(PAUSE)
        page, drop, last = parse_page(get(http, CANDLES % (pair, nxt, end * 1000 - 1, limit), sleep),
                                      start * 1000, end * 1000, last)
        requests += 1
        rows += page
        dropped += drop
        if not page or drop:
            break
        nxt = last + STEP * 1000
    if not rows:
        raise Refused("no bar at all - an unknown symbol may answer empty")
    return rows, dropped, requests


def fetch_market(part, root, http, sleep, commit, now, first=FIRST_DAY, last=LAST_DAY, limit=LIMIT):
    pair, name = MARKETS[part]
    folder = os.path.join(root, "data", "bitfinex", name + "-" + INTERVAL)
    if os.path.exists(folder):
        raise Refused("%s exists already - this fetch runs once" % os.path.basename(folder))
    start, end = day_start(first), day_start(last) + 86400
    rows, dropped, requests = fetch_rows(http, pair, start, end, limit, sleep)
    byday, shas, empty = {}, {}, 0
    for r in rows:
        byday.setdefault(iso(r[0])[:10], []).append(r)
    os.makedirs(folder)
    for t in range(start, end, 86400):
        day = iso(t)[:10]
        data = (HEADER + "\n" + "".join("%d,%s,%s,%s,%s,%s\n" % r[:6] for r in byday.get(day, []))).encode("ascii")
        empty += day not in byday
        with open(os.path.join(folder, day + ".csv"), "wb") as fh:
            fh.write(data)
        shas[day + ".csv"] = hashlib.sha256(data).hexdigest()
    man = {"venue": "Bitfinex", "symbol": "t" + pair, "pair_list": PAIRS_URL, "interval": INTERVAL,
           "endpoint": CANDLES.replace("%d", "<n>") % pair, "range_asked": [first, last],
           "fetched_at": iso(int(now)), "tool_commit": commit, "requests": requests, "rows": len(rows),
           "bars_expected": (end - start) // STEP, "header_only_days": empty, "dropped_at_or_after_the_end": dropped,
           "first_bar": iso(rows[0][0]), "last_bar": iso(rows[-1][0]), "gaps": gaps([r[0] for r in rows], start, end),
           "anomalies": [{"time": iso(r[0]), "kind": r[6]} for r in rows if r[6]], "files": shas}
    with open(os.path.join(folder, "MANIFEST.json"), "w", encoding="ascii", newline="\n") as fh:
        json.dump(man, fh, indent=1, sort_keys=True)
        fh.write("\n")
    print("%s: bars %d of %d, %s to %s, gaps %d, days without a bar %d, dropped after the end %d, anomalies %d, requests %d"
          % (name, len(rows), man["bars_expected"], man["first_bar"], man["last_bar"], len(man["gaps"]), empty, dropped,
             len(man["anomalies"]), requests))
