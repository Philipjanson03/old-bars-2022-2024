"""Bitfinex public 1-hour candles, one file per UTC day, numbers exactly as sent; used by fetch.py."""
import calendar
import decimal
import hashlib
import json
import os
import re
import sys
import time
import urllib.error
import urllib.request

BASE = "https://api-pub.bitfinex.com/v2"
PAIRS_URL = BASE + "/conf/pub:list:pair:exchange"
PAIR = "XAUT:UST"
SYMBOL = "t" + PAIR
CANDLES = BASE + "/candles/trade:1h:%s/hist?start=%d&end=%d&limit=%d&sort=1"
FIRST_DAY, LAST_DAY = "2023-12-14", "2026-11-19"
LIMIT = 1000                     # well under the cap clients name (10000)
PAUSE = 2.5                      # seconds between requests (Bitfinex names 30 a minute for candles)
RETRY_PAUSES = (10, 20, 40, 80)  # on HTTP 429 or 5xx
HOUR_MS = 3600000
HEADER = "time,open,high,low,close,volume"
OUT = ("data", "bitfinex", "XAUT-USDT")
PLAIN = re.compile(r"\d+(\.\d+)?\Z")


class Refused(Exception):
    pass


def day_start(day):
    return calendar.timegm(time.strptime(day, "%Y-%m-%d"))


def seal_ms(last_day):
    return (day_start(last_day) + 86400) * 1000


def days(first, last):
    return (day_start(last) - day_start(first)) // 86400 + 1


def iso(sec):
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(sec))


def http_get(url):
    req = urllib.request.Request(url, headers={"User-Agent": "old-bars/1", "Accept": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            return r.status, r.read(20 * 1024 * 1024)
    except urllib.error.HTTPError as e:
        return e.code, e.read(65536)


def get(http, url, sleep):
    for attempt in range(len(RETRY_PAUSES) + 1):
        try:
            status, body = http(url)
        except (urllib.error.URLError, OSError) as e:
            raise Refused("Bitfinex could not be reached (%s)" % type(e).__name__)
        if status == 200:
            return body
        if status in (403, 451):
            raise Refused("Bitfinex refused this machine (HTTP %d) - stopping, never going round it" % status)
        if (status == 429 or 500 <= status < 600) and attempt < len(RETRY_PAUSES):
            sleep(RETRY_PAUSES[attempt])
            continue
        raise Refused("HTTP %d" % status)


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


def check_pairs(body):
    try:
        j = json.loads(body.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        raise Refused("the pair list is not JSON")
    if not (isinstance(j, list) and len(j) == 1 and isinstance(j[0], list) and j[0]
            and all(isinstance(p, str) for p in j[0])):
        raise Refused("the pair list is not a list of pair names")
    if PAIR not in j[0]:
        raise Refused("%s is not in Bitfinex's pair list; its XAUT pairs: %s - stopping, never going round it"
                      % (PAIR, ", ".join(p for p in j[0] if "XAUT" in p) or "none"))


def parse_page(body, start_ms, seal, last_mts):
    """-> (rows as (sec, open, high, low, close, volume, anomaly), dropped at/after the seal, last mts)"""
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
        if mts % HOUR_MS or mts < start_ms:
            raise Refused("a candle time is off the hour or before the asked start")
        if mts >= seal:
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


def fetch(http, first_day, last_day, limit, sleep):
    check_pairs(get(http, PAIRS_URL, sleep))
    start, seal = day_start(first_day) * 1000, seal_ms(last_day)
    rows, dropped, requests, nxt, last = [], 0, 1, start, -1
    while nxt < seal:
        sleep(PAUSE)
        page, drop, last = parse_page(get(http, CANDLES % (SYMBOL, nxt, seal - 1, limit), sleep), start, seal, last)
        requests += 1
        rows += page
        dropped += drop
        if not page or drop:
            break
        nxt = last + HOUR_MS
    if not rows:
        raise Refused("no bar at all - an unknown symbol may answer empty")
    return rows, dropped, requests


def write(root, rows, first_day, last_day, dropped, requests, commit, now, limit):
    folder = os.path.join(root, *OUT)
    byday = {}
    for r in rows:
        byday.setdefault(time.strftime("%Y-%m-%d", time.gmtime(r[0])), []).append(r)
    os.makedirs(folder)
    shas, empty = {}, 0
    for i in range(days(first_day, last_day)):
        day = time.strftime("%Y-%m-%d", time.gmtime(day_start(first_day) + i * 86400))
        text = HEADER + "\n" + "".join("%d,%s,%s,%s,%s,%s\n" % r[:6] for r in byday.get(day, []))
        empty += day not in byday
        data = text.encode("ascii")
        with open(os.path.join(folder, day + ".csv"), "wb") as fh:
            fh.write(data)
        shas[day + ".csv"] = hashlib.sha256(data).hexdigest()
    hours = days(first_day, last_day) * 24
    man = {"venue": "Bitfinex", "symbol": SYMBOL, "pair_list": PAIRS_URL,
           "endpoint": BASE + "/candles/trade:1h:" + SYMBOL + "/hist?start=<ms>&end=<ms>&limit=%d&sort=1" % limit,
           "range_asked": {"first_bar": iso(day_start(first_day)), "last_bar": iso(seal_ms(last_day) // 1000 - 3600),
                           "seal": iso(seal_ms(last_day) // 1000)},
           "fetched_at": iso(int(now)), "tool_commit": commit, "requests": requests,
           "rows": len(rows), "hours_absent": hours - len(rows), "header_only_days": empty,
           "dropped_at_or_after_seal": dropped, "first_bar": iso(rows[0][0]), "last_bar": iso(rows[-1][0]),
           "anomalies": [{"time": iso(r[0]), "kind": r[6]} for r in rows if r[6]], "files": shas}
    with open(os.path.join(folder, "MANIFEST.json"), "w", encoding="ascii", newline="\n") as fh:
        json.dump(man, fh, indent=1, sort_keys=True)
        fh.write("\n")
    return man


def main(root, http, first_day=FIRST_DAY, last_day=LAST_DAY, limit=LIMIT, sleep=time.sleep, commit=None, now=None):
    commit = os.environ.get("GITHUB_SHA", "not-in-github-actions") if commit is None else commit
    if os.path.exists(os.path.join(root, *OUT)):
        print("REFUSED: %s exists already - this fetch runs once; nothing written" % "/".join(OUT))
        return 2
    try:
        rows, dropped, requests = fetch(http, first_day, last_day, limit, sleep)
    except Refused as e:
        print("REFUSED: %s - nothing written" % e)
        return 2
    man = write(root, rows, first_day, last_day, dropped, requests, commit, time.time() if now is None else now, limit)
    print("DONE %s: rows %d, hours absent %d, header-only days %d, dropped at/after the seal %d, anomalies %d, "
          "requests %d, first bar %s, last bar %s" % (SYMBOL, man["rows"], man["hours_absent"], man["header_only_days"],
                                                     dropped, len(man["anomalies"]), requests, man["first_bar"],
                                                     man["last_bar"]))
    return 0


if __name__ == "__main__":
    sys.exit(main(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), http_get))
