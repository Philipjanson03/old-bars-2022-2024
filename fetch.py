"""One-off download of public 1-minute price bars, 2022-01-01 to 2026-11-19. The log holds counts and dates only.

    python3 -B fetch.py BTC <folder>     one coin against USDT, Binance's public archive (or ETH XRP SOL DOGE ADA SHIB)
    python3 -B fetch.py gold <folder>    XAUT against USDT, Bitfinex
    python3 -B fetch.py usdt <folder>    USDT against the US dollar, Bitfinex

Every archive file is checked against its published SHA-256. Numbers are kept exactly as sent. A missing bar stays absent
and is listed in the manifest. A refusal by a source, or a file the archive does not hold, stops the run. Anything
malformed: exit 2, nothing written. A coin's bars go into one file for each range of days in RANGES.
"""
import concurrent.futures
import decimal
import functools
import hashlib
import io
import json
import os
import re
import sys
import time
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bitfinex as fx
from bitfinex import INTERVAL, STEP, Refused, day_start, iso

BASE = "https://data.binance.vision/data/spot"
TERMS = "Binance Vision Dataset Terms v1.1 (2026-12-21): CC BY-NC-SA 4.0, personal research; not to be redistributed"
COINS = ("BTC", "ETH", "XRP", "SOL", "DOGE", "ADA", "SHIB")
RANGES = (("2022-01-01", "2026-04-16"), ("2026-04-17", "2026-09-14"), ("2026-09-15", "2026-11-19"))
OUT = ("data", "binance", "history-" + INTERVAL)
HEADER = "open_time_utc,open,high,low,close,volume,close_time_utc,quote_volume,trades"
WHOLE = re.compile(r"\d+\Z")


def next_month(month):
    y, m = map(int, month.split("-"))
    return "%04d-%02d" % ((y + 1, 1) if m == 12 else (y, m + 1))


def pieces(first, last):
    """The archive's files for these days -> [(kind, label, first second, second after)]: whole months, and single days for
    a month not asked for to its end - so no file is touched that also holds a later day."""
    out, t, end = [], day_start(first), day_start(last) + 86400
    while t < end:
        month = iso(t)[:7]
        after = day_start(next_month(month) + "-01")
        out.append(("monthly", month, t, after) if after <= end else ("daily", iso(t)[:10], t, t + 86400))
        t = out[-1][3]
    return out


def stamp(sec, more=""):
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(sec)) + more + "+00:00"


def file_rows(raw, name, start, end):
    """One zip -> [(second, line, anomaly)], oldest first; start and end: its first second and the one after its last."""
    try:
        with zipfile.ZipFile(io.BytesIO(raw)) as z:
            if z.namelist() != [name + ".csv"]:
                raise Refused("%s.zip does not hold exactly %s.csv" % (name, name))
            text = z.read(name + ".csv").decode("ascii")
    except (zipfile.BadZipFile, UnicodeDecodeError):
        raise Refused("%s.zip is not a zip of plain text" % name)
    rows, last = [], start - 1
    for line in text.splitlines():
        f = line.split(",")
        if len(f) != 12 or not all(WHOLE.match(f[i]) for i in (0, 6, 8)):
            raise Refused("%s: a row is not twelve fields with whole-number times and trades" % name)
        unit = {13: 1000, 16: 1000000}.get(len(f[0]))      # milliseconds; microseconds from 2025-01-01 on
        if not unit:
            raise Refused("%s: a time is neither in milliseconds nor in microseconds" % name)
        t, rest = divmod(int(f[0]), unit)
        if rest or t % STEP or not last < t < end:
            raise Refused("%s: a row's time is off the grid, outside the file's days or not after the row before" % name)
        if not all(fx.PLAIN.match(f[i]) for i in (1, 2, 3, 4, 5, 7)):
            raise Refused("%s: a number is not a plain decimal" % name)
        o, h, l, c = (decimal.Decimal(x) for x in f[1:5])
        if min(o, h, l, c) <= 0:
            raise Refused("%s: a price is not above zero" % name)
        last, closed = t, int(f[6])
        kind = ("closes at another time" if closed != (t + STEP) * unit - 1 else
                "low above open or close" if l > min(o, c) else "high below open or close" if h < max(o, c) else None)
        closes = stamp(closed // unit, ".%06d" % (closed % unit * (1000000 // unit)))
        rows.append((t, ",".join([stamp(t)] + f[1:6] + [closes, f[7], f[8]]), kind))
    return rows


def coin_rows(http, pair, asked, sleep):
    """-> (every row of the archive's files asked for, where each file came from)"""
    rows, sources = [], []
    for kind, label, start, end in asked:
        name = "%s-%s-%s" % (pair, INTERVAL, label)
        url = "%s/%s/klines/%s/%s/%s.zip" % (BASE, kind, pair, INTERVAL, name)
        raw = fx.get(http, url, sleep)
        got = hashlib.sha256(raw).hexdigest()
        if fx.get(http, url + ".CHECKSUM", sleep).decode("ascii", "replace").split() != [got, name + ".zip"]:
            raise Refused("%s.zip does not match its published checksum" % name)
        rows += file_rows(raw, name, start, end)
        sources.append({"zip": name + ".zip", "sha256": got, "published_checksum": "verified"})
    return rows, sources


def range_file(rows, first, last, pair):
    """The rows from the first day to the last -> (the file's bytes, its manifest entry)"""
    start, end = day_start(first), day_start(last) + 86400
    rows = [r for r in rows if start <= r[0] < end]
    if not rows:
        raise Refused("no bar at all for %s from %s to %s" % (pair, first, last))
    data = (HEADER + "\n" + "".join(r[1] + "\n" for r in rows)).encode("ascii")
    return data, {"rows": len(rows), "bars_expected": (end - start) // STEP, "first_bar": iso(rows[0][0]),
                  "last_bar": iso(rows[-1][0]), "gaps": fx.gaps([r[0] for r in rows], start, end),
                  "anomalies": [{"time": iso(r[0]), "kind": r[2]} for r in rows if r[2]],
                  "sha256": hashlib.sha256(data).hexdigest()}


def fetch_coins(root, http, sleep, commit, now, coins=COINS, ranges=RANGES):
    folder, asked = os.path.join(root, *OUT), pieces(ranges[0][0], ranges[-1][1])
    if os.path.exists(folder):
        raise Refused("%s exists already - this fetch runs once" % OUT[-1])
    with concurrent.futures.ThreadPoolExecutor(len(coins)) as pool:
        got = dict(zip(coins, pool.map(lambda c: coin_rows(http, c + "USDT", asked, sleep), coins)))
    files = {}
    for coin, (rows, _) in got.items():
        mine = {"%s_%s_%s_to_%s.csv" % (coin, INTERVAL, first, last): range_file(rows, first, last, coin + "USDT")
                for first, last in ranges}
        if sum(entry["rows"] for _, entry in mine.values()) != len(rows):
            raise Refused("a bar of %s lies in none of the ranges, or in two" % coin)
        files.update(mine)
    os.makedirs(folder)
    for name, (data, entry) in files.items():
        with open(os.path.join(folder, name), "wb") as fh:
            fh.write(data)
        print("%s: bars %d of %d, %s to %s, gaps %d, anomalies %d"
              % (name[:-4], entry["rows"], entry["bars_expected"], entry["first_bar"], entry["last_bar"], len(entry["gaps"]),
                 len(entry["anomalies"])))
    for coin, (_, sources) in got.items():
        print("%s: archive files verified %d" % (coin, len(sources)))
    with open(os.path.join(folder, "MANIFEST-%s.json" % "-".join(coins)), "w", encoding="ascii", newline="\n") as fh:
        json.dump({"source": BASE, "terms": TERMS, "pairs": [c + "USDT" for c in coins], "interval": INTERVAL,
                   "ranges": ranges, "fetched_at": iso(int(now)), "tool_commit": commit,
                   "files": {name: entry for name, (_, entry) in files.items()},
                   "sources": {coin: sources for coin, (_, sources) in got.items()}}, fh, indent=1, sort_keys=True)
        fh.write("\n")


def in_repository(folder):
    folder = os.path.abspath(folder)
    while not os.path.exists(os.path.join(folder, ".git")):
        folder, below = os.path.dirname(folder), folder
        if folder == below:
            return False
    return True


def main(argv, http, sleep=time.sleep, commit=None, now=None, **asked):
    parts = {**{c: functools.partial(fetch_coins, coins=(c,)) for c in COINS},
             **{m: functools.partial(fx.fetch_market, m) for m in fx.MARKETS}}
    if len(argv) != 2 or argv[0] not in parts:
        print("usage: fetch.py %s <folder outside any repository>" % "|".join(parts))
        return 2
    try:
        if in_repository(argv[1]):
            raise Refused("the folder is inside a repository")
        parts[argv[0]](argv[1], http, sleep, commit or os.environ.get("GITHUB_SHA", "not given"),
                       time.time() if now is None else now, **asked)
    except Refused as e:
        print("REFUSED: %s - nothing written" % e)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], fx.http_get))
