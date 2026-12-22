"""One-off download of old public price bars. The log holds counts and dates only.

    python3 -B fetch.py coins <folder>   daily bars of seven coins against USDT, Binance's public archive, 2022-01 to 2024-07
    python3 -B fetch.py gold <folder>    Bitfinex XAUT/USDT 1-hour bars, 2022-01-01 to 2023-12-13

Every monthly zip is checked against its published SHA-256. Numbers are kept exactly as sent. A missing day stays absent and
is listed in the manifest. A refusal by a source stops the run. Anything malformed: exit 2, nothing written.
"""
import concurrent.futures
import decimal
import hashlib
import io
import json
import os
import re
import sys
import time
import urllib.error
import zipfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import bitfinex as fx
from bitfinex import Refused, day_start, iso

BASE = "https://data.binance.vision/data/spot/monthly/klines"
TERMS = "Binance Vision Dataset Terms v1.1 (2026-12-21): CC BY-NC-SA 4.0, personal research; not to be redistributed"
COINS = ("BTC", "ETH", "XRP", "SOL", "DOGE", "ADA", "SHIB")
FIRST_MONTH, LAST_MONTH = "2022-01", "2024-07"
GOLD_DAYS = ("2022-01-01", "2023-12-13")
OUT = ("data", "binance", "history-e2")
HEADER = "open_time_utc,open,high,low,close,volume,close_time_utc,quote_volume,trades"
DAY_MS = 86400000
WHOLE = re.compile(r"\d+\Z")


def next_month(month):
    y, m = map(int, month.split("-"))
    return "%04d-%02d" % ((y + 1, 1) if m == 12 else (y, m + 1))


def months(first, last):
    out = [first]
    while out[-1] != last:
        out.append(next_month(out[-1]))
    return out


def day_of(sec):
    return iso(sec)[:10]


def get(http, url, sleep):
    """The body, or None when the archive has no such file (404)."""
    for attempt in range(len(fx.RETRY_PAUSES) + 1):
        try:
            status, body = http(url)
        except (urllib.error.URLError, OSError) as e:
            raise Refused("the archive could not be reached (%s)" % type(e).__name__)
        if status == 200:
            return body
        if status == 404:
            return None
        if status in (403, 451):
            raise Refused("the archive refused this machine (HTTP %d) - stopping, never going round it" % status)
        if (status == 429 or 500 <= status < 600) and attempt < len(fx.RETRY_PAUSES):
            sleep(fx.RETRY_PAUSES[attempt])
            continue
        raise Refused("HTTP %d" % status)


def month_rows(raw, name, start, end):
    """One month's zip -> [(day, line, anomaly)], oldest first; start and end are its first ms and the next month's."""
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
        t = int(f[0])
        if not last < t < end or t % DAY_MS or int(f[6]) != t + DAY_MS - 1:
            raise Refused("%s: a row's times are not one whole day of the month, after the row before" % name)
        if not all(fx.PLAIN.match(f[i]) for i in (1, 2, 3, 4, 5, 7)):
            raise Refused("%s: a number is not a plain decimal" % name)
        o, h, l, c = (decimal.Decimal(x) for x in f[1:5])
        if min(o, h, l, c) <= 0:
            raise Refused("%s: a price is not above zero" % name)
        last, day = t, day_of(t // 1000)
        kind = ("low above open or close" if l > min(o, c) else "high below open or close" if h < max(o, c) else None)
        rows.append((day, ",".join([day + "T00:00:00+00:00"] + f[1:6] + [day + "T23:59:59.999000+00:00", f[7], f[8]]), kind))
    return rows


def one_coin(http, pair, asked, sleep):
    """-> (the file's bytes, its manifest entry)"""
    rows, sources, unpublished = [], [], []
    for month in asked:
        name = "%s-1d-%s" % (pair, month)
        url = "%s/%s/1d/%s.zip" % (BASE, pair, name)
        raw = get(http, url, sleep)
        if raw is None:
            unpublished.append(month)
            continue
        got = hashlib.sha256(raw).hexdigest()
        published = get(http, url + ".CHECKSUM", sleep) or b""
        if published.decode("ascii", "replace").split() != [got, name + ".zip"]:
            raise Refused("%s.zip does not match its published checksum" % name)
        rows += month_rows(raw, name, day_start(month + "-01") * 1000, day_start(next_month(month) + "-01") * 1000)
        sources.append({"zip": name + ".zip", "sha256": got, "published_checksum": "verified"})
    if not rows:
        raise Refused("no bar at all for %s" % pair)
    have = {r[0] for r in rows}
    days = [day_of(s) for s in range(day_start(asked[0] + "-01"), day_start(next_month(asked[-1]) + "-01"), 86400)]
    data = (HEADER + "\n" + "".join(r[1] + "\n" for r in rows)).encode("ascii")
    return data, {"rows": len(rows), "first_bar": rows[0][0], "last_bar": rows[-1][0],
                  "missing_days": [d for d in days if d not in have] or "none", "months_not_published": unpublished,
                  "anomalies": [{"day": r[0], "kind": r[2]} for r in rows if r[2]],
                  "sha256": hashlib.sha256(data).hexdigest(), "sources": sources}


def write_json(path, value):
    with open(path, "w", encoding="ascii", newline="\n") as fh:
        json.dump(value, fh, indent=1, sort_keys=True)
        fh.write("\n")


def fetch_coins(root, http, sleep, commit, now, coins=COINS, first=FIRST_MONTH, last=LAST_MONTH):
    folder, asked = os.path.join(root, *OUT), months(first, last)
    if os.path.exists(folder):
        raise Refused("%s exists already - this fetch runs once" % "/".join(OUT))
    with concurrent.futures.ThreadPoolExecutor(len(coins)) as pool:
        got = dict(zip(coins, pool.map(lambda c: one_coin(http, c + "USDT", asked, sleep), coins)))
    os.makedirs(folder)
    for coin, (data, entry) in got.items():
        with open(os.path.join(folder, coin + "_1d.csv"), "wb") as fh:
            fh.write(data)
        print("%s: rows %d, %s to %s, missing days %d, anomalies %d, zips verified %d"
              % (coin, entry["rows"], entry["first_bar"], entry["last_bar"],
                 0 if entry["missing_days"] == "none" else len(entry["missing_days"]), len(entry["anomalies"]),
                 len(entry["sources"])))
    write_json(os.path.join(folder, "MANIFEST.json"), {
        "source": BASE, "terms": TERMS, "pairs": [c + "USDT" for c in coins], "interval": "1d",
        "range_asked": [first + "-01", day_of(day_start(next_month(last) + "-01") - 86400)], "fetched_at": iso(int(now)),
        "tool_commit": commit, "files": {c + "_1d.csv": entry for c, (_, entry) in got.items()}})


def fetch_gold(root, http, sleep, commit, now, days=GOLD_DAYS):
    if fx.main(root, http, *days, sleep=sleep, commit=commit, now=now) != 0:
        raise Refused("the gold fetch stopped, for the reason above")
    folder = os.path.join(root, *fx.OUT)
    with open(os.path.join(folder, "MANIFEST.json"), encoding="ascii") as fh:
        man = json.load(fh)
    empty = len(fx.HEADER) + 1
    man["header_only_dates"] = [n[:-4] for n in sorted(man["files"]) if os.path.getsize(os.path.join(folder, n)) == empty]
    write_json(os.path.join(folder, "MANIFEST-2022-2023.json"), man)
    os.remove(os.path.join(folder, "MANIFEST.json"))


def in_repository(folder):
    folder = os.path.abspath(folder)
    while not os.path.exists(os.path.join(folder, ".git")):
        folder, below = os.path.dirname(folder), folder
        if folder == below:
            return False
    return True


def main(argv, http, sleep=time.sleep, commit=None, now=None, **asked):
    parts = {"coins": fetch_coins, "gold": fetch_gold}
    if len(argv) != 2 or argv[0] not in parts:
        print("usage: fetch.py coins|gold <folder outside any repository>")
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
