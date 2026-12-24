"""Two checks of hourly gold bars against USDT, 2022-01-01 to 2026-04-16. The log holds no price, and nothing is kept.

    python3 -B check_gold.py

1. XAUT from Bitfinex: for every hour a fingerprint of its four prices and one of its volume, made with a random key. The key
   stands in the log only locked for recipient.pem, so nobody else can try out prices until a fingerprint fits.
2. PAXG from Binance's public archive, every file against its published SHA-256: on each day, are XAUT's first and last price at
   most LIMIT away from PAXG's price in the same hour? And taken over all days, is the same day nearer than the day before
   and the day after? (A limit alone would not see a file that is a day off.)
"""
import base64
import decimal
import hashlib
import hmac
import os
import re
import secrets
import statistics
import subprocess
import sys
import time

import bitfinex as fx
import fetch

SPAN = ("2022-01-01", "2026-04-16")
LAST_MS = 1776383999999                    # 2026-04-16T23:59:59.999Z: nothing later is ever asked for
LIMIT = decimal.Decimal("0.03")            # the allowed difference, fixed before the first comparison
HOUR, DAY = 3600, 86400
RECIPIENT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "recipient.pem")
for module in (fx, fetch):
    module.INTERVAL, module.STEP = "1h", HOUR
fx.CANDLES = fx.BASE + "/candles/trade:1h:t%s/hist?start=%d&end=%d&limit=%d&sort=1"
CANDLES = re.compile(re.escape(fx.BASE) + r"/candles/trade:1h:tXAUT:UST/hist\?start=(\d+)&end=(\d+)&limit=\d+&sort=1\Z")
FILE = re.compile(re.escape(fetch.BASE) + r"/(monthly|daily)/klines/PAXGUSDT/1h/PAXGUSDT-1h-(\d{4}-\d\d(?:-\d\d)?)\.zip(?:\.CHECKSUM)?\Z")


def gate(http):
    """The last look before every request: XAUT and PAXG by the hour, nothing after 2026-04-16, April 2026 only day by day."""
    def ask(url):
        candles, file = CANDLES.match(url), FILE.match(url)
        if not (url == fx.PAIRS_URL
                or candles and fx.day_start("2022-01-01") * 1000 <= int(candles[1]) and int(candles[2]) <= LAST_MS
                or file and ("2022-01" <= file[2] <= "2026-03" if file[1] == "monthly" else "2026-04-01" <= file[2] <= "2026-04-16")):
            raise fx.Refused("an address that must not be asked")
        return http(url)
    return ask


def day_list():
    return [fx.iso(t)[:10] for t in range(fx.day_start(SPAN[0]), fx.day_start(SPAN[1]) + DAY, DAY)]


def hours_of(day):
    return range(fx.day_start(day), fx.day_start(day) + DAY, HOUR)


def mark(key, t, numbers):
    """One hour's numbers -> a fingerprint of their values, however they are written."""
    value = ",".join([str(t)] + [format(decimal.Decimal(x).normalize(), "f") for x in numbers])
    return hmac.new(key, value.encode(), hashlib.sha256).hexdigest()[:16]


def locked(key):
    r = subprocess.run(["openssl", "cms", "-encrypt", "-binary", "-aes-256-gcm", "-outform", "DER", RECIPIENT], input=key, capture_output=True)
    if r.returncode or not r.stdout:
        raise fx.Refused("the key could not be locked")
    return base64.b64encode(r.stdout).decode()


def xaut(http, sleep):
    """Every hour's fingerprints into the log -> {second: (open, high, low, close, volume)}"""
    start, end = fx.day_start(SPAN[0]), fx.day_start(SPAN[1]) + DAY
    rows, dropped, _ = fx.fetch_rows(http, "XAUT:UST", start, end, fx.LIMIT, sleep)
    bars, key = {r[0]: r[1:6] for r in rows}, secrets.token_bytes(32)
    print("KEY " + locked(key))
    for day in day_list():
        print("HOURS %s %s" % (day, " ".join("%s:%s" % (mark(key, t, bars[t][:4]), mark(key, t, bars[t][4:])) if t in bars else "-" for t in hours_of(day))))
    print("GOLD bars %d of %d, after the end %d" % (len(bars), (end - start) // HOUR, dropped))
    return bars


def paxg(http, sleep):
    """-> {second: (open, close)} of every hour the archive holds; a file it does not hold, or that is not right, is named"""
    bars, refused, pieces = {}, 0, fetch.pieces(*SPAN)
    for piece in pieces:
        name = "PAXGUSDT-1h-%s.zip" % piece[1]
        try:
            rows, [source] = fetch.coin_rows(http, "PAXGUSDT", [piece], sleep)
        except fx.Refused as e:
            if "refused this machine" in str(e):
                raise
            missing = str(e) == "HTTP 404 for " + name
            print("MISSING " + name if missing else "REFUSED %s: %s" % (name, e))
            refused += not missing
            if refused == 3:
                raise fx.Refused("three archive files could not be read")
            continue
        print("FILE %s %s %s" % (source["zip"], source["sha256"], source["published_checksum"]))
        for t, line, _ in rows:
            f = line.split(",")
            bars[t] = (f[1], f[4])
    if not bars:
        raise fx.Refused("the archive holds no bar at all")
    print("BINANCE bars %d of %d, the first %s" % (len(bars), (pieces[-1][3] - pieces[0][2]) // HOUR, fx.iso(min(bars))))
    return bars


def judged(price, other):
    if other is None:
        return "ABSENT"
    return "PASS" if abs(decimal.Decimal(price) - decimal.Decimal(other)) <= LIMIT * decimal.Decimal(other) else "FAIL"


def compare(gold, other):
    """Each day's first open and last close of XAUT, from the hours there are, against PAXG in the same hour"""
    print("LIMIT %s" % LIMIT)
    apart = {-DAY: [], DAY: []}
    for day in day_list():
        have, said = [t for t in hours_of(day) if t in gold], ["ABSENT", "ABSENT"]
        if have:
            first, last = have[0], have[-1]
            said = [judged(gold[first][0], other.get(first, (None,))[0]), judged(gold[last][3], other.get(last, (None, None))[1])]
            for step, pairs in apart.items():
                if last in other and last + step in other:
                    pairs.append([abs(decimal.Decimal(gold[last][3]) / decimal.Decimal(other[t][1]) - 1) for t in (last, last + step)])
        print("PAXG %s open %s close %s" % (day, *said))
    said = []
    for pairs in apart.values():           # the middle distance of all days: to the same day, and to the other one
        here, there = (statistics.median(p[i] for p in pairs) if pairs else 0 for i in (0, 1))
        said += ["YES" if here < there else "NO", len(pairs)]
    print("FIT the same day is nearer than the day before: %s (%d days), than the day after: %s (%d days)" % tuple(said))


def main(http, sleep=time.sleep):
    try:
        gold = xaut(gate(http), sleep)
        compare(gold, paxg(gate(http), sleep))
    except fx.Refused as e:
        print("REFUSED: %s" % e)
        return 2
    except Exception as e:                 # its words might hold a price
        print("STOPPED: %s" % type(e).__name__)
        return 2
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main(fx.http_get))
