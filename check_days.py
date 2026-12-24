"""Checks public daily bars: does each archive file equal its published SHA-256, and a fingerprint of each day's numbers.

    python3 -B check_days.py

Seven coins against USDT, Binance's public archive, 2024-08-01 to 2026-04-16. The log holds file names, checksums, dates and
fingerprints only, never a number, and nothing is kept. A file that is missing, malformed or not equal to its checksum is named
with the reason and the rest goes on (exit 2 at the end); when the source refuses this machine, or ten files fail, it stops.
"""
import decimal
import hashlib
import re
import sys
import time

import fetch

SPAN = ("2024-08-01", "2026-04-16")
fetch.INTERVAL, fetch.STEP = "1d", 86400
FILE = re.compile(re.escape(fetch.BASE) + r"/(monthly|daily)/klines/\w+/1d/\w+-1d-(\d{4}-\d\d(?:-\d\d)?)\.zip(?:\.CHECKSUM)?\Z")


def gate(http):
    """The last look before every request, whatever list was made: April 2026 only day by day, and no day after the 16th."""
    def ask(url):
        m = FILE.match(url)
        if not m or not ("2024-08" <= m[2] <= "2026-03" if m[1] == "monthly" else "2026-04-01" <= m[2] <= "2026-04-16"):
            raise fetch.Refused("a file that must not be asked for: %s" % url.rsplit("/", 1)[1])
        return http(url)
    return ask


def digests(numbers):
    """A day's seven numbers -> four fingerprints: all of them as written; then by value the prices, the volumes, the trades."""
    value = [format(decimal.Decimal(x).normalize(), "f") for x in numbers]
    return [hashlib.sha256(",".join(part).encode()).hexdigest()[:16] for part in (numbers, value[:4], value[4:6], value[6:])]


def main(http, sleep=time.sleep):
    files = days = refused = 0
    for coin in fetch.COINS:
        for piece in fetch.pieces(*SPAN):
            try:
                rows, [source] = fetch.coin_rows(gate(http), coin + "USDT", [piece], sleep)
            except fetch.Refused as e:
                refused += 1
                print("REFUSED %sUSDT-1d-%s.zip: %s" % (coin, piece[1], e))
                if refused == 10 or "refused this machine" in str(e):
                    return 2
                continue
            print("FILE %s %s %s" % (source["zip"], source["sha256"], source["published_checksum"]))
            for t, line, odd in rows:
                f = line.split(",")
                print("DAY %s %s %s %s" % (coin, fetch.iso(t)[:10], " ".join(digests(f[1:6] + f[7:])), odd or "whole day"))
            files, days = files + 1, days + len(rows)
    print("DONE files %d days %d refused %d" % (files, days, refused))
    return 2 if refused else 0


if __name__ == "__main__":
    sys.exit(main(fetch.fx.http_get))
