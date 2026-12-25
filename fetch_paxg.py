"""PAXG's hourly bars from Binance's public archive, 2022-01-01 to 2026-04-16: 67 files, each against its published SHA-256.

    python3 -B fetch_paxg.py <a folder that does not exist yet>

All files as they were sent, or none. The log holds file names, checksums, dates and counts only.
"""
import os
import sys
import time

import check_gold as cg                    # sets both modules below to one-hour bars; its gate looks at every address
import bitfinex as fx
import fetch


def main(argv, http, sleep=time.sleep):
    kept, ask = {}, cg.gate(http)

    def keep(url):
        status, body = ask(url)
        kept[url.rsplit("/", 1)[1]] = body               # asked twice: the last answer stays, and only a good one ends the asking
        return status, body
    try:
        pieces = fetch.pieces(*cg.SPAN)
        rows, sources = fetch.coin_rows(keep, "PAXGUSDT", pieces, sleep)
        os.makedirs(argv[0])
        for name, body in kept.items():
            with open(os.path.join(argv[0], name), "wb") as fh:
                fh.write(body)
    except fx.Refused as e:
        print("REFUSED: %s" % e)
        return 2
    except Exception as e:                 # its words might hold a price
        print("STOPPED: %s" % type(e).__name__)
        return 2
    for s in sources:
        print("FILE %s %s %s" % (s["zip"], s["sha256"], s["published_checksum"]))
    print("PAXG bars %d of %d, %s to %s" % (len(rows), (pieces[-1][3] - pieces[0][2]) // cg.HOUR, fx.iso(rows[0][0]), fx.iso(rows[-1][0])))
    print("DONE")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], fx.http_get))
