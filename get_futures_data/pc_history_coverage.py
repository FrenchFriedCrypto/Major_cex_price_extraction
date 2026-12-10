"""PC archive receipts used only to defer background collection on the VM."""

from dataclasses import replace
import hashlib
import json
import logging
import re

from collector_config import NATIVE_INTERVALS
from futures_common import floor_to_candle_boundary


RECEIPT = "metadata/pc-history.json"


def checksum(series):
    return hashlib.sha256(json.dumps(series, ensure_ascii=True, separators=(",", ":"),
                                     sort_keys=True).encode()).hexdigest()


def load_ranges(document):
    series = document["series"]
    if (document["version"] != 1 or not re.fullmatch("[0-9a-f]{32}", document["baseline"])
            or document["sha256"] != checksum(series)):
        raise ValueError("invalid PC history receipt")
    result = {}
    for item in series:
        key = item["exchange"], item["symbol"], item["interval"]
        listing = item["listing_ms"]
        if (key in result or not isinstance(key[1], str) or not key[1]
                or key[2] not in NATIVE_INTERVALS.get(key[0], ())
                or (listing is not None and type(listing) is not int)
                or type(item["delisted"]) is not bool
                or type(item["first_verified_end_ms"]) is not int):
            raise ValueError("invalid PC history series")
        previous = -1
        for a, b in item["ranges"]:
            if (type(a) is not int or type(b) is not int or not previous <= a < b
                    or a < 0 or any(floor_to_candle_boundary(key[2], t) != t for t in (a, b))):
                raise ValueError("invalid PC history range")
            previous = b
        result[key] = item
    return result


class PcHistory:
    def __init__(self, root):
        self.path = root / RECEIPT
        self.stamp = None
        self.next_check = 0
        self.series = {}

    def refresh(self, now):
        if now < self.next_check:
            return False
        self.next_check = now + 10000
        try:
            st = self.path.stat()
            stamp = st.st_ino, st.st_size, st.st_mtime_ns
            if stamp == self.stamp:
                return False
            self.series = load_ranges(json.loads(self.path.read_bytes()))
            self.stamp = stamp
            return True
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError, TypeError, OverflowError) as exc:
            logging.getLogger(__name__).warning("Ignoring invalid PC history receipt: %s", exc)
        changed = bool(self.series)
        self.stamp, self.series = None, {}
        return changed

    def ranges_for(self, market, interval):
        item = self.series.get((market["exchange"], market["symbol"], interval))
        if not item or market["lifecycle"] != 1 or market["prior_symbol"]:
            return ()
        declared, live = item["listing_ms"], market["listing_ms"]
        if declared is not None and live is not None and declared != live:
            return ()
        if live is not None and live >= item["first_verified_end_ms"]:
            return ()
        exact_listing = declared is not None and declared == live
        if (item["delisted"] or market["native_id"] != market["symbol"]) and not exact_listing:
            return ()
        return item["ranges"]


def mark_pc_gaps(gaps, spans):
    """Split solely at exact PC candle boundaries, retaining every VM gap."""
    index = 0
    for gap in gaps:
        cursor = gap.start_ms
        while index < len(spans) and spans[index][1] <= cursor:
            index += 1
        while index < len(spans) and spans[index][0] < gap.end_ms:
            a, b = spans[index]
            if cursor < a:
                yield replace(gap, start_ms=cursor, end_ms=a, pc_backed=False)
            cursor = max(cursor, a)
            end = min(b, gap.end_ms)
            yield replace(gap, start_ms=cursor, end_ms=end, pc_backed=True)
            cursor = end
            if b > end:
                break
            index += 1
        if cursor < gap.end_ms:
            yield replace(gap, start_ms=cursor, pc_backed=False)
