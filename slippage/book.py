"""Binance USD-M snapshot/diff alignment and conservative depth coverage."""

from .model import BookView, Unavailable, integer, levels


class LocalBook:
    def __init__(self, snapshot: BookView, depth_limit: int):
        if not snapshot.bids or not snapshot.asks:
            raise Unavailable("empty_book")
        self.bids = dict(snapshot.bids)
        self.asks = dict(snapshot.asks)
        self.bid_floor = min(self.bids)
        self.ask_ceiling = max(self.asks)
        self.last_id = snapshot.update_id
        self.event_ms = snapshot.event_ms
        self.receipt_ms = snapshot.receipt_ms
        self.receipt_monotonic = snapshot.receipt_monotonic
        self.depth_limit = depth_limit
        self.synchronized = False

    def apply(
        self, event: dict, symbol: str, receipt_ms: int, monotonic: float
    ) -> bool:
        try:
            if (
                event["e"] != "depthUpdate"
                or event["s"] != symbol
                or event.get("st", 1) != 1
            ):
                raise Unavailable("wrong_stream")
            first, final, previous = (integer(event[k]) for k in ("U", "u", "pu"))
            event_ms = integer(event["E"])
            if first > final or previous > final:
                raise Unavailable("malformed_sequence")
            bids = levels(event["b"], bids=True, snapshot=False)
            asks = levels(event["a"], bids=False, snapshot=False)
            if final < self.last_id or (self.synchronized and final == self.last_id):
                return False
            if not self.synchronized:
                if not first <= self.last_id <= final:
                    raise Unavailable("snapshot_alignment_gap")
            elif previous != self.last_id:
                raise Unavailable("sequence_gap")
            # Only the snapshot's fully known price interval is trustworthy.
            # Never add sparse deep updates beyond either coverage boundary.
            for updates, target, boundary, is_bid in (
                (bids, self.bids, self.bid_floor, True),
                (asks, self.asks, self.ask_ceiling, False),
            ):
                for price, quantity in updates:
                    if (is_bid and price < boundary) or (
                        not is_bid and price > boundary
                    ):
                        continue
                    if quantity == 0:
                        target.pop(price, None)
                    else:
                        target[price] = quantity
                if len(target) > self.depth_limit * 2:
                    raise Unavailable("coverage_capacity_resync")
            if not self.bids or not self.asks:
                raise Unavailable("coverage_exhausted")
            if max(self.bids) >= self.ask_ceiling or min(self.asks) <= self.bid_floor:
                raise Unavailable("coverage_movement_resync")
            if max(self.bids) >= min(self.asks):
                raise Unavailable("crossed_book")
            self.last_id, self.event_ms = final, event_ms
            self.receipt_ms, self.receipt_monotonic = receipt_ms, monotonic
            self.synchronized = True
            return True
        except (KeyError, TypeError, Unavailable) as exc:
            self.synchronized = False
            if isinstance(exc, Unavailable):
                raise
            raise Unavailable("malformed_delta") from None

    def view(self) -> BookView:
        return BookView(
            tuple(sorted(self.bids.items(), reverse=True)[: self.depth_limit]),
            tuple(sorted(self.asks.items())[: self.depth_limit]),
            self.last_id,
            self.event_ms,
            self.receipt_ms,
            self.receipt_monotonic,
            "websocket",
            self.synchronized,
        )
