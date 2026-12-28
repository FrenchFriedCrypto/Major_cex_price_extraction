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
        # A thin market may have fewer than depth_limit levels to begin with.
        self.low_bids = len(self.bids) // 4
        self.low_asks = len(self.asks) // 4
        self.high_levels = (7 * depth_limit + 3) // 4
        self.last_id = snapshot.update_id
        self.event_ms = snapshot.event_ms
        self.receipt_ms = snapshot.receipt_ms
        self.receipt_monotonic = snapshot.receipt_monotonic
        self.depth_limit = depth_limit
        self.synchronized = False

    def needs_refresh(self) -> bool:
        """Leave room before one side empties or reaches the 2x safety cap."""
        return (
            len(self.bids) <= self.low_bids
            or len(self.asks) <= self.low_asks
            or max(len(self.bids), len(self.asks)) >= self.high_levels
        )

    def refreshed(self, snapshot: BookView, symbol: str, events) -> "LocalBook":
        """Replay the buffered stream into an independent, equally current book."""
        candidate = LocalBook(snapshot, self.depth_limit)
        for change, receipt_ms, received in events:
            candidate.apply(change, symbol, receipt_ms, received)
        if not candidate.synchronized or candidate.last_id != self.last_id:
            raise Unavailable("refresh_alignment_gap")
        # At the same update ID both books must agree wherever both have
        # complete coverage. The snapshot may legitimately reach farther.
        floor = max(self.bid_floor, candidate.bid_floor)
        ceiling = min(self.ask_ceiling, candidate.ask_ceiling)
        if (
            {p: q for p, q in self.bids.items() if p >= floor}
            != {p: q for p, q in candidate.bids.items() if p >= floor}
            or {p: q for p, q in self.asks.items() if p <= ceiling}
            != {p: q for p, q in candidate.asks.items() if p <= ceiling}
        ):
            raise Unavailable("refresh_depth_mismatch")
        return candidate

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
