"""In-flight bookkeeping: which attempts are running on which card, and when each card last finished.

All methods are synchronous and do no IO; they are called from the event loop thread, so an
acquire made right after a snapshot is seen by the next request (no await in between).
"""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from typing import Protocol


@dataclass(frozen=True)
class CardState:
    in_flight: int
    last_end: float | None
    slots: tuple[tuple[str, float], ...]  # (call_id, started)


class InFlightStore(Protocol):
    def acquire(self, group: str, card: str, call_id: str, now: float) -> None: ...
    def release(self, group: str, card: str, call_id: str, now: float) -> bool: ...
    def release_call(self, call_id: str, now: float) -> int: ...
    def release_card(self, card: str, call_id: str, now: float) -> int: ...
    def snapshot(self, group: str, cards: Iterable[str], now: float) -> dict[str, CardState]: ...
    def dump(self, now: float) -> dict[str, dict[str, CardState]]: ...


@dataclass
class _Card:
    slots: dict[str, float] = field(default_factory=dict)  # call_id -> started
    last_end: float | None = None


ExpireHook = Callable[[str, str, str, float], None]  # group, card, call_id, age


class MemoryInFlightStore:
    def __init__(self, stale_seconds: float, on_expire: ExpireHook | None = None) -> None:
        self.stale_seconds = stale_seconds
        self.on_expire = on_expire
        self._groups: dict[str, dict[str, _Card]] = {}
        self._calls: dict[str, set[tuple[str, str]]] = {}  # call_id -> {(group, card)}

    def _card(self, group: str, card: str) -> _Card:
        return self._groups.setdefault(group, {}).setdefault(card, _Card())

    def acquire(self, group: str, card: str, call_id: str, now: float) -> None:
        state = self._card(group, card)
        if call_id in state.slots:
            return
        state.slots[call_id] = now
        self._calls.setdefault(call_id, set()).add((group, card))

    def release(self, group: str, card: str, call_id: str, now: float) -> bool:
        state = self._groups.get(group, {}).get(card)
        if state is None or call_id not in state.slots:
            return False
        del state.slots[call_id]
        state.last_end = now if state.last_end is None else max(state.last_end, now)
        owners = self._calls.get(call_id)
        if owners is not None:
            owners.discard((group, card))
            if not owners:
                del self._calls[call_id]
        return True

    def release_call(self, call_id: str, now: float) -> int:
        return sum(self.release(group, card, call_id, now) for group, card in list(self._calls.get(call_id, ())))

    def release_card(self, card: str, call_id: str, now: float) -> int:
        """Release this call's slot on ``card`` in whatever group it was acquired under."""
        owners = [(g, c) for g, c in list(self._calls.get(call_id, ())) if c == card]
        return sum(self.release(group, c, call_id, now) for group, c in owners)

    def _expire(self, group: str, card: str, state: _Card, now: float) -> None:
        for call_id, started in list(state.slots.items()):
            age = now - started
            if age > self.stale_seconds:
                self.release(group, card, call_id, started + self.stale_seconds)
                if self.on_expire is not None:
                    self.on_expire(group, card, call_id, age)

    def _state(self, group: str, card: str, now: float) -> CardState:
        state = self._card(group, card)
        self._expire(group, card, state, now)
        return CardState(len(state.slots), state.last_end, tuple(state.slots.items()))

    def snapshot(self, group: str, cards: Iterable[str], now: float) -> dict[str, CardState]:
        return {card: self._state(group, card, now) for card in cards}

    def dump(self, now: float) -> dict[str, dict[str, CardState]]:
        return {
            group: {card: self._state(group, card, now) for card in list(cards)}
            for group, cards in list(self._groups.items())
        }
