"""Pick the card that has been idle the longest: fewest in flight, then earliest last end, then random."""

from __future__ import annotations

import math
import random
from collections.abc import Mapping

from idle_router.store import CardState


def _key(state: CardState) -> tuple[int, float]:
    return (state.in_flight, -math.inf if state.last_end is None else state.last_end)


def rank(states: Mapping[str, CardState]) -> list[str]:
    """The cards tied for idlest, in input order."""
    if not states:
        return []
    best = min(_key(s) for s in states.values())
    return [card for card, s in states.items() if _key(s) == best]


def choose(states: Mapping[str, CardState], rng: random.Random) -> str:
    return rng.choice(rank(states))
