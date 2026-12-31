"""Card ranking. Idle-first groups: fewest in flight, then earliest last end, then random.
Probe groups: see rank_probe."""

from __future__ import annotations

import math
import random
from collections.abc import Mapping

from idle_router.probe import ProbeResult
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


# -- probe groups: rank by backend backlog ------------------------------------------------------------


def _probe_key(
    card: str, state: CardState, probes: Mapping[str, ProbeResult], last_assigned: Mapping[str, float]
) -> tuple[int, float, float]:
    probe = probes.get(card)
    tier = 0 if probe is not None and probe.ok else 1
    backend = probe.load if tier == 0 and probe is not None and probe.load is not None else 0.0
    return (tier, state.in_flight + backend, last_assigned.get(card, -math.inf))


def rank_probe(
    states: Mapping[str, CardState], probes: Mapping[str, ProbeResult], last_assigned: Mapping[str, float]
) -> list[str]:
    """Cards tied for best: answered-and-ready first, then smallest backlog + in flight, then least recently
    assigned (never = first). Input order is kept."""
    if not states:
        return []
    keys = {card: _probe_key(card, s, probes, last_assigned) for card, s in states.items()}
    best = min(keys.values())
    return [card for card, key in keys.items() if key == best]


def choose_probe(
    states: Mapping[str, CardState],
    probes: Mapping[str, ProbeResult],
    last_assigned: Mapping[str, float],
    rng: random.Random,
) -> str:
    return rng.choice(rank_probe(states, probes, last_assigned))
