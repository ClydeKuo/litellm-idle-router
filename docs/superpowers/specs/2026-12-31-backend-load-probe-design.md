# Backend load probe: pick the card with the smallest backend queue

Status: approved 2026-12-31 · Target version: 0.2.0 · LiteLLM 1.113.3

## Why

Some backends run **asynchronous jobs**: `POST /v1/videos` returns in ~0.1 s with `status: queued`, and the
job then runs on that card for minutes. The gateway (and so this plugin) only sees the 0.1 s submit; the
card's real backlog is invisible. With the current random/idle-first pick, a burst of submissions can stack
on one card while another sits empty. Sending each job to the card with the smallest backlog
shortens both the average and the worst-case wait when submissions come in bursts.

These backends often report their own backlog on a cheap HTTP endpoint (e.g. a `/health` JSON with
`queued` and `running` counts). The plugin should ask them.

## Goals

- For **probe-enabled groups**, a new (non-bound) request goes to the card with the smallest
  `backend backlog + requests this plugin has sent there that are not answered yet`.
- Ties → the card this plugin assigned a new request to least recently (never = earliest) → random.
- Generic: the probe path, the JSON fields to sum and the readiness field are configuration. Nothing in the
  repository names a specific backend product.
- Requests bound to an existing object (`reason=bound`, added in 0.1.1) are never probed or re-picked.

## Non-goals

- Weighting jobs by size/duration (jobs are assumed roughly equal; counting jobs is enough).
- Different probe settings per group (one probe configuration, applied to every probe-enabled group).
- Auth headers for the probe endpoint (the target endpoint needs none; can be added later).
- Background polling, Prometheus scraping.
- Changing behaviour for groups that are not probe-enabled (chat groups keep the 0.1.x idle-first rule).

## Anti-goals (would be a failure even if it "works")

- A probe problem fails or noticeably delays a submission: worst case adds the probe timeout (default 0.5 s)
  once per pick, then falls back.
- Status/content/download requests get re-routed (must stay `bound` pass-through).
- Product names, hosts or other deployment details end up in the public repository.

## Approaches considered

| | How | Trade-off | |
|---|---|---|---|
| **A. Probe at pick time** | On each new request in a probe group, query every candidate's probe URL in parallel (timeout 0.5 s), then rank | Always fresh; no traffic when idle; adds a few ms per submit | **Chosen** (by the user) |
| B. Background poller | Poll every card every ~1 s, rank from the cache plus "picks since last poll" | No added latency, but up to 1 s stale (needs compensation logic) and constant traffic | Rejected |
| C. Prometheus / `/metrics` | Rank from scraped gauges | Nothing scrapes them today; seconds of lag | Rejected |

## Design

### Configuration (environment variables, read once like the existing ones)

| Variable | Default | Meaning |
|---|---|---|
| `IDLE_ROUTER_PROBE_GROUPS` | empty | Comma list of model groups that use the probe. A probe group is routed by the plugin even if it is not in `IDLE_ROUTER_GROUPS`. |
| `IDLE_ROUTER_PROBE_PATH` | `/health` | Path appended to the **origin** (scheme://host:port) of each deployment's `litellm_params.api_base`. E.g. `http://h:8000/v1` → `http://h:8000/health`. |
| `IDLE_ROUTER_PROBE_LOAD_FIELDS` | empty (required when probe groups are set) | Comma list of top-level JSON number fields to sum, e.g. `queued,running`. |
| `IDLE_ROUTER_PROBE_READY_FIELD` | empty | Optional top-level boolean field; `false` marks the card not ready. |
| `IDLE_ROUTER_PROBE_TIMEOUT_SECONDS` | `0.5` | Per-request timeout; all cards are probed in parallel. |

Invalid/missing load fields with probe groups set → warning at startup, probe disabled (groups fall back to
idle-first). Same tolerant parsing style as `settings.py`.

### Pick, for a probe group

1. Same early exits as today, in this order: group not enabled → pass; `bound` → pass; ≤1 candidate →
   `single`; pinned session → `pinned`; failed cards excluded.
2. Probe all remaining candidates concurrently (one shared `httpx.AsyncClient`, created lazily on the event
   loop; `httpx` ships with LiteLLM, so no new dependency). Proxy env vars must not apply
   (`trust_env=False`): the backends are on the local network.
3. **After** the probes return, take the store snapshot (so picks that finished while we were awaiting are
   counted), then rank each card by:
   1. tier: probed OK and ready → 0; probe failed / timed out / bad JSON / `ready == false` → 1;
   2. `load = sum(load fields) + in_flight` (in_flight from the existing store; for tier 1 use in_flight only);
   3. `last_assigned` (time of this plugin's last `picked` for that card; never = earliest);
   4. random.
   Between the snapshot and the acquire there is no `await` (same invariant as today).
4. Acquire as today, record `last_assigned[group][card] = now`, log `reason=picked_probe` (or
   `reason=picked_probe_blind` when no card is in tier 0, see the decisions below).

The brief double count (job already visible in the backend's queue while its submit response is still on the
way back) is accepted: it errs towards spreading.

**Decisions from the review (design author's calls):**

- **One ranking path.** When no card is in tier 0 (every probe failed or reported not ready), the same
  ranking still applies: everyone is tier 1, so it reduces to `in_flight` → `last_assigned` → random. It
  does **not** fall back to the 0.1.x `last_end` rule, because for async jobs `last_end` only marks when the
  0.1 s submit returned. Log reason: `picked_probe` when at least one card is tier 0, `picked_probe_blind`
  when none is.
- **Malformed replies count as a failed probe.** A configured load field that is missing, not a number
  (booleans are not numbers), or negative → probe failed (tier 1), with the reason in the log and `/status`.
  Rationale: a misconfiguration should be loud, not silently undercount a busy card. A configured ready field
  that is **absent** → treated as ready (the backend just doesn't report it); present but not a boolean →
  probe failed. Non-JSON / non-object body / HTTP status ≠ 200 / timeout / connection error → probe failed.
- **`last_assigned` is set on every pick the plugin makes for a probe group** (`picked_probe`,
  `picked_probe_blind`, `same_session`, and a retry that lands on another card), not on pass-throughs
  (`bound`, `pinned`, `single`).

### Session memory

Probe groups normally have no session id (video submissions carry none). If one is present, keep today's
behaviour (pins and the 120 s same-session memory win over the probe).

### Visibility

- Log line for probe picks: `cards=card-a:3+0/ok card-b:1+1/ok card-c:-/fail` (backend load + in_flight /
  probe state).
- `/status`: per probe-group card, the last probe result (`backend_load`, `ready`, `probe_error`,
  `probed_age_s`) and `last_assigned` alongside the existing counters.

### Where the code goes

- `settings.py`: new fields + parsing.
- New `idle_router/probe.py`: build URL from api_base, fetch, parse → `ProbeResult(load|None, ready, error)`.
- `selector.py`: ranking that accepts optional probe results (pure function, unit-testable).
- `handler.py`: probe-group branch in `async_filter_deployments`; `last_assigned` bookkeeping.
- `status_server.py`: extra fields.

## Testing

- Unit: URL building (with/without `/v1`, trailing slash, https), parsing (missing field, non-number,
  ready false, bad JSON), ranking tiers/ties, settings parsing, fallback when all probes fail, bound/pinned
  never probe.
- Fake backend: `GET /health` returning configurable `queued` / `running` / `ready`
  (set via `/_control`), optional delay and failure modes; the fake video job can optionally stay
  "in progress" for N seconds and count itself in `/health`.
- E2E (real LiteLLM proxy, video group probe-enabled):
  1. loads 3/0 → submit goes to the empty card;
  2. 4 simultaneous submits to 2 empty cards → 2 + 2, never 4 + 0;
  3. one card's probe down → submits avoid it; all probes down → submits still succeed (fallback);
  4. probe slower than the timeout → submit still succeeds within timeout + normal latency;
  5. status/content still reach the creating card (existing test keeps passing);
  6. chat group behaviour unchanged (existing suite).
- Keep the test guard that refuses to run against a real database.

## Rollout (on the gateway, outside this repository)

1. Release 0.2.0; install pinned to the commit on the gateway venv.
2. Try on a temporary proxy port (no database, separate Redis) against the real video cards with tiny jobs.
3. Set `IDLE_ROUTER_PROBE_GROUPS=<video group>`, the probe fields, keep `IDLE_ROUTER_GROUPS=<chat group>`;
   restart the gateway at a moment with nothing in flight.

## Left to the builder

- Exact log wording and `/status` JSON shape (keep it consistent with the existing fields).
- Whether `last_assigned` lives in the store or the handler.
- Verify (probe or test) that the deployment dicts passed to `async_filter_deployments` carry
  `litellm_params.api_base`; if not, look it up from the router by deployment id.
