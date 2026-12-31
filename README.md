# litellm-idle-router

English | [简体中文](README.zh-CN.md)

A [LiteLLM](https://github.com/BerriAI/litellm) proxy callback for model groups whose deployments ("cards") can each serve **only one request at a time**. Instead of picking a card at random, it sends each **new session** to the card that has been **idle the longest**. Sessions already pinned by session affinity are left alone.

**Tested with: LiteLLM `1.113.3` (proxy, `--num_workers 1`), Python 3.12.** Other versions are untested.

## How a card is picked

For a new session (or a request without a session ID), the plugin compares the candidates LiteLLM has already filtered, in this order:

1. Requests in flight (sent to the card and not finished yet, including ones queued at the backend): fewer wins.
2. When the card's last request finished: earlier wins; a card never used counts as earliest.
3. Still tied: pick one at random.

Other behavior:

- **Pinned sessions pass through.** The plugin first calls LiteLLM's built-in session-affinity check (read-only). If that check finds a pinned card, the plugin returns it unchanged. The plugin never reads, writes or deletes pin records; LiteLLM still writes them (including re-pins from `session_affinity_repin_on_failover`).
- **Requests tied to an existing object pass through.** Video status/content/delete (`video_id`), Responses API continuations (`previous_response_id`), and requests carrying `response_id`, `file_id`, `batch_id` or `container_id` refer to something that lives on one deployment. LiteLLM routes them back to it using the id, so the plugin returns the candidates unchanged (`reason=bound`).
- **Concurrent requests of the same new session go to the same card.** LiteLLM writes the pin only right before the request is sent, so the plugin remembers the card it just picked for each session (keyed by caller key + session ID), for 120 seconds by default.
- **Retries avoid cards that failed.** Cards that already failed during this request are excluded.
- Every request to an enabled group is counted, including requests of pinned sessions.
- On any internal error the plugin logs one line with `reason=error_fallback` and returns the candidate list unchanged, so LiteLLM's default logic takes over. A plugin failure never fails a request.

## Install

No LiteLLM source changes and no extra dependencies: the package declares no dependencies, so installing it never changes the LiteLLM version on your gateway. Use either option:

```bash
# 1) Install into the gateway's Python environment
pip install "git+https://github.com/ClydeKuo/litellm-idle-router.git"

# 2) Or skip installing and put the repo on PYTHONPATH
export PYTHONPATH=/path/to/litellm-idle-router:$PYTHONPATH
```

`config.yaml`:

```yaml
litellm_settings:
  callbacks: ["idle_router.proxy_handler_instance"]
  num_retries: 2

router_settings:
  routing_strategy: simple-shuffle            # keep simple-shuffle: the plugin narrows candidates to 1, so shuffle can only pick that one
  optional_pre_call_checks: ["session_affinity"]
  session_affinity_repin_on_failover: true
  # redis_host / redis_port ... (pin records live in Redis)
```

Do not combine it with `router.set_custom_routing_strategy` / `CustomRoutingStrategyBase`, `usage-based-routing` (v1) or `least-busy`.

Enable the plugin for your model group(s) before starting the proxy:

```bash
export IDLE_ROUTER_GROUPS=gpu-pool      # comma-separated model_name values from config.yaml
```

## Configuration (environment variables)

| Variable | Default | Description |
|---|---|---|
| `IDLE_ROUTER_GROUPS` | empty | **Required.** Model groups the plugin handles, comma-separated, e.g. `gpu-pool`. Other groups pass through untouched. When empty the plugin routes nothing and logs a WARNING at startup. |
| `IDLE_ROUTER_STALE_SECONDS` | `3600` | A single in-flight count older than this expires automatically (safety net; not needed normally). |
| `IDLE_ROUTER_SESSION_MEMORY_SECONDS` | `120` | How long a new session keeps following the card just picked for it. |
| `IDLE_ROUTER_LOG_LEVEL` | `INFO` | Plugin log level (logger name `idle_router`, written to stderr). |
| `IDLE_ROUTER_STATUS_PORT` | unset = off | Port of the read-only status endpoint. |
| `IDLE_ROUTER_STATUS_HOST` | `127.0.0.1` | Listen address of the status endpoint. |

`IDLE_ROUTER_TEST_RAISE=1` is for tests only: it makes the plugin raise internally to exercise the fallback.

## Backend load probe (asynchronous job backends)

Some backends answer a submit in a fraction of a second and then run the job for minutes (e.g. `POST /v1/videos`
returns `queued`). The gateway never sees that work, so in-flight counts cannot balance it. If the backend
reports its own backlog on an HTTP endpoint, the plugin can ask it instead.

For a **probe group**, each new request (not `bound`, not pinned) probes every candidate in parallel and goes to
the best card by, in order:

1. answered and ready (a failed probe, a malformed reply or `ready: false` puts the card last);
2. smallest `sum of the load fields + this plugin's unanswered requests to that card`;
3. least recently assigned by the plugin (never assigned = first);
4. random.

| Variable | Default | Description |
|---|---|---|
| `IDLE_ROUTER_PROBE_GROUPS` | empty | Model groups routed by backend load, comma-separated. They do not need to be in `IDLE_ROUTER_GROUPS`. |
| `IDLE_ROUTER_PROBE_LOAD_FIELDS` | empty | **Required with probe groups.** Top-level JSON number fields to sum, e.g. `queued,running`. If empty, probing is disabled and the probe groups use the idle-first rule (WARNING at startup). |
| `IDLE_ROUTER_PROBE_PATH` | `/health` | Appended to the origin of each deployment's `api_base`: `http://h:8000/v1` → `http://h:8000/health`. |
| `IDLE_ROUTER_PROBE_READY_FIELD` | unset | Optional top-level boolean; `false` marks the card not ready. Absent in a reply = ready. |
| `IDLE_ROUTER_PROBE_TIMEOUT_SECONDS` | `0.5` | Total time allowed for one probe, connect to last byte (all cards are probed in parallel). |

Example: with `IDLE_ROUTER_PROBE_GROUPS=video` and `IDLE_ROUTER_PROBE_LOAD_FIELDS=queued,running`,
a reply `{"queued": 1, "running": 1, "ready": true}` counts as a backlog of 2.

A missing, non-numeric (booleans, NaN and Infinity included) or negative load field, a non-boolean ready field, a non-JSON body, an
HTTP status other than 200, a timeout or a connection error count as a failed probe; the reason appears in the log
and on `/status`. Probe requests ignore proxy environment variables. A probe problem never fails a request: at worst
it adds one probe timeout.

## Logs

Every pick for an enabled group logs one INFO line:

```
idle_router group=gpu-pool session=1f3a9c2e reason=picked chosen=card-4 cards=card-1:1/never card-2:0/35.2s card-3:1/0.4s card-4:0/310.0s card-5:2/1.1s
```

- `session`: first 8 characters of the session ID; `-` when there is none.
- `cards`: `in_flight/idle_seconds` for each candidate; `never` means the card has not finished a request since the gateway started.
- `reason`:
  - `picked`: chosen by the plugin;
  - `pinned`: already pinned, passed through;
  - `picked_probe`: probe group, picked by backend load;
  - `picked_probe_blind`: probe group, no card answered usably, picked by in flight / least recently assigned;
  - `bound`: tied to an existing object (video job, stored response, ...); handed back to LiteLLM unchanged, the field name is logged;
  - `same_session`: a new session following the card just picked for it;
  - `single`: only one candidate left;
  - `all_failed`: every candidate already failed in this request; handed back to LiteLLM unchanged;
  - `error_fallback`: plugin error, candidates returned unchanged.

## Read-only status endpoint

With `IDLE_ROUTER_STATUS_PORT` set, the gateway starts a minimal HTTP server (standard library only) in the same process and event loop:

```bash
curl -s http://127.0.0.1:9101/status
```

```json
{"version": "0.2.0", "groups": {"gpu-pool": {
  "card-1": {"in_flight": 1, "slots": [{"call_id": "…", "age_s": 3.2}], "last_end_unix": 1798000000.1, "idle_s": null},
  "card-2": {"in_flight": 0, "slots": [], "last_end_unix": 1798000010.5, "idle_s": 35.2}}}}
```

- The endpoint has **no authentication** and listens on 127.0.0.1 by default. Do not expose it outside the gateway host.
- Only `GET /status` is supported.
- Cards of probe groups also show the last probe (`backend_load`, `ready`, `probe_error`, `probed_age_s`) and `last_assigned_age_s`.
- If the port is taken, the plugin logs one ERROR and the gateway keeps running.

## How counts are kept accurate

Which callbacks fire, and when, was measured on 1.113.3; see [`docs/probe-results.md`](docs/probe-results.md).

- **+1**: the slot is taken the moment the plugin picks a card, with no `await` between pick and take, so a new session arriving in the same millisecond always sees the previous one. `async_pre_call_deployment_hook` also records every request to an enabled group (idempotent).
- **−1**: per-attempt success/failure deployment hooks, `async_log_success_event`, `async_log_failure_event`, `async_log_failed_attempt`, and the `finally` of the streaming wrapper (`async_post_call_streaming_iterator_hook`). Measured: when a `/v1/messages` stream is cut off mid-way, **only** the streaming wrapper sees the end.
- Counts are keyed by request ID + card, so releasing twice is safe. When a retry moves to another card, the old card is released and the new one counted.
- Safety net: a single count older than `IDLE_ROUTER_STALE_SECONDS` expires and logs a WARNING.

## Known limitations

- State lives in process memory, so only a **single worker** (`--num_workers 1`) is supported. After a gateway restart all counts are cleared and all cards look equally idle (random pick); pin records are in Redis and survive.
- Measured: the plugin sits before LiteLLM's `DeploymentAffinityCheck` in `litellm.callbacks`, so the plugin runs the affinity check itself to detect pinned sessions. This does not depend on callback order.
- Same-session memory lasts only 120 seconds; after that LiteLLM's pin record is the sole source of truth.
- **The streaming wrapper applies to all groups**:
  - To catch `/v1/messages` streams cut off mid-way, the plugin overrides `async_post_call_streaming_iterator_hook`. Once any callback overrides this hook, LiteLLM sends **all** streaming requests (including groups not enabled) through its full streaming path instead of the fast path.
  - The full path keeps emitted chunks for accounting, and success logging moves to a background task.
  - Bytes received by clients are unchanged and the plugin does not change card selection for those requests. The cost is some extra memory and CPU.
- **Asynchronous job APIs (e.g. video generation)**: the plugin only sees the submit request; the job itself runs on the backend afterwards. With the group in `IDLE_ROUTER_GROUPS` only, enabling it is safe (status/content pass through as `bound`) but does not balance by generation load: make it a probe group instead (see "Backend load probe").
- **Client disconnects while its request is queued**: LiteLLM does not withdraw a request already sent to the backend; it stays queued on that card until the card gets to it (and the backend notices the client is gone). Until then it is honestly counted as in flight; afterwards it is released immediately, without waiting for the stale timeout.

## Tests

Requirements: Python 3.12, `litellm[proxy]==1.113.3`, and `redis-server` / `redis-cli` on PATH.

```bash
python3 -m venv .venv && .venv/bin/pip install -e '.[test]'   # installs litellm[proxy]==1.113.3
./run_tests.sh            # unit tests + end-to-end acceptance, about 2 minutes
```

- If you already have an environment with LiteLLM, point to its interpreter with `IDLE_ROUTER_PYTHON=/path/to/python ./run_tests.sh`.
- `IDLE_ROUTER_KEEP_LOGS=1` keeps each test case's proxy log.

The end-to-end tests (`tests/e2e/`) start an isolated environment on 127.0.0.1 for every test case: a temporary Redis, 5 fake cards, 2 fake cards in a group that is not enabled, and a real LiteLLM proxy. The fake cards:

- serve one request at a time and queue the rest;
- support `/v1/chat/completions` and `/v1/responses`, streaming and non-streaming (LiteLLM turns `/v1/messages` into a backend `/v1/responses` call);
- can be told, via directives in the message, how long to take, to return 5xx, to hang, or to drop the connection mid-way.

The test config uses a typical setup for this plugin (session_affinity, repin_on_failover, `num_retries: 2`, simple-shuffle, `allowed_fails: 1`) with two differences: background health checks are off and no database is attached.

**Run the tests from a venv that is not inside a LiteLLM gateway project.** LiteLLM calls `load_dotenv()`, which searches upward from the litellm package directory, so a venv inside a gateway project would pick up that project's `.env` and its production `DATABASE_URL`. The harness guards against this (it drops `DATABASE_*` / `DIRECT_URL`, sets `PYTHON_DOTENV_DISABLED=1`, and aborts if the proxy log shows a database connection), but a separate venv is the safe default.

| Acceptance criterion | Test |
|---|---|
| 1 All cards idle: 5 sequential new sessions land on 5 cards | `test_01_sequential_new_sessions_spread` |
| 2 Three cards busy: two new sessions land on the idle cards | `test_02_busy_three_new_two` |
| 3 All busy: fewest in flight / earliest last end | `test_03a_all_busy_fewest_in_flight`, `test_03b_all_busy_equal_earliest_end` |
| 4 Same session stays on its card for 20 rounds and after a restart | `test_04_session_sticky_20_rounds_and_restart` |
| 5 Card down: repin, and new sessions avoid it | `test_05_card_down_repin_and_no_new` |
| 6 Stream disconnect / timeout / 5xx release the count | `test_06a`, `test_06b`, `test_06c`, `test_06d`, `test_06e` (count moves to the retry card) |
| 7 5 simultaneous new sessions land on 5 cards | `test_07_burst_five_new_sessions` |
| 8 Plugin internal error: request still succeeds | `test_08_internal_exception_fallback` |
| 9 Groups not enabled are untouched | `test_09_disabled_group_untouched` |
| Requests tied to an object (video status/content) go back to the card that owns it, with the group enabled | `test_video_status_and_content_go_to_creating_card` |
| Probe group: submit goes to the smallest backlog | `test_submit_goes_to_smallest_backlog` |
| Probe group: simultaneous submits spread | `test_burst_spreads` |
| Probe group: a card whose probe fails is avoided; all probes failing still serves | `test_probe_down_avoided_and_blind_fallback` |
| Probe group: a slow probe is bounded by the timeout | `test_slow_probe_bounded` |
| 10 LiteLLM 1.113.3 | `run_tests.sh` checks the version |

Re-probe callback behavior (recommended before upgrading LiteLLM): `.venv/bin/python -m tests.probe.run_probe`.

## License

[MIT](LICENSE)
