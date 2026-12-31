# Backend Load Probe Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** For probe-enabled model groups, send each new request to the card whose backend reports the smallest backlog (plus this plugin's unanswered requests to it).

**Architecture:** A new pure module `idle_router/probe.py` builds probe URLs from each deployment's `api_base`, fetches them in parallel with one shared `httpx.AsyncClient`, and parses the JSON into `ProbeResult`s. `selector.py` gains a pure ranking over `(tier, load, last_assigned)`. `handler.py` calls the prober in a new branch of `async_filter_deployments`, after the existing early exits, and keeps `last_assigned` per group/card. Everything is configured by environment variables in `settings.py`.

**Tech Stack:** Python 3.12, LiteLLM 1.113.3 (`CustomLogger`), `httpx` (already shipped with LiteLLM, no new dependency), `unittest` / `IsolatedAsyncioTestCase`, aiohttp fake backends for e2e.

**Spec:** `docs/superpowers/specs/2026-12-31-backend-load-probe-design.md`

## Global Constraints

- LiteLLM 1.113.3; `pyproject.toml` keeps `dependencies = []`.
- Nothing in the repository names a specific backend product, host, port or deployment (examples use `queued,running`, `/health`, `http://h:8000/v1`).
- A probe problem never fails a request; worst-case added latency is one probe timeout (default `0.5` s) per pick.
- Requests that are `bound`, `pinned` or `single` are never probed and never set `last_assigned`.
- Groups that are not probe-enabled behave exactly as in 0.1.1 (existing tests must pass unchanged).
- Probe HTTP client: `trust_env=False` (ignore proxy env vars).
- Version after this work: `0.2.0` (`pyproject.toml`, `idle_router/__init__.py`, `idle_router/status_server.py`, README examples, `tests/unit/test_status_server.py`).
- Run unit tests: `.venv/bin/python -m unittest discover -s tests/unit -t .`; full suite: `./run_tests.sh` (uses the repo `.venv`, never a venv inside a gateway project).

## Review Focus

1. A deployment without `litellm_params.api_base` (or an unparsable one) → that card is "probe failed" (tier 1), the pick still succeeds. Test in Task 4.
2. Two new requests whose probes are in flight at the same time → the second one, ranking after its own await, sees the first one's acquire and goes elsewhere. Test in Task 4 (and e2e burst in Task 5).
3. A ready-field / load-field value that is a JSON boolean (`true` is an `int` in Python) → not accepted as a number. Test in Task 2.
4. The prober itself raising (not a single probe failing) → `reason=error_fallback`, candidates returned unchanged. Test in Task 4.
5. A probe group request that carries a pinned session id → no probe call at all. Test in Task 4.

---

### Task 1: Probe settings

**Files:**
- Modify: `idle_router/settings.py`
- Test: `tests/unit/test_settings.py`

**Interfaces:**
- Produces: new `Settings` fields `probe_groups: frozenset[str] = frozenset()`, `probe_path: str = "/health"`, `probe_load_fields: tuple[str, ...] = ()`, `probe_ready_field: str | None = None`, `probe_timeout_seconds: float = 0.5`; property `probe_active -> bool` (true when `probe_groups` and `probe_load_fields` are both non-empty); method `routes(group: str | None) -> bool` (group in `groups` or, when `probe_active`, in `probe_groups`); method `probes(group: str | None) -> bool` (`probe_active` and group in `probe_groups`).
- Env vars: `IDLE_ROUTER_PROBE_GROUPS`, `IDLE_ROUTER_PROBE_PATH`, `IDLE_ROUTER_PROBE_LOAD_FIELDS`, `IDLE_ROUTER_PROBE_READY_FIELD`, `IDLE_ROUTER_PROBE_TIMEOUT_SECONDS` (timeout parsed with the existing `_number`).

- [ ] **Step 1: Write the failing tests**

```python
def test_probe_defaults(self):
    s = Settings.from_env({})
    self.assertEqual((s.probe_groups, s.probe_path, s.probe_load_fields, s.probe_ready_field, s.probe_timeout_seconds),
                     (frozenset(), "/health", (), None, 0.5))
    self.assertFalse(s.probe_active)

def test_probe_parsing(self):
    s = Settings.from_env({"IDLE_ROUTER_GROUPS": "chat", "IDLE_ROUTER_PROBE_GROUPS": " video , ",
                           "IDLE_ROUTER_PROBE_PATH": "/status", "IDLE_ROUTER_PROBE_LOAD_FIELDS": "queued, running",
                           "IDLE_ROUTER_PROBE_READY_FIELD": "ready", "IDLE_ROUTER_PROBE_TIMEOUT_SECONDS": "0.2"})
    self.assertEqual(s.probe_groups, frozenset({"video"}))
    self.assertEqual(s.probe_load_fields, ("queued", "running"))
    self.assertEqual((s.probe_path, s.probe_ready_field, s.probe_timeout_seconds), ("/status", "ready", 0.2))
    self.assertTrue(s.probe_active)
    self.assertTrue(s.routes("video") and s.routes("chat") and s.probes("video"))
    self.assertFalse(s.probes("chat") or s.routes("other"))

def test_probe_groups_without_fields_disabled_with_warning(self):
    with self.assertLogs("idle_router", "WARNING"):
        s = Settings.from_env({"IDLE_ROUTER_PROBE_GROUPS": "video"})
    self.assertFalse(s.probe_active)
    self.assertFalse(s.routes("video"))
```

- [ ] **Step 2: Run to verify they fail**

Run: `.venv/bin/python -m unittest tests.unit.test_settings -v`
Expected: FAIL (`AttributeError: ... probe_groups`)

- [ ] **Step 3: Implement the fields, `probe_active`, `routes`, `probes` and env parsing in `settings.py`**

Path: add a leading `/` if missing. The warning (probe groups set, load fields empty) is logged in `from_env`.

- [ ] **Step 4: Run to verify they pass**

Run: `.venv/bin/python -m unittest tests.unit.test_settings -v` → OK

- [ ] **Step 5: Commit**

```bash
git add idle_router/settings.py tests/unit/test_settings.py
git commit -m "feat(settings): backend load probe settings"
```

---

### Task 2: Probe module (URL, parsing, parallel fetch)

**Files:**
- Create: `idle_router/probe.py`
- Test: `tests/unit/test_probe.py`

**Interfaces:**
- Consumes: `Settings` probe fields (Task 1).
- Produces:
  - `@dataclass(frozen=True) class ProbeResult: load: float | None; ready: bool; error: str | None; probed_at: float` with property `ok -> bool` (`error is None and ready`).
  - `probe_url(api_base: str | None, path: str) -> str | None` — origin (`scheme://host[:port]`) of `api_base` + `path`; `None` if `api_base` is missing or has no scheme/host.
  - `parse_probe(status: int, body: bytes, load_fields: Sequence[str], ready_field: str | None, now: float) -> ProbeResult`.
  - `async def probe_all(client: httpx.AsyncClient, urls: Mapping[str, str | None], settings: Settings, now: float) -> dict[str, ProbeResult]` — one entry per key of `urls`, fetched concurrently (`asyncio.gather`), each with `timeout=settings.probe_timeout_seconds`; never raises for a single card's failure.

Error strings (exact, used in logs/status and asserted by tests): `"no_url"`, `"timeout"`, `"connect"`, `"http_<status>"`, `"bad_json"`, `"not_object"`, `"missing:<field>"`, `"not_number:<field>"`, `"negative:<field>"`, `"ready_not_bool"`. `ready == false` → `ProbeResult(load=<sum>, ready=False, error=None)`.

- [ ] **Step 1: Write the failing tests**

```python
class ProbeUrlTest(unittest.TestCase):
    def test_origin_plus_path(self):
        self.assertEqual(probe_url("http://h:8000/v1", "/health"), "http://h:8000/health")
        self.assertEqual(probe_url("https://h/v1/", "/health"), "https://h/health")
        self.assertEqual(probe_url("http://h:8000", "/health"), "http://h:8000/health")
    def test_unusable(self):
        for base in (None, "", "h:8000/v1", "/v1"):
            self.assertIsNone(probe_url(base, "/health"))

F = ("queued", "running")
class ParseTest(unittest.TestCase):
    def p(self, body, status=200, ready="ready"):
        return parse_probe(status, json.dumps(body).encode() if not isinstance(body, bytes) else body, F, ready, 5.0)
    def test_sum_and_ready(self):
        r = self.p({"queued": 2, "running": 1, "ready": True})
        self.assertEqual((r.load, r.ready, r.error, r.ok), (3, True, None, True))
    def test_not_ready(self):
        r = self.p({"queued": 0, "running": 0, "ready": False})
        self.assertEqual((r.ready, r.error, r.ok), (False, None, False))
    def test_ready_absent_means_ready(self):
        self.assertTrue(self.p({"queued": 0, "running": 0}).ok)
    def test_failures(self):
        cases = [({"queued": 1}, "missing:running"),
                 ({"queued": True, "running": 0}, "not_number:queued"),
                 ({"queued": "1", "running": 0}, "not_number:queued"),
                 ({"queued": -1, "running": 0}, "negative:queued"),
                 ({"queued": 0, "running": 0, "ready": "yes"}, "ready_not_bool"),
                 ([1, 2], "not_object"), (b"<html>", "bad_json")]
        for body, err in cases:
            with self.subTest(err=err):
                r = self.p(body)
                self.assertEqual((r.error, r.ok), (err, False))
    def test_http_status(self):
        self.assertEqual(self.p({}, status=503).error, "http_503")

class ProbeAllTest(unittest.IsolatedAsyncioTestCase):
    async def test_mixed(self):
        def handler(request):
            if request.url.host == "a": return httpx.Response(200, json={"queued": 1, "running": 0})
            if request.url.host == "b": raise httpx.ConnectError("down")
            raise httpx.ReadTimeout("slow")
        settings = Settings(probe_groups=frozenset({"g"}), probe_load_fields=F)
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as c:
            res = await probe_all(c, {"A": "http://a/health", "B": "http://b/health", "C": "http://c/health", "D": None}, settings, 1.0)
        self.assertEqual({k: v.error for k, v in res.items()}, {"A": None, "B": "connect", "C": "timeout", "D": "no_url"})
        self.assertEqual(res["A"].load, 1)
```

- [ ] **Step 2: Run to verify they fail**

Run: `.venv/bin/python -m unittest tests.unit.test_probe -v` → FAIL (`ModuleNotFoundError: idle_router.probe`)

- [ ] **Step 3: Implement `probe.py`**

`urllib.parse.urlsplit` for the origin. Map `httpx.TimeoutException` → `"timeout"`, any other `httpx.HTTPError`/`OSError` → `"connect"`. Reject `bool` explicitly before accepting `int | float`.

- [ ] **Step 4: Run to verify they pass** → OK

- [ ] **Step 5: Commit**

```bash
git add idle_router/probe.py tests/unit/test_probe.py
git commit -m "feat(probe): build probe URLs, parse backend load, fetch in parallel"
```

---

### Task 3: Probe ranking

**Files:**
- Modify: `idle_router/selector.py`
- Test: `tests/unit/test_selector.py`

**Interfaces:**
- Consumes: `CardState` (existing, `store.py`), `ProbeResult` (Task 2).
- Produces: `rank_probe(states: Mapping[str, CardState], probes: Mapping[str, ProbeResult], last_assigned: Mapping[str, float]) -> list[str]` (cards tied for best, input order) and `choose_probe(states, probes, last_assigned, rng: random.Random) -> str`.

Key per card, smallest wins:

```python
tier = 0 if (p := probes.get(card)) is not None and p.ok else 1
load = state.in_flight + (p.load if tier == 0 else 0)
key = (tier, load, last_assigned.get(card, -math.inf))
```

- [ ] **Step 1: Write the failing tests**

```python
def st(n=0): return CardState(in_flight=n, last_end=None, slots=())
def ok(load): return ProbeResult(load=load, ready=True, error=None, probed_at=0.0)
BAD = ProbeResult(load=None, ready=True, error="timeout", probed_at=0.0)
NOT_READY = ProbeResult(load=0, ready=False, error=None, probed_at=0.0)

def test_smallest_backend_load_plus_in_flight(self):
    self.assertEqual(rank_probe({"a": st(0), "b": st(0)}, {"a": ok(3), "b": ok(1)}, {}), ["b"])
    self.assertEqual(rank_probe({"a": st(0), "b": st(2)}, {"a": ok(1), "b": ok(0)}, {}), ["a"])
def test_failed_and_not_ready_go_last(self):
    self.assertEqual(rank_probe({"a": st(0), "b": st(0), "c": st(0)}, {"a": BAD, "b": NOT_READY, "c": ok(9)}, {}), ["c"])
def test_all_failed_uses_in_flight_then_last_assigned(self):
    self.assertEqual(rank_probe({"a": st(1), "b": st(0)}, {"a": BAD, "b": BAD}, {}), ["b"])
    self.assertEqual(rank_probe({"a": st(0), "b": st(0)}, {"a": BAD}, {"a": 5.0, "b": 9.0}), ["a"])
def test_tie_break_last_assigned_never_first(self):
    self.assertEqual(rank_probe({"a": st(), "b": st(), "c": st()}, {k: ok(0) for k in "abc"}, {"a": 1.0, "b": 2.0}), ["c"])
def test_full_tie_random(self):
    picks = {choose_probe({"a": st(), "b": st()}, {"a": ok(0), "b": ok(0)}, {}, random.Random(s)) for s in range(20)}
    self.assertEqual(picks, {"a", "b"})
```

- [ ] **Step 2: Run to verify they fail** → `ImportError: rank_probe`
- [ ] **Step 3: Implement `rank_probe` / `choose_probe` in `selector.py`** (existing `rank`/`choose` unchanged)
- [ ] **Step 4: Run** `.venv/bin/python -m unittest tests.unit.test_selector -v` → OK
- [ ] **Step 5: Commit**

```bash
git add idle_router/selector.py tests/unit/test_selector.py
git commit -m "feat(selector): rank by backend load, in flight, last assigned"
```

---

### Task 4: Handler integration, status, logs

**Files:**
- Modify: `idle_router/handler.py`, `idle_router/status_server.py`
- Test: `tests/unit/test_handler.py` (new class `ProbeFilterTest`), `tests/unit/test_status_server.py`, `tests/unit/helpers.py`

**Interfaces:**
- Consumes: `Settings.routes/probes` (Task 1), `probe_url`, `probe_all`, `ProbeResult` (Task 2), `choose_probe` (Task 3).
- Produces:
  - `IdleRouter.__init__(..., prober: Callable[[Mapping[str, str | None], float], Awaitable[dict[str, ProbeResult]]] | None = None)` — default prober is `probe_all` bound to a lazily created `httpx.AsyncClient(trust_env=False)` (closed in `async_close_proxy`). Tests inject a fake.
  - `IdleRouter.enabled(group)` now returns `settings.routes(group)` (counting hooks therefore count probe groups too).
  - `IdleRouter.last_assigned: dict[str, dict[str, float]]` (group → card → time) and `IdleRouter.last_probes: dict[str, dict[str, ProbeResult]]`.
  - `status_server.render(store, now, probes=None, last_assigned=None)`: for cards present in `probes`, adds `backend_load`, `ready`, `probe_error`, `probed_age_s`; for cards in `last_assigned`, adds `last_assigned_age_s`. Existing keys unchanged.
  - Log reasons: `picked_probe` (some card tier 0), `picked_probe_blind` (none); card description per card: `<card>:<backend load or ->+<in_flight>/<ok|not_ready|error>`, e.g. `card-1:3+0/ok card-2:-+1/timeout`.
  - Helper in `tests/unit/helpers.py`: `deployments_with_base(n, group)` adding `litellm_params.api_base = f"http://{card}:8000/v1"`.

Order inside `async_filter_deployments` for a probe group: existing early exits (`bound`, `single`, `pinned`, failed-card exclusion, `same_session` memory) are kept; only the final pick changes: `urls = {card: probe_url(dep["litellm_params"].get("api_base"), settings.probe_path)}` → `probes = await self.prober(urls, now)` → **then** `states = self.store.snapshot(...)` → `choose_probe(...)` → acquire → `last_assigned[group][chosen] = now` → `last_probes[group].update(probes)`. `same_session` picks in a probe group also set `last_assigned`.

- [ ] **Step 1: Write the failing tests** (class `ProbeFilterTest`, settings `Settings(groups=frozenset({GROUP}), probe_groups=frozenset({"video"}), probe_load_fields=("q",))`, fake prober returning a dict you set per test and counting calls)

```python
async def test_picks_smallest_backend_load(self):         # loads card-1:3 card-2:0 card-3:1 → card-2, reason=picked_probe
async def test_bound_pinned_single_never_probe(self):     # video_id / pinned session / 1 candidate → prober.calls == 0, last_assigned empty
async def test_all_failed_blind_still_picks(self):        # all ProbeResult(error="timeout") → 1 card returned, reason=picked_probe_blind
async def test_missing_api_base_is_probe_failure(self):   # deployments() without api_base → prober receives {card: None}; card ranked tier 1
async def test_concurrent_picks_spread(self):             # fake prober awaits asyncio.sleep(0); two filters via asyncio.gather with
                                                          # equal loads on 2 cards → two different cards
async def test_prober_raising_falls_back(self):           # prober raises RuntimeError → result is the full candidate list, reason=error_fallback
async def test_last_assigned_breaks_ties(self):           # equal loads; first pick card-X; second pick (after release) picks a different card
async def test_non_probe_group_unchanged(self):           # GROUP request → prober.calls == 0, reason=picked
async def test_counting_hooks_cover_probe_group(self):    # _acquire_sent with model_group "video" increments store for "video"
```

In `test_status_server.py`: `render(store, now, probes={"video": {"v1": ProbeResult(2, True, None, now - 1)}}, last_assigned={"video": {"v1": now - 3}})` → `groups["video"]["v1"]` has `backend_load == 2`, `ready is True`, `probe_error is None`, `probed_age_s == 1.0`, `last_assigned_age_s == 3.0`.

- [ ] **Step 2: Run to verify they fail** — `.venv/bin/python -m unittest tests.unit.test_handler tests.unit.test_status_server -v` → FAIL (unexpected `prober` argument / missing keys)
- [ ] **Step 3: Implement in `handler.py` and `status_server.py`** (the "no await between snapshot and acquire" comment moves below the prober await)
- [ ] **Step 4: Run all unit tests** — `.venv/bin/python -m unittest discover -s tests/unit -t .` → OK (existing tests unchanged)
- [ ] **Step 5: Commit**

```bash
git add idle_router/handler.py idle_router/status_server.py tests/unit/
git commit -m "feat(handler): route probe groups by backend load"
```

---

### Task 5: Fake backend health + end-to-end tests

**Files:**
- Modify: `tests/e2e/fake_backend.py`, `tests/e2e/test_acceptance.py`
- Test: new class `ProbeRouting(E2E)` in `tests/e2e/test_acceptance.py`

**Interfaces:**
- Consumes: env vars from Task 1; log reasons from Task 4.
- Produces (fake backend):
  - `GET /health` → `{"queued": q, "running": a, "ready": r}` where `q`/`r` come from `/_control` (`{"health_queued": int, "health_ready": bool, "health_delay": float, "health_status": int}`) and `a` = configured base + number of video jobs still running.
  - `/_control` also accepts `{"video_seconds": float}`: a new video job reports `status: "in_progress"` and counts in `running` for that long, then `completed`.

`ProbeRouting.extra_env = {"IDLE_ROUTER_PROBE_GROUPS": VIDEO, "IDLE_ROUTER_PROBE_LOAD_FIELDS": "queued,running", "IDLE_ROUTER_PROBE_READY_FIELD": "ready", "IDLE_ROUTER_PROBE_TIMEOUT_SECONDS": "0.5"}` (POOL stays the only `IDLE_ROUTER_GROUPS` entry).

- [ ] **Step 1: Write the failing e2e tests**

```python
async def test_submit_goes_to_smallest_backlog(self):     # video_seconds=30; video-1 health_queued=3, video-2 0; 4 sequential submits:
                                                          # video-2 backlog grows 0→1→2, so submits 1–3 land on video-2; submit 4 sees 3 vs 3
                                                          # and the last_assigned tie-break sends it to video-1. Assert [v2, v2, v2, v1].
async def test_burst_spreads(self):                       # video_seconds=30, 4 submits via asyncio.gather → 2 + 2 across video-1/video-2
async def test_probe_down_avoided_and_blind_fallback(self): # video-1 health_status=503 → 3 submits on video-2; both 503 → submit 200, log picked_probe_blind
async def test_slow_probe_bounded(self):                  # video-1 health_delay=5 → submit returns 200 in < 2.0 s, lands on video-2
```

Plus: the existing `BoundRequests` test runs unchanged (status/content reach the creator).

- [ ] **Step 2: Run to verify they fail** — `.venv/bin/python -m unittest tests.e2e.test_acceptance.ProbeRouting -v` → FAIL (no `/health` on fake backend / random placement)
- [ ] **Step 3: Implement the fake backend additions**
- [ ] **Step 4: Run the full suite** — `./run_tests.sh` → unit OK, e2e OK (all previous tests plus `ProbeRouting`)
- [ ] **Step 5: Commit**

```bash
git add tests/e2e/
git commit -m "test(e2e): probe routing against fake backends with /health"
```

---

### Task 6: Docs and version 0.2.0

**Files:**
- Modify: `README.md`, `README.zh-CN.md`, `pyproject.toml`, `idle_router/__init__.py`, `idle_router/status_server.py`, `tests/unit/test_status_server.py`

- [ ] **Step 1: Bump version to `0.2.0`** in the five places listed in Global Constraints.
- [ ] **Step 2: README (both languages)** — new section "Backend load probe (async job backends)": what it does, the five env vars with defaults (table like the existing one), an example using `queued,running` and `/health` with `http://h:8000/v1`, the ranking order, the two new log reasons, the new `/status` fields, and replace the 0.1.1 "async job APIs" limitation with "use the probe for these groups". Add the four `ProbeRouting` tests to the acceptance table.
- [ ] **Step 3: Privacy check** — the maintainer runs their private keyword check (kept outside the repository) over `git diff main`; it must report no hits. Also confirm by eye that examples only use the generic names from Global Constraints.
- [ ] **Step 4: Full suite** — `./run_tests.sh` → OK
- [ ] **Step 5: Commit**

```bash
git add -A
git commit -m "docs: backend load probe; release 0.2.0"
```
