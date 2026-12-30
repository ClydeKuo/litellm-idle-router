# Callback probe results — LiteLLM 1.113.3

Produced by `tests/probe/run_probe.py` (probe logger `tests/probe/probe_logger.py`) against the e2e harness:
5 fake cards, session_affinity + repin_on_failover, num_retries 2, simple-shuffle, local Redis.
Re-run: `.venv/bin/python -m tests.probe.run_probe` (output in `probe-out/`).

## Facts the plugin relies on

| Fact | Finding |
|---|---|
| Callback order | `litellm.callbacks` = `[..., <config callbacks>, DeploymentAffinityCheck, ...]` — **config callbacks run before session affinity**. The plugin must detect pinned sessions itself. |
| `filters_deployments_for` | Never called by the proxy path. The filter must check the model group itself. |
| Filter called | Once per attempt (first try and every retry), with `request_kwargs["litellm_call_id"]` (same id for every attempt of one request) and `request_kwargs["litellm_metadata"]` (`model_group`, `session_id` when a session header is sent, `user_api_key_hash`). `metadata` is absent on this path. |
| "Sent to card" hook | `async_pre_call_deployment_hook(kwargs, call_type)` — fires **twice** per attempt; `kwargs["litellm_call_id"]`, card = `kwargs["model_info"]["id"]`, group = `kwargs["litellm_metadata"]["model_group"]`. Returning `None` leaves the request unchanged. |
| Per-attempt end | `async_post_call_failure_deployment_hook(request_data, exception, call_type, fallback_depth=None)` fires (twice) for every failed attempt; ids at the same paths as above. `async_post_call_success_deployment_hook` fires on success (for streams: at stream end), card at `request_data["model_info"]["id"]` or `request_data["litellm_params"]["model_info"]["id"]`. |
| Request end | `async_log_success_event` / `async_log_failure_event` / `async_log_failed_attempt` (needs `logs_every_failed_attempt = True`): `kwargs["litellm_call_id"]`, card at `kwargs["litellm_params"]["model_info"]["id"]`. For streams, success fires at stream end. |
| Stream wrapper | `async_post_call_streaming_iterator_hook(user_api_key_dict, response, request_data)` wraps every streamed response on `/v1/messages`, `/v1/chat/completions`, `/v1/responses`. `request_data["litellm_call_id"]` present; card in `request_data["litellm_metadata"]["model_info"]["id"]` / `["deployment"]`. `finally` runs on completion and on client disconnect (`CancelledError`) right after the disconnect. |
| `/v1/messages` with an `openai/` deployment | LiteLLM sends it to the backend's **`/v1/responses`** endpoint, not `/v1/chat/completions`. |
| Cooldowns | Stored in Redis; survive proxy restarts. Tests that need clean state flush Redis. |

## Which hooks fired, per scenario (one line per request; per card attempted)

Release-capable hooks per attempted card, and the stream wrapper's `finally`:

```
ok-messages-stream       card-1:log_success+success_deployment_hook finally=completed
e500all-messages-stream  card-1:failure_deployment_hook+log_failure card-4:failure_deployment_hook+log_failed_attempt card-5:failure_deployment_hook+log_failed_attempt
retry-messages-stream    card-1:failure_deployment_hook+log_failure card-5:log_success+success_deployment_hook finally=completed
hang-messages-stream     card-2:failure_deployment_hook+log_failure card-4:...+log_failed_attempt card-5:...+log_failed_attempt
disc-messages-stream     card-4:NONE finally=CancelledError        <-- only the stream wrapper sees a /v1/messages disconnect
ok-messages-plain        card-1:log_success+success_deployment_hook
e500all/retry/hang-*-plain   every attempted card has failure_deployment_hook (+ log_failure / log_failed_attempt)
ok-chat-stream           card-5:log_success finally=completed
disc-chat-stream         card-4:log_success finally=CancelledError
disc-responses-stream    card-4:log_success+success_deployment_hook finally=CancelledError
pin-1 / pin-2            card-5 both (pinned), log_success+success_deployment_hook
other-1 (not enabled)    filter IS called for other groups too
```

(Full raw lines: rerun the probe.) Timeout ("hang") retries may hit the same card twice; each attempt is acquired and released separately.

## Gate

Every ending on every endpoint has at least one hook that can release the slot: per-attempt failure/success hooks
carry call id + card; client disconnect on `/v1/messages` is seen **only** by the stream wrapper's `finally`
(call id available, release by call id). **Gate passed.**

## Plugin loading

`callbacks: ["idle_router.proxy_handler_instance"]` resolves via `importlib.import_module("idle_router")` when the
package is on `PYTHONPATH` (or pip-installed), or via `<config dir>/idle_router.py` if such a file exists.
