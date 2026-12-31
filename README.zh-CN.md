# litellm-idle-router

[English](README.md) | 简体中文

[LiteLLM](https://github.com/BerriAI/litellm) proxy 插件：同一个 model group 下有多张「同一时间只处理 1 个请求」的卡时，把**新会话**分到**空闲最久**的那张卡，而不是随机分。已经固定（session affinity）过卡的会话完全不受影响。

**测过的版本：LiteLLM `1.113.3`（proxy，`--num_workers 1`），Python 3.12。** 其他版本未测试。

## 选卡规则

新会话（或没带会话 ID 的请求）选卡时，在 LiteLLM 已筛好的候选卡里按顺序比较：

1. 正在处理的请求数（已发给这张卡、还没结束的，包括在后端排队的）：越少越好；
2. 最后一个请求结束的时间：越早越好，从没用过的卡算最早；
3. 前两项完全一样：随机选一张。

其他行为：

- **已固定的会话直接放行**：插件先调用 LiteLLM 自带的 session affinity 检查（只读），它能确定固定卡时原样返回那张卡。插件不读写、不删除固定记录，固定记录仍由 LiteLLM 写入（包括 `session_affinity_repin_on_failover` 的改固定）。
- **指向已有对象的请求直接放行**：视频查进度/下载/删除（`video_id`）、Responses API 续写（`previous_response_id`），以及带 `response_id`、`file_id`、`batch_id`、`container_id` 的请求，指向的东西只在某一个 deployment 上。LiteLLM 会按编号把它们送回那里，所以插件原样返回候选列表（`reason=bound`）。
- **同一新会话的并发请求跟到同一张卡**：LiteLLM 在请求发出前才写固定记录，所以插件会记住自己给每个会话（按调用方 key + 会话 ID 区分）刚选的卡，默认 120 秒。
- **重试不回到失败的卡**：本次请求已经失败过的卡会被排除。
- 所有发往启用 group 的请求都计数，包括已固定会话的请求。
- 插件内部任何异常：记一行 `reason=error_fallback` 日志，原样返回候选列表，由 LiteLLM 默认逻辑处理。请求不会因插件失败。

## 安装与挂载

不需要改 LiteLLM 源码，也不需要额外依赖（包本身不声明依赖，不会改动网关已装的 LiteLLM 版本）。下面两种方式任选其一：

```bash
# 1) 装进网关所用的 Python 环境
pip install "git+https://github.com/ClydeKuo/litellm-idle-router.git"

# 2) 或者不安装，把仓库目录加进 PYTHONPATH
export PYTHONPATH=/path/to/litellm-idle-router:$PYTHONPATH
```

`config.yaml`：

```yaml
litellm_settings:
  callbacks: ["idle_router.proxy_handler_instance"]
  num_retries: 2

router_settings:
  routing_strategy: simple-shuffle            # 保持 simple-shuffle：插件把候选缩到 1 张，shuffle 就只能选它
  optional_pre_call_checks: ["session_affinity"]
  session_affinity_repin_on_failover: true
  # redis_host / redis_port ...（固定记录存在 Redis 里）
```

不要同时使用 `router.set_custom_routing_strategy` / `CustomRoutingStrategyBase`、`usage-based-routing`（v1）或 `least-busy`。

启动网关前，为你的 model group 启用插件：

```bash
export IDLE_ROUTER_GROUPS=gpu-pool      # config.yaml 里的 model_name，逗号分隔
```

## 配置项（环境变量）

| 变量 | 默认值 | 说明 |
|---|---|---|
| `IDLE_ROUTER_GROUPS` | 空 | **必填。** 启用插件的 model group，逗号分隔，例如 `gpu-pool`。其他 group 原样放行。为空时插件不处理任何 group，启动时记一条 WARNING。 |
| `IDLE_ROUTER_STALE_SECONDS` | `3600` | 单个计数超过这么多秒自动作废（兜底，正常情况下用不到）。 |
| `IDLE_ROUTER_SESSION_MEMORY_SECONDS` | `120` | 同一新会话跟随同一张卡的记忆时长。 |
| `IDLE_ROUTER_LOG_LEVEL` | `INFO` | 插件日志级别（logger 名 `idle_router`，输出到 stderr）。 |
| `IDLE_ROUTER_STATUS_PORT` | 不设置＝关闭 | 只读状态接口端口。 |
| `IDLE_ROUTER_STATUS_HOST` | `127.0.0.1` | 状态接口监听地址。 |

`IDLE_ROUTER_TEST_RAISE=1` 只用于测试：让插件内部抛异常，以验证回退。

## 按后端积压选卡（异步任务类后端）

有些后端提交请求零点几秒就返回，真正的任务要跑好几分钟（例如 `POST /v1/videos` 返回 `queued`）。网关看不到这部分工作，
按处理中请求数无法均衡。如果后端自己在某个 HTTP 地址上报积压，插件可以直接去问。

对 **probe group**，每个新请求（不是 `bound`、没有固定）会并行询问所有候选卡，按顺序比：

1. 问通且就绪（询问失败、返回格式不对、`ready: false` 的卡排到最后）；
2. `各积压字段之和 + 插件已发给这张卡但还没回复的请求数` 最小；
3. 插件最久没分配过的（从未分配 = 最优先）；
4. 随机。

| 变量 | 默认 | 说明 |
|---|---|---|
| `IDLE_ROUTER_PROBE_GROUPS` | 空 | 按后端积压选卡的 model group，逗号分隔。不需要同时写进 `IDLE_ROUTER_GROUPS`。 |
| `IDLE_ROUTER_PROBE_LOAD_FIELDS` | 空 | **配了 probe group 就必填。** 要相加的顶层 JSON 数字字段，例如 `queued,running`。为空时不启用询问，probe group 改用空闲优先规则（启动时记 WARNING）。 |
| `IDLE_ROUTER_PROBE_PATH` | `/health` | 拼在每个 deployment 的 `api_base` 的 origin 后面：`http://h:8000/v1` → `http://h:8000/health`。 |
| `IDLE_ROUTER_PROBE_READY_FIELD` | 不设 | 可选的顶层布尔字段，`false` 表示卡未就绪。返回里没有这个字段 = 就绪。 |
| `IDLE_ROUTER_PROBE_TIMEOUT_SECONDS` | `0.5` | 一次询问从连接到收完回复的总时限（所有卡并行询问）。 |

例：`IDLE_ROUTER_PROBE_GROUPS=video`、`IDLE_ROUTER_PROBE_LOAD_FIELDS=queued,running` 时，
返回 `{"queued": 1, "running": 1, "ready": true}` 算作积压 2。

积压字段缺失、不是数字（布尔值、NaN、Infinity 都不算）或为负数，就绪字段不是布尔值，返回不是 JSON，HTTP 状态不是 200，超时或连接失败，
都算询问失败，原因会写进日志和 `/status`。询问请求不走代理环境变量。询问出问题不会让请求失败，最多多花一次询问超时。

## 日志

每次为启用的 group 选卡都会打一行 INFO：

```
idle_router group=gpu-pool session=1f3a9c2e reason=picked chosen=card-4 cards=card-1:1/never card-2:0/35.2s card-3:1/0.4s card-4:0/310.0s card-5:2/1.1s
```

- `session`：会话 ID 前 8 位；没有会话 ID 时为 `-`。
- `cards`：每张候选卡的 `处理中数/空闲秒数`；`never` 表示网关启动后还没完成过请求。
- `reason`：
  - `picked`：插件选的；
  - `pinned`：已固定，原样放行；
  - `picked_probe`：probe group，按后端积压选的；
  - `picked_probe_blind`：probe group，没有一张卡给出可用的回答，按处理中请求数 / 最久没分配选的；
  - `bound`：指向已有对象（视频任务、已存的回答等），原样交回 LiteLLM，日志里记下是哪个字段；
  - `same_session`：同一新会话跟随刚选的卡；
  - `single`：只剩一张候选；
  - `all_failed`：候选都在本次请求中失败过，原样交给 LiteLLM；
  - `error_fallback`：插件出错，原样回退。

## 只读状态接口

设置 `IDLE_ROUTER_STATUS_PORT` 后，网关启动时会在同一进程、同一事件循环里开一个极简 HTTP 服务，只用标准库：

```bash
curl -s http://127.0.0.1:9101/status
```

```json
{"version": "0.2.0", "groups": {"gpu-pool": {
  "card-1": {"in_flight": 1, "slots": [{"call_id": "…", "age_s": 3.2}], "last_end_unix": 1798000000.1, "idle_s": null},
  "card-2": {"in_flight": 0, "slots": [], "last_end_unix": 1798000010.5, "idle_s": 35.2}}}}
```

- 接口**没有鉴权**，默认只监听 127.0.0.1。不要把它暴露到网关之外。
- 只支持 `GET /status`。
- probe group 的卡还会显示最近一次询问结果（`backend_load`、`ready`、`probe_error`、`probed_age_s`）和 `last_assigned_age_s`。
- 端口被占用时记一条 ERROR 日志，网关照常运行。

## 计数怎么保证不漏减

在 1.113.3 上实测过各回调的触发情况，见 [`docs/probe-results.md`](docs/probe-results.md)。

- **+1**：插件选中卡时立刻占位，选卡和占位之间没有 `await`，所以同一毫秒进来的新会话一定看到前一个的占位。另外 `async_pre_call_deployment_hook` 会对所有发往启用 group 的请求补记一次（幂等）。
- **−1**：每次尝试的成功/失败 deployment hook、`async_log_success_event`、`async_log_failure_event`、`async_log_failed_attempt`，以及流式输出包装（`async_post_call_streaming_iterator_hook`）的 `finally`。实测 `/v1/messages` 流式中途断开时，**只有**流式包装能看到这次结束。
- 计数按「请求 ID + 卡」记账，重复释放是安全的。重试到另一张卡时，原卡释放，新卡计数。
- 兜底：单个计数超过 `IDLE_ROUTER_STALE_SECONDS` 自动作废，并记 WARNING。

## 已知限制

- 状态只在进程内存里，只支持**单 worker**（`--num_workers 1`）。网关重启后计数清空，所有卡视为一样闲（随机选）；固定记录在 Redis 里，不受影响。
- 实测发现插件在 `litellm.callbacks` 里排在 LiteLLM 的 `DeploymentAffinityCheck` 前面，所以插件自己调用一次 affinity 检查来判断「已固定」。这个判断不依赖执行顺序。
- 同会话记忆只在 120 秒内有效，之后完全以 LiteLLM 的固定记录为准。
- **流式包装对所有 group 生效**：
  - 为了接住 `/v1/messages` 流式中途断开，插件覆盖了 `async_post_call_streaming_iterator_hook`。LiteLLM 只要发现有任何 callback 覆盖了这个 hook，就会让**所有**流式请求（包括未启用的 group）走完整的流式处理路径，不再走它的快速路径。
  - 完整路径会保留已发出的 chunk 用于统计；成功日志改为后台任务记录。
  - 客户端收到的字节不变，插件也不会改动这些请求的选卡。代价是多一些内存和 CPU 开销。
- **异步任务类接口（如视频生成）**：插件只看得到「提交」这一下，真正的任务之后在后端跑。只把这类 group 写进 `IDLE_ROUTER_GROUPS` 是安全的（查进度、下载按 `bound` 放行），但不会按实际负载分配：应把它设为 probe group（见「按后端积压选卡」）。
- **客户端在请求排队时断开**：LiteLLM 不会立刻撤回已经发到后端的请求，它会继续在那张卡上排队，直到卡处理到它（后端发现客户端已断开）。在这之前，计数如实算作处理中；之后立即减回，不需要等兜底超时。

## 测试

需要：Python 3.12、`litellm[proxy]==1.113.3`、PATH 上有 `redis-server` 和 `redis-cli`。

```bash
python3 -m venv .venv && .venv/bin/pip install -e '.[test]'   # 等价于安装 litellm[proxy]==1.113.3
./run_tests.sh            # 单元测试 + 端到端验收，约 2 分钟
```

- 已有装好 litellm 的环境时，可以用 `IDLE_ROUTER_PYTHON=/path/to/python ./run_tests.sh` 指定解释器。
- 设置 `IDLE_ROUTER_KEEP_LOGS=1` 会保留每个用例的 proxy 日志。

端到端测试（`tests/e2e/`）会为每个用例在 127.0.0.1 上起一套独立环境：临时 Redis、5 张假卡、2 张未启用 group 的假卡，以及真实的 LiteLLM proxy。假卡的行为是：

- 同一时间只处理 1 个请求，其余排队；
- 支持 `/v1/chat/completions` 和 `/v1/responses`，流式和非流式都支持（LiteLLM 会把 `/v1/messages` 转成后端的 `/v1/responses`）；
- 可以通过消息里的指令控制处理时长、返回 5xx、卡死不回、中途断开。

测试配置采用本插件的典型配置（session_affinity、repin_on_failover、`num_retries: 2`、simple-shuffle、`allowed_fails: 1`），只有两处不同：关闭了后台健康检查，不接数据库。

**跑测试用的 venv 不要放在 LiteLLM 网关项目目录里面。**LiteLLM 会调用 `load_dotenv()`，从 litellm 包所在目录往上找 `.env`。venv 如果在网关项目里，就会读到那个项目的 `.env`，连上它的线上 `DATABASE_URL`。测试脚本已经加了防护：清掉 `DATABASE_*` / `DIRECT_URL`，设 `PYTHON_DOTENV_DISABLED=1`，日志里一出现连数据库的记录就中止。但最稳妥的还是用单独的 venv。

| 验收项 | 测试 |
|---|---|
| 1 卡全空，连续 5 个新会话分到 5 张卡 | `test_01_sequential_new_sessions_spread` |
| 2 三张忙时两个新会话分到空卡 | `test_02_busy_three_new_two` |
| 3 全忙：处理中最少 / 最后结束最早 | `test_03a_all_busy_fewest_in_flight`、`test_03b_all_busy_equal_earliest_end` |
| 4 同会话 20 轮不换卡，重启后仍在原卡 | `test_04_session_sticky_20_rounds_and_restart` |
| 5 卡挂掉：repin，新会话不分到它 | `test_05_card_down_repin_and_no_new` |
| 6 流式断开 / 超时 / 5xx 计数减回 | `test_06a`、`test_06b`、`test_06c`、`test_06d`、`test_06e`（重试计数转到新卡） |
| 7 同时 5 个新会话分到 5 张卡 | `test_07_burst_five_new_sessions` |
| 8 插件内部异常时请求照常成功 | `test_08_internal_exception_fallback` |
| 9 未启用的 group 不受影响 | `test_09_disabled_group_untouched` |
| 开启 group 后，指向对象的请求（视频查进度/下载）回到持有它的卡 | `test_video_status_and_content_go_to_creating_card` |
| probe group：提交分到积压最少的卡 | `test_submit_goes_to_smallest_backlog` |
| probe group：同时提交会分散 | `test_burst_spreads` |
| probe group：询问失败的卡被避开；全部失败时仍能提交 | `test_probe_down_avoided_and_blind_fallback` |
| probe group：询问很慢时受超时限制 | `test_slow_probe_bounded` |
| 10 LiteLLM 1.113.3 | `run_tests.sh` 会检查版本 |

重新探测回调行为（升级 LiteLLM 前建议先跑一次）：`.venv/bin/python -m tests.probe.run_probe`。

## License

MIT
