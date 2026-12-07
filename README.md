# 装机镜像下载网关（FastAPI + 双 HTTP 上游 Range 取块 + 修复清单巡检）

装机端提交镜像清单（镜像路径、总长度、块大小、各块 SHA-256、起读偏移），网关从
**两个 HTTP 上游**按 `Range` 取块：**整块 SHA-256 验过之后**才把请求范围内的字节
发给装机端。一路断流、挂起或给了错块就立即换另一路；两路各有坏块时可互相补齐；
同一当前块两路都失败时，响应在块边界截断，装机端凭清单长度识别"下载未完"，
用**原清单 + 新偏移**续读。镜像边验边发，网关正文缓冲只占一个块，不随镜像大小增长；
装机端断开后网关取消在途回源。

**修复清单巡检（新增）**：值班员用同一份清单 `POST /v1/inspections`，网关从第 0 块
开始，对**每一路上游独立**按 `Range` 校验每一块（巡检内部不做 failover，健康源也要
探到，才能指出它可给对端补块），以 NDJSON 流式返回每个异常块的**字节范围、各路失败
原因、可供补块的上游**；两路都未通过的块标为 `no_available_source`（无可用来源）。
**巡检与装机共用各上游可配置的回源并发上限；同一路有装机取块排队时，下一个名额先给
装机；发起巡检的客户端断开后立即停止巡检、取消在途 Range 并释放名额。**

配套的 `upstream/` 是一个可通过管理 API 注入 **断流（drop）/挂起（stall）/错块
（corrupt）/500（error）/限速** 的本地模拟上游；`docker-compose.yml` 一键启动
`gateway + gateway-tight + upstream-a + upstream-b`，`scripts/` 下三套自测共 90 项
端到端/进程内断言。

---

## 1. 快速开始（Docker Compose）

```bash
# 构建并启动四个服务（首次会拉 python:3.11-slim 并 pip 安装依赖）
docker compose up --build

# 方式 A：在容器网络内跑自测（推荐，与交付环境一致）
docker compose --profile test run --rm selftest
docker compose --profile test run --rm selftest-inspection
docker compose --profile test run --rm selftest-concurrency

# 方式 B：在宿主机跑自测（需要 python3，仅用标准库；调度器自测需网关依赖）
python3 scripts/selftest.py
python3 scripts/selftest_inspection.py
python3 scripts/selftest_concurrency.py
# 或
bash scripts/run_selftest.sh
```

端口：

| 服务 | 地址 | 说明 |
|---|---|---|
| gateway | http://127.0.0.1:8000 | `POST /v1/download`、`POST /v1/inspections` |
| gateway-tight | http://127.0.0.1:8001 | 紧限网关（a 路 1 名额），专供巡检让位确定性自测 |
| upstream-a | http://127.0.0.1:8081 | 镜像 `GET /images/demo.img`，故障管理 `/admin/*` |
| upstream-b | http://127.0.0.1:8082 | 同上 |

巡检自测默认同时访问 8000 与 8001；脚本参数可覆盖：

```bash
python3 scripts/selftest_inspection.py \
  --gateway http://127.0.0.1:8000 \
  --gateway-tight http://127.0.0.1:8001 \
  --upstream-a http://127.0.0.1:8081 \
  --upstream-b http://127.0.0.1:8082
```

模拟上游启动时自动生成确定性夹具 `demo.img`（默认 16 MiB，64 × 256 KiB 块，
两个上游字节完全一致），清单可从 `GET http://127.0.0.1:8081/admin/manifest` 获取。

重置故障：

```bash
curl -X POST http://127.0.0.1:8081/admin/faults/reset
curl -X POST http://127.0.0.1:8082/admin/faults/reset
curl -X POST http://127.0.0.1:8081/admin/config -H 'Content-Type: application/json' \
  -d '{"throttle_bytes_per_sec": 0}'
```

---

## 2. 装机端 API 契约

### 2.1 发起下载：`POST /v1/download`

请求体（JSON）：

```json
{
  "image_path": "demo.img",
  "total_size": 16777216,
  "block_size": 262144,
  "sha256_blocks": ["<block0 sha256>", "...", "<block63 sha256>"],
  "offset": 0
}
```

| 字段 | 说明 |
|---|---|
| `image_path` | 镜像路径，**相对上游镜像根**（网关请求 `{upstream}/images/{image_path}`）；禁止绝对路径、`..`、反斜杠 |
| `total_size` | 镜像总长度（字节），`> 0` |
| `block_size` | 块大小（字节）；`sha256_blocks[i]` 对应区间 `[i*block_size, min((i+1)*block_size,total_size))` 的 SHA-256 |
| `sha256_blocks` | 每块 64 位十六进制 SHA-256，条数必须等于 `ceil(total_size/block_size)`（大小写均可） |
| `offset` | 起读偏移，默认 0，**不必块对齐**；必须 `< total_size` |

也接受别名字段 `image` 代替 `image_path`。

成功响应：

- `200 OK`，`Content-Type: application/octet-stream`，**chunked 帧**；
- 正文恰为镜像字节区间 `[offset, total_size)`，逐块先验后发；
- 响应头：`X-Session-Id`、`X-Block-Size`、`X-Total-Size`、`X-Start-Offset`、
  `X-Expected-Bytes = total_size - offset`。

> 为什么不用 `Content-Length`：块失败时流需要在中途干净结束。网关采用 chunked，
> 装机端用清单里的 `total_size - offset`（即 `X-Expected-Bytes`）判定是否收全；
> 这与"客户端持有原始清单"的续读模型一致。

清单非法时返回 `400`（语义校验）或 `422`（Pydantic 类型/约束），JSON 形如：

```json
{"error": {"code": "invalid_manifest", "message": "sha256_blocks has 63 entries ... requires 64 blocks"}}
```

### 2.2 会话状态：`GET /v1/sessions/{session_id}`

```json
{
  "session_id": "sess_...",
  "state": "failed",            // created | streaming | completed | failed | canceled
  "start_offset": 2621440,
  "bytes_delivered": 2621440,
  "next_offset": 2621440,
  "resume_offset": 2621440,
  "failed_block": 10,
  "error": {
    "code": "block_unavailable",
    "block": 10,
    "resume_offset": 2621440,
    "failures": [
      {"block": 10, "source": "a", "ok": false, "kind": "bad_sha256", "detail": "..."},
      {"block": 10, "source": "b", "ok": false, "kind": "bad_sha256", "detail": "..."}
    ]
  },
  "block_sources": {"0": "a", "1": "b", "...": "..."}
}
```

### 2.3 显式会话流程（可选）

- `POST /v1/sessions`：同样的清单体，返回 `201` 会话 JSON（不发字节）；
- `GET /v1/sessions/{id}/stream`：按会话创建时的 `offset` 流式下载。

`POST /v1/download` 内部即"建会话 + 流式"，并通过 `X-Session-Id` 回传会话 ID，
是推荐的主入口。

### 2.4 装机端续读协议

```
offset = 初始起读偏移（通常 0）
循环：
  1. POST /v1/download，body = 原始清单 + {"offset": offset}
  2. 读取响应正文并落盘，累计 R 个字节（R 为本次实际收到的字节数）
  3. 若 R == total_size - offset：本次完成；对每个完整块复核 SHA-256 后结束
  4. 否则（连接提前结束 / 收到字节少于 X-Expected-Bytes）：
       下载未完。新偏移 new_offset = offset + R
       （也可 GET /v1/sessions/{X-Session-Id} 取 resume_offset / failed_block 佐证）
     用【同一份原始清单】和 new_offset 回到第 1 步
```

两路同块失败时，网关只可能在**块边界**截断（失败块之前的完整块都已验发），
因此此时 `R` 块对齐，`new_offset` 正好是失败块起点；若中断发生在块内（例如装机端
自己取消），`new_offset` 可能仍在块内——网关会重新取整块、验签后只发所需后缀，
`scripts/selftest.py` 的场景 3 专门覆盖这一点。

---

## 2A. 修复清单巡检 API（值班员巡检）

### 2A.1 发起巡检并实时接收修复清单：`POST /v1/inspections`

请求体与装机下载**完全相同**（同一份镜像清单，`offset` 字段仅用于通过清单校验，
巡检始终从第 0 块扫到最后一块）：

```json
{
  "image_path": "demo.img",
  "total_size": 16777216,
  "block_size": 262144,
  "sha256_blocks": ["<block0 sha256>", "..."]
}
```

成功响应：`200 OK`，`Content-Type: application/x-ndjson`，chunked 帧；
响应头 `X-Inspection-Id` 给出巡检 ID。正文是**每行一个 JSON 事件**：

1. 一行 `start`（镜像几何、块总数）；
2. 每个块校验完产生一行 `block`（顺序不保证与块号一致，内部按
   `INSPECTION_CONCURRENCY` 并发校验，可用 `block`/`seq` 排序）；
3. 一行终止事件 `done`（正常完成）/ `canceled`（发起方断开或被取消）/
   `failed`（巡检内部异常）。

`block` 事件示例（异常块）：

```json
{
  "seq": 9, "event": "block", "block": 8,
  "byte_range": {"start": 2097152, "end_exclusive": 2359296, "length": 262144},
  "anomalous": true,
  "repair_sources": [],
  "no_available_source": true,
  "sources": [
    {"source": "a", "ok": false, "kind": "bad_sha256", "detail": "a block 8 SHA-256 mismatch ...", "elapsed_ms": 26},
    {"source": "b", "ok": false, "kind": "bad_sha256", "detail": "b block 8 SHA-256 mismatch ...", "elapsed_ms": 16}
  ]
}
```

字段语义（即需求中的修复清单）：

| 字段 | 含义 |
|---|---|
| `byte_range.start / end_exclusive / length` | 异常块的字节范围（半开区间） |
| `sources[].ok / kind / detail` | **各路**对该块独立 Range 校验的结果与失败原因：`bad_sha256 / network / timeout / http_status / short_read / bad_content_range / range_overshoot` |
| `repair_sources` | 本块验签通过、**可供补块的上游**名列表（如 `["b"]`） |
| `no_available_source` | 两路都未通过时为 `true`，且 `repair_sources` 为空——**无可用来源** |
| `anomalous` | 任一路失败即为异常块；健康块两路均 `ok=true`、`repair_sources=["a","b"]` |

巡检对每块的两路探测是**相互独立**的：单路失败不会跳过另一路，因此 A 的坏块仍能
标出 B 为补块来源，反之亦然；两路同块皆坏时显式标记无可用来源。

### 2A.2 轮询与重连

- `GET /v1/inspections/{id}`：返回巡检状态（`running/completed/canceled/failed`）、
  异常块/无来源块计数与**截至当前的全部块明细**（巡检中也能轮询，拿到部分结果）；
- `GET /v1/inspections/{id}/events`：重新挂接 NDJSON 流，**重放已产生的全部事件**
  并继续推送后续事件。该接口不是属主，断开它不会取消巡检；
- `POST /v1/inspections/{id}/cancel`：显式取消运行中的巡检；
- 未知 ID 一律 `404 inspection_not_found`；清单非法返回 `400 invalid_manifest`。

### 2A.3 断开即停、名额即放

`POST /v1/inspections` 的流由发起客户端“拥有”：该连接断开时 Starlette 取消流任务，
巡检 run 任务随之取消，所有在途 `httpx` Range 请求关闭，每路并发槽位经上下文管理器
释放；状态翻为 `canceled`，上游 `active` 归零、`cancelled` 计数增加，之后不再产生
新的 Range 请求。之后用同一份清单再次发起巡检可立即正常执行（无名额泄漏）。

### 2A.4 回源并发：共享上限 + 装机优先

- 每路上游有一个独立的有界槽位池，**装机取块与巡检校验共用**，上限可配置
  （`UPSTREAM_MAX_CONCURRENCY` 统一值，或 `UPSTREAM_MAX_CONCURRENCY_PER_SOURCE="a:1,b:2"`
  按源覆盖）；可通过 `GET /v1/concurrency` 查看每路 `limit/in_use/等待数/累计用量`。
- 每个池内维护装机、巡检两条 FIFO 等待队列：**只要同一路有装机取块在排队，释放出的
  下一个名额先分给装机，巡检继续等待**（同类内部仍 FIFO）；巡检被越权让位的次数计入
  `priority_overshoots`，便于值班观测。
- 单次巡检内部同时校验的块数另由 `INSPECTION_CONCURRENCY` 限制（默认 4），它与每路
  槽位池共同生效：巡检的实际在途 Range 数不会超过任一路的回源上限。

---

## 3. 网关容错与流式实现要点

- **块几何**：块 `i` 的字节区间为 `[i*block_size, min((i+1)*block_size, total_size))`，
  上游请求头 `Range: bytes=<start>-<end_inclusive>`，要求 `206` 且 `Content-Range` 匹配。
- **先验后发**：每个块的响应在 `bytearray` 中增量计算 SHA-256，收齐且摘要等于
  清单值后才返回；任何 `HTTP 状态异常 / Content-Range 不符 / 短读 / 超时 / 网络断开 /
  摘要不符` 都记为该源该块失败，立即尝试下一个源。
- **双源顺序 failover**：默认顺序 `UPSTREAM_URLS`（compose 中为 a,b），每源默认 1 次
  尝试（`ATTEMPTS_PER_SOURCE` 可调）。块 `i` 最终由哪个源供数记录在
  `session.block_sources[i]`，失败明细保留最近 128 条。
- **互相补齐**：故障按"源 + 块"注入，与源内其他块无关；A 的坏块可由 B 补、
  B 的坏块可由 A 补。
- **内存有界**：同时只持有当前块（≤ `block_size`，默认上限 64 MiB）和 64 KiB 收发
  块；不缓存整个镜像，RSS 与镜像大小无关。
- **断开即停源**：`StreamingResponse` 自带 disconnect 监听，装机端断连会经 anyio
  取消流任务；在途的 `httpx` 流式请求随 `async with client.stream(...)` 上下文关闭，
  上游生成器被取消、计数 `active` 归零、不再发起后续块请求。
- **失败信号**：同块两路皆败时会话置 `failed` 并记录全部尝试；流提前结束（chunked
  终止），装机端按清单长度判定未完并续读。

代码结构：

```
gateway/app/
  config.py       # 环境变量配置（含每路回源并发上限、巡检并发）
  models.py       # DownloadRequest 清单模型（接受 image 别名）
  manifest.py     # 清单校验、路径安全、块几何
  sources.py      # 上游源与 URL 构造
  session.py      # 内存会话注册表与状态
  concurrency.py  # 每路上游有界槽位池：装机/巡检共享、装机优先、取消即释放
  fetcher.py      # 单块 Range 拉取 + SHA-256 校验 + 双源 failover（取块先过槽位池）
  stream.py       # 块级编排、边验边发、取消/失败记账（装机流量）
  inspection.py   # 巡检 run：逐块独立探两路、修复清单事件流、断开取消与名额释放
  main.py         # FastAPI 路由、lifespan、响应头
```

---

## 4. 模拟上游与故障注入

`upstream/mock_upstream.py`（FastAPI + uvicorn，纯本地夹具）：

- `GET /images/{image_path}`：单 Range `206`，支持 `Content-Range`；
- `GET /admin/manifest`：夹具清单（块哈希）；
- `GET /admin/stats`：请求数、Range 数、字节数、在途/取消/各类故障计数；
- `POST /admin/faults`：`{"rules":[{"block": 3, "mode": "corrupt"}]}`；
  也可用 `{"range_start": 2621440, "mode": "drop"}` 按精确字节起点匹配；
- `POST /admin/faults/reset`：清空规则；
- `POST /admin/config`：`{"throttle_bytes_per_sec": 100000}` 限速（用于断开测试）；
- `POST /admin/stats/reset`：清零计数。

故障模式：

| mode | 行为 | 网关侧表现 |
|---|---|---|
| `corrupt` | 翻转块内一个字节 | 整块 SHA-256 不符 → `bad_sha256`，切源 |
| `drop` | 发出约半个块后断开连接 | `RemoteProtocolError`/短读 → `network`，切源 |
| `stall` | 回 206 头但永不发正文 | 读超时（`UPSTREAM_READ_TIMEOUT`）→ `timeout`，切源 |
| `error` | Range 请求直接 500 | `http_status`，切源 |

故障块索引按 `FAULT_BLOCK_SIZE`（与清单 `block_size` 一致）从 Range 起点换算。

---

## 5. 配置项

网关环境变量（见 `docker-compose.yml`）：

| 变量 | 默认 | 说明 |
|---|---|---|
| `UPSTREAM_URLS` | `http://upstream-a:8080,http://upstream-b:8080` | 逗号分隔，按顺序 failover |
| `UPSTREAM_NAMES` | `a,b`（按 URL 主机名兜底） | 日志/会话中的源名 |
| `UPSTREAM_CONNECT_TIMEOUT` | `5` | 建连超时（秒） |
| `UPSTREAM_READ_TIMEOUT` | `6` | 相邻读块/响应头超时（秒），stall 由此触发 |
| `UPSTREAM_WRITE_TIMEOUT` / `UPSTREAM_POOL_TIMEOUT` | `5` | 写 / 连接池超时 |
| `BLOCK_CHUNK_SIZE` | `65536` | 上游读取/哈希块 |
| `YIELD_CHUNK_SIZE` | `65536` | 向装机端发送的分片 |
| `MAX_BLOCK_SIZE` | `67108864` | 清单允许的块大小上限（内存保护） |
| `ATTEMPTS_PER_SOURCE` | `1` | 每个源每块的尝试次数 |
| `UPSTREAM_MAX_CONCURRENCY` | `2` | **每个上游**的回源并发上限，装机与巡检共享 |
| `UPSTREAM_MAX_CONCURRENCY_PER_SOURCE` | 未设置 | 按源覆盖上限，形如 `a:1,b:2`（缺省源回退到统一值） |
| `INSPECTION_CONCURRENCY` | `4` | 单次巡检内部同时校验的块数（仍受每路上限约束） |
| `INSPECTION_MAX` | `128` | 内存巡检记录上限（FIFO 淘汰，淘汰运行中的巡检会先取消） |
| `SESSION_MAX` | `512` | 内存会话上限（FIFO 淘汰） |
| `LOG_LEVEL` | `INFO` | 日志级别 |

上游环境变量：`UPSTREAM_NAME`、`DATA_DIR`、`IMAGE_PATH`、`FIXTURE_SIZE_MB`、
`MANIFEST_BLOCK_SIZE`、`FAULT_BLOCK_SIZE`、`STALL_SECONDS`。

---

## 6. 自测覆盖（三套，共 90 项断言）

### 6.1 `scripts/selftest.py`（纯标准库，45 项；装机/容错主链路）

1. **清单校验**：哈希条数不符、路径穿越、`offset==total`、缺字段 → 400/422；健康检查。
2. **跨源补块 / 互相补齐**：A 的块 1 `drop`、块 2 `stall`、块 3 `corrupt` 全部由 B
   补齐；B 的块 7 `corrupt` 由 A 提供；整镜像 64 块逐块 SHA-256 正确；会话
   `block_sources` 与失败原因记录符合预期；上游管理计数佐证故障真实命中。
3. **块内续读**：`offset=100000`（块内）整段与直连上游参考字节一致；读 50000 字节
   后主动断开 → 会话 `canceled`；以 `100000+50000=150000`（仍在块内）用原清单续读，
   余数与参考完全一致。
4. **两路失败 + 续读补齐**：A/B 同一块 10 均 `corrupt`；下载在收到恰好
   `10*262144=2621440` 字节（10 个完整块）后截断，客户端判定未完；会话
   `failed / failed_block=10 / resume_offset=2621440`，含两条 `bad_sha256`；
   清除故障后用原清单 + 该偏移续读，尾段与参考一致，首段+续段拼接后 64 块全部验签。
5. **断开停源**：A 限速 100 KB/s，客户端在 A 收到块请求后立即关连接；A 在途请求
   归零、`cancelled` 计数 +1，随后 2 秒内请求数/字节数不再增长；网关会话 `canceled`。

### 6.2 `scripts/selftest_inspection.py`（纯标准库，32 项；修复清单巡检端到端）

1. **健康基线**：64 块两路全通过、零异常；NDJSON 事件为 `start + 64×block + done`；
   轮询接口块明细完整。
2. **互补坏块**：A 块 5 `corrupt`（修复源 B）、B 块 6 `drop`（修复源 A），字节范围、
   各路 `bad_sha256/network` 失败原因与 `repair_sources` 全部在案；**两路同块 8 皆
   `corrupt`** → `no_available_source=true`、`repair_sources=[]`、两路失败均在案；
   健康块仍列两路可用；覆盖轮询、events 重连重放、显式 cancel、404。
3. **巡检让位**：对 `a:1,b:2` 的紧限网关（8001），巡检占住 A 的唯一名额后发起装机，
   装机仍能收全镜像，且 `/v1/concurrency` 中 `used_install>0`、
   `priority_overshoots>=1`（装机越过先排队的巡检）。
4. **发起方断开**：双路限速下巡检中途断开 → 状态 `canceled`、两路在途 Range 归零、
   2 秒内请求/字节冻结、上游 `cancelled` 计数增长、槽位全部释放；随后再次发起巡检
   可完整跑完（无名额泄漏）。
5. **巡检清单校验**：哈希条数不符、路径穿越 → 400。

### 6.3 `scripts/selftest_concurrency.py`（进程内确定性，13 项；调度器本身）

无网络直接驱动 `ConcurrencyManager`：共享上限计数、池满排队与释放、**装机严格优先于
先到的巡检**（含同类 FIFO、`priority_overshoots` 计数）、等待方取消后不死锁不泄漏、
名额可立即复用。

自测输出 JSON（`--result-file`）含每项 `name/ok/detail` 与汇总。实测结果见
[`REPORT.md`](./REPORT.md)。

---

## 7. 无 Docker 时的本地运行（开发/核验用）

需要 Python 3.11+ 与依赖（版本与 Dockerfile 锁定一致）：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r gateway/requirements.txt -r upstream/requirements.txt

# 两个上游（各自生成相同夹具；在各自目录下启动以便 import fixture.py）
(cd upstream && DATA_DIR=/tmp/idg-a UPSTREAM_NAME=a \
  python -m uvicorn mock_upstream:app --host 127.0.0.1 --port 18081 &)
(cd upstream && DATA_DIR=/tmp/idg-b UPSTREAM_NAME=b \
  python -m uvicorn mock_upstream:app --host 127.0.0.1 --port 18082 &)

# 网关（默认每路上限 2）
(cd gateway && UPSTREAM_URLS=http://127.0.0.1:18081,http://127.0.0.1:18082 \
  UPSTREAM_NAMES=a,b UPSTREAM_MAX_CONCURRENCY=2 \
  python -m uvicorn app.main:app --host 127.0.0.1 --port 18000 &)

# 紧限网关（a 路仅 1 名额，供巡检让位自测）
(cd gateway && UPSTREAM_URLS=http://127.0.0.1:18081,http://127.0.0.1:18082 \
  UPSTREAM_NAMES=a,b UPSTREAM_READ_TIMEOUT=2 \
  UPSTREAM_MAX_CONCURRENCY_PER_SOURCE=a:1,b:2 \
  python -m uvicorn app.main:app --host 127.0.0.1 --port 18001 &)

python3 scripts/selftest.py \
  --gateway http://127.0.0.1:18000 \
  --upstream-a http://127.0.0.1:18081 \
  --upstream-b http://127.0.0.1:18082
python3 scripts/selftest_inspection.py
python3 scripts/selftest_concurrency.py
```

或用 `scripts/prepare_fixture.py` 在宿主机生成夹具与清单供检查。

### 巡检 API 速查（curl）

```bash
# 1) 用上游给出的清单发起巡检，NDJSON 落盘
curl -s -D headers.txt -o events.ndjson -X POST http://127.0.0.1:8000/v1/inspections \
  -H 'Content-Type: application/json' --data @inspect_req.json
grep -i x-inspection-id headers.txt        # 巡检 ID

# 2) 只看异常块（字节范围 / 各路失败原因 / 补块来源）
python3 - <<'PY'
import json
for e in (json.loads(l) for l in open("events.ndjson")):
    if e.get("event") == "block" and e["anomalous"]:
        r = e["byte_range"]
        why = {s["source"]: ("OK" if s["ok"] else s["kind"]) for s in e["sources"]}
        print(e["block"], (r["start"], r["end_exclusive"]), why,
              "repair=" + str(e["repair_sources"]) if e["repair_sources"] else "无可用来源")
PY

# 3) 轮询 / 重连 / 取消 / 查看并发占用
curl -s http://127.0.0.1:8000/v1/inspections/$ID | python3 -m json.tool
curl -s http://127.0.0.1:8000/v1/inspections/$ID/events
curl -s -X POST http://127.0.0.1:8000/v1/inspections/$ID/cancel
curl -s http://127.0.0.1:8000/v1/concurrency | python3 -m json.tool
```
