# 交付报告：装机镜像下载网关 + 修复清单巡检

日期：2026-12-07（第二轮：新增修复清单巡检 API 与共享回源并发调度）

## 0. 本轮需求与落地总览

| 需求 | 实现位置 | 实测覆盖 |
|---|---|---|
| 值班员提交现有镜像清单，网关从头按 Range 分别校验两路的每一块（修复清单 API） | `POST /v1/inspections`（`gateway/app/main.py`），巡检引擎 `gateway/app/inspection.py`，单块单源 Range+SHA-256 复用 `fetcher.fetch_verified_block_from_source` | 巡检自测 1/2 节；curl 演示（第 4 节） |
| 列出异常块的**字节范围**、**各路失败原因**、**可供补块的上游** | NDJSON `block` 事件的 `byte_range / sources[].kind+detail / repair_sources` | 块 5/6/8 三条事件逐字段断言（32 项自测） |
| 两路都未通过的块标为**无可用来源** | `no_available_source=true` 且 `repair_sources=[]` | 块 8 双 corrupt 专项断言 |
| 巡检和装机**共用各上游可配置的回源并发上限** | `gateway/app/concurrency.py` 每路一个有界槽位池；`UPSTREAM_MAX_CONCURRENCY` / `UPSTREAM_MAX_CONCURRENCY_PER_SOURCE`；两类流量的每个 Range 都经过同一池 | 调度器自测 1；`/v1/concurrency` 实测计数 |
| 同一路有装机取块排队时，**下一个名额先给装机** | 每池双 FIFO 队列（install/inspection）+ 条件变量，巡检等待条件含 `install_waiters==0`；`priority_overshoots` 计数 | 调度器自测 2（确定性）+ 巡检自测 3（端到端） |
| 发起巡检的客户端断开后**停止巡检并释放名额** | NDJSON 流属主断开 → `Inspection.cancel()` → run 任务取消 → 在途 httpx 流关闭 → 槽位 `finally` 释放 | 巡检自测 4：状态 canceled、active 归零、2s 计数冻结、槽位释放、再跑无泄漏 |
| 用现有 Docker Compose 启动，从 API 演示 | `docker-compose.yml` 增 `gateway-tight` 与三个 test profile 服务；第 4 节 curl 全流程 | YAML 校验通过；沙箱无 Docker，以同锁定依赖原生等价验证（余项 1） |
| 自测互补坏块、两路同块失败、巡检让位和断开 | `scripts/selftest_inspection.py`（32 项）+ `scripts/selftest_concurrency.py`（13 项），原 `scripts/selftest.py`（45 项）全量回归 | **90/90 全绿**，重复运行稳定 |

## 1. 新增/改动文件

```
gateway/app/
  config.py       # 改：新增 UPSTREAM_MAX_CONCURRENCY(_PER_SOURCE)、
                  #     INSPECTION_CONCURRENCY、INSPECTION_MAX
  concurrency.py  # 新：ConcurrencyManager（每路槽位池、装机优先、取消即释放）
  fetcher.py      # 改：每个 Range 请求先经 concurrency.slot(source, traffic)
  stream.py       # 改：装机编排以 TrafficClass.INSTALL 传入共享池
  inspection.py   # 新：Inspection/注册表/逐块双路独立校验/NDJSON 事件/断开取消
  main.py         # 改：lifespan 装配池与巡检注册表；4 个巡检路由 + /v1/concurrency
  models.py       # 改：去掉未使用的 CreateSessionRequest（路由统一用 DownloadRequest）
scripts/
  selftest_inspection.py  # 新：32 项巡检端到端自测（纯标准库）
  selftest_concurrency.py # 新：13 项调度器进程内确定性自测
docker-compose.yml        # 改：gateway 并发环境变量、gateway-tight 服务、3 个 test 服务
README.md / REPORT.md     # 改：契约、配置、自测与本报告
```

## 2. 关键设计

1. **巡检不做 failover，两路独立探测**。`inspect_block()` 对同一块用
   `asyncio.gather` 并发探测每个源，任一源失败只记录不短路——这样 A 的坏块仍能标出
   B 为补块来源。失败原因复用装机链路的分类：`bad_sha256 / network / timeout /
   http_status / short_read / bad_content_range / range_overshoot`。
2. **共享池 + 双队列优先级**。`ConcurrencyManager` 为每个上游维护一个
   `asyncio.Condition`、一个在途计数和两条 FIFO 等待队列。装机等待者只需
   `in_use < limit`；巡检等待者的条件是 `in_use < limit 且 install_waiters == 0`，
   释放名额时 `notify_all()`，巡检若看到装机排队会自动回去等。同类内部严格 FIFO；
   跨类装机严格优先。等待协程被取消（断开）时在 `except` 中回退等待计数，
   `finally` 中释放槽位，无泄漏路径。
3. **取消传播链**：属主流（`POST /v1/inspections`）断开 → Starlette
   `StreamingResponse` 取消生成器 → `inspection_event_stream` 的 `finally` 调
   `Inspection.cancel()` → run 任务 `task.cancel()` → 所有块 worker 被取消 →
   `fetcher` 的 `async with client.stream(...)` 关闭在途 Range（上游观测到
   `CancelledError`，`active--、cancelled++`）→ 槽位上下文 `finally` 释放。
4. **事件日志即真相**。`Inspection.events` 按序保存 start/每块/终止事件，
   `subscribe()` 先重放历史再订阅增量，因此 `GET .../events` 重连不会乱序或丢事件；
   轮询接口与事件流共用同一份结果。
5. **两层并发约束**：`INSPECTION_CONCURRENCY` 信号量限制单次巡检同时校验的块数，
   每路槽位池限制实际在途 Range；两者取小，巡检永远不会突破任一路的回源上限。
   httpx 连接池上限（128）刻意高于各路上限之和，排队与优先级只在我们自己的池内发生。
6. **内存仍有界**：巡检每块缓冲 ≤ `block_size`（与装机一致），事件/结果列表长度为
   `n_blocks+2`（夹具 64 块），巡检注册表 FIFO 上限 `INSPECTION_MAX`，淘汰运行中的
   巡检会先取消。

## 3. API 契约摘要

| 接口 | 方法 | 说明 |
|---|---|---|
| `/v1/inspections` | POST | 清单体同下载；返回 `application/x-ndjson`：`start` → 每块 `block` → `done/canceled/failed`；响应头 `X-Inspection-Id`；**属主流，断开即取消巡检** |
| `/v1/inspections/{id}` | GET | 状态 + 计数 + 截至当前的全部块明细（运行中可轮询） |
| `/v1/inspections/{id}/events` | GET | 重连 NDJSON（重放历史 + 增量）；非属主，断开不取消 |
| `/v1/inspections/{id}/cancel` | POST | 显式取消 |
| `/v1/concurrency` | GET | 每路 `limit/in_use/available/install_waiters/inspection_waiters/used_install/used_inspection/priority_overshoots` |

`block` 事件核心字段：`byte_range{start,end_exclusive,length}`、`anomalous`、
`repair_sources`、`no_available_source`、`sources[]{source,ok,kind,detail,elapsed_ms}`。
清单非法统一 `400 invalid_manifest`，未知 ID 统一 `404 inspection_not_found`。

## 4. 实测结果

### 4.1 环境说明

本沙箱**无 Docker**（`docker` 不存在、非特权、无法 user namespace），与上一轮相同。
用 PyPI 的 `uv 0.13.13` 建 CPython 3.11 venv，安装与两个 Dockerfile **完全相同的
锁定依赖**（fastapi 0.115.6、uvicorn[standard] 0.34.0、httpx 0.28.1、pydantic
2.10.4），以与 Compose 等价的环境变量原生启动 2 上游 + 2 网关（18000 默认
`UPSTREAM_MAX_CONCURRENCY=2`；18001 紧限 `a:1,b:2`、读超时 2s）。

### 4.2 自测汇总（最终一轮，另各重复 2–3 轮结果一致）

| 套件 | 结果 |
|---|---|
| `scripts/selftest.py`（装机/容错回归） | **45 passed / 0 failed**，13.1s |
| `scripts/selftest_inspection.py`（巡检端到端） | **32 passed / 0 failed**，21.6s（连跑 3 次全绿） |
| `scripts/selftest_concurrency.py`（调度器） | **13 passed / 0 failed**（连跑 2 次全绿） |
| 合计 | **90 passed / 0 failed** |

巡检 32 项分组：健康基线 5、互补坏块+双路失败+轮询/重连/取消/404 共 12、巡检让位 6、
断开停检与名额释放 7、清单校验 2。

### 4.3 修复清单 curl 实测（故障：A 块5 corrupt、B 块6 drop、两路块8 corrupt）

```
修复清单（仅异常块）:
  block  5 bytes [1310720,1572864) failures={'a': 'bad_sha256', 'b': 'OK'} repair=['b']
  block  6 bytes [1572864,1835008) failures={'a': 'OK', 'b': 'network'}  repair=['a']
  block  8 bytes [2097152,2359296) failures={'a': 'bad_sha256', 'b': 'bad_sha256'} repair=无可用来源
终止事件: blocks_checked=64 blocks_anomalous=3 blocks_no_available_source=1 state=completed
```

### 4.4 让位与断开的服务端证据

紧限网关（a 路 1 名额）巡检占用 A 后发起整镜像装机：装机 200 收全 16 MiB；
`GET /v1/concurrency` 中 A 池 `used_install>=1` 且 `priority_overshoots>=1`
（进程内自测进一步给出严格顺序：holder → install → insp1 → insp2）。

限速 200 KB/s 下 `curl --max-time 2` 主动断开巡检后：

```
GET /v1/inspections/{id} -> {'state': 'canceled', 'blocks_checked': 2, 'blocks_total': 64,
                             'error': 'client disconnected'}
/v1/concurrency         -> 两路 in_use=0、inspection_waiters=0
上游 /admin/stats       -> active=0、cancelled 增长；其后 2s range_requests/bytes_served 冻结
再次 POST /v1/inspections -> 64/64 正常完成（无名额泄漏）
```

### 4.5 静态核对

- `python -m compileall` 网关/上游/脚本全部通过；`pyflakes` 全项目零告警；
- `docker-compose.yml` 经 PyYAML 解析：7 个服务（2 上游、2 网关、3 test profile）、
  端口 8000/8001/8081/8082 无冲突，挂载 `./scripts`、`./gateway` 路径均存在；
- 全量测试期间两个网关日志无 Traceback/未处理异常（正常的块失败 WARNING 除外）。

## 5. 复现方式

有 Docker 的环境：

```bash
docker compose up --build
docker compose --profile test run --rm selftest
docker compose --profile test run --rm selftest-inspection
docker compose --profile test run --rm selftest-concurrency
```

无 Docker 时按 README 第 7 节原生启动（需另起 18001 紧限网关），三套脚本均可直接运行；
巡检/装机自测仅用标准库，调度器自测需网关依赖（import `app.concurrency`）。

## 6. 余项与已知限制

1. **Docker Compose 未在本沙箱实跑（最重要余项）**：环境无 docker CLI/守护进程且非
   特权。Compose/Dockerfile 已做 YAML 与引用完整性核对，应用以同版本锁定依赖、同一
   uvicorn 入口与等价环境变量原生全量验证（90/90）。在带 Docker 的环境执行第 5 节
   即可完成容器级确认。
2. 巡检与装机会话均为**进程内存态、单 worker**；多副本需外置注册表。巡检结果只保留
   最近 `INSPECTION_MAX` 次（FIFO）。
3. 巡检逐块双路探测的流量是“每块每路一次 Range”，即健康镜像一次巡检约
   `2 × n_blocks` 个 Range；这是“分别校验两路”的预期代价，受每路上限约束不会打爆上游。
4. 优先级只区分两类流量（装机优先于巡检），未实现更细的 QoS 权重/公平配额；当前策略
   是“装机严格优先 + 同类 FIFO”，若巡检持续满载且装机不断到来，巡检可能饥饿——这正是
   需求要求的偏向，`priority_overshoots` 可观测该情形。
5. `/admin/*` 与巡检接口无鉴权/TLS，定位为内网值班设施；生产需前置鉴权与网络隔离。
6. 未创建 git 提交（按约定仅在用户要求时提交）；工作区文件保持未跟踪/未暂存状态。

## 7. 交付核对清单

- [x] 修复清单 API：逐块双路独立 Range 校验、字节范围/各路原因/补块来源/无来源标记
- [x] 共享可配置每路回源上限；装机排队优先；断开停检并释放名额（代码 + 90 项断言）
- [x] 互补坏块、两路同块失败、巡检让位、发起方断开四类指定场景全部实测通过
- [x] 原 45 项装机/容错自测零回归；pyflakes/compileall 干净；日志无未处理异常
- [x] Compose 增加紧限网关与三套 test profile；README 契约/配置/curl 演示齐全
- [ ] 在具备 Docker 的环境执行 `docker compose up --build` 与三个 profile 自测（余项 1）
