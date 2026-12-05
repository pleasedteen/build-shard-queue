# buildqueue — 持久化构建校验队列

把构建校验派发给多个**独立工作进程**的持久化队列。纯 Python 3.11 标准库
实现，零第三方依赖；持久化可选 **SQLite（WAL）** 或 **本地文件（fcntl 锁 +
原子替换）**，两种后端行为一致、共用同一套测试。

---

## 1. 工作模型与生命周期

```
上游                服务端 (HTTP + 持久化)                 工作进程
 │  POST /batches       │                                  │
 │ ───────────────────► │ batch: planning                  │
 │                      │ task(plan): pending               │
 │                      │ ◄──── POST /claim?kind=plan ─────│ 规划进程
 │                      │ ───── token + lease ───────────► │
 │                      │ ◄── POST manifest/chunks (边枚举边上传，分块)
 │                      │      要求 X-Task-Token 仍有效     │
 │                      │ ◄── POST manifest/complete        │
 │                      │ batch: validating (空清单直接 completed)
 │                      │ task(plan): done                  │
 │                      │ shard tasks: pending              │
 │                      │ ◄──── POST /claim?kind=shard ────│ 校验进程 ×N
 │                      │      规划/分片共用同一在途额度     │
 │                      │ ◄── POST shard-result (回执，须持有效租约)
 │  GET /batches/{id}   │ 全部分片 done/failed → completed  │
 │ ◄──────────────────► │                                  │
```

### 状态机

* **任务**（`plan` 与 `shard` 共用）：`pending → claimed → done | failed`；
  `claimed` 租约到期后自动回到 `pending`，可被其他进程重新领取（`attempts+1`）。
* **批次**：`planning → validating → completed`；规划失败为 `planning → failed`。
  空清单在 `manifest/complete` 接受的同一事务里直接 `completed`。

### 关键保证（与需求逐条对应）

| 需求 | 实现方式 |
|---|---|
| 整份清单被接受后，工作进程才能领取分片 | 分片领取的 SQL/过滤条件强制 `batches.state='validating'`；规划期内所有分片对 claim 不可见 |
| 规划与分片领取共用一个在途上限 | `claim` 在同一事务里统计 `state='claimed'` 的**全部**任务数（不分 kind），超过 `capacity` 即拒绝 |
| 额度为 1、清单远大于额度也能跑完 | 领取与提交都是短事务；完成一个释放一个名额，循环至耗尽（见一致性测试 `test_capacity_one_drains_entire_large_manifest`） |
| 两类任务都支持续租，到期可换手 | 工作进程内置心跳线程（租约 1/3 周期续租）；服务端 claim 时先回收过期租约，旧 token 立即失效 |
| 提交清单/回执时领取仍有效才接受 | 所有变更接口校验 `state='claimed' AND token 匹配 AND lease_expires_at > now`，否则 `409 lease_lost` |
| 重启后已接受结果保留、未完工作可继续 | 结果与清单随事务落盘；启动时只把残留 `claimed` 重置为 `pending`（`reset_claims_on_startup`），不动 done 数据 |
| 内存开销与清单总长无关 | 清单按 chunk 流式追加、单请求体受 `--max-body-bytes` 限制；查询分片走 `LIMIT/OFFSET` 分页，从不整表加载 |
| 一个规划暂停上传不阻塞其他批次 | 额度按任务而非批次计数；其他批次已领取任务的提交与新派发独立进行（见 `test_paused_planner_does_not_block_other_batches` 与 e2e） |
| 上传失败可恢复 | 已接受前缀可通过 `GET .../manifest/progress` 查询；重复投递相同前缀幂等，乱序/空洞返回 `400/409` |

---

## 2. 启动方式

```bash
cd buildqueue

# SQLite（默认，推荐）
python3 -m bq.cli serve --db ./run/queue.sqlite3 --capacity 3 --lease 15 --port 8088

# 或本地文件持久化（--db 是目录，自动创建）
python3 -m bq.cli serve --store file --db ./run/queuedir --capacity 3 --lease 15
```

参数：`--capacity`（规划+分片共享在途上限，默认 4）、`--lease`（租约秒数，
默认 15）、`--max-body-bytes`（单次请求/单个分片块上限，默认 8 MiB）。

### 生成构建/校验夹具

```bash
python3 -m bq.fixture_gen --out ./fixtures --batch-id demo --shards 20 --shard-kb 4
# 生成 fixtures/plans/demo.plan.json（含每片 size + sha256）和 fixtures/demo/shard-*.bin
# 可选 --corrupt-index 2 制造一个被篡改的分片（校验必须报 checksum mismatch）
```

### 拉起工作进程（可在不同机器/终端，各自独立进程）

```bash
# 规划进程：读取 <plan-dir>/<batch>.plan.json，分块上传清单
python3 -m bq.planner --url http://127.0.0.1:8088 \
    --plan-dir ./fixtures/plans --chunk-size 8

# 校验进程：按清单重算分片 sha256 并提交回执（可启动任意多个）
python3 -m bq.validator --url http://127.0.0.1:8088 --plan-dir ./fixtures
```

### 上游操作

```bash
python3 -m bq.cli submit --batch demo          # 提交批次（先于规划进程领取即可）
python3 -m bq.cli status --batch demo          # 批次状态
python3 -m bq.cli shards --batch demo          # 逐片结果
python3 -m bq.cli health                       # 容量、租约、各状态计数
```

工作进程故障注入开关（测试用，正常运行无需关注）：planner 的
`--pause-after/--pause-seconds/--stall`；validator 的 `--hold-only/
--fail-every/--work-seconds`；两者均有 `--exit-when-idle/--max-tasks`。

---

## 3. HTTP 接口说明

所有请求/响应均为 JSON；变更类接口需要请求头 `X-Task-Token: <claim 时返回的 token>`。
错误统一为 `{"error": <code>, "message": ...}`，HTTP 状态码语义化
（400 参数错、404 不存在、409 冲突/租约失效）。

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/healthz` | 存活与统计（capacity、lease、各状态任务/批次计数、in_flight） |
| POST | `/batches` | 建批次，body `{"batch_id": "b1"}` → 201，同时生成 pending 规划任务 |
| GET | `/batches/{id}` | 批次状态（state、total/done/failed_shards、completed_at…） |
| POST | `/batches/{id}/manifest/chunks` | **流式上传清单块**，header 带 token；body 见下 |
| POST | `/batches/{id}/manifest/complete` | 声明清单完整；接受后批次进入 validating（空清单直接 completed） |
| POST | `/batches/{id}/fail` | 规划失败，body `{"reason": "..."}`，批次 failed |
| GET | `/batches/{id}/manifest/progress` | 已接受前缀 `{"accepted": n, "next_seq": n}`，用于断点续传 |
| GET | `/batches/{id}/shards?offset=0&limit=100` | 分片结果分页（默认 100，上限 1000） |
| POST | `/claim?wait=20&kind=plan\|shard` | 长轮询领取；无任务 25s 内循环，仍无则 **204**；成功 200 |
| POST | `/tasks/{id}/renew` | 续租（header token），返回新的 `lease_expires_at` |
| GET | `/tasks/{id}` | 任务详情 |
| POST | `/tasks/{id}/shard-result` | 分片回执（header token），body 见下 |

### 清单块 body

```json
{
  "start_seq": 0,
  "shards": [
    {"shard_id": "demo-s0000", "file": "shard-0000.bin", "size": 4096,
     "checksum": "ab12..."}
  ]
}
```

* `start_seq` 必须接上已接受前缀；相同前缀重投幂等，已接受 seq 上
  `shard_id` 不一致返回 409，出现空洞返回 400。
* 单块大小即传输缓冲规模；服务端不持有“整份清单”的内存结构。

### 领取响应

```json
{"token": "f1c2...",
 "task": {"id": "task-...", "batch_id": "demo", "kind": "shard", "seq": 3,
          "state": "claimed", "attempts": 1, "payload": {...},
          "claimed_at": 1700.0, "lease_expires_at": 1715.0}}
```

### 分片回执 body

```json
{"status": "done", "detail": {"expected": "ab12...", "actual": "ab12..."}}
```

`status` 仅允许 `done|failed`。租约失效时提交返回 `409 lease_lost`，
该任务会被其他进程重新领取；对**已接受**回执的重复投递幂等返回原结果。

### 长轮询与重启

* `POST /claim?wait=20`：无可用任务（额度满或队列空）时挂起，分片完成释放
  名额会即时唤醒等待者；服务停机也会唤醒并返回 204。
* 客户端（`bq/client.py`）对连接错误和 502/503 自动退避重试，因此工作进程
  在服务重启窗口内不会退出。

---

## 4. 持久化

### SQLite（`--store sqlite`，默认）

WAL 模式，所有状态变更走短 `BEGIN IMMEDIATE` 事务；读为 WAL 快照。
文件：`<db>`、`<db>-wal`、`<db>-shm`。

### 本地文件（`--store file`）

目录内 `state.json`（单文档，临时文件 + `fsync` + `os.replace` 原子落盘）
与 `state.lock`（`fcntl.flock`，同时跨线程/跨进程互斥；读取共享锁）。

两种后端实现同一 `Driver` 接口（`bq/storage.py`），一致性测试对二者跑
**完全相同**的 14 个场景（注入时钟，租约到期/重启确定性触发）。

---

## 5. 测试：一条命令，80 秒内，可读输出

```bash
./run_tests.sh                 # 等价 python3 tests/run_all.py
./run_tests.sh --store file    # 端到端改用文件后端
./run_tests.sh --store both    # 两套后端各跑一遍端到端（约 42s）
```

输出分两段，结尾给出汇总与 `RESULT: ALL PASS / FAIL`，并校验 80 秒预算：

1. **驱动一致性测试（28 项）**：SQLite + 文件双后端、假时钟，覆盖共享在途
   上限、capacity=1 抽干大清单、空清单直完、续租、过期换手、重启保留、
   幂等/空洞/冲突、分页、规划暂停不阻塞其他批次等。
2. **多进程端到端（5 个真实子进程场景）**：
   * 多进程派工：2 规划/多校验进程并行跑 3 个批次（含空清单直完、真实 sha256 校验）；
   * **规划超时换手**：规划进程上传 10 片后停掉心跳，租约到期被第二个规划进程
     从 seq 10 续传并完工；
   * **校验超时换手**：校验进程只占不续租，分片到期后被另一进程接手（`attempts≥2` 为证）；
   * **服务重启**：校验进行到 2/24 时杀掉服务与全部工作进程，重启后已接受回执
     保留、残留租约清空、新进程把批次跑完；
   * 真实失败回执：被篡改分片返回 `checksum mismatch`，批次仍正常完工。

最近一次实测：`--store both` 全绿，耗时约 42s（预算 80s）。
端到端的进程日志保存在临时目录并在失败时打印路径。

---

## 6. 目录结构

```
buildqueue/
├── bq/
│   ├── storage.py        # Driver 抽象 + 状态常量
│   ├── sqlite_store.py   # SQLite/WAL 驱动（含清单 payload 校验）
│   ├── file_store.py     # 文件/fcntl 驱动（同一接口、同一校验）
│   ├── service.py        # 服务门面：容量、租约、时钟注入
│   ├── server.py         # ThreadingHTTPServer + 路由 + 长轮询
│   ├── client.py         # urllib JSON 客户端（断线重试）
│   ├── planner.py        # 规划工作进程（分块上传/断点续传/心跳）
│   ├── validator.py      # 校验工作进程（sha256 校验/心跳/换手）
│   ├── workers_common.py # 心跳线程、信号处理
│   ├── checksum.py       # 夹具读取与 sha256
│   ├── fixture_gen.py    # 夹具生成器
│   ├── cli.py            # 统一入口（serve/submit/status/shards/health）
│   └── errors.py         # 错误类型 → HTTP 状态码
├── tests/
│   ├── conformance.py    # 双后端一致性测试（unittest）
│   ├── e2e.py            # 多进程端到端场景
│   └── run_all.py        # 一键测试入口
├── run_tests.sh
└── requirements.txt      # 无第三方依赖（仅标准库）
```
