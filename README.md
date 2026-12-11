# 精简逻辑卷区段映射 · 双网关不停机切库平台

存储池运维场景的完整可运行实现：在**两台网关不停写**的前提下，把精简逻辑卷的
区段映射从**旧库**迁移到**新库**，通过「全局变更号 + 持久化消息队列 + 按号去重
重放 + 栅栏切流协议」保证物理块零重叠、刚回收的块立即可复用且不会被错误回填、
切库/回退零失败、确认变更不丢失，最终主库状态与「预置基线 + 队列重放」差额为 0。

整套服务仅依赖 Python 3.11 标准库（无 pip 依赖），通过一个 Dockerfile +
`docker-compose.yml` 启动**六个独立容器**：

| 容器 / 服务 | Compose 服务名 | 宿主端口 | 职责 |
|---|---|---|---|
| 网关 1 | `gw1` | **8080** → 8080 | 公开 API + 网页控制台 + 幂等路由 + 仪表盘聚合 |
| 网关 2 | `gw2` | **8081** → 8080 | 同上（无状态，双活入口） |
| 旧库 | `olddb` | 8101 → 8101 | 预置池容量/各卷合并区段/历史变更号高水位 42；切流前主库，切完被栅栏冻结 |
| 新库 | `newdb` | 8102 → 8102 | 同一份预置基线副本；持续消费队列追平；切流后主库 |
| 消息队列/协调器 | `mq` | 9000 → 9000 | 持久队列、全局递增发号器、请求幂等登记表、切流控制面、集群计数 |
| 并发客户端 | `client` | 8200 → 8200 | 8 线程混发（分配/挖洞回收/重试）+ 自动切库/回退/再切 + 全量不变量报告 |

网页控制台：<http://localhost:8080/>（gw1）、<http://localhost:8081/>（gw2）。
场景报告：<http://localhost:8200/report>（容器启动后自动跑一次完整场景，约 1–3 分钟）。

> **快照隔离、碎片合拢与写前日志恢复**：网关新增只读快照（固定当前变更号与各卷
> 区段，显示隔离块）、按请求号合拢碎片（`compact`）与 WAL 恢复演练接口；数据库
> 服务改为「写前日志 + 检查点」持久化，启动及页内触发恢复都会截断残帧、丢弃
> 未结多段搬移并报告截断字节与保留末号。详见第 10 节。

---

## 1. 快速开始（Docker Compose）

```bash
docker compose up --build -d          # 构建并启动六个容器
docker compose ps                    # 六个服务均为 healthy
docker compose logs -f client        # 观察自动场景：[scenario] DONE ok=True
curl -s http://localhost:8200/report | python3 -m json.tool | less
```

首次启动时 `client` 会等待全拓扑健康，然后自动执行一次完整场景
（`SCENARIO_OPS=240`、`SCENARIO_WORKERS=8`、固定种子 `20261210`），
报告同时写入 client 卷内 `/data/client/report.json`。

网页上可随时：

- 查看**主库与切流状态、池空闲块与物理块图、各卷合并区段、失败数、核对差额**（2 秒自动刷新）；
- **手动读写**：选择卷号 / `alloc`·`free` / 非负逻辑起始块 / 正块数 / 请求号提交；
- 点击**运行混发压测**（经网关代理触发 client 新一轮场景，已在运行时返回 409）；
- 点击**切到新库 NEW** / **完成前回退旧库 OLD**（并发流量无需暂停，在途请求自动改道）。

重置全部数据（重新从预置基线开始）：

```bash
docker compose down -v               # 删除命名卷（mq/old/new/client 数据）
docker compose up --build -d
```

> 没有 Docker 时，可用 `./verify.sh` 在本机直接拉起六个 Python 进程完成同样的
> 端到端验证（见第 6 节）。

---

## 2. 领域模型与受理规则

- 物理池固定 **256 个物理块**（每块 4 KiB，仅展示用），编号 `0..255`。
- 预置 4 个精简卷（1–4），每卷若干**已合并区段**
  `{ls 逻辑起始块, len 块数, ps 物理起始块}`，逻辑区间 `[ls, ls+len)` 与物理区间
  `[ps, ps+len)` 线性 1:1 映射。预置已用 108 块、空闲 148 块，无重叠。
- 历史变更号高水位 **`HISTORY_MAX_SEQ = 42`**（旧库保存 `history_changes`），
  运行期变更号由 MQ 发号器从 **43** 起全局递增分配。

网关按四个字段受理：**卷号 `volume_id`（≥1）、非负逻辑起始块 `logical_start`（≥0）、
正块数 `length`（≥1）、请求号 `request_id`（客户端提供，留空由网关生成）**。

### 分配 `alloc`

1. 请求的整个逻辑区间在该卷**未被任何区段占用**，否则拒收
   `LOGICAL_OCCUPIED`（返回冲突区段）；
2. 全池存在长度 ≥ `length` 的**连续空闲物理块**，按 first-fit 取最低可用段起点，
   否则拒收 `NO_CONTIGUOUS_FREE`（回带空闲区段表）；
3. 写入后做规范化合并：当新区段与邻居**逻辑紧邻且物理也紧邻**时自动合并
   （可链式合并）；只满足其一时保留独立区段。

### 回收 `free`

1. 回收区间必须**完整落在该卷已映射逻辑并集内**；与任何区段不相交、起点/终点
   落在空洞、或横跨未映射空洞，均拒收 `NOT_FULLY_MAPPED`；
2. 支持**跨多段回收**（区间覆盖若干相邻/相接区段）、**中部挖洞拆分**
   （一个区段被切成左右两块）与边缘修剪、整段回收；
3. 对应物理子区间立即回到空闲池（状态即时可见，下一次 first-fit 即可复用——
   场景 D3 专门断言刚释放的中间块立刻被新分配命中）；
4. 回收后同样执行双邻接合并规范化。

### 编号、队列与幂等

- 只有**生效**变更才调用 `POST /seq/next` 取得全局唯一、严格递增、>42 的
  `change_seq`，随后持久化到主库 `changes.jsonl`/状态并向 MQ 队列发布事件
  （事件含参数、权威 `volume_after` 与结果）。
- **拒收不发号、不推队列**（拒收仅进入请求幂等登记）。
- `(request_id, params_key)` 全链路幂等：MQ 协调器维护共享登记表，两个网关、
  切库前后都能命中；**同号同参重试返回原结果**（同一 `change_seq` 与同一区段
  快照，标记 `idempotent_replay=true`，且队列不增长）；同号不同参返回
  `409 REQUEST_ID_CONFLICT`。数据库内还有一层 `request_id` 去重作为并发兜底，
  并在重放时把生效请求的幂等记录复制到备库。

---

## 3. 切库 / 回退协议（零失败、不丢变更的关键）

控制面状态 `{primary: old|new, epoch, phase}` 由 MQ 容器持久化，网关每个请求
实时读取路由。切换由 MQ 编排（网页/场景经网关 admin 接口触发），使用
**栅栏 + 追平屏障 + 解冻备库 + 原子翻转**：

以 `old → new` 为例（回退对称）：

1. `phase=switching`（主路由暂仍是 old）；
2. 对当前主库 `olddb` 调 `POST /admin/fence`：获取引擎锁，等所有在途 apply
   完成后将其置为栅栏态，返回已提交高水位 `fence_seq`；此后 old 的新直写返回
   `409 FENCED_PRIMARY`；
3. **排空屏障**：轮询 `newdb /admin/sync`，直到其队列消费者把所有
   `seq ≤ fence_seq` 的事件按序重放完毕（new 一直在消费队列）；
4. 解冻备库 `newdb /admin/unfence`（它可能在上一次回退后处于栅栏态）；
5. 原子翻转 `primary=new, epoch+1, phase=serving` 并持久化；old 保持栅栏。

网关在路由时若收到 `FENCED_PRIMARY`，会在 25s 内等待 epoch 翻转并把**同一个
请求**透明改道到新主库重试（含传输错误/5xx 的幂等重试），因此客户端看到的是
正常 JSON 结果，切流窗口系统错误为 0。回退 `new → old` 时，old 的消费者在整个
new 主库阶段持续追队列，屏障保证回退后 old 续接全部已确认变更。

场景执行的切换序列（阈值触发，工人线程不停）：
`cutover-1（30%）→ rollback（62%）→ cutover-2 终态新库（88%）`。
报告记录每次切换耗时与栅栏/追平序号；终态断言：主库=new、old 已栅栏且直写被
拒、new 可写且网关写入路由到 new。

---

## 4. 核对方法与最终差额

`common/engine.py` 提供单一事实源引擎与核对器，网关仪表盘、client 报告、
`tools/reconcile.py`、单元测试共用：

1. 取预置基线快照（256 容量、4 卷合并区段、`history_max_seq=42`）；
2. 取 MQ 全部事件，**按 `seq` 排序并按号去重**（重复投递/重试不重复应用），
   跳过 `seq ≤ 42`（已在基线内）；
3. 两种重放互相校验：
   - **快照重放**：直接应用事件记录的权威 `volume_after`；
   - **命令重放**：用同一确定性引擎重跑原始 `params`，结果必须与事件快照逐段一致；
4. 与主库（以及 old/new 两库）实时状态比较：规范化合并区段集合、已用物理块集合
   （对称差）、物理块归属重叠数，得到 `diff = 区段差异元组数 + 已用块对称差 +
   重叠块数`。

自动场景的最终报告在 240 操作级混发下实测（固定种子，本机六进程与容器同代码）：

```
ok=true  全部断言 PASS（含快照隔离/合拢/WAL 恢复）
seq 43..203 连续、全局唯一、均 > 42；old 直写日志与 new 直写日志序号交集为空
reconcile new diff=0 / old diff=0；overlap=0；command_replay_mismatches=0
retries=40 mismatch=0；system_errors=0；switch_window_errors=0
3 次切换全部成功（约 0.5–2.2s）；两个网关均承担流量
```

`curl -s http://localhost:8200/report` 可查看完整 `checks/counters/switches`。
网页「⚖️ 核对明细」卡片与顶部「核对差额」实时显示同一结果。

---

## 5. HTTP API（网关，JSON）

所有业务接口返回 JSON；受理类请求即使业务拒收也返回 HTTP 200 且
`{"ok":false,"code":...}`，畸形请求返回 400，幂等冲突/栅栏为 409。

### 受理读写

```bash
# 分配（请求号可自定义；同号同参重试返回原结果）
curl -X POST http://localhost:8080/api/ops -H 'Content-Type: application/json' -d '{
  "request_id": "demo-alloc-1", "kind": "alloc",
  "volume_id": 1, "logical_start": 16, "length": 8 }'

# 中部挖洞回收
curl -X POST http://localhost:8080/api/ops -H 'Content-Type: application/json' -d '{
  "request_id": "demo-free-1", "kind": "free",
  "volume_id": 2, "logical_start": 8, "length": 8 }'

# 重试（可打到另一个网关 8081）
curl -X POST http://localhost:8081/api/ops -H 'Content-Type: application/json' -d '{ ...同上... }'

# 读状态：role=primary | old | new
curl http://localhost:8080/api/state?role=primary
curl http://localhost:8080/api/dashboard     # 页面全部聚合数据 + 核对
curl http://localhost:8080/api/reconcile
curl http://localhost:8080/api/health

# 快照（固定当前变更号与各卷区段，释放前隔离所涉物理块）
curl -X POST http://localhost:8080/api/snapshot -d '{"snapshot_id":"s1"}'
curl http://localhost:8080/api/snapshots
curl -X POST http://localhost:8080/api/snapshot/release -d '{"snapshot_id":"s1"}'

# 合拢碎片（有物理变动才发号入队；无变动不发号）
curl -X POST http://localhost:8080/api/compact -d '{"request_id":"compact-1"}'

# 写前日志与恢复演练
curl http://localhost:8080/api/wal/primary
curl http://localhost:8080/api/recovery/lab
```

成功响应关键字段：`ok, code, change_seq, request_id, physical_start, merged[],
segments_after[], routed_primary, epoch, idempotent_replay`；
回收响应另含 `overlapped_segments, cross_segment, freed_physical[], splits[]`。

### 切流 / 压测

```bash
curl -X POST http://localhost:8080/api/admin/cutover     # 旧库 -> 新库
curl -X POST http://localhost:8080/api/admin/rollback    # 新库 -> 旧库
curl -X POST http://localhost:8080/api/stress/start -d '{"ops":240,"workers":8}'
curl http://localhost:8080/api/stress/status
curl http://localhost:8080/api/stress/report
```

### 各容器原生接口（调试用，宿主已映射端口）

- MQ `:9000`：`GET /health`、`GET /queue/all`、`GET /queue/messages?since=N`、
  `POST /seq/next`、`GET /control/mode`、`POST /control/cutover|rollback`、
  `POST /idem/check|save`、`GET /stats`；
- 数据库 `:8101`(old) / `:8102`(new)：`GET /state`、`GET /health`、
  `GET /admin/sync`、`POST /db/apply`、`POST /db/snapshot|db/snapshot/release`、
  `POST /db/compact`、`GET /snapshots`、`GET /wal/status`、
  `GET /recovery/lab`、`POST /admin/recover`、`POST /admin/fence|unfence`、
  `GET /changes`；
- 客户端 `:8200`：`GET /report`、`GET /status`、`POST /run`、`GET /`（HTML 报告）。

---

## 6. 本机无 Docker 验证

需要 Python 3.11（仅标准库）：

```bash
./verify.sh 200            # 引擎单测 + WAL 恢复检查 + 六进程完整 E2E（200 操作）
```

或分步：

```bash
python3 scripts/selftest_engine.py     # 合并/拆分/跨段/快照隔离/碎片合拢/重放不变量
python3 -I scripts/recovery_check.py   # 崩溃注入：残帧截断/未结搬移丢弃/重复恢复一致
python3 scripts/local_e2e.py           # 六进程拓扑 + client 场景 + 报告断言
E2E_RERUN=1 python3 scripts/local_e2e.py   # 同一栈再跑一轮（网页“重新压测”路径）
E2E_AUTO=1  python3 scripts/local_e2e.py   # 模拟容器 AUTO_RUN=1 启动即跑
python3 scripts/ui_smoke.py            # 网页/仪表盘/代理/经网关触发场景的冒烟
python3 tools/reconcile.py --db-url http://127.0.0.1:8101   # 对运行栈核对
```

`scripts/local_e2e.py` 会把最新报告写到 `/tmp/gsb_last_e2e_report.json`
（二轮报告 `/tmp/gsb_last_e2e_report_rerun.json`），失败时自动打印各容器日志尾部。

---

## 7. 配置项（环境变量）

| 变量 | 默认（Compose） | 说明 |
|---|---|---|
| `SCENARIO_OPS` / `SCENARIO_WORKERS` / `SCENARIO_SEED` | 240 / 8 / 20261210 | 自动场景规模与种子 |
| `AUTO_RUN`（client） | `1` | 容器启动后自动跑一次场景 |
| `MQ_SEQ_START`（mq） | `43` | 全局发号起点（须 = `HISTORY_MAX_SEQ+1`） |
| `SWITCH_DRAIN_TIMEOUT`（mq） | `30s` | 栅栏排空屏障等待上限 |
| `GW_DISPATCH_DEADLINE`（gateway） | `25s` | 单次请求跨切流改道的最长等待 |
| `MQ_URL/OLDDB_URL/NEWDB_URL/CLIENT_URL/GW_URLS` | 容器 DNS | 各角色上游地址 |
| `DB_DATA_DIR/MQ_DATA_DIR/REPORT_PATH` | `/data/...` | 持久化路径（命名卷） |

数据持久化：MQ `state.json`（发号器/控制面/幂等表/计数）+ `queue.jsonl`
（只追加队列）；每个 DB `db_state.json`（引擎快照/去重集合/幂等/消费偏移）+
`changes.jsonl`（本库直写变更日志）；client `report.json`。

---

## 8. 目录结构

```
.
├── docker-compose.yml          # 六容器编排 + 健康检查 + 命名卷 + 网络
├── Dockerfile                  # python:3.11-slim，纯标准库，单镜像多角色
├── verify.sh                   # 本机一键验证（引擎单测 + 六进程 E2E）
├── common/
│   ├── config.py               # 池容量/预置区段/历史高水位/网络默认值
│   ├── engine.py               # 段数学：alloc/free、合并、拆分、重放、核对
│   └── http_util.py            # JSON HTTP 客户端 + ThreadingHTTPServer 基类
├── services/
│   ├── mq/server.py            # 队列 + 发号器 + 幂等登记 + 切流编排 + 计数
│   ├── db/server.py            # old/new 库：引擎落盘、apply、队列消费者、栅栏
│   ├── gateway/server.py       # 双网关：API、幂等路由、改道、仪表盘聚合
│   │   └── web/index.html      # 中文运维控制台（单文件，无构建）
│   └── client/
│       ├── scenario.py         # 混发+快照/合拢+切换+恢复演练+断言
│       └── main.py             # client HTTP 报告服务 + 启动自动运行
├── scripts/                    # 本机验证脚本（不进镜像）
└── tools/reconcile.py          # 独立核对 CLI（在线/离线数据目录）
```

## 9. 设计要点与排障

- **为什么不会物理块重叠**：所有写都在单进程引擎锁内串行决策；物理分配基于全局
  已用块集合 first-fit；切流有栅栏+追平屏障保证新主库状态不旧于旧主库最后提交；
  队列事件按全局序号有序重放并按号去重；每个产物都跑重叠检测与差额核对。
- **为什么回收块不会“刚回收又被回填复活”出错**：回收在同一事务内释放物理区间并
  立即可见；分配只可能拿到空闲连续段；迁移期间任何一方都不会基于陈旧状态分配
  （栅栏协议）；最终以队列重放为唯一权威对账。
- 若 `docker compose logs client` 中报告 `ok=false`，报告 `checks` 会列出失败项与
  细节；本机可用 `./verify.sh` 复现，并查看 `/tmp/gsb-e2e-*/logs/*.log` 各容器日志尾部。
- 想从零再看一次完整演练：`docker compose down -v && docker compose up --build -d`，
  然后等待 client 日志出现 `[scenario] DONE ok=True`。

## 10. 快照隔离、碎片合拢与写前日志恢复

### 10.1 只读快照与隔离块

`POST /api/snapshot`（或数据库 `POST /db/snapshot`）冻结**当前全局变更号**与
**各卷区段映射**，返回 `snapshot_id, change_seq, isolated_extents`。快照建立本身
是一个生效变更：取一个递增号并推入队列，备库按号重放后同样持有该快照，因此
**切库前后、两个网关都能读取同一快照**（`GET /api/snapshots` 与仪表盘
`snapshots` 字段实时显示每卷区段与隔离块）。

释放前，快照涉及的物理块即使已被回收也继续隔离：

- 分配 `alloc` 的 first-fit **跳过**所有被存活快照钉住的块，因此「总空闲够用、
  但大块分配被拒」的现象会如实出现，拒收回带 `isolated_extents` 与可分配块数；
- 碎片合拢 `compact` **不搬移**含快照块的区段，也不会把其他区段搬进隔离块；
- `POST /api/snapshot/release`（`POST /db/snapshot/release`）归还隔离块并取一个
  递增号入队；未知快照返回 `404 SNAPSHOT_UNKNOWN`，**不发号、不推队列、不改状态**；
  同请求号异参返回 `409 REQUEST_ID_CONFLICT`。

### 10.2 按请求号合拢碎片 `compact`

`POST /api/compact {"request_id": ...}` 按请求号幂等（同号同参回原结果、异参 409）：

1. 含快照块的区段**留原位**；
2. 其余区段保持各卷逻辑区间 `[ls, ls+len)` 不变，物理块按 first-fit 重新紧凑，
   同卷逻辑紧邻的区段被放到物理连续处并自动合并；
3. 无任何存活快照时，全池已用块从物理 0 开始紧凑，**空出一整段连续空闲空间**；
4. **有物理变动才发单个递增号并推队列**；无物理变动**不发号、不推队列**。

### 10.3 写前日志（WAL）与恢复

数据库采用「WAL 先写、检查点后写」：每次生效变更/快照/释放/合拢先以
`magic(4)|len(4)|crc32(4)|payload` 帧写入 `wal.bin`（事务含 `begin`/数据帧/
`commit`），再落 `db_state.json` 检查点。恢复（启动时自动、`POST /admin/recover`
页内触发）会：

- **截断残帧**：遇到半写/CRC 不符的尾部帧即截断，报告 `truncated_bytes`；
- **丢弃未结搬移**：没有 `commit` 帧或被 `abort` 的事务整体丢弃，报告
  `discarded_uncommitted_txns` / `discarded_moves`；
- **乱序记录重组**：按事务号分组、按事务内 `idx` 排序后应用；
- 报告**保留末号** `retained_seq` 与状态指纹 `fingerprint`；服务保持存活，
  **重复恢复结果一致**（第二次截断 0 字节、末号与指纹不变）。

内置样本 `GET /api/recovery/lab` 会重建一个日志，含**一个未提交的 3 段搬移**、
**乱序的提交帧**与**尾部半写帧**，两次恢复结果必须一致；`GET /api/wal/status`
可查看真实数据库的日志大小、最近一次恢复报告与恢复历史。

对应本机验证：`python3 -I scripts/recovery_check.py` 会真实重启数据库进程、
注入残帧与未结搬移后重启，断言截断字节、丢弃搬移数、保留末号、指纹一致、
服务存活与页内重复恢复一致。
