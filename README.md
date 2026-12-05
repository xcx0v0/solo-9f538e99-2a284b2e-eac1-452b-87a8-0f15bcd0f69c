# NFSv3 写回演练（单文件导出 + COMMIT 合并刷盘）

用 FastAPI 模拟"虚拟机写 NFS 共享盘"：服务端以**一个本地文件**作为磁盘，
客户端按定长块 `WRITE(UNSTABLE)`，再按块号区间 `COMMIT` 刷盘。
本轮改动把 COMMIT 做成**宽松合并的批量刷盘**：一轮里排队的所有 COMMIT 共用
一次写盘 + 一次 `fsync`，重叠块只写一遍，空闲时单独一笔也能自己完成。

> 验证状态：合并刷盘、同步中暂写、刷盘失败后重试均已在本地 uvicorn 实测通过；
> **Docker Compose 启动路径未在本环境执行（本机没有 docker）**，见"待补项"。

## 服务端模型（`app/main.py`）

| 概念 | 实现 |
| --- | --- |
| 磁盘 | 单个本地文件（`DATA_FILE`，默认 `data/export.bin`，容器内 `/data/export.bin`） |
| 块 | 定长 `BLOCK_SIZE` 字节（默认 128），块号即偏移 `block_no * BLOCK_SIZE` |
| `WRITE(UNSTABLE)` | 只进内存脏块缓存 `dirty`（带写序号），返回当前写验证值（writeverf3，8 字节 hex） |
| `COMMIT(from,to)` | 进入本轮批量队列；本轮把它与同批 COMMIT 覆盖的脏块**合并成一次写盘 + 一次 fsync**，成功后逐笔回包 |
| 每笔回包 | 原有字段 `from_block`/`to_block`/`persisted`/`verifier`，`persisted` 只含**本笔区间内**、本轮真正刷下的块；新增 `status`、`round_id`、`deferred`、`retryable`，失败时 `error`/`detail` |
| 空闲单笔 | 队列里只有一笔时照常开一轮，写完就同步，一次 `fsync`（不是空转） |
| 同步中到达的 COMMIT | 本轮已取走队列，新 COMMIT 留给**下一轮**，同下一轮的请求共用那一次 `fsync` |
| 同步中到达的 UNSTABLE 写 | 照常接受、写入成功；若命中本轮已快照的块，盘上留下的是本轮旧数据，新数据留在 `dirty` 等后续 COMMIT，该块在本轮回包中记为 `deferred` 而**不**报 `persisted` |
| 刷盘失败 | 本轮**所有** COMMIT 一起失败：HTTP 503 + `status=error` + `retryable=true`，`persisted` 为空，脏块一条不丢（若期间被新写覆盖，重试写的是新数据） |
| 空轮 | COMMIT 区间内没有脏块：不写盘、不 `fsync`，直接 200 + `persisted=[]`（计入 `empty_rounds`） |
| 重启 | `POST /admin/restart`：清空 `dirty`（未落盘写入丢失）、重新生成写验证值、`boot+1`；正在进行的刷盘不会把旧数据报成已持久 |
| 读回 | `GET /nfs/read?from_block&to_block`：只读盘上文件，未写过的尾部补零 |
| 指标 | `GET /stats`：请求数、`commits`/`commits_ok`/`commits_failed`、`syncs`（成功 fsync 次数）、`rounds`/`failed_rounds`/`empty_rounds`、`blocks_flushed`、`deferred_writes`、`pending_commits`、`flushing`、`dirty_blocks` |
| 故障注入 | `POST /admin/faults`：`fail_next_rounds` 让接下来的若干轮刷盘报错（可重试 EIO），`flush_delay_ms` 放慢写盘以便观察合并/同步中写 |

写盘在 worker 线程里做，状态锁与 I/O 锁顺序统一（`io_lock` → `lock`），
reset/restart 不会和正在进行的刷盘交错出"截断后又被写回"的假成功。

### 合并规则小结

- 一轮 = 开刷时已排队的全部 COMMIT。
- 待刷块 = 这些 COMMIT 区间命中的脏块并集；重叠块只写一遍（同一状态、一次遍历）。
- 写盘 + `fsync` 一次，成功算 1 次 `syncs`，`blocks_flushed` 加块数。
- 成功后按**每笔自己的区间**从本轮成功块里取交集返回 `persisted`；区间外/未命中/被新写覆盖的块不报。
- 失败则整轮一起失败，且不删任何脏块；`_dirty_ver` 保证"新写覆盖旧值"时重试的是新值。
- 同步中到达的请求进入下一轮，自然与下一轮共用 fsync；空闲单笔也会立即开轮。

### 客户端演练流程（`POST /exercise/run`，经 ASGI 传输调用自身 HTTP 接口）

1. **重启演练**：`GET /docs` 取 Swagger 页面字节，补零到块长整数倍，逐块 `WRITE UNSTABLE`；
   客户端为每块记录 `{data, verifier}`，未确认不释放。
2. `POST /admin/restart`：服务端丢弃全部未落盘块，写验证值变更。
3. 分两段刷盘（`[0, n/2)`、`[n/2, n)`），每段先 `COMMIT` 比对验证值，发现过期就补写，
   再 `COMMIT` 并只释放本轮确认落盘的块；区间外块继续挂起，靠写入验证值仍能识别此前重启。
4. **突发合并**：8 个块、4 笔互相重叠的 COMMIT 同时发出 → 同一 `round_id`、`syncs` 只 +1、
   `blocks_flushed` = 8（区间和 11，重叠块只写一遍）、各笔只报自己区间的块、读回逐字节一致。
5. **空闲单笔**：无并发时单发一笔 COMMIT → 一轮、一次 `fsync`、成功落盘。
6. **同步中到达的 COMMIT**：放慢写盘，等第一轮进入 sync 窗口后再发两笔 → 两笔都进下一轮、
   共用一次 `fsync`（总 `syncs` +2，`rounds` +2）。
7. **同步中暂写**：放慢写盘，等本轮 sync 中再对同块 `WRITE UNSTABLE` → 写被接受；
   本轮该块 `persisted=[]`、`deferred=[blk]`；随后单独 COMMIT 成功落盘且盘上是新数据。
8. **刷盘失败 + 重试**：注入一轮 EIO，并发两笔 COMMIT 覆盖同两块的区间 → 两笔都 503/可重试、
   `persisted=[]`；期间新写覆盖其中一块，失败后 `dirty_blocks` 仍是这两块；去掉故障重试 →
   两笔共用一轮成功，盘上是"新写的那块 + 未被覆盖的那块"。
9. 全盘读回逐字节比对全部阶段的数据。

回包按阶段分节（`phase_restart` / `phase_burst_merge` / `phase_idle_lone_commit` /
`phase_queued_during_sync` / `phase_write_during_sync` / `phase_failed_flush`），
每节带 `ok` 布尔，顶层 `all_phases_ok` 汇总；另有 `stats_delta`（本轮请求/提交/同步增量）。

## 运行（Docker Compose）

```bash
docker compose up -d --build
curl -X POST http://127.0.0.1:8000/exercise/run | python3 -m json.tool
./scripts/selftest.sh        # 触发演练并断言结果（curl + python3）
docker compose down          # 数据在命名卷 nfsdata 中，down 后仍在
```

页面：`http://127.0.0.1:8000/docs`（Swagger UI，可直接调 `/nfs/write`、`/nfs/commit`、`/exercise/run`），
`http://127.0.0.1:8000/stats`（提交数与成功同步次数对照）。

`docker compose restart nfsdrill` 即一次真实重启——进程内存中的脏块丢失、
写验证值在启动时重新生成，与 `/admin/restart` 语义一致；卷上的导出文件保留。

本地无 Docker 时等价跑法：

```bash
python3 -m venv .venv && .venv/bin/pip install -r app/requirements.txt
DATA_FILE=data/export.bin BLOCK_SIZE=128 .venv/bin/python -m uvicorn main:app --app-dir app --port 8000 &
./scripts/selftest.sh
```

纯逻辑单测（不需要服务）：

```bash
.venv/bin/python tests/test_batching.py   # 或 python -m pytest tests -q
```

## 实测（本机 uvicorn，Python 3.11.2，fastapi 0.165.1 / uvicorn 0.55.0 / httpx 0.29.0）

`POST /exercise/run`（`/docs` 1042 字节 → 9 块，随后各阶段追加，末尾共 24 块）关键片段：

```json
"phase_burst_merge": {
  "ranges": [[9,12],[11,14],[13,16],[15,17]],
  "commits": [
    {"range":[9,12],  "http_status":200, "round_id":5, "persisted":[9,10,11],  "deferred":[]},
    {"range":[11,14], "http_status":200, "round_id":5, "persisted":[11,12,13], "deferred":[]},
    {"range":[13,16], "http_status":200, "round_id":5, "persisted":[13,14,15], "deferred":[]},
    {"range":[15,17], "http_status":200, "round_id":5, "persisted":[15,16],    "deferred":[]}
  ],
  "round_ids": [5], "syncs": 1, "blocks_in_ranges": 11,
  "blocks_flushed": 8, "persisted_blocks": [9,10,11,12,13,14,15,16],
  "disk_matches": true, "ok": true
},
"phase_idle_lone_commit": {
  "block": 17, "http_status": 200, "round_id": 6,
  "persisted": [17], "syncs": 1, "pending_commits_after": 0, "ok": true
},
"phase_queued_during_sync": {
  "first_commit": {"range":[18,19], "http_status":200, "round_id":7, "persisted":[18]},
  "queued_commits": [
    {"range":[19,21], "http_status":200, "round_id":8, "persisted":[19,20]},
    {"range":[20,21], "http_status":200, "round_id":8, "persisted":[20]}
  ],
  "queued_round_ids": [8], "syncs": 2, "rounds": 2, "blocks_flushed": 3, "ok": true
},
"phase_write_during_sync": {
  "block": 21, "commit_status": 200, "persisted": [], "deferred": [21],
  "new_write_accepted": true, "second_commit_status": 200,
  "second_commit_persisted": [21], "disk_has_new_data": true, "ok": true
},
"phase_failed_flush": {
  "failed_commits": [
    {"range":[22,24], "http_status":503, "status":"error", "retryable":true, "persisted":[], "round_id":11, "error":"EIO"},
    {"range":[23,24], "http_status":503, "status":"error", "retryable":true, "persisted":[], "round_id":11, "error":"EIO"}
  ],
  "dirty_after_failure": [22,23], "retry_statuses": [200,200],
  "retry_persisted": [22,23], "retry_round_ids": [12],
  "disk_has_newer_bytes": true, "disk_has_unoverwritten_bytes": true, "ok": true
},
"stats_delta": {"requests":59,"writes":35,"commits":18,"reads":6,"syncs":9,
                "blocks_flushed":25,"rounds":12,"failed_rounds":1,"deferred_writes":1},
"disk_matches_source": true, "all_phases_ok": true
```

要点核对（均已实测）：

- 4 笔重叠 COMMIT 合并成 1 轮、1 次 `fsync`，区间并集 8 块只写一遍（区间和 11 → 写 8）；
  每笔回包只报自己区间内的块，`round_id` 相同。
- 空闲单笔 COMMIT 也完成：1 轮、1 次同步、块落盘。
- 同步窗口内到达的 2 笔 COMMIT 进入下一轮（`round_id` 7 → 8），下一轮 2 笔共用 1 次 `fsync`。
- 同步窗口内对已快照块的 UNSTABLE 写被接受（200），第一笔 `persisted=[]`、`deferred=[21]`；
  再 COMMIT 一次后落盘且盘上是新字节。
- 注入 EIO 后同轮 2 笔 COMMIT 全部 503 且可重试，`dirty_blocks` 原样保留；
  未被新写覆盖的块重试后落盘，被新写覆盖的块落的是新值。
- 重复触发 3 次演练均 `all_phases_ok=true`；真实 TCP 并发 6 笔重叠 COMMIT 也是 1 轮 1 次同步；
  非法块长 / 区间颠倒 / 未知 `stable_how` 均 422。
- `/stats` 口径：`commits_ok + commits_failed == commits`，`syncs == rounds - failed_rounds - empty_rounds`，
  `requests == writes + commits + reads`；`syncs <= rounds <= commits`（`scripts/selftest.sh` 断言）。
- 真实进程重启（`kill -9` 后重起）：未 COMMIT 的 UNSTABLE 块丢失、盘上保持旧内容、
  写验证值更换；`/docs` 页面可打开，`/stats` 可对照提交数（`commits`/`commits_ok`/`commits_failed`）与成功同步次数（`syncs`）。
- 纯逻辑单测 8 项全过（突发合并、轮中排队、同步中暂写、失败整轮+重试、空闲单笔、空轮不刷、
  重叠回包字段、reset 与刷盘交错不报假成功）。

## 待补项

- **Docker/Compose 未在本环境执行**（本机无 docker）：`docker compose up --build`、卷 `nfsdata`
  挂载、容器内 `/docs` 与 `/stats` 路径需在有 Docker 的机器上跑一遍；Compose 文件保持单服务即可。
- 合并窗口固定 `MERGE_WINDOW_MS=5`，未按负载自适应；高并发下"极限吞吐 → 窗口内全合并"未压测。
- COMMIT 合并只跨"开刷时已排队"的请求；未实现按大小/时间上限拆批（大区间会一次性占满写锁）。
- 失败注入是单点 EIO（写盘前抛错），未模拟 `fsync` 中途掉电、部分块已落盘的部分成功场景
  （当前语义是整轮回滚式失败，未清理可能已写的半截数据）。
- 写验证值仅按重启轮换，未与稳定性级别联动；未实现真实 NFSv3 offset/count、文件句柄/属性、
  `GETATTR`/`FSINFO` 等协议面。
- 客户端重试无超时/退避；网络分区、补写中途再次重启（需按块循环直到确认）未演练。
- 段数固定为 2，未参数化；`/docs` 内容随 FastAPI 版本变化，块数不固定。
- 指标为进程内计数，真实重启后清零，未持久化或导出 Prometheus。
