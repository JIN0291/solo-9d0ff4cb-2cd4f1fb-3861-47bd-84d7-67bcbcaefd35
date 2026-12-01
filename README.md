# Cold-store replica replay & export drill

FastAPI + SQLite 本地演练：冷库值班员从只读副本按测点导出读数，副本同时按提交顺序
追上主库的新增与到期删除；冷库换主后，用两阶段换主 API 把副本接到新主库。

## 启动

```bash
docker compose up --build -d
# open http://localhost:8000/docs
docker compose down          # keeps the replica-data volume
docker compose down -v       # wipes replica state
```

环境变量：`DB_PATH`（默认 `/data/replica.db`）、`RETENTION_LIMIT`（默认 `2`，
即最多留存 2 条仍被导出使用的已删读数）。本地不带 Docker 时：

```bash
pip install -r requirements.txt
uvicorn app.main:app --reload --port 8000
```

## 演示脚本

在服务运行后、`down` 之前执行，可复现实测结论：

```bash
python scripts/demo.py             # 回放/导出/留存/撤销主线（BASE_URL 可覆盖）
python scripts/demo_failover.py    # 换主：正常切换、旧任期迟到、准备期回放越界
```

两个脚本都要求全新副本（`docker compose down -v` 后重开），默认目标
`http://127.0.0.1:8000`，可用 `BASE_URL` 覆盖。也可以直接在 `/docs` 页面按
下表手动点出同样的流程。

## API（也可在 /docs 直接点）

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/ingest` | 把主库提交按顺序追加到回放日志（不改变可见状态）；带当前任期 `term`，省略按 0 |
| POST | `/replay` | 按 seq 回放待应用提交；`limit` 分批，`fail_at_seq` 模拟失败并整批回滚 |
| POST | `/leadership/prepare` | 换主准备：当前任期、最后共同序号、新主库日志尾部；不动线上状态 |
| POST | `/leadership/commit` | 正式换主；冲突返回 409 且整体不变，成功则换尾并把任期加一 |
| GET | `/points/{point}/readings` | 回放后的现状，`after`/`limit` 按编号翻页 |
| POST | `/exports` | 开启导出：固定开启时可见的读数编号，不复制读数快照 |
| GET | `/exports/{id}` | 导出状态、开启水位、被撤时间与原因 |
| GET | `/exports/{id}/readings` | 按编号翻页读原快照；被撤销返回 410 |
| GET | `/state` | 当前任期、待提交换主准备、回放水位、待回放数、留存已删读数、全部导出 |

## 语义要点

1. **按提交顺序回放**：`oplog.seq` 即提交顺序，`replay` 单事务顺序应用；
   任一条失败（含 `fail_at_seq`）整批回滚——读数、导出、留存、水位全部不变，日志留待重试。
2. **普通查询看现状**：测点查询只返回 `status='active'` 的读数，按 id 升序 keyset 翻页。
3. **导出轻量开启**：开启时只把当时可见的读数 id 写入 `export_pins`（外加一个全局
   单调 `created_seq` 作为先后次序），不复制读数内容；之后翻页通过 id join 回读原行。
4. **回放不等导出**：整个进程一把可重入锁，回放与取页都是短事务，导出没有"会话"要关闭。
5. **留存上限**：仍被任一启用导出使用的已删读数（悬挂行的 `status='deleted'`）最多保留
   `RETENTION_LIMIT` 条，**按去重后的读数编号计数**，多条导出共用只算一条。每个删除提交
   应用后检查一次；超额时反复挑"仍需要已删读数、创建最早"的启用导出撤销，直到不超额或
   没有可撤的导出。撤销会释放它的编号，独占的已删行随即被清理。
6. **撤销后**：该导出再取页返回 `410 export_revoked`（附撤销时间/原因）；其它导出继续
   翻自己的原快照，未受影响的导出页无需重开。

## 换主（leader switch）语义

副本在 `meta` 中持久化当前**任期**（初始为 0），重启后仍然生效。

- **两阶段**：
  - `POST /leadership/prepare` 提交 `{term, common_seq, new_ops}`——当前任期、两边最后一条
    相同提交的序号（没有共同提交填 `0`）、新主库此后的日志列表（允许为空）。准备只写入
    暂存表 `leadership_stage(_ops)`，**不碰**线上日志、读数、导出和任期；期间旧主库的提交
    照常 `/ingest` 与 `/replay`。重复准备会整体替换上一份暂存。
  - `POST /leadership/commit` 提交 `{term}`（回显准备时的任期），在单事务内完成切换。
- **正式换主的冲突（HTTP 409，整笔回滚，日志/读数/任期保持尝试前状态）**：
  - `term_changed`：没有暂存、回显任期与暂存或当前任期不一致（已被更新的准备替换，或已换过）；
  - `common_seq_not_found`：非零的共同序号在本地日志中不存在（`common_seq=0` 永远合法）；
  - `watermark_past_common`：回放水位 `applied_seq` 已越过共同序号，截断会撤销已应用的提交。
- **换主成功**：保留共同提交及其之前的日志，删除其后的所有日志；新主库日志从
  `common_seq+1` 开始连续编号写入（含重置 SQLite AUTOINCREMENT 计数，空尾部也不会跳号），
  之后的 `/ingest` 接着该编号继续；任期在当前值上加一，暂存被清空。读数/导出不重建——
  共同前缀内的水位和可见状态原样保留，新尾部作为待回放日志等 `/replay` 应用。
- **`/ingest` 的任期门禁**：只接收当前任期，请求体带 `term`（省略视为 0）。旧任期的迟到
  提交、以及任何非当前任期的提交都返回 `409 stale_term` 且不写日志；任期持久化，**重启后
  迟到的旧任期提交照样拒绝**。
- **`/state`**：顶层返回 `term`，并在 `pending_switch` 中展示已暂存未提交的换主准备
  （无暂存时为 `null`）。

## 代码结构

- `app/db.py` — SQLite 模式、回放引擎、留存与撤销、导出的 keyset 查询、换主暂存/提交与任期门禁。
- `app/main.py` — FastAPI 路由与 OpenAPI 文档，`create_app()` 便于测试。
- `tests/test_api.py` — 20 个用例覆盖回放顺序/分批/失败回滚、现状查询、导出快照、
  共用计数、按早到晚撤销、410 与继续翻页、参数校验，以及换主正常路径、空尾部连续编号、
  共同序号 0、旧任期拒绝（含重启）、三类换主冲突的整体回滚、准备/入参校验。
- `scripts/demo.py` — 实跑回放/导出主线并打印每个导出是撤销还是仍可翻页。
- `scripts/demo_failover.py` — 实跑换主三场景：正常切换、旧任期迟到、准备期回放越界。

