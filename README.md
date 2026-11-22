# PostgreSQL WAL 保留边界演练 API

用 FastAPI + SQLite 模拟 PostgreSQL 的 WAL 段回收决策：给定当前 WAL 段、物理备库回放
位置、备份任务固定起点和复制槽状态，计算**可安全回收的最高完整 WAL 段**，并以乐观
并发控制把边界持久化（边界只能前进）。

## 领域规则

一个 WAL 段是固定大小（默认 16 MiB）的连续 LSN 区间。只有**整段**都低于所有保护点
的段才能回收。保护点：

| 保护点 | 含义 |
| --- | --- |
| 当前正在写的段 | 截止 LSN 不得超过 `current_segment_start_lsn` |
| 物理备库 `replayed_lsn` | 取所有备库中**最小**（最慢/滞后备库决定上限） |
| 备份任务 `backup_start_lsn` | 备份固定 pin，回放到该点之前的 WAL 都要保留 |
| 活跃复制槽 `restart_lsn` | 槽保留 WAL 的最老位置（NULL 表示不 pin） |
| **失效（`active=false`）槽** | 列为 `blockers`，整份快照不可回收，**不能忽略** |

截止 LSN = 所有保护点 LSN 的最小值；最高可回收完整段 =
`(cutoff // segment_size - 1) * segment_size`（截止点恰好落在段边界时，该段仍被
占用，需再退一段；没有完整段时返回 `reclaimable=false`）。

## 并发与持久化语义

- 同一快照（规范化后做 SHA-256，元素顺序无关、整数与 `X/Y` 文本 LSN 等价）重试
  始终返回**同一个 plan**，`snapshot_hash` 上有 UNIQUE 约束兜底。
- 提交带 `expected_version`：与当前版本不符返回 `409 stale_version`，状态不变。
- 边界**只能前进**：过期/回退计划提交时为 no-op，版本号不增加。
- 版本检查、单调性检查与更新在单个 `BEGIN IMMEDIATE` 事务内原子完成；写入失败
  一律 ROLLBACK，旧边界保留。
- 计划、当前边界、边界推进日志全部落在 SQLite；进程重启后原样恢复（已自测）。

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| POST | `/reclaim` | 提交保护点快照，返回计划（201；相同快照幂等返回同一计划） |
| POST | `/plans/{plan_id}/commit` | 带 `expected_version` 提交；409=版本过期 |
| GET | `/plans` | 查询历史计划（含是否已提交、提交版本；默认行为不变） |
| GET | `/plans?actionable=true` | **筛选模式**：最新一份可回收且上限高于当前边界的计划 |
| GET | `/plans/next` | 同上（专用端点，响应形状与筛选模式一致） |
| GET | `/plans/{plan_id}` | 查询单个计划 |
| GET | `/boundary` | 当前已提交边界与版本 |
| GET | `/health` | 健康检查 |

### 计划筛选（`/plans/next`、`/plans?actionable=true`）

值班员不再需要翻一长串已失效的计划。筛选按**首次入库顺序**从新到旧，返回第一份
`reclaimable=true` 且 `highest_reclaimable_segment_start_lsn > 当前边界` 的计划：

```json
GET /plans/next
{
  "plan_id": "…",
  "snapshot_hash": "…",
  "reclaimable": true,
  "highest_reclaimable_segment_start_lsn": 83886080,
  "segment_size": 16777216,
  "created_at": "…",
  "boundary_version": 3,
  "boundary_lsn": 50331648,
  "boundary_lsn_text": "0/03000000"
}
```

- 找不到时 `plan_id` 为 `null`，仍返回本次筛选所用的 `boundary_version` /
  `boundary_lsn`。
- 计划与边界版本在**同一个只读事务**中读取，二者来自同一份已提交状态；可直接用
  返回的 `boundary_version` 调 `commit`。
- 相同快照重传返回首次入库的计划，不改变计划的新旧顺序；入库失败回滚后计划与
  筛选索引都不会留下；推进失败不改变任何已提交状态，筛选仍基于旧边界。
- 筛选只访问 `reclaim_frontier`（无支配计划链）上的索引条目和至多一行计划，
  与历史总数无关；推进边界只更新被提交的那一行计划，不逐条改写历史。

`GET /plans?actionable=true` 返回与 `/plans/next` 相同的一个对象（不是列表）；
不带参数时 `/plans` 的默认列表语义完全照旧。旧版本 SQLite 卷在首次启动时一次性
建立筛选索引（迁移），其历史计划随即参与筛选。

LSN 可传 uint64 整数或 PostgreSQL 风格十六进制字符串（如 `"0/03000000"`），响应中
两种形式都会给出，并附段文件名（如 `000000010000000000000002`）。

### 请求示例

```json
POST /reclaim
{
  "current_segment_start_lsn": 50331648,
  "current_segment_end_lsn": 67108864,
  "backup_start_lsn": 67108864,
  "segment_size": 16777216,
  "standbys": [
    {"name": "fast", "replayed_lsn": 83886080},
    {"name": "laggard", "replayed_lsn": 16781312}
  ],
  "slots": [
    {"name": "slot_a", "active": true, "restart_lsn": 50331648},
    {"name": "dead_slot", "active": false, "restart_lsn": 16777216}
  ]
}
```

存在失效槽时响应：

```json
{
  "reclaimable": false,
  "highest_reclaimable_segment_start_lsn": null,
  "blockers": [
    {"type": "invalid_slot", "name": "dead_slot", "detail": "..."}
  ]
}
```

提交：`POST /plans/{id}/commit`，body `{"expected_version": 0}`。

## 本地运行

```bash
pip install -r requirements.txt
WAL_REHEARSAL_DB=./data/wal_retention.db uvicorn app.main:app --reload
# 自测（无需运行服务，使用 FastAPI TestClient + 临时库）
python -m pytest tests/ -q
# 对已运行服务的端到端冒烟（仅用标准库）
python scripts/smoke_test.py http://127.0.0.1:8000
```

## Docker Compose

```bash
docker compose up --build -d
curl http://127.0.0.1:8000/health
docker compose logs -f
```

SQLite 数据保存在命名卷 `wal_retention_data`（容器内 `/data`），`docker compose
down` 不会删除卷；如需清空：`docker compose down -v`。

## 目录结构

```
app/
  lsn.py         # LSN 解析/格式化、段对齐与最高完整段计算（纯函数）
  retention.py   # 保护点汇总、失效槽阻塞、快照规范化哈希（纯函数）
  schemas.py     # Pydantic 请求/响应模型
  storage.py     # SQLite：plans 表、边界 meta、boundary_log、reclaim_frontier、
                 #   原子提交、旧卷迁移、筛选查询
  main.py        # FastAPI 路由
tests/           # 48 个 pytest 用例（纯逻辑 + API + 重启/写失败/并发 + 筛选/10 万历史/旧卷）
scripts/smoke_test.py      # 对真实 HTTP 服务的标准库冒烟脚本
scripts/self_test_filter.py # 10 万条不同分布 / 旧卷的筛选自测
docs/SELF_TEST.md          # 筛选功能的自测报告（已实现 / 已验证 / 未完成）
```
