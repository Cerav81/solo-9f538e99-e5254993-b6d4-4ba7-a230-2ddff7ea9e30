# `/plans` 筛选模式自测报告

日期：2026-11-22

## 1. 需求与实现

值班员从 `/plans` 找能推进 WAL 回收边界的计划时，原先需要翻过大量已失效的结果。
本次新增**筛选模式**：

| 需求 | 实现 |
| --- | --- |
| 增加筛选模式 | `GET /plans?actionable=true`（与 `/plans/next` 等价） |
| 按原有新旧顺序找最新一份 | 按首次入库顺序（`plans.rowid`）从新到旧，取第一份满足条件的计划 |
| 可回收 | 仅 `reclaimable = 1` 且 `highest_segment_lsn` 非空 |
| 上限高于当前边界 | `highest_segment_lsn > 当前已提交 boundary_lsn`（严格大于） |
| 返回计划编号和本次边界版本 | `plan_id`、`boundary_version`、`boundary_lsn`、`boundary_lsn_text` |
| 找不到编号留空 | `plan_id: null`，仍返回本次筛选的边界版本 |
| 10 万条历史时访问量不随总数线性增长 | `reclaim_frontier` 无支配链 + `idx_reclaim_frontier_lsn` 索引定位；每次筛选只读 1 条索引条目 + 至多 1 行计划 |
| 推进边界不逐条改写历史 | `commit_plan` 只 `UPDATE plans ... WHERE plan_id = ?` 一行，并追加 `boundary_log` 一行 |
| 计划编号与边界版本对应同一提交状态 | `find_reclaim_plan` 在同一个只读事务里读取 `boundary_lsn`、`boundary_version` 和计划行 |
| 相同快照重传仍按首次入库排序 | 重传命中 `snapshot_hash` 唯一约束时直接返回首条，不更新 `created_at`、不重排筛选索引 |
| 入库失败的计划不可见 | 计划行与筛选索引在同一事务写入；任一步失败整体 ROLLBACK |
| 推进失败不改变筛选所用边界 | 提交失败 ROLLBACK，`meta.boundary_*` 与 `boundary_log` 均不变 |
| 旧 SQLite 卷参与查询 | 启动时一次性迁移（`meta.reclaim_frontier_built` 标记），旧 `plans` 全量进入筛选索引 |
| 默认列表照旧 | 不带 `actionable` 时 `GET /plans` 仍返回原 `PlanSummary` 列表 |

### 关键结构

- `reclaim_frontier`：只保存“没有被更晚且上限不低于自己的计划支配”的计划。按
  `seq` 升序，`highest_segment_lsn` 严格递减。
- 新计划入库时删除所有 `highest_segment_lsn <= 新值` 的旧条目，再追加自己；每条
  被删记录一生只删一次，摊销成本为 O(1)。
- 筛选时 `WHERE highest_segment_lsn > boundary ORDER BY ... LIMIT 1` 走索引，
  取“刚好高于边界”的那条——它正是按入库顺序最新的一份可用计划。
- 旧卷迁移用与在线追加完全相同的规则（按 `rowid` 升序的单调栈），因此迁移结果
  与逐条在线写入的索引逐行一致（有测试对比）。
- 边界版本与计划在同一 `BEGIN ... COMMIT` 读事务中取得，不会出现“用旧边界选计划、
  却报新版本号”的混合状态。

## 2. 已验证项

### 2.1 自动化测试（`python3 -m pytest tests/ -q`）

**48 passed**。新增 `tests/test_next_plan.py` 覆盖：

| 场景 | 用例 |
| --- | --- |
| 默认列表不变 | `test_default_list_unchanged` |
| 取最新可用计划并返回边界版本 | `test_filter_picks_newest_plan_above_boundary` |
| 更新的失效/不可回收计划不遮蔽更旧可用计划 | `test_filter_finds_older_plan_when_newer_ones_are_stale`、`test_filter_scan_skips_stale_suffix_on_legacy_history` |
| 跳过不可回收与已失效计划 | `test_filter_skips_unreclaimable_and_stale_plans` |
| 同上限取最新；快照重传保持首次顺序 | `test_filter_tie_keeps_newest_and_retry_keeps_first_order` |
| 返回的版本可直接用于提交，提交后不再命中 | `test_filter_after_boundary_advance_uses_new_version_atomically` |
| 入库失败（前台索引写失败）计划不可见 | `test_failed_insert_is_invisible_to_filter` |
| 推进失败不改变筛选边界 | `test_failed_boundary_advance_keeps_filter_boundary` |
| 旧卷计划参与筛选，新计划接续 | `test_legacy_volume_plans_participate_in_filter` |
| 10 万条历史 4 种分布，前沿有界/查询计划走索引 | `test_frontier_bounded_on_100k_history[increasing/decreasing/sawtooth/same]` |
| 推进边界只改一行历史计划 | `test_boundary_advance_does_not_rewrite_history` |
| 10 万旧卷一次性迁移、重开不重建 | `test_migration_once_for_large_legacy_volume` |
| 200 条随机历史 × 6 个边界与暴力“从新到旧扫描”结果一致 | `test_filter_matches_bruteforce_on_random_history` |
| 旧卷迁移结果与在线追加结果逐行一致 | `test_legacy_rebuild_matches_live_insert_order` |
| 并发提交时计划与版本来自同一快照 | `test_filter_reads_plan_and_version_from_one_snapshot` |

原有 29 个用例（幂等、陈旧版本、单调边界、重启恢复、写失败回滚、失效槽等）全部
保持通过，默认 `/plans` 行为未变。

### 2.2 长历史分布（`python3 scripts/self_test_filter.py`，默认 10 万条）

本机（Python 3.11 / SQLite 3.40.1 / 容器外）实测：

| 分布 | 前沿条目 | 筛选读取行数 | 单次筛选耗时 | 建索引耗时 |
| --- | --- | --- | --- | --- |
| 递增（每个新计划都更大） | 1 | 2 | ~0.08 ms | ~1.6 s |
| 递减（每个计划都更小） | 100000 | 2 | ~0.09 ms | ~1.6 s |
| 锯齿（1..100 循环） | 1 | 2 | ~0.08 ms | ~1.6 s |
| 全部相同 | 1 | 2 | ~0.08 ms | ~1.6 s |

说明：

- “递减”是唯一无法压缩的分布——每份计划都是某个边界的唯一答案，前沿等于答案集
  本身。即使如此，**筛选**仍只走索引路径、读取 2 行，耗时与历史长度无关。
- `EXPLAIN QUERY PLAN` 为
  `SEARCH f USING INDEX idx_reclaim_frontier_lsn (highest_segment_lsn>?)`，
  无 `SCAN`。
- 边界推进检查：对 10 万行历史推进一次边界，`committed` 与 `commit_version`
  恰好只在一行上变化（即被提交的那份计划），其余 99999 行不变。

### 2.3 边界变动

- 边界 0 → 提交计划（上限 5 段）→ 筛选不再返回该计划，返回 `boundary_version=1`。
- 边界之上没有任何计划时 `plan_id=null`，版本/边界照常返回。
- 回退/过期计划提交为 no-op，筛选仍基于旧边界（`test_failed_boundary_advance_*`、
  原有 `test_boundary_can_only_move_forward`）。
- 用一个更新的高上限计划推进后，下一次筛选选中新计划，版本同步递增。

### 2.4 旧卷

- 用**仅含旧 schema**（`meta`/`plans`/`boundary_log`，无 `reclaim_frontier`）
  的数据库启动：旧计划参与 `/plans/next` 与 `/plans?actionable=true`。
- 迁移在单事务内完成并写入 `meta.reclaim_frontier_built`；重开不重建
  （10 万行迁移 ~0.2 s，重开远低于迁移耗时的 1/3）。
- 旧卷上用 API 对旧计划 `commit` 成功，边界版本递增，筛选随后不再命中。
- 默认 `/plans` 列表对旧卷仍按 `rowid` 倒序返回。

### 2.5 端到端

- `python3 scripts/smoke_test.py <url>` 对真实 uvicorn 服务 **19 项全 PASS**，
  含筛选模式返回、`/plans?actionable=true` 与 `/plans/next` 一致、用筛选返回的
  `boundary_version` 提交成功。
- 验证了同一快照重传返回同一 `plan_id` 且不打乱筛选顺序。

## 3. 未完成 / 限制

1. **Docker Compose 未在本环境实际启动**：当前沙箱无 docker/`docker compose`。
   已检查 `Dockerfile`（新增 `COPY docs ./docs`）、`docker-compose.yml`、
   `WAL_REHEARSAL_DB=/data/wal_retention.db` 与命名卷配置一致；容器内启动命令、
   健康检查、环境变量均未改动，但“`docker compose up --build` 成功”属于未实测项，
   需在具备 Docker 的环境复核。
2. **递减分布下前沿不可压缩**：如上表，严格递减历史的前沿条目等于历史条数。筛选
   仍是索引定位、常数行读取，但索引本身占空间为 O(历史)。这是“每个计划都可能是
   某个边界的答案”的逻辑必然，未做进一步压缩。
3. **单次入库的最坏复杂度**：插入一个上限高于所有旧计划的新计划，会一次性删除整条
   旧前沿。总删除次数受“每条记录只删一次”约束（摊销 O(1)），但单次请求可能触及
   较多索引条目。需求约束针对“筛选”和“推进边界”，未对入库做常数时间要求。
4. **默认列表仍为 `ORDER BY rowid DESC LIMIT n`**：深分页（大 `offset`）场景没有
   做 keyset 分页；本次需求只要求筛选模式避免线性增长，默认列表照旧。
5. **前沿索引由应用维护**：若外部进程绕过 `insert_plan` 直接写 `plans` 表，前沿不会
   自动更新；正常 API 路径与旧卷迁移不受影响。`meta.reclaim_frontier_built` 存在时
   不会二次迁移。
6. **多进程写入**：依赖 SQLite `BEGIN IMMEDIATE` + `busy_timeout` 串行化；同一
   快照并发插入的失败分支按“先入库者胜”返回已有计划（已处理
   `sqlite3.IntegrityError`）。未做跨多个应用实例的专门压测。
7. **接口形状**：`/plans?actionable=true` 返回单个对象（非列表），与
   `/plans/next` 相同；默认（不带参数）仍是原列表，不影响既有调用方。若调用方
   已给 `/plans` 传 `actionable` 参数需按新形状解析。

## 4. 复现命令

```bash
# 全量测试
python3 -m pytest tests/ -q

# 10 万条不同分布的筛选自测（含旧卷迁移）
python3 scripts/self_test_filter.py
python3 scripts/self_test_filter.py --rows 1000   # 快速冒烟

# 真实服务冒烟
WAL_REHEARSAL_DB=/tmp/wal.db uvicorn app.main:app --port 8000 &
python3 scripts/smoke_test.py http://127.0.0.1:8000
```
