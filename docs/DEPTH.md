# 架构深度与陷阱登记

- 项目名称：零担干线班次增量索引发布与停运线路撤单回滚 (`freight_lane_index`)
- 领域方向：`AI/ML - 搜索与推荐`
- 运行形态：纯 Python 3.11 标准库后端（CLI / `ThreadingHTTPServer` HTTP API + SQLite WAL）
- 状态传播主链路：`lane_version_ring`（SQLite WAL 乐观锁世代切换/回退） → `corridor_dual_index` & `orphan_route_pruner`（双模段物化与停运墓碑压缩） → `weather_halt_rollback`（极端天气撤单回滚与 HMAC 凭证签发） → `route_matcher_core`（严格基于活跃世代检索） → `dispatch_snapshot_db`（守恒核验与零僵尸班次审计）

## 功能模块

| 编号 | 模块子包 | 核心职责与跨模块契约 | 核心源码文件 | 独立测试文件 |
| --- | --- | --- | --- | --- |
| M1 | `waybill_stream_buf` | 余舱变更流清洗校验、半开发车时间窗 `[start, end)` 重叠检测、事件幂等去重与修订高水位防回退 | `src/freight_lane_index/waybill_stream_buf/contracts.py`, `src/freight_lane_index/waybill_stream_buf/stream_validator.py`, `src/freight_lane_index/waybill_stream_buf/service.py` | `tests/test_waybill_stream_buf.py` |
| M2 | `corridor_dual_index` | 起讫点城市对/干线走廊/枢纽倒排索引与 6 维 L2 时效向量双模段构建、配置摘要缓存失效与 WAL 持久化 | `src/freight_lane_index/corridor_dual_index/contracts.py`, `src/freight_lane_index/corridor_dual_index/dual_segment_builder.py`, `src/freight_lane_index/corridor_dual_index/service.py` | `tests/test_corridor_dual_index.py` |
| M3 | `lane_version_ring` | SQLite WAL 干线班次世代指针环、`BEGIN IMMEDIATE` 乐观锁 CAS 原子切换、历史世代环留存与原子回退 | `src/freight_lane_index/lane_version_ring/contracts.py`, `src/freight_lane_index/lane_version_ring/ring_ledger.py`, `src/freight_lane_index/lane_version_ring/service.py` | `tests/test_lane_version_ring.py` |
| M4 | `route_matcher_core` | 多路得分校准融合、最大值平移 Softmax/LogSumExp 稳定计算、空命中安全返回、单条/拼批不变检索与确定性平局决胜 | `src/freight_lane_index/route_matcher_core/contracts.py`, `src/freight_lane_index/route_matcher_core/hybrid_ranker.py`, `src/freight_lane_index/route_matcher_core/service.py` | `tests/test_route_matcher_core.py` |
| M5 | `weather_halt_rollback` | 极端天气与高速封路波及面评估、定向走廊停运新世代发布或强制整代回退、HMAC-SHA256 停运凭证签发与验签 | `src/freight_lane_index/weather_halt_rollback/contracts.py`, `src/freight_lane_index/weather_halt_rollback/halt_coordinator.py`, `src/freight_lane_index/weather_halt_rollback/service.py` | `tests/test_weather_halt_rollback.py` |
| M6 | `orphan_route_pruner` | 停运墓碑登记、悬空倒排与向量引用扫描、过期班次剔除、无孤儿段压缩与旧世代索引段回收 | `src/freight_lane_index/orphan_route_pruner/contracts.py`, `src/freight_lane_index/orphan_route_pruner/tombstone_compactor.py`, `src/freight_lane_index/orphan_route_pruner/service.py` | `tests/test_orphan_route_pruner.py` |
| M7 | `dispatch_snapshot_db` | WAL 与双模段班次/吨位/方量守恒核验、已停运走廊零僵尸班次实测探针与 `fsync + os.replace` 原子 JSON 快照导出 | `src/freight_lane_index/dispatch_snapshot_db/contracts.py`, `src/freight_lane_index/dispatch_snapshot_db/conservation_auditor.py`, `src/freight_lane_index/dispatch_snapshot_db/service.py` | `tests/test_dispatch_snapshot_db.py` |

## 模块依赖有向无环图（DAG）

跨模块引用严格限定于公开契约（`contracts.py`）与服务门面（`service.py` / `__init__.py`），禁止访问兄弟子包的内部引擎文件：

```text
M1 waybill_stream_buf
  └── M3 lane_version_ring
        └── M2 corridor_dual_index
              └── M6 orphan_route_pruner
                    ├── M5 weather_halt_rollback
                    └── M4 route_matcher_core
                          └── M7 dispatch_snapshot_db
```

## 陷阱登记

| 陷阱编号 | 业务故障场景与反朴素说明 | 处理位置 | 验证测试锚点 |
| --- | --- | --- | --- |
| TRAP-23 | 同车台相邻半开发车时间窗 `[480, 600)` 与 `[600, 780)` 误判重叠或未拦截零长度/倒挂窗；严格使用 `start_a < end_b and start_b < end_a` 与 `depart < arrive` | `src/freight_lane_index/waybill_stream_buf/stream_validator.py:26` | `tests/test_waybill_stream_buf.py::TestWaybillStreamBuffer::test_trap23_adjacent_half_open_windows_do_not_conflict` |
| TRAP-25 | 脏流中重复 `event_id`、乱序低版本 `revision_seq` 覆盖最新余舱、以及 `NaN`/`Inf`/负余吨污染索引；通过幂等去重、班次单调高水位与有限数值隔离解决 | `src/freight_lane_index/waybill_stream_buf/stream_validator.py:233` | `tests/test_waybill_stream_buf.py::TestWaybillStreamBuffer::test_trap25_stale_revision_never_regresses_fresher_capacity` |
| TRAP-26 | 并发增量发布或停运回退覆盖活跃世代指针导致静默丢更新；SQLite WAL 下在 `BEGIN IMMEDIATE` 事务内执行 `expected_generation` 乐观锁 CAS 并在冲突时抛出 `GenerationConflictError` | `src/freight_lane_index/lane_version_ring/ring_ledger.py:76` | `tests/test_lane_version_ring.py::TestLaneVersionRing::test_trap26_stale_expected_generation_raises_conflict_without_overwriting` |
| TRAP-31 | 多路融合 Logit 出现极大正值（+950）或极小负值（-980）时直接 `math.exp` 上溢或下溢归零；采用最大值平移 Softmax 与 LogSumExp 确保有限概率和恒为 1 | `src/freight_lane_index/route_matcher_core/hybrid_ranker.py:40` | `tests/test_route_matcher_core.py::TestRouteMatcherCore::test_trap31_extreme_positive_and_negative_logits_softmax_stable` |
| TRAP-43 | 无覆盖起讫点、整条干线因极端天气停运或载重筛选归零时触发空序列 `max()`/除零异常；安全返回空命中列表、`calibrated_entropy=0.0` 及明确原因码 | `src/freight_lane_index/route_matcher_core/hybrid_ranker.py:112` | `tests/test_route_matcher_core.py::TestRouteMatcherCore::test_trap43_empty_hit_unserved_corridor_safe_return` |
| TRAP-50 | 拼批检索跨查询做批内均值/方差归一化导致单条查询与混批查询排序和概率漂移；所有查询严格绑定同一不可变活跃世代统计量独立计分，保证单条与乱序拼批结果逐位一致 | `src/freight_lane_index/route_matcher_core/hybrid_ranker.py:102` | `tests/test_route_matcher_core.py::TestRouteMatcherCore::test_trap50_single_and_batch_inference_strictly_invariant` |
| TRAP-53 | 同分干线班次受输入顺序或哈希随机化影响出现 Top-K 抖动；使用全序键 `(-round(fused_score, 12), depart_epoch_min, round(rate_per_ton, 6), shift_id)` 保证任意排列下输出完全一致 | `src/freight_lane_index/route_matcher_core/hybrid_ranker.py:185` | `tests/test_route_matcher_core.py::TestRouteMatcherCore::test_trap53_deterministic_tie_breaking_across_input_permutations` |
| TRAP-54 | 修改索引特征缩放或权重配置后缓存仍仅按 `generation_id` 命中旧向量段；缓存键绑定 `(generation_id, policy_digest, tombstone_digest)`，策略摘要变更时自动失效并重建 | `src/freight_lane_index/corridor_dual_index/dual_segment_builder.py:154` | `tests/test_corridor_dual_index.py::TestCorridorDualIndex::test_trap54_policy_scale_change_invalidates_cached_segment` |
| TRAP-55 | 天气整代回滚直接把指针回指旧代号并**原地** `INSERT OR REPLACE` 旧代 `shift_tombstones`、`index_segments` 与 `generations` 校验和，旧墓碑/旧倒排段被覆盖后不可恢复；指针回退后，早先滞留的旧世代事件可借稳定同号 `shift_id` 与更高 `revision_seq` 越过仅以活跃快照播种的高水位顶掉恢复态。修复：整代回滚改为**另起不可变回滚分支世代**（只读复制目标代班次/墓碑 + 新停运墓碑 → 新阶段快照与新倒排段 → `expected_generation` CAS 切到新世代），旧代任何行均不 UPDATE/REPLACE；写入侧三层栅栏——既有 `expected_generation` CAS、跨全环 `source_event_id`/`(shift_id,revision_seq)` 水位播种（冷进程同样生效）、事件可选 `generation_id` 围栏（`STALE_GENERATION_FENCE`） | `src/freight_lane_index/weather_halt_rollback/service.py::_publish_rollback_branch`；`src/freight_lane_index/waybill_stream_buf/stream_validator.py::seed_committed_history` | `tests/test_trap55_rollback_hardening.py::RollbackImmutabilityAndFenceTests`；`tests/test_weather_halt_rollback.py::TestWeatherHaltRollback::test_forced_full_generation_rollback_mints_immutable_branch` |
| TRAP-56 | `halt_receipts` 中混入 HMAC 验签失败的伪造停运回执时，审计入口原样把全部回执写入 `halt_receipt_ids` 与原子快照导出，且伪造回执可借 `to_generation=active` + `cancelled_shift_ids` 向审计注入幻影墓碑、制造假幽灵计数。修复：审计入口对每张回执按平台签名密钥做常量时间 HMAC 验签，失败回执不得进入 `halt_receipt_ids`/`halt_receipts`，仅写入 `rejected_halt_receipts`（原因码 `HALT_RECEIPT_SIGNATURE_VERIFICATION_FAILED`），且只有验签通过的回执才参与活跃代墓碑补全 | `src/freight_lane_index/dispatch_snapshot_db/service.py::_classify_halt_receipts`；`src/freight_lane_index/weather_halt_rollback/halt_coordinator.py::verify_halt_receipt_signature` | `tests/test_trap55_rollback_hardening.py::ForgedReceiptAuditTests`；`tests/test_trap55_rollback_hardening.py::CliRollbackAuditEntryAcceptanceTests` |
