# 架构与核心设计 · 高铁快运车次舱位增量索引与停运撤单回滚 (`rail_parcel_index`)

- **运行栈**：Python 3.11 标准库（CLI + HTTP JSON API + SQLite WAL）
- **核心机制**：高铁快运车次余重增量流经半开揽收窗与点时防穿越校验后，构建站对倒排与载重分桶双模段并执行墓碑压缩；通过 SQLite WAL 乐观锁原子切换活跃世代并生成确定性 `config_hash`，驱动检索缓存失效、停运撤舱回滚与跨模块对账。
- **业务场景**：高铁快运调度系统与路径检索引擎在车次余重实时变动及雨雪停运场景下维持索引一致性与排序稳定性。

## 子系统与模块边界

| 子系统 | 核心职责 | 核心源码 | 单元测试 |
| --- | --- | --- | --- |
| 车次增量流接入 (`train_delta_stream`) | 解析余重增量事件、半开揽收窗检查、点时防未来穿越过滤与 WAL 持久化 | `src/rail_parcel_index/train_delta_stream/contracts.py` `src/rail_parcel_index/train_delta_stream/delta_validator.py` `src/rail_parcel_index/train_delta_stream/service.py` | `tests/test_train_delta_stream.py` |
| 站点双模索引 (`station_dual_index`) | 构建经停站对倒排表、标签倒排与载重分桶索引段及版本化段缓存 | `src/rail_parcel_index/station_dual_index/contracts.py` `src/rail_parcel_index/station_dual_index/dual_segment.py` `src/rail_parcel_index/station_dual_index/service.py` | `tests/test_station_dual_index.py` |
| 停运墓碑压缩 (`cargo_delete_compactor`) | 登记撤厢/归零墓碑并执行段合并压缩，剔除失效车厢倒排项 | `src/rail_parcel_index/cargo_delete_compactor/contracts.py` `src/rail_parcel_index/cargo_delete_compactor/tombstone_compactor.py` `src/rail_parcel_index/cargo_delete_compactor/service.py` | `tests/test_cargo_delete_compactor.py` |
| 世代指针切换 (`rail_gen_switcher`) | 基于 SQLite WAL `BEGIN IMMEDIATE` 的乐观锁世代发布、生效区间冲突检测与原子 JSON 快照 | `src/rail_parcel_index/rail_gen_switcher/contracts.py` `src/rail_parcel_index/rail_gen_switcher/generation_pointer.py` `src/rail_parcel_index/rail_gen_switcher/service.py` | `tests/test_rail_gen_switcher.py` |
| 快运路径检索 (`parcel_route_search`) | 走廊候选打分、最大值平移稳定 Softmax、空集安全指标评估、批不变推理与哈希缓存失效 | `src/rail_parcel_index/parcel_route_search/contracts.py` `src/rail_parcel_index/parcel_route_search/route_ranker.py` `src/rail_parcel_index/parcel_route_search/service.py` | `tests/test_parcel_route_search.py` |
| 停运撤单回滚 (`delay_abort_rollback`) | 识别受天气/晚点影响车次、登记撤舱墓碑、原子重发回滚世代或回退父世代并签发回滚凭证 | `src/rail_parcel_index/delay_abort_rollback/contracts.py` `src/rail_parcel_index/delay_abort_rollback/suspension_rollback.py` `src/rail_parcel_index/delay_abort_rollback/service.py` | `tests/test_delay_abort_rollback.py` |
| 索引一致性稽核 (`rail_index_auditor`) | 核验增量流余重守恒、墓碑零泄露、指针 `config_hash` 一致性与检索缓存同步并留痕 | `src/rail_parcel_index/rail_index_auditor/contracts.py` `src/rail_parcel_index/rail_index_auditor/parity_verifier.py` `src/rail_parcel_index/rail_index_auditor/service.py` | `tests/test_rail_index_auditor.py` |

## 关键工程约束与不变量

| 约束编号 | 边界场景与工程实现 | 实现位置 | 回归测试 |
| --- | --- | --- | --- |
| INV-01 | M1 / M2：恰好等于截载时刻 `cutoff_ts` 的包裹请求被误计入可揽收车次：统一采用半开区间 `[open_ts, cutoff_ts)` 判定揽收资格 | `src/rail_parcel_index/train_delta_stream/delta_validator.py:14` | `tests/test_train_delta_stream.py::TestTrainDeltaStream::test_half_open_window_boundary` |
| INV-02 | M4：回溯发布历史世代窗口与当前活跃世代生效区间重叠：在 `BEGIN IMMEDIATE` 内校验半开区间重叠，回溯重叠直接拒绝 `WindowOverlapViolation` | `src/rail_parcel_index/rail_gen_switcher/generation_pointer.py:34` | `tests/test_rail_gen_switcher.py::TestRailGenSwitcher::test_effective_window_overlap_rejected` |
| INV-03 | M4 / M6：并发撤单与常规增量发布产生陈旧覆盖：校验 `expected_cas_version` 乐观锁并在失配时抛出 `StaleGenerationConflict` | `src/rail_parcel_index/rail_gen_switcher/generation_pointer.py:38` | `tests/test_rail_gen_switcher.py::TestRailGenSwitcher::test_optimistic_cas_rejects_stale_version` |
| INV-04 | M5：极端打分差值（±500）下 Softmax 上溢 `inf` 或下溢 `0/0`：使用最大值平移及下界截断的稳定 Softmax，误差相对 Decimal 参考 `<1e-6` | `src/rail_parcel_index/parcel_route_search/route_ranker.py:16` | `tests/test_parcel_route_search.py::TestParcelRouteSearch::test_extreme_logits_softmax_against_decimal_oracle` |
| INV-05 | M1：未来调度变更事件提前进入当前时刻的索引快照造成点时穿越：在 `validate_delta_event` 拦截未来时刻变更并输出 `FUTURE_DELTA_LEAKAGE` 隔离/异常 | `src/rail_parcel_index/train_delta_stream/delta_validator.py:48` | `tests/test_train_delta_stream.py::TestTrainDeltaStream::test_future_leakage_cutoff_rejected` |
| INV-06 | M5：无命中走廊或无相关标签查询触发 NDCG/MRR 除零异常：显式统计 `empty_query_count` 并返回 `EMPTY_HITS` / `ALL_EMPTY_OR_UNLABELED` 状态码 | `src/rail_parcel_index/parcel_route_search/route_ranker.py:84` | `tests/test_parcel_route_search.py::TestParcelRouteSearch::test_empty_hits_zero_relevant_safe_metrics` |
| INV-07 | M5：批量查询与单条查询因跨查询归一化或共享状态出现打分漂移：逐查询独立计算效用分与概率，`search_batch` 严格等价于逐条调用 | `src/rail_parcel_index/parcel_route_search/service.py:89` | `tests/test_parcel_route_search.py::TestParcelRouteSearch::test_batch_one_vs_batch_n_invariance` |
| INV-08 | M2 / M5：停运回滚或新世代发布后，下游查询仍命中旧世代缓存：`config_hash` 变更时自动清空旧缓存并重建检索结果 | `src/rail_parcel_index/parcel_route_search/service.py:33` | `tests/test_parcel_route_search.py::TestParcelRouteSearch::test_config_hash_change_invalidates_query_cache` |
