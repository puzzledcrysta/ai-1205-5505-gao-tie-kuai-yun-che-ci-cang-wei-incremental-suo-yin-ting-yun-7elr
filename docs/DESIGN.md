# 系统设计文档 · 高铁快运车次舱位增量索引与停运撤单回滚（`rail_parcel_index`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：高铁快运车次余重增量流经半开揽收窗与点时防穿越校验后，构建站对倒排与载重分桶双模段并执行墓碑压缩；通过 SQLite WAL 乐观锁原子切换活跃世代并生成确定性 `config_hash`，驱动检索缓存失效、停运撤舱回滚与跨模块对账。
- 使用者与场景：高铁快运调度系统与路径检索引擎在车次余重实时变动及雨雪停运场景下维持索引一致性与排序稳定性。
- **业务对象与输出**：对象：高铁快运车次余重变更流与站点时刻双模索引段；结果：一致性可揽收车次发布快照与临时停运撤舱回滚单
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 车次增量流接入 (`train_delta_stream`) | 解析余重增量事件、半开揽收窗检查、点时防未来穿越过滤与 WAL 持久化 | 模块门面 `service.py` | `src/rail_parcel_index/train_delta_stream/contracts.py` `src/rail_parcel_index/train_delta_stream/delta_validator.py` `src/rail_parcel_index/train_delta_stream/service.py` | `tests/test_train_delta_stream.py` |
| 站点双模索引 (`station_dual_index`) | 构建经停站对倒排表、标签倒排与载重分桶索引段及版本化段缓存 | 模块门面 `service.py` | `src/rail_parcel_index/station_dual_index/contracts.py` `src/rail_parcel_index/station_dual_index/dual_segment.py` `src/rail_parcel_index/station_dual_index/service.py` | `tests/test_station_dual_index.py` |
| 停运墓碑压缩 (`cargo_delete_compactor`) | 登记撤厢/归零墓碑并执行段合并压缩，剔除失效车厢倒排项 | 模块门面 `service.py` | `src/rail_parcel_index/cargo_delete_compactor/contracts.py` `src/rail_parcel_index/cargo_delete_compactor/tombstone_compactor.py` `src/rail_parcel_index/cargo_delete_compactor/service.py` | `tests/test_cargo_delete_compactor.py` |
| 世代指针切换 (`rail_gen_switcher`) | 基于 SQLite WAL `BEGIN IMMEDIATE` 的乐观锁世代发布、生效区间冲突检测与原子 JSON 快照 | 模块门面 `service.py` | `src/rail_parcel_index/rail_gen_switcher/contracts.py` `src/rail_parcel_index/rail_gen_switcher/generation_pointer.py` `src/rail_parcel_index/rail_gen_switcher/service.py` | `tests/test_rail_gen_switcher.py` |
| 快运路径检索 (`parcel_route_search`) | 走廊候选打分、最大值平移稳定 Softmax、空集安全指标评估、批不变推理与哈希缓存失效 | 模块门面 `service.py` | `src/rail_parcel_index/parcel_route_search/contracts.py` `src/rail_parcel_index/parcel_route_search/route_ranker.py` `src/rail_parcel_index/parcel_route_search/service.py` | `tests/test_parcel_route_search.py` |
| 停运撤单回滚 (`delay_abort_rollback`) | 识别受天气/晚点影响车次、登记撤舱墓碑、原子重发回滚世代或回退父世代并签发回滚凭证；对误撤场景按系统裁决范围（父代车厢池 − 期间新撤舱）恢复撤舱前世代并签发恢复凭证 | 模块门面 `service.py` | `src/rail_parcel_index/delay_abort_rollback/contracts.py` `src/rail_parcel_index/delay_abort_rollback/suspension_rollback.py` `src/rail_parcel_index/delay_abort_rollback/service.py` | `tests/test_delay_abort_rollback.py` |
| 索引一致性稽核 (`rail_index_auditor`) | 核验增量流余重守恒、墓碑零泄露、指针 `config_hash` 一致性与检索缓存同步并留痕；对误撤恢复出具含裁决依据的 `RESTORE_AUDIT` 报告 | 模块门面 `service.py` | `src/rail_parcel_index/rail_index_auditor/contracts.py` `src/rail_parcel_index/rail_index_auditor/parity_verifier.py` `src/rail_parcel_index/rail_index_auditor/service.py` | `tests/test_rail_index_auditor.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 半开时间与数值区间边界 (M1 / M2) | 恰好等于截载时刻 `cutoff_ts` 的包裹请求被误计入可揽收车次；常见误区：使用闭区间 `open_ts <= ts <= cutoff_ts` 导致截载临界点重复/超时揽收 | 统一采用半开区间 `[open_ts, cutoff_ts)` 判定揽收资格 | `src/rail_parcel_index/train_delta_stream/delta_validator.py:14` | `tests/test_train_delta_stream.py::TestTrainDeltaStream::test_half_open_window_boundary` |
| 版本生效时间窗重叠控制 (M4) | 回溯发布历史世代窗口与当前活跃世代生效区间重叠；常见误区：无条件插入新活跃行导致同时间片存在两个有效世代 | 在 `BEGIN IMMEDIATE` 内校验半开区间重叠，回溯重叠直接拒绝 `WindowOverlapViolation` | `src/rail_parcel_index/rail_gen_switcher/generation_pointer.py:34` | `tests/test_rail_gen_switcher.py::TestRailGenSwitcher::test_effective_window_overlap_rejected` |
| 并发更新乐观锁冲突拦截 (M4 / M6) | 并发撤单与常规增量发布产生陈旧覆盖；常见误区：后写无条件 `UPDATE` 指针，覆盖已撤舱世代 | 校验 `expected_cas_version` 乐观锁并在失配时抛出 `StaleGenerationConflict` | `src/rail_parcel_index/rail_gen_switcher/generation_pointer.py:38` | `tests/test_rail_gen_switcher.py::TestRailGenSwitcher::test_optimistic_cas_rejects_stale_version` |
| 极端得分数值溢出稳定性 (M5) | 极端打分差值（±500）下 Softmax 上溢 `inf` 或下溢 `0/0`；常见误区：直接计算 `math.exp(x)` 导致溢出崩溃或全零概率 | 使用最大值平移及下界截断的稳定 Softmax，误差相对 Decimal 参考 `<1e-6` | `src/rail_parcel_index/parcel_route_search/route_ranker.py:16` | `tests/test_parcel_route_search.py::TestParcelRouteSearch::test_extreme_logits_softmax_against_decimal_oracle` |
| 时序防穿越与折外隔离 (M1) | 未来调度变更事件提前进入当前时刻的索引快照造成点时穿越；常见误区：不校验 `reported_ts <= observation_ts` 直接全量折叠 | 在 `validate_delta_event` 拦截未来时刻变更并输出 `FUTURE_DELTA_LEAKAGE` 隔离/异常 | `src/rail_parcel_index/train_delta_stream/delta_validator.py:48` | `tests/test_train_delta_stream.py::TestTrainDeltaStream::test_future_leakage_cutoff_rejected` |
| 空集与零正样本安全评测 (M5) | 无命中走廊或无相关标签查询触发 NDCG/MRR 除零异常；常见误区：直接用 `sum / len` 或未判空 `idcg` 计算导致 `ZeroDivisionError` | 显式统计 `empty_query_count` 并返回 `EMPTY_HITS` / `ALL_EMPTY_OR_UNLABELED` 状态码 | `src/rail_parcel_index/parcel_route_search/route_ranker.py:84` | `tests/test_parcel_route_search.py::TestParcelRouteSearch::test_empty_hits_zero_relevant_safe_metrics` |
| 单条与拼批推理结果一致性 (M5) | 批量查询与单条查询因跨查询归一化或共享状态出现打分漂移；常见误区：对批内所有查询混合做统计归一化导致 `batch=1` 与 `batch=N` 结果不同 | 逐查询独立计算效用分与概率，`search_batch` 严格等价于逐条调用 | `src/rail_parcel_index/parcel_route_search/service.py:89` | `tests/test_parcel_route_search.py::TestParcelRouteSearch::test_batch_one_vs_batch_n_invariance` |
| 版本与参数变更缓存自动失效 (M2 / M5) | 停运回滚或新世代发布后，下游查询仍命中旧世代缓存；常见误区：缓存键只含查询字段未绑定版本哈希，导致返回已撤厢车次 | `config_hash` 变更时自动清空旧缓存并重建检索结果 | `src/rail_parcel_index/parcel_route_search/service.py:33` | `tests/test_parcel_route_search.py::TestParcelRouteSearch::test_config_hash_change_invalidates_query_cache` |
| 误撤世代恢复范围裁决 (M6 / M7) | 全量还原父代车厢池会重新放出回滚期间已停运车厢；仅屏蔽期间新撤舱又与父代账本记录对不上；常见误区：二选一硬编码恢复策略 | 系统裁决恢复范围 = 父代车厢池 − 期间新撤舱（墓碑仍归属误撤场景的才续揽），裁决结果重新发布入账并写入 `RESTORE_AUDIT` 依据 | `src/rail_parcel_index/delay_abort_rollback/suspension_rollback.py:46` | `tests/test_delay_abort_rollback.py::TestDelayAbortRollback::test_restore_keeps_period_suspensions_excluded` |
| 恢复窗口接回与一次性切换 (M4 / M6) | 撤舱截断的有效窗接不回时若继续放行检索，会在无任何世代覆盖的时间段放票；常见误区：指针切换、窗口接回与墓碑解除分多步提交，中途失败留下半恢复状态 | 同一 `BEGIN IMMEDIATE` 事务内校验世代链连续、接回截断窗、切换指针并解除误撤墓碑；链断裂抛 `RESTORE_WINDOW_UNJOINABLE` 且不落任何凭据 | `src/rail_parcel_index/rail_gen_switcher/generation_pointer.py:162` | `tests/test_delay_abort_rollback.py::TestDelayAbortRollback::test_restore_unjoinable_window_fails_closed` |
| 恢复场景幂等重试 (M6) | 网络重试重复提交同一恢复场景会签发第二条恢复凭据并重复推进世代；常见误区：仅凭 CAS 冲突报错，调用方无法拿到首次结果 | 按 `scenario_id` 命中首条 `RESTORE` 凭据直接返回首次结果，不新增凭据、不推进 CAS | `src/rail_parcel_index/delay_abort_rollback/service.py:170` | `tests/test_delay_abort_rollback.py::TestDelayAbortRollback::test_restore_retry_returns_first_voucher_without_duplicate` |

## 4. 核心不变式与一致性约束

- **版本与缓存一致性**：每次策略、词典、特征契约或权限配置发生发布或回滚，均生成确定性配置指纹并同步失效关联子系统缓存。
- **并发写原子性**：所有状态切换均在 SQLite WAL 事务内执行版本校验与原子落盘，过期提交直接拒绝并保留错误码。
- **数值与边界稳定性**：概率归一化、方差归约与空集指标计算均经过极端值保护，确保无 `NaN` / `Inf` 或除零异常。

## 5. 运行边界与非目标范围

- 本系统定位为单机离线自足的检索/推荐核心引擎（CLI + 标准库 HTTP 服务），不依赖外部消息队列、分布式向量库或第三方 Python 运行时包。
- 持久化状态默认写入本地 SQLite WAL 数据库与原子 JSON 快照文件；容器部署支持纯标准库跨架构（`arm64` / `amd64`）无网运行。
