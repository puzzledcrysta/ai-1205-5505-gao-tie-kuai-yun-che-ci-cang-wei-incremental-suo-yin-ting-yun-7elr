# 技术规格契约 (`rail_parcel_index`)

## 1. 数据结构与时间区间契约

- **车次舱位事件 (`CarDeltaEvent`)**：主键 `car_key = "{train_no}#{car_no}"`，单调序号 `seq_id`，上报时间 `reported_ts`，余重 `spare_kg` 须满足 `0 <= spare_kg <= max_kg` 且 `max_kg > 0`。
- **揽收时间窗**：严格采用半开区间 `[open_ts, cutoff_ts)`，满足 `open_ts <= query_ts < cutoff_ts` 且 `cutoff_ts <= depart_ts < arrive_ts`。
- **点时防穿越约束**：所有上报时间 `reported_ts > observation_ts` 的未来变更事件在入库前被隔离或拒绝（`FUTURE_DELTA_LEAKAGE`），不得污染当前观测时点快照。

## 2. 双模倒排与版本传播契约

- **走廊倒排段**：对经停站点序列 `station_chain` 的所有有向有序站对 `(i < j)` 建立倒排表 `"{origin}->{dest}"`，结合载重分桶边界 `[0, 200, 500, 1200, 3000, 8000]` 实现容量范围裁剪。
- **世代切换与乐观锁**：每次索引发布在 SQLite WAL `BEGIN IMMEDIATE` 事务中校验 `expected_cas_version == actual_cas_version` 及生效区间 `[effective_start, effective_end)` 无重叠，输出确定性 SHA-256 `config_hash`。
- **缓存失效**：`station_dual_index` 与 `parcel_route_search` 的查询缓存均绑定 `(config_hash, generation_tag)`；世代发布或停运回滚更新 `config_hash` 后自动清空旧缓存。
- **误撤世代恢复**：恢复范围由系统裁决为「父代车厢池 − 回滚期间新撤舱」，裁决结果作为新世代在单个 `BEGIN IMMEDIATE` 事务内完成有效窗接回、指针 CAS 切换与误撤墓碑解除；世代链不连续导致窗口接不回时拒绝恢复（`RESTORE_WINDOW_UNJOINABLE`）且检索维持原一致状态；同一恢复场景重试命中首条 `RESTORE` 凭据幂等返回，不新增第二条凭据。

## 3. 排序打分、数值稳定与指标约定

- **单车次效用分**：
  `logit = 10 * (w_spare * spare_ratio + w_speed * speed_score + w_margin * cutoff_score) + temp_bonus`
  每个候选独立算分，严格保持 `batch=1` 与 `batch=N` 结果一致。
- **数值稳定 Softmax**：采用 `m = max(x / T)` 平移，下界截断 `max(x - m, -745.0)`，与高精度 `Decimal` 参考值绝对误差 `< 1e-6`。
- **空集指标语义**：零命中或无相关标签查询在 `evaluate_route_metrics` 中显式计入 `empty_query_count`，不触发除零，并输出 `EMPTY_HITS` / `ALL_EMPTY_OR_UNLABELED` 状态码。
