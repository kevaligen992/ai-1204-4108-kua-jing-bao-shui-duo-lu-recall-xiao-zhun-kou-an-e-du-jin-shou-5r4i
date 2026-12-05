# 深度工程与模块登记（crossborder_duty_recall）

- 项目名称：`crossborder_duty_recall`（跨境保税电商多路召回校准、口岸额度禁售过滤与税则清关拦截服务）
- 领域：AI/ML - 搜索与推荐
- 运行形态：纯后端（CLI + Python 3.11 标准库 `ThreadingHTTPServer` HTTP API，零第三方依赖）
- 核心业务对象：海淘多路商品候选与口岸清关禁限清单
- 核心交付结果：满足口岸额度与禁售清单约束的跨境可购召回列表及可验证决策审计回执

## 功能模块

| 模块编号 | 子系统职责 | 跨模块依赖边界 | 核心源码位置 | 独立测试位置 |
| --- | --- | --- | --- | --- |
| M1 | 跨境 HS 税则品类意图映射、温度校准与 OOD 未知商品拒识 | 无同级模块依赖 | `src/crossborder_duty_recall/hs_intent_mapper/contracts.py` `src/crossborder_duty_recall/hs_intent_mapper/tariff_intent_classifier.py` `src/crossborder_duty_recall/hs_intent_mapper/service.py` | `tests/test_hs_intent_mapper.py` |
| M2 | 检索/语义/保税热销多路召回分数尺度校准与加权 RRF 秩融合 | 无同级模块依赖 | `src/crossborder_duty_recall/bonded_recall_calibrator/contracts.py` `src/crossborder_duty_recall/bonded_recall_calibrator/rrf_score_calibrator.py` `src/crossborder_duty_recall/bonded_recall_calibrator/service.py` | `tests/test_bonded_recall_calibrator.py` |
| M3 | SQLite WAL 买家年度/单笔清关额度账本与 Decimal 最大余数税费分摊 | 仅依赖 `core` | `src/crossborder_duty_recall/port_quota_enforcer/contracts.py` `src/crossborder_duty_recall/port_quota_enforcer/decimal_quota_allocator.py` `src/crossborder_duty_recall/port_quota_enforcer/service.py` | `tests/test_port_quota_enforcer.py` |
| M4 | SQLite WAL 版本化税则正面清单/禁售规则发布、生效期重叠校验与多规则冲突仲裁 | 仅依赖 `core` | `src/crossborder_duty_recall/tariff_contraband_gate/contracts.py` `src/crossborder_duty_recall/tariff_contraband_gate/embargo_rule_engine.py` `src/crossborder_duty_recall/tariff_contraband_gate/service.py` | `tests/test_tariff_contraband_gate.py` |
| M5 | 保税口岸清关资格核验与税则修订哈希绑定缓存自动失效 | 经公开门面依赖 M3、M4 | `src/crossborder_duty_recall/customs_clearance_check/contracts.py` `src/crossborder_duty_recall/customs_clearance_check/clearance_cache_verifier.py` `src/crossborder_duty_recall/customs_clearance_check/service.py` | `tests/test_customs_clearance_check.py` |
| M6 | 含税到手价效用重排与空可购/零相关安全 IR 指标评测 | 经公开门面依赖 M1、M2、M3、M5 | `src/crossborder_duty_recall/duty_adjusted_merger/contracts.py` `src/crossborder_duty_recall/duty_adjusted_merger/landed_cost_reranker.py` `src/crossborder_duty_recall/duty_adjusted_merger/service.py` | `tests/test_duty_adjusted_merger.py` |
| M7 | SQLite WAL 跨模块防篡改链式决策日志、拦截回执与修订影响对比 | 经公开契约依赖 M1、M3、M5、M6 | `src/crossborder_duty_recall/border_decision_log/contracts.py` `src/crossborder_duty_recall/border_decision_log/audit_receipt_ledger.py` `src/crossborder_duty_recall/border_decision_log/service.py` | `tests/test_border_decision_log.py` |
| M8 | 目录变更时序台账：改价/运费/补货/清零/仓库停用/冷链变更的 append-only 留痕、生效时点裁定、乱序 LWW 防护、生效期价格版本与召回/额度目录投影覆盖 | 仅依赖 `core`；经数据契约被 M5/M6/API 门面消费 | `src/crossborder_duty_recall/catalog_change_ledger/contracts.py` `src/crossborder_duty_recall/catalog_change_ledger/adjudicator.py` `src/crossborder_duty_recall/catalog_change_ledger/service.py` | `tests/test_catalog_change_ledger.py` |

## 深度陷阱登记（TRAP）

| 陷阱编号 | 业务风险场景 | 防御实现要点 | 代码处理位置 | 回归测试锚点 |
| --- | --- | --- | --- | --- |
| TRAP-19 | 同一商品同时命中正面清单准入、产区禁售或口岸抽检暂扣规则导致判定漂移 | 按 `(severity_rank, specificity_rank, rule_id)` 严格确定性仲裁并记录全部被遮蔽规则轨迹 | `src/crossborder_duty_recall/tariff_contraband_gate/embargo_rule_engine.py:135` | `tests/test_tariff_contraband_gate.py::TestTariffContrabandGate::test_arbitrates_hard_embargo_over_positive_list_trap19` |
| TRAP-24 | 多商品合并清关或税费分摊使用浮点四舍五入引发分币漂移与对账不平 | 全程采用 `Decimal` 精确计税并实现 Hamilton 最大余数法按分守恒分配 | `src/crossborder_duty_recall/port_quota_enforcer/decimal_quota_allocator.py:73` | `tests/test_port_quota_enforcer.py::TestPortQuotaEnforcer::test_largest_remainder_exact_cent_conservation_trap24` |
| TRAP-25 | 同口岸同 HS 编码同作用范围的多条税则生效期区间交叉重叠引发歧义 | 发布前按作用域分组并校验闭区间不重叠，命中交叉立即拒绝发布且不污染当前生效版本 | `src/crossborder_duty_recall/tariff_contraband_gate/embargo_rule_engine.py:36` | `tests/test_tariff_contraband_gate.py::TestTariffContrabandGate::test_rejects_overlapping_effective_windows_trap25` |
| TRAP-43 | 全部候选被禁售或额度拦截导致可购集为空，或评测真值集为空时触发除零/NaN | 对 NDCG@K、Precision@K、Recall@K、MRR 与放行率实施分母守卫并返回显式状态码与有限零值 | `src/crossborder_duty_recall/duty_adjusted_merger/landed_cost_reranker.py:75` | `tests/test_duty_adjusted_merger.py::TestDutyAdjustedMerger::test_zero_eligible_recall_returns_safe_finite_metrics_trap43` |
| TRAP-44 | 未知跨界/违禁查询在分类器强行输出 Top-1 HS 税号导致错配清关 | 结合温度缩放概率下限、归一化香农熵上限、Top-2 边际与词法信号门限显式拒识 OOD 查询 | `src/crossborder_duty_recall/hs_intent_mapper/tariff_intent_classifier.py:182` | `tests/test_hs_intent_mapper.py::TestHsIntentMapper::test_rejects_ood_unknown_commodity_trap44` |
| TRAP-50 | 保税热销 30 天销量（万级）与向量余弦（0-1）直接相加导致高量纲通道淹没语义通道 | 每路先做非有限值清洗与 Z-Sigmoid+MinMax 尺度校准，再与加权 RRF 秩分融合 | `src/crossborder_duty_recall/bonded_recall_calibrator/rrf_score_calibrator.py:81` | `tests/test_bonded_recall_calibrator.py::TestBondedRecallCalibrator::test_prevents_high_magnitude_channel_drowning_semantic_trap50` |
| TRAP-54 | 新税则或临时检疫禁令发布后仍命中旧版本清关缓存导致已禁售商品被错误放行 | 缓存键强绑定 `tariff_revision_hash` 与 `buyer_quota_epoch`，版本切换自动逐出旧缓存并拒绝陈旧命中 | `src/crossborder_duty_recall/customs_clearance_check/clearance_cache_verifier.py:49` | `tests/test_customs_clearance_check.py::TestCustomsClearanceCheck::test_invalidates_stale_cache_on_tariff_revision_publish_trap54` |
| TRAP-57 | 改价/补货/清零事件乱序到达（旧 seq/旧时间戳记录晚到），若按到达顺序覆盖会把较新价格与库存改回，同一买家连续召回价格反复跳变且无生效依据 | 事件 append-only 留痕；以 `[source_seq, event_time, received_at, event_id]` 单调坐标按字段槽位逐槽 LWW 裁定，落败事件记 `STALE_SKIPPED` 不覆盖投影；价格/运费生成生效期版本并记录 `effective_from` 裁定依据（显式 > 上游时间 > 接收时间），`event_id` 幂等去重 | `src/crossborder_duty_recall/catalog_change_ledger/adjudicator.py:155` `src/crossborder_duty_recall/catalog_change_ledger/service.py:283` | `tests/test_catalog_change_ledger.py::TestCatalogChangeLedgerService::test_late_old_price_record_is_stale_and_cannot_roll_back`、`...::test_late_old_stock_record_cannot_restore_zero_inventory`、`...::TestCatalogRecallFreshnessIntegration::test_sample_drift_scenario_end_to_end` |
| TRAP-58 | 上游改价/运费更新或库存/仓库/冷链状态变更后，召回仍命中按税则版本+额度纪元建键的旧清关缓存，继续交付旧到手价与“可清关”结果 | 清关缓存键追加 `catalog_state_hash`（解析后价格/运费/库存/设施与获胜事件依据的确定性哈希），目录摄入后全量 `DELETE FROM clearance_cache`；召回在 M2 之后、M5/M6 之前用裁定视图 `dataclasses.replace` 覆盖候选，库存清零/仓库停用/冷链撤销分别产出 `OUT_OF_BONDED_STOCK`/`WAREHOUSE_DEACTIVATED`/`COLD_CHAIN_UNAVAILABLE` 回执并经 M7 链式落账；`catalog_sync` 写入决策 payload 供溯源 | `src/crossborder_duty_recall/customs_clearance_check/clearance_cache_verifier.py:18` `src/crossborder_duty_recall/api.py:128` | `tests/test_catalog_change_ledger.py::TestCatalogRecallFreshnessIntegration::test_price_change_after_warm_cache_replaces_old_landed_price`、`...::test_shipping_update_invalidates_old_landed_price`、`...::test_zero_stock_warehouse_deactivation_cold_chain_emit_receipts` |
