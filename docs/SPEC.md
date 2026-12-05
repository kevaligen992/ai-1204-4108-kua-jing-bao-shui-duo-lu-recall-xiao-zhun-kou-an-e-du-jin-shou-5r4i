# 契约与系统规格说明书（SPEC）

## 1. 系统拓扑与状态传播

本服务面向跨境保税零售（1210/9610 模式），按有向无环图（DAG）组织 7 个物理独立子包，所有有状态组件共享同一 SQLite WAL 存储（`CustomsStore`）：

1. **税则修订发布（M4 `tariff_contraband_gate`）**：写入 `tariff_revisions` 与 `tariff_rules`，计算确定性 SHA-256 `revision_hash` 并原子切换 `is_active = 1`。
2. **清关缓存联动失效（M5 `customs_clearance_check`）**：核验前读取 M4 当前 `revision_hash` 与 M3 买家 `quota_epoch`，自动清除所有非当前哈希的 `clearance_cache` 记录，避免陈旧放行。
3. **额度账本演进（M3 `port_quota_enforcer`）**：`buyer_quota_ledger` 维护 5,000 元单笔限额与 26,000 元年度限额；每次额度预占/扣减写入 `quota_reservations` 并递增 `quota_epoch`。
4. **含税重排与评测（M6 `duty_adjusted_merger`）**：读取 M1 HS 意图、M2 RRF 校准分、M5 清关与税费结论以及 M3 剩余年度额度，输出按到手税负修正效用排序的可购清单与拦截清单。
5. **决策审计落盘（M7 `border_decision_log`）**：将生效 `tariff_revision_hash`、`buyer_quota_epoch`、缓存逐出计数及每条拦截原因写入 `border_decision_logs`、`decision_rejection_receipts` 及可选原子 JSON 清单，并维护防篡改链式摘要。
6. **目录变更时效裁定（M8 `catalog_change_ledger`）**：接收上游改价、运费更新、补货、库存清零、仓库停用、冷链能力撤销等变更事件，append-only 留痕；按 `[source_seq, event_time, received_at, event_id]` 单调坐标逐字段裁定新旧（乱序旧记录只能落 `STALE_SKIPPED`，不得回滚较新价格/库存/设施状态），并对价格/运费维护生效期版本 `catalog_price_versions`，裁定生效时点依据（显式 `effective_from` > 上游事件时间 > 服务接收时间）随版本与回执持久化。召回与额度入口在清关/重排前用裁定后的 `CatalogSkuView` 覆盖通道快照；清关缓存键额外绑定 `catalog_state_hash`，目录变更同时全量逐出旧清关缓存，确保旧到手价与失效可售结果不会进入下一次召回。库存清零/仓库停用/冷链不满足经 M5 设施核验产出 `OUT_OF_BONDED_STOCK` / `WAREHOUSE_DEACTIVATED` / `COLD_CHAIN_UNAVAILABLE` 拦截回执并经 M7 落链。

## 2. SQLite WAL 数据表结构

| 表名 | 主键 / 索引 | 核心字段 | 负责模块 |
| --- | --- | --- | --- |
| `tariff_revisions` | `revision_seq` (PK), `revision_id` (UNIQUE) | `revision_hash`, `published_by`, `is_active`, `created_at` | M4 |
| `tariff_rules` | `id` (PK), `idx_tariff_rules_rev_hs` | `revision_id`, `rule_id`, `port_code`, `hs_code`, `origin_country`, `sku_id`, `rule_type`, `severity`, `vat_rate`, `consumption_tax_rate`, `effective_from`, `effective_to` | M4 |
| `buyer_quota_ledger` | `buyer_id` (PK) | `annual_year`, `annual_limit_cny`, `annual_used_cny`, `single_order_limit_cny`, `quota_epoch`, `updated_at` | M3 |
| `quota_reservations` | `reservation_id` (PK), `idempotency_key` (UNIQUE) | `buyer_id`, `order_value_cny`, `duty_total_cny`, `tariff_revision_hash`, `allocation_json` | M3 |
| `clearance_cache` | `cache_key` (PK), `idx_clearance_cache_rev` | `port_code`, `sku_id`, `hs_code`, `tariff_revision_hash`, `buyer_quota_epoch`, `catalog_state_hash`, `verdict_json` | M5 |
| `catalog_change_events` | `event_id` (PK), `idx_catalog_events_sku/facility` | `event_type`, `sku_id`, `scope_port`, `scope_warehouse`, `facility_type`, `facility_code`, `source_seq`, `event_time`, `effective_from`, `effective_basis`, `received_at`, `ordering_key`, `payload_json`, `event_hash`, `ingest_status`(APPLIED/DUPLICATE/STALE_SKIPPED/REJECTED) | M8 |
| `catalog_price_versions` | `price_version_id` (PK), `idx_catalog_price_versions_sku` | `sku_id`, `scope_port`, `scope_warehouse`, `price_cny`, `shipping_cny`, `effective_from`, `effective_to`, `origin_event_id`, `ordering_key`, `version_hash` | M8 |
| `catalog_sku_state` | `(sku_id, scope_port, scope_warehouse)` (PK) | `price_cny`, `shipping_cny`, `price_version_id`, `price_effective_from`, `price_event_id`, `stock_qty`, `stock_event_id`, `requires_cold_chain`, `slot_markers_json`, `state_hash` | M8 |
| `catalog_facility_state` | `(facility_type, facility_code)` (PK) | `port_code`, `active`, `cold_chain_ready`, `ordering_key`, `origin_event_id`, `slot_markers_json`, `state_hash` | M8 |
| `catalog_ledger_meta` | `meta_key` (PK) | `meta_value`（`catalog_revision` 单调版本） | M8 |
| `border_decision_logs` | `decision_id` (PK) | `buyer_id`, `port_code`, `tariff_revision_id`, `tariff_revision_hash`, `buyer_quota_epoch`, `eligible_count`, `blocked_count`, `ood_rejected`, `chain_digest`, `payload_json`（含 `catalog_sync` 价格依据） | M7 |
| `decision_rejection_receipts` | `id` (PK), `idx_rejection_receipts_decision` | `decision_id`, `sku_id`, `stage`, `reason_code`, `detail`, `tariff_revision_hash` | M7 |

## 3. HTTP API 契约

服务由 Python 3.11 标准库 `http.server.ThreadingHTTPServer` 承载，默认容器端口 `8000`（Compose 映射 `${PORT:-18208}:8000`）：

| 方法 | 路径 | 输入 | 输出 | 错误码 |
| --- | --- | --- | --- | --- |
| `GET` | `/healthz` | 无 | `status`, `journal_mode`, 当前 `active_tariff_revision_id/hash` | 200 |
| `GET` | `/routes` | 无 | 全部注册路由目录 | 200 |
| `POST` | `/api/recall` | `buyer_id`, `query_text`, `target_port`, `evaluation_date`, `channel_feeds`, 可选 `ground_truth_relevant_skus`、`catalog_events`/`catalog_changes`（内联目录变更批）、`catalog_as_of` | `decision_id`, `chain_digest`, `intent`, `calibration`, `catalog_sync`（裁定版本/生效时点/依据事件/逐 SKU 视图）, `clearance_stats`, `result`, `rejection_receipts` | 200 / 400 / 422 |
| `POST` | `/api/catalog/events`（别名 `/api/catalog/changes`、`/api/catalog/ingest` 等） | 单事件对象或 `{"events":[...]}`/`{"changes":[...]}`；事件字段兼容 `event_id/change_id`、`event_type/type`、`sku_id/sku`、`declared_price_cny/price/价格`、`shipping_cny/freight/运费`、`stock_qty/stock/库存`、`source_seq/sequence/version`、`event_time/occurred_at`、`effective_from/effective_at`、`warehouse_active`、`cold_chain_ready` | 单事件 `receipt`（`status`=APPLIED/DUPLICATE/STALE_SKIPPED/REJECTED、逐字段 `decisions`、`effective_from`、`effective_basis`、`price_version_id`、`catalog_state_hash`）；批处理 `ingest` 汇总 + `cache_invalidation` | 200 / 400 / 422（单事件校验失败） |
| `GET` | `/api/catalog/events` | 查询参数 `sku_id`, `limit` | `count`, `events[]`（append-only 证据链，含每条事件裁定状态） | 200 |
| `GET` | `/api/catalog/state`（别名 `/api/catalog/snapshot`） | 查询参数 `sku_id`、`port_code`、`warehouse_id`、`as_of`；无 `sku_id` 返回全量 `snapshot` | `view`（裁定后的价格/运费/库存/仓库/冷链及全部依据 id 与 `catalog_state_hash`）或 `snapshot` | 200 |
| `POST` | `/api/tariff/publish` | `revision_id`, `published_by`, `notes`, `rules[]` | `publish_receipt`, `cache_invalidation` | 200 / 422（含生效窗重叠 `TariffWindowOverlapError`） |
| `POST` | `/api/quota/check` | `buyer_id`, 可选 `seed_annual_used_cny`, `items[]`（`declared_price_cny` 可省略，省略时取 M8 裁定价格）, `shared_duty_total_cny`, 可选 `catalog_events`、`use_catalog_state` | `quota_snapshot`, `item_evaluations`, `duty_allocations`, `catalog_resolutions`, `catalog_sync` | 200 / 400 / 422 |
| `GET` | `/api/decisions` | 查询参数 `buyer_id`, `port_code`, `tariff_revision_hash`, `limit` | `count`, `integrity`, `decisions[]` | 200 |

## 4. 计税与规则优先级规范

- **跨境保税综合税率（限额内关税 0%，增值税与消费税按法定 70% 计征）**：
  - `composite_tax_rate = ((vat_rate + consumption_tax_rate) / (1 - consumption_tax_rate)) * 0.70`
  - 全程采用 `decimal.Decimal` 与 `ROUND_HALF_UP` 保留两位小数；多 SKU 合并分摊使用最大余数法保证分币总和严格守恒。
- **规则冲突仲裁序**：
  - `HARD_EMBARGO (400)` > `QUARANTINE_HOLD (300)` > `POSITIVE_LIST_REQUIRED (200)` > `DUTY_OVERRIDE (100)`；同级按 `SKU(40) + 精确口岸(20) + 精确产区(10) + HS 前缀长度` 排序，最终按 `rule_id` 字典序稳定决胜。
- **配置项**：见 `configs/bonded_ports.json`（涵盖宁波北仑、杭州下沙、郑州新郑、深圳前海湾四个保税口岸及其冷链/保税仓/模式能力）。

## 5. 目录变更时效裁定与新鲜度规范（M8）

- **事件类型**：`PRICE_UPDATE`（兼容 `PRICE_CHANGE`/`改价`）、`SHIPPING_UPDATE`（运费）、`STOCK_UPDATE`（库存，含 `INVENTORY_ZERO`/`库存清零` 隐含 `stock_qty=0`）、`RESTOCK`（支持绝对 `stock_qty` 或 `restock_qty` 增量）、`WAREHOUSE_STATUS`（`WAREHOUSE_DEACTIVATE`/`仓库停用` 等）、`COLD_CHAIN_STATUS`（`cold_chain_ready` 或 SKU 级 `requires_cold_chain`）、`CATALOG_SNAPSHOT`。
- **生效时点裁定**：每个价格/运费版本的 `effective_from` 按优先级取 `effective_from/effective_at`（显式）> `event_time/occurred_at/changed_at`（上游业务时间，日期按 UTC 零点归一）> 服务 `received_at`（接收时间）；裁定依据写入 `effective_basis` 与版本行，回执 `decisions[]` 记录每个字段的输赢与前后排序坐标。
- **乱序防护**：排序坐标为 JSON `[source_seq, event_time_ms, received_ms, event_id]`，比较时显式上游单调 `source_seq` 优先、其次业务时间、再接收时间、`event_id` 字典序兜底。状态按字段槽位（`price`/`shipping`/`stock`/`cold_requirement`/`warehouse_active`/`cold_chain_ready`）保存当前获胜坐标；入站事件逐槽位裁定，坐标不新于当前标记即拒绝该字段并把事件整体记为 `STALE_SKIPPED`（事件仍 append 留痕），较新价格/库存/设施状态绝不被旧记录改回。相同 `event_id` 重放返回 `DUPLICATE` 且不递增 `catalog_revision`。
- **召回新鲜度传播**：`execute_recall` 先内联摄入 `catalog_events`（若有），再用 `resolve_view` 按 `(sku, port, warehouse)` 精确作用域 > 口岸通配 > SKU 通配的层级合并裁定值，`dataclasses.replace` 覆盖 `CalibratedCandidate` 的价格/运费/库存/冷链要求后进入 M5/M6；M5 缓存键含 `catalog_state_hash`，目录变更摄入后调用 `invalidate_catalog_cache()` 全量清缓存，双保险保证旧到手价与旧可售结论不被复用。同一评估点的重复召回因投影与缓存键确定性而返回同一价格，不发生反复跳变。
- **拦截回执映射**：库存裁定为 0 → `OUT_OF_BONDED_STOCK`（明细附获胜事件 id 与生效时间）；仓库设施行 `active=0` → `WAREHOUSE_DEACTIVATED`；冷链能力被撤销而商品 `requires_cold_chain=true` → `COLD_CHAIN_UNAVAILABLE`；均为 `block_stage=PORT_FACILITY`，经 M6 `blocked_items` → M7 `decision_rejection_receipts` 落链。
- **额度入口**：`/api/quota/check` 的 `items[].declared_price_cny` 可省略，省略时以 M8 裁定价格/运费计税；`use_catalog_state=true` 时即使显式传价也以裁定状态覆盖，并在 `catalog_resolutions` 中回传价格版本依据。
