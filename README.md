> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# crossborder_duty_recall

跨境保税电商多路召回校准、口岸额度禁售过滤与税则清关拦截服务（纯 Python 3.11 标准库后端，零第三方依赖）。

## 架构概览

项目采用 8 个物理独立子包构成的无环管道（详见 [docs/DEPTH.md](docs/DEPTH.md) 与 [docs/SPEC.md](docs/SPEC.md)）：

1. `hs_intent_mapper`：跨境 HS 税则品类意图映射、温度概率校准与 OOD 未知商品拒识。
2. `bonded_recall_calibrator`：检索词法、向量语义与保税热销多路召回的尺度校准及加权 RRF 融合。
3. `port_quota_enforcer`：基于 SQLite WAL 的买家单笔（5,000 元）/年度（26,000 元）清关额度账本与 Decimal 最大余数税费分摊。
4. `tariff_contraband_gate`：基于 SQLite WAL 的版本化税则正面清单/禁售清单引擎，支持生效期重叠校验与确定性冲突仲裁。
5. `customs_clearance_check`：保税口岸设施/冷链/库存核验与绑定 `tariff_revision_hash` 的自动失效清关缓存（缓存键同时绑定 `catalog_state_hash`）。
6. `duty_adjusted_merger`：含税到手价效用重排、累计额度可负担前缀标注及空可购/零相关安全 IR 指标评测。
7. `border_decision_log`：基于 SQLite WAL 的防篡改链式决策审计日志、拦截回执与税则修订前后差异对比。
8. `catalog_change_ledger`：目录变更时序台账——改价/运费更新/补货/库存清零/仓库停用/冷链撤销事件的 append-only 留痕、生效时点裁定、乱序旧记录逐字段 LWW 防护与生效期价格版本；召回与额度入口在清关重排前覆盖裁定后的价格、运费、库存与设施状态，并把价格依据写入决策链。

## 快速运行（无需安装第三方包）

### 1. 运行全量单元测试

```bash
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v
```

### 2. 运行 CLI 场景

```bash
# 正常多路召回 + 税则修订发布 + 缓存自动逐出 + 最大余数税费分摊演示
PYTHONPATH=src python3 -m crossborder_duty_recall.cli demo

# 退化与对抗边界验证（生效窗重叠、OOD 拒识、多规则冲突仲裁、空可购安全指标）
PYTHONPATH=src python3 -m crossborder_duty_recall.cli degraded

# 目录改价/运费/补货/清零/仓库停用/冷链撤销 + 乱序旧记录裁定全链路演示
PYTHONPATH=src python3 -m crossborder_duty_recall.cli catalog-drift

# 持久化 SQLite WAL 命令示例
PYTHONPATH=src python3 -m crossborder_duty_recall.cli --db /tmp/cbdr.sqlite3 quota --buyer-id BUYER-01 --seed-used 1200.00
PYTHONPATH=src python3 -m crossborder_duty_recall.cli --db /tmp/cbdr.sqlite3 catalog-events --file sample_data/catalog_change_events.json
PYTHONPATH=src python3 -m crossborder_duty_recall.cli --db /tmp/cbdr.sqlite3 catalog-state --sku-id SKU-JP-SERUM-01 --port NGB_BEILUN --warehouse WH-NGB-01
PYTHONPATH=src python3 -m crossborder_duty_recall.cli --db /tmp/cbdr.sqlite3 recall --file sample_data/bonded_catalog_feed.json
PYTHONPATH=src python3 -m crossborder_duty_recall.cli --db /tmp/cbdr.sqlite3 decisions --limit 10
```

目录变更也可直接走 HTTP：

```bash
# 批量摄入变更事件（单事件对象亦可；兼容 /api/catalog/changes 等别名）
curl -s -X POST http://127.0.0.1:8000/api/catalog/events \
  -H 'Content-Type: application/json' \
  -d '{"events":[
    {"event_id":"P-1","event_type":"PRICE_UPDATE","sku_id":"SKU-JP-SERUM-01",
     "declared_price_cny":"299.00","shipping_cny":"10.00","source_seq":102,
     "event_time":"2026-12-04T10:00:00Z"},
    {"event_id":"S-0","event_type":"INVENTORY_ZERO","sku_id":"SKU-KR-AMPOULE-03"}
  ]}'
curl -s 'http://127.0.0.1:8000/api/catalog/state?sku_id=SKU-JP-SERUM-01'
```

### 3. 启动 HTTP API 服务

```bash
PYTHONPATH=src python3 -m crossborder_duty_recall.api --host 0.0.0.0 --port 8000
```

或使用 Docker Compose（默认映射 `${PORT:-18208}:8000`）：

```bash
docker compose up --build -d
curl -s http://127.0.0.1:18208/healthz
curl -s http://127.0.0.1:18208/routes
```

## 目录结构

```text
.
├── configs/bonded_ports.json          # 保税口岸能力与法定额度参数
├── docs/DEPTH.md                      # 模块架构与 8 项深度陷阱登记
├── docs/SPEC.md                       # 数据库表结构、API 契约、目录时效裁定与计税规范
├── sample_data/                       # 正常召回、税则更新/额度耗尽、目录变更乱序、退化对抗样例
├── src/crossborder_duty_recall/       # 8 个独立业务子包 + core + cli + api
├── tests/                             # 每模块独立 unittest 用例 + 端到端集成测试
├── Dockerfile
├── compose.yaml
├── pyproject.toml
└── requirements.txt
```
