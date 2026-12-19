# market-data-pipeline

[![CI](https://github.com/Yo-cell-hub/market-data-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Yo-cell-hub/market-data-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.13%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-0.115%2B-009688?logo=fastapi&logoColor=white)
![TimescaleDB](https://img.shields.io/badge/TimescaleDB-PostgreSQL_16-FDB515?logo=postgresql&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

Real-time multi-exchange cryptocurrency market data ingestion, streaming analytics, TimescaleDB/PostgreSQL archiving, and FastAPI query service.

---

## 🇯🇵 日本語概要 (Overview in Japanese)

複数の暗号資産取引所（Binance / Bybit / Hyperliquid）からリアルタイムの取引・板情報・清算・建玉（OI）・ファンディングレートを自動収集し、統計指標の算出、PostgreSQL (TimescaleDB) へのバッチ蓄積、FastAPI による API 提供、および Webhook（n8n / Telegram）連携までを一貫して自動化する Python バックエンドパイプラインです。

* **Python 非同期処理・自動化**: `asyncio` + `websockets` + REST ポーリングによる常時データ収集・自動再接続
* **ストリーミング & DB 蓄積**: Apache Kafka（at-least-once コミット & `dlq.archiver`）＋ Redis（状態管理）＋ PostgreSQL / TimescaleDB（`asyncpg` 冪等バッチインサート `ON CONFLICT DO NOTHING`・ハイパーテーブル・自動列圧縮）
* **API 開発**: FastAPI + Pydantic v2 による読み取り用 API・ヘルスチェック・Swagger UI（`/docs`）
* **運用・品質管理**: Docker Compose マルチコンテナ構成、型付きスキーマ検証、データ鮮度・整合性監視（`data_quality_monitor.py`）、Prometheus メトリクス、`pytest` ユニットテスト、GitHub Actions CI

---

## 🏗️ Architecture

```mermaid
flowchart LR
    EX["Exchanges (Binance / Bybit / Hyperliquid)"] -->|WebSocket & REST| PROD["Async Producers (Python asyncio)"]
    PROD -->|Normalized Events| KAFKA["Apache Kafka"]
    KAFKA --> QUANT["Quant & Aggregation Services (CVD / OFI / Basis / Z-Score)"]
    KAFKA --> ARCH["History Archiver (Schema Validation + At-Least-Once)"]
    ARCH -->|"Invalid / malformed payloads"| DLQ["dlq.archiver (Dead-Letter Queue)"]
    QUANT --> REDIS["Redis (Live State)"]
    QUANT --> N8N["n8n Webhook -> Telegram Alerts"]
    ARCH -->|"ON CONFLICT DO NOTHING"| PG["PostgreSQL / TimescaleDB (Compressed Hypertables)"]
    PG --> DQ["DataQualityMonitor (Freshness & Validity)"]
    DQ --> N8N
    PG --> API["FastAPI Service (:8000)"]
    REDIS --> API
```

---

## 🛡️ Data Engineering Reliability Guarantees

* **At-Least-Once Kafka Consumption & Stream Isolation (`history_archiver.py`):** Open Interest, Liquidation, and CVD streams flush independently; explicit `{TopicPartition: offset + 1}` commits run *only after* TimescaleDB writes succeed. Failed streams prepend only their own records back for retry, while buffer backpressure pauses polling when Postgres is unavailable. Graceful shutdown flushes and commits before closing Kafka or DB connections.
* **Idempotent TimescaleDB Writes & Columnar Compression (`postgres_state.py`):** All 3 hypertables track `(kafka_partition, kafka_offset)` with TimescaleDB-compatible unique indexes on `(timestamp, kafka_partition, kafka_offset)` and `ON CONFLICT DO NOTHING`. Automatic compression policies (`compress_segmentby = 'venue,symbol'`, `compress_orderby = 'timestamp DESC'`) compress chunks older than `TIMESCALE_COMPRESS_AFTER_DAYS` (default `7`; verified **~68%–85% disk savings** on live chunks).
* **Typed Schema Contracts & Dead-Letter Queue (`schemas.py`):** Frozen dataclass validators enforce required fields, finite floats, domain bounds (e.g., `notional_usd > 0`, `mark_price > 0`), canonical casing, and legacy alias reconciliation. Corrupt JSON or contract violations route to `dlq.archiver` with diagnostic metadata instead of disappearing into logs.
* **Automated Data-Quality & Freshness Monitoring (`data_quality_monitor.py`):** Continuously checks TimescaleDB for missing/stale `(venue, symbol)` feeds, non-positive prices/notionals, and future clock skew, sending cooldown-deduplicated alerts and recovery notifications to n8n.

---

## 🌐 FastAPI Endpoints

Interactive OpenAPI documentation is available at `http://localhost:8000/docs` when running the stack.

| Method | Path | Description |
| :--- | :--- | :--- |
| `GET` | `/health` | Check PostgreSQL/TimescaleDB and Redis connectivity |
| `GET` | `/api/v1/symbols` | List configured exchanges and canonical trading pairs |
| `GET` | `/api/v1/funding/snapshot` | Query live funding rate statistics from Redis (`venue`, `symbol` filters) |
| `GET` | `/api/v1/open-interest/{symbol}` | Query archived Open Interest records from TimescaleDB |
| `GET` | `/api/v1/liquidations/{symbol}` | Query archived Liquidation events from TimescaleDB (`min_notional_usd` filter) |

---

## 📊 Supported Instruments

| Asset | Binance USD-M Perp | Binance Spot | Bybit Linear | Hyperliquid Perp |
| :--- | :--- | :--- | :--- | :--- |
| **Bitcoin** | `BTCUSDT` / `BTCUSDT.P` | `BTCUSDT` | `BTCUSDT` | `BTC` |
| **Solana** | `SOLUSDT` / `SOLUSDT.P` | `SOLUSDT` | `SOLUSDT` | `SOL` |
| **Chainlink** | `LINKUSDT` / `LINKUSDT.P` | `LINKUSDT` | `LINKUSDT` | `LINK` |
| **Sui** | `SUIUSDT` / `SUIUSDT.P` | `SUIUSDT` | `SUIUSDT` | `SUI` |

Additional symbols can be enabled via `REF_SYMBOLS` and `TRADE_SYMBOLS` in `env/feed.base.env`. See [MARKET_DATA.md](MARKET_DATA.md) for exchange endpoint mappings, Kafka topic conventions, and normalization rules.

---

## 🛠️ Key Components

1. **Market Data Feeds (`src/ai_whale_detector/feeds/`)**
   - `exchange.py`: Master exchange configuration, endpoint validation, stream plans, and symbol metadata.
   - `binance/`, `bybit/`, `hyperliquid/`: Venue-specific WebSocket feeds for trades, mark price/funding, and liquidations.
2. **Kafka Producers & Services (`src/ai_whale_detector/kafka/`)**
   - `schemas.py`: Typed dataclass contracts (`OpenInterestRecord`, `LiquidationRecord`, `CvdBasisRecord`) and `DLQEnvelope` for `dlq.archiver`.
   - `producers/`: Async WebSocket-to-Kafka producers (`trade_producer.py`, `spot_trade_producer.py`, `liquidations_producer.py`).
   - `services/history_archiver.py`: Schema-validated, at-least-once batch archiver with per-stream failure isolation, DLQ routing, and backpressure.
   - `services/`: Real-time quant processors (`basis_service.py`, `oi_feeder.py`, `oi_zscore_service.py`, `funding_feeder_ws.py`, etc.).
3. **Quant & State Modules (`src/ai_whale_detector/quant/`, `state/`)**
   - `tick_aggregator.py`, `basis_engine.py`, `cvd_engine.py`, `ofi_scanner.py`, `atr_tracker.py`, `regime_filter.py`.
   - `postgres_state.py`: `asyncpg` connection pool, TimescaleDB hypertable DDL, Kafka coordinate unique indexes, columnar compression policies, idempotent batch inserts, and parameterized read queries.
4. **FastAPI Query Service (`src/ai_whale_detector/api/app.py`)**
   - Typed REST endpoints backed by `PostgresStateStore` and async Redis.
5. **Monitoring & Alerting (`src/ai_whale_detector/monitoring/`, `n8n` + Telegram)**
   - `data_quality_monitor.py`: Periodic TimescaleDB freshness and data-validity watchdog with alert cooldowns and recovery notifications.
   - `docker_monitor.py`: Monitors Docker container events and dispatches crash alerts via webhook.
   - `metrics_bridge.py`: Prometheus metrics exporter.
   - **Webhook & Telegram Dispatch**: Hardened `n8n` service behind Cloudflare Tunnel (`docker-compose.yml`), with programmatic workflow generation in `scripts/generate_docker_n8n.py` (`TELEGRAM_CHAT_ID` configured via `.env`).

---

## 🚀 Quick Start

### 1. Run Unit Tests Locally (No Docker/DB Required)

```bash
python3.13 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest -v
```

### 2. Run Full Pipeline with Docker Compose

```bash
cp .env.example .env
# Edit .env with your PostgreSQL password and optional webhook credentials
docker compose up -d
```

Verify the API:

```bash
curl http://localhost:8000/health
```
