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
* **ストリーミング & DB 蓄積**: Apache Kafka（イベント分離）＋ Redis（状態管理）＋ PostgreSQL / TimescaleDB（`asyncpg` バッチインサート & ハイパーテーブル）
* **API 開発**: FastAPI + Pydantic v2 による読み取り用 API・ヘルスチェック・Swagger UI（`/docs`）
* **運用・品質管理**: Docker Compose によるマルチコンテナ構成、Prometheus メトリクス、`pytest` ユニットテスト、GitHub Actions CI

---

## 🏗️ Architecture

```mermaid
flowchart LR
    EX["Exchanges (Binance / Bybit / Hyperliquid)"] -->|WebSocket & REST| PROD["Async Producers (Python asyncio)"]
    PROD -->|Normalized Events| KAFKA["Apache Kafka"]
    KAFKA --> QUANT["Quant & Aggregation Services (CVD / OFI / Basis / Z-Score)"]
    KAFKA --> ARCH["History Archiver (Batch Insert)"]
    QUANT --> REDIS["Redis (Live State)"]
    QUANT --> N8N["n8n Webhook -> Telegram Alerts"]
    ARCH --> PG["PostgreSQL / TimescaleDB"]
    PG --> API["FastAPI Service (:8000)"]
    REDIS --> API
```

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
   - `producers/`: Async WebSocket-to-Kafka producers (`trade_producer.py`, `spot_trade_producer.py`, `liquidations_producer.py`).
   - `services/history_archiver.py`: Buffered batch archiver persisting Kafka streams into TimescaleDB hypertables.
   - `services/`: Real-time quant processors (`basis_service.py`, `oi_feeder.py`, `oi_zscore_service.py`, `funding_feeder_ws.py`, etc.).
3. **Quant & State Modules (`src/ai_whale_detector/quant/`, `state/`)**
   - `tick_aggregator.py`, `basis_engine.py`, `cvd_engine.py`, `ofi_scanner.py`, `atr_tracker.py`, `regime_filter.py`.
   - `postgres_state.py`: `asyncpg` connection pool, TimescaleDB hypertable DDL, batch inserts, and parameterized read queries.
4. **FastAPI Query Service (`src/ai_whale_detector/api/app.py`)**
   - Typed REST endpoints backed by `PostgresStateStore` and async Redis.
5. **Monitoring & Alerting (`src/ai_whale_detector/monitoring/`, `n8n` + Telegram)**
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
