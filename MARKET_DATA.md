# Market Data Specification & Symbol Normalization Guide

This document defines the market data symbol registry, exchange endpoint routing, normalization rules, and Kafka topic topology for **market-data-pipeline**.

---

## 1. Core Instrument Specifications

| Symbol | Alias (.P) | Venue | Type | Tick Size | Step Size | Min Notional | Base Asset | Quote Asset |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`BTCUSDT`** | `BTCUSDT.P` | Binance / Bybit | Perp / Spot | `0.1` | `0.001` | 5.0 USDT | BTC | USDT |
| **`SOLUSDT`** | `SOLUSDT.P` | Binance / Bybit | Perp / Spot | `0.01` | `0.01` | 5.0 USDT | SOL | USDT |
| **`LINKUSDT`** | `LINKUSDT.P` | Binance / Bybit | Perp / Spot | `0.001` | `0.01` | 5.0 USDT | LINK | USDT |
| **`SUIUSDT`** | `SUIUSDT.P` | Binance / Bybit | Perp / Spot | `0.0001` | `0.1` | 5.0 USDT | SUI | USDT |

Instrument metadata and additional pairs are configured in [`src/ai_whale_detector/feeds/exchange.py`](src/ai_whale_detector/feeds/exchange.py) and activated via `REF_SYMBOLS` / `TRADE_SYMBOLS` in [`env/feed.base.env`](env/feed.base.env).

---

## 2. Exchange Stream & Endpoint Normalization

Exchange APIs use differing symbol formats (e.g., uppercase perpetual symbols, lowercase WebSocket path parameters, or `.P` chart aliases). The feed adapters normalize symbols automatically at connection and ingestion time (`symbol.lower().removesuffix(".p")`):

| Market Data Type | Exchange Venue | Endpoint / Stream Pattern | Normalization Rule |
| :--- | :--- | :--- | :--- |
| **Perpetual Trades** | Binance USD-M | `/market/ws/<symbol_lower>@aggTrade` | Strips `.p`/`.P`, lowercases symbol |
| **Spot Trades** | Binance Spot | `/ws/<symbol_lower>@aggTrade` | Strips `.p`/`.P`, lowercases symbol |
| **Mark Price / Funding** | Binance USD-M | `/ws/<symbol_lower>@markPrice` | Matches both canonical & `.P` forms |
| **Liquidations** | Binance USD-M | `/market/ws/!forceOrder@arr` | Filters incoming global stream against normalized allow-list |
| **Order Book Depth** | Binance USD-M | `/ws/<symbol_lower>@depth@100ms` | Built via `_binance_diff_depth_path()` |
| **Spot Book Ticker** | Binance Spot | `/ws/<symbol_lower>@bookTicker` | Built via `_normalize_symbol()` |
| **Linear Trades & Depth** | Bybit v5 | `publicTrade.<SYMBOL>`, `orderbook.<lvl>.<SYMBOL>` | Canonicalizes `.P` suffix to prevent duplicate subscriptions |
| **Open Interest REST** | Binance USD-M | `https://fapi.binance.com/fapi/v1/openInterest?symbol=<SYMBOL>` | Polled dynamically by `oi_feeder.py` |

---

## 3. Canonical Kafka Topic Topology

All Kafka topics follow lowercase canonical naming conventions keyed by `<venue>:<SYMBOL>`:

| Stream | Kafka Topic | Description |
| :--- | :--- | :--- |
| **Perpetual Trades** | `raw.trades.<venue>.<symbol_lower>` | Normalized trade ticks (`price`, `qty`, `is_taker_buy`, `timestamp`) |
| **Spot Trades** | `raw.spot_trades.<venue>.<symbol_lower>` | Normalized spot trade ticks |
| **Liquidations** | `liquidations.raw` | Normalized forced liquidation events across venues |
| **Funding Rates** | `ref.funding` | Mark price and funding rate updates |
| **Open Interest** | `ref.open_interest` | Polled Open Interest snapshots & deltas |
| **Basis & Orderflow** | `signals.basis_enriched` | Volume-bucketed spot-perp basis and CVD metrics |

---

## 4. Onboarding a New Trading Pair

To add a new trading pair across the pipeline:

1. **Register instrument metadata** in `src/ai_whale_detector/feeds/exchange.py` (`_SYMBOL_INSTRUMENT_OVERRIDES` and `EXCHANGES` symbol maps).
2. **Add bucket thresholds** (optional) in `src/ai_whale_detector/kafka/services/basis_service.py` (`VOLUME_THRESHOLDS`; falls back to `DEFAULT` if omitted).
3. **Enable the symbol** in `env/feed.base.env` (`REF_SYMBOLS` and `TRADE_SYMBOLS`) and verify `docker-compose.yml` environment overrides match.
