# Market Data (MD) Specification & Symbol Registry

This document outlines the Market Data architecture, supported symbol definitions, exchange stream routing, and normalization rules for the **market-data-pipeline** project.

---

## 1. Supported Symbols & Exchange Specifications

| Symbol | Alias (.P) | Venue | Type | Tick Size | Step Size | Min Notional | Base Asset | Quote Asset |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **`BTCUSDT`** | `BTCUSDT.P` | Binance / Bybit | Perp / Spot | `0.1` | `0.001` | 5.0 USDT | BTC | USDT |
| **`SOLUSDT`** | `SOLUSDT.P` | Binance / Bybit | Perp / Spot | `0.01` | `0.01` | 5.0 USDT | SOL | USDT |
| **`LINKUSDT`** | `LINKUSDT.P` | Binance / Bybit | Perp / Spot | `0.001` | `0.01` | 5.0 USDT | LINK | USDT |
| **`SUIUSDT`** | `SUIUSDT.P` | Binance / Bybit | Perp / Spot | `0.0001` | `0.1` | 5.0 USDT | SUI | USDT |
| **`PUMPUSDT`** | **`PUMPUSDT.P`** | **Binance (USD-M)** | **Perpetual** | **`0.000001`** | **`1.0`** | **5.0 USDT** | **PUMP** | **USDT** |
| **`PUMPUSDT`** | **`PUMPUSDT.P`** | **Binance Spot** | **Spot** | **`0.000001`** | **`1.0`** | **5.0 USDT** | **PUMP** | **USDT** |
| **`PUMPUSDT`** | **`PUMPUSDT.P`** | **Bybit Linear** | **Perpetual** | **`0.000001`** | **`1.0`** | **5.0 USDT** | **PUMP** | **USDT** |

---

## 2. Binance Stream & Endpoint Mappings for `PUMPUSDT` / `PUMPUSDT.P`

Binance natively identifies perpetual contracts as `PUMPUSDT` in uppercase and expects stream parameters in lowercase without suffix. The pipeline automatically strips `.p` / `.P` suffixes to interface seamlessly with Binance:

| Market Data Type | Exchange Venue | WebSocket Path / Target | Normalization & Stripping |
| :--- | :--- | :--- | :--- |
| **Perpetual Trades** | Binance USD-M | `/market/ws/pumpusdt@aggTrade` | `symbol.lower().removesuffix(".p")` |
| **Spot Trades** | Binance Spot | `/ws/pumpusdt@aggTrade` | `symbol.lower().removesuffix(".p")` |
| **Mark Price / Funding** | Binance USD-M | `/ws/pumpusdt@markPrice` | `_normalize_binance_funding` matches both `PUMPUSDT` & `PUMPUSDT.P` |
| **Liquidations** | Binance USD-M | `/market/ws/!forceOrder@arr` | `allowed_set` includes both `PUMPUSDT` & `PUMPUSDT.P` |
| **Order Book Depth** | Binance USD-M | `/ws/pumpusdt@depth@100ms` | `_binance_diff_depth_path` strips `.p` |
| **Spot Book Ticker** | Binance Spot | `/ws/pumpusdt@bookTicker` | `_normalize_symbol` strips `.p` |
| **Open Interest REST** | Binance USD-M | `https://fapi.binance.com/fapi/v1/openInterest?symbol=PUMPUSDT` | Dynamic poll via `oi_feeder.py` |

---

## 3. Kafka Topic Topology for `PUMPUSDT`

All Kafka topics adhere to normalized lowercase canonical naming conventions:

- **Perp Trades Topic**: `raw.trades.binance.pumpusdt`
- **Spot Trades Topic**: `raw.spot_trades.binance.pumpusdt`
- **Liquidations Feed**: `liquidations.raw` (Key: `binance:PUMPUSDT`)
- **Funding Rate Events**: `ref.funding` (Key: `binance:PUMPUSDT`)
- **Open Interest Feed**: `ref.open_interest` (Key: `binance:PUMPUSDT`)
- **Basis & Orderflow**: `signals.basis_enriched` (Volume threshold: `$50,000` / bucket)

---

## 4. Pipeline Sync & Function Updates

The following functions and configurations have been synchronized to handle `PUMPUSDT` and its `PUMPUSDT.P` perpetual alias:

1. **`src/ai_whale_detector/feeds/exchange.py`**:
   - `_normalize_symbol(sym)`: Strips trailing `.p` / `.P`.
   - `_SYMBOL_INSTRUMENT_OVERRIDES`: Defines `tick_size=0.000001`, `step_size=1.0`, `min_notional=5.0`.
   - `EXCHANGES`: Registered `PUMPUSDT` and `PUMPUSDT.P` across `binance`, `binance_spot`, and `bybit`.
   - `_assert_supported`, `get_symbol_meta`, `get_stream_plan`: Support transparent lookup with or without `.P`.
2. **`src/ai_whale_detector/feeds/binance/funding_feed.py`**:
   - `_normalize_binance_funding`: Normalized symbol comparison allows event match when subscribed as `PUMPUSDT` or `PUMPUSDT.P`.
3. **`src/ai_whale_detector/feeds/binance/liquidation_feed.py`**:
   - `_normalize_binance_liquidation`: Clean symbol comparison supports single symbol stream and global stream.
4. **`src/ai_whale_detector/kafka/producers/liquidations_producer.py`**:
   - `_run_global_binance`: `allowed_set` includes both canonical and `.P` variations.
   - `_symbols_env`: Automatically canonicalizes symbols to prevent duplicate Bybit connections.
5. **`src/ai_whale_detector/kafka/producers/trade_producer.py`**:
   - `_SYMBOLS`: Defaults to `"BTCUSDT,SOLUSDT,LINKUSDT,SUIUSDT,PUMPUSDT"`.
   - `_trade_topic` & `_run_binance_stream`: Strips `.p` for valid WebSocket URL construction and Kafka topic naming.
6. **`src/ai_whale_detector/kafka/producers/spot_trade_producer.py`**:
   - `_SYMBOLS`: Defaults to `"BTCUSDT,SOLUSDT,LINKUSDT,SUIUSDT,PUMPUSDT"`.
   - `_spot_trade_topic` & `_run_binance_stream`: Connects to Binance spot websocket with sanitized symbol.
7. **`src/ai_whale_detector/kafka/services/basis_service.py`**:
   - `VOLUME_THRESHOLDS`: Added `50,000` USD bucket threshold for `PUMPUSDT` / `PUMPUSDT.P`.
   - Subscribes to normalized Kafka topics derived from `TRADE_SYMBOLS` / `REF_SYMBOLS`.
8. **`src/ai_whale_detector/kafka/services/funding_feeder_ws.py`**:
   - Defaults to `["BTCUSDT", "SOLUSDT", "LINKUSDT", "SUIUSDT", "PUMPUSDT"]` and dynamically reads `REF_SYMBOLS` / `TRADE_SYMBOLS`.
9. **`env/feed.base.env`**:
   - Added `REF_SYMBOLS=BTCUSDT,SOLUSDT,LINKUSDT,SUIUSDT,PUMPUSDT`
   - Added `TRADE_SYMBOLS=BTCUSDT,SOLUSDT,LINKUSDT,SUIUSDT,PUMPUSDT`
10. **`docker-compose.yml`**:
   - Synchronized `REF_SYMBOLS` and `TRADE_SYMBOLS` across `funding-feeder`, `trade-producer`, and `spot-trade-producer`.
