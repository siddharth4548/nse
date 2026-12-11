# NSE — Event-Driven Paper-Trading Exchange

An event-driven **paper-trading stock exchange** written in **Go**, built on **Apache Kafka (KRaft)** and **PostgreSQL 16**, with a real-time **React + TypeScript** trading terminal and **Prometheus + Grafana** observability.

Users start with `$100,000.00` in virtual clearing margin and trade via Limit, Market, Stop (`SL-M`), Stop-Limit (`SL-L`), and Cancel-Replace orders. A deterministic price-time-priority matching engine pairs orders in memory, a transactional outbox and idempotent double-entry ledger settle trades with **exactly-once effects**, and a WebSocket hub streams L2 order book snapshots/deltas, executions, LULD circuit halts, and multi-timeframe OHLCV candlesticks to the browser.

> Simulation for learning and portfolio use. No real money, no broker connectivity.

- **Software Design Document:** [`docs/SDD.md`](docs/SDD.md)
- **Architecture & Interview Q&A:** [`docs/architecture.md`](docs/architecture.md)
- **Architecture Decision Records (ADRs):** [`docs/adr/`](docs/adr/) (`0001`–`0009`)
- **Benchmarks & Hardware Report:** [`docs/benchmarks.md`](docs/benchmarks.md)

---

## Screenshots

### Trading Terminal — OHLCV Candlestick Chart, LULD Circuit Bands & DMA Order Entry
![Trading Terminal — Candlestick Chart and DMA Order Entry](docs/screenshots/trading-terminal-chart.jpeg)

### Central Limit Order Book (L2 Depth), Exchange Trade Tape & Net Positions
![Central Limit Order Book, Trade Tape, and Net Positions](docs/screenshots/order-book-and-positions.jpeg)

### Member Leaderboard & Portfolio Analytics
![Member Leaderboard and Portfolio Analytics](docs/screenshots/member-leaderboard.jpeg)

### Grafana Exchange Health Dashboard (Prometheus Metrics)
![Grafana Exchange Health Dashboard](docs/screenshots/grafana-dashboard.jpeg)

---

## System Architecture

```mermaid
flowchart TB
    subgraph Clients["1. Clients & Liquidity"]
        UI["React + TypeScript SPA (:5173)<br/>OrderBook · PriceChart · OrderTicket · TradeTape · Positions"]
        BR["botrunner (:8085)<br/>Market-Maker Ladders & Noise Traders"]
    end

    subgraph Edge["2. Edge Layer"]
        GW["api-gateway (:8080)<br/>Argon2id + JWT Auth (Refresh Rotation)<br/>Per-User Rate Limiter · REST /api/v1 · WS Hub (/ws)"]
    end

    subgraph CommandPath["3. Command Path (Sync + ACID)"]
        OS["order-service (:8081)<br/>Instrument & Margin Validation<br/>Idempotency-Key · Outbox Relay"]
    end

    subgraph Storage["PostgreSQL 16 (:5432) — Source of Truth for Money & State"]
        PG_CMD[("accounts · positions · orders<br/>order_replaces · outbox")]
        PG_STATE[("trades · ledger_entries<br/>processed_events · engine_snapshots")]
    end

    subgraph Kafka["4. Apache Kafka (KRaft, :29092) — Ordered Replayable Event Log"]
        TC["orders.commands<br/>(6p, key=symbol)"]
        TE["orders.events<br/>(6p, key=order_id)"]
        TT["trades.executed<br/>(6p, key=symbol)"]
        TM["market.ticks<br/>(3p, key=symbol)"]
        TK["market.candles.1m<br/>(3p, compact)"]
        DLQ["*.dlq<br/>(1p, 14d retention)"]
    end

    subgraph Processors["5. Asynchronous Stream Processors"]
        ME["matching-engine (:8082)<br/>1 Goroutine / Partition · B-Tree L2 Book<br/>Stop Trigger Book · LULD Circuit Breakers"]
        LS["ledger-service (:8083)<br/>Idempotent Consumer · Lock-Ordered TX<br/>Double-Entry Settlement · Maker/Taker Fees"]
        MD["marketdata-service (:8084)<br/>GBM Price Simulator<br/>1m / 5m / 15m / 1h OHLCV Aggregator"]
    end

    subgraph Obs["6. Observability"]
        PROM["Prometheus (:9090)<br/>Scrapes /metrics across all 6 Go services"]
        GRAF["Grafana (:3000)<br/>NSE Exchange Health Dashboard"]
    end

    UI <-->|"REST + WebSocket"| GW
    BR -->|"POST /api/v1/orders"| GW
    GW -->|"HTTP + X-User-ID"| OS

    OS <-->|"1 ACID TX: lock balance/shares + insert order + outbox"| PG_CMD
    PG_CMD -.->|"Poll (FOR UPDATE SKIP LOCKED)"| OS
    OS -->|"Publish commands"| TC

    TC -->|"Ordered by symbol"| ME
    ME <-->|"Periodic snapshots + tail replay"| PG_STATE
    ME -->|"ACCEPTED / FILLED / CANCELLED / HALTED"| TE
    ME -->|"Matched fills"| TT
    ME -.->|"Poison messages"| DLQ

    TE --> LS
    TT --> LS
    LS <-->|"1 ACID TX: processed_events + 4x ledger_entries + fee + refund"| PG_STATE

    TT --> MD
    MD --> TM
    MD --> TK
    MD <-->|"Persist OHLCV bars"| PG_STATE

    TE -->|"Live order updates"| GW
    TT -->|"Trade tape"| GW
    TM -->|"Live ticks"| GW
    TK -->|"Live candles"| GW

    PROM -->|"Scrape :8080-:8085"| Edge
    PROM --> CommandPath
    PROM --> Processors
    GRAF --> PROM
```

---

## How NSE Works (From First Principles)

An exchange has two fundamentally conflicting requirements:
1. **Strict monetary safety:** Balances must never go negative, two concurrent orders must never spend the same dollar, and every trade must settle cleanly as balanced debits and credits. That requires **PostgreSQL ACID transactions and constraints**.
2. **Microsecond, lock-free matching:** Whether an incoming order fills against order $A$ or order $B$ depends strictly on arrival order and price. Locking SQL tables on every price level creates contention. Matching requires **in-memory data structures** fed by an **ordered, replayable log**.

NSE separates these concerns cleanly: **Kafka carries immutable events about what happened**, while **PostgreSQL holds the current truth of money and shares**—and the pipeline guarantees they never disagree.

### Lifecycle of an Order

1. **Ingress & Auth (`api-gateway` `:8080`):**
   - The React terminal (or `botrunner`) authenticates with Argon2id + JWT access tokens and rotating refresh tokens (with token-family reuse detection).
   - `api-gateway` applies per-user token-bucket rate limiting and forwards authenticated order requests (`POST /api/v1/orders`, `PATCH /api/v1/orders/{id}`, `DELETE /api/v1/orders/{id}`) to `order-service`.

2. **Reservation & Transactional Outbox (`order-service` `:8081`):**
   - Inside **one** PostgreSQL transaction, `order-service` enforces `Idempotency-Key`, locks the user's `accounts` row (for `BUY`) or `positions` row (for `SELL`) with `SELECT ... FOR UPDATE`, moves funds/shares from `available` → `reserved`, writes the `orders` row (`NEW`), and inserts a command row into `outbox`.
   - **Why Outbox instead of writing to Postgres and Kafka directly?** Postgres and Kafka are separate systems; crashing between them would either trap user funds in `reserved` forever or leak an unbacked order into the book. A background outbox relay polls unpublished rows with `FOR UPDATE SKIP LOCKED` and publishes them to Kafka `orders.commands` (**at-least-once**).

3. **Lock-Free Matching (`matching-engine` `:8082`):**
   - `orders.commands` is partitioned by `symbol`. Because Kafka guarantees ordering within a partition, each partition is owned by **one single goroutine** in `matching-engine`—eliminating mutex contention across the order book.
   - Each symbol maintains an in-memory **B-Tree + FIFO intrusive queue** order book (`internal/engine`) for strict price-time priority, plus a separate **Stop Trigger Book** (`STOP` / `STOP_LIMIT`), **self-trade prevention**, **cancel-replace** priority rules, and **LULD ±10% circuit breakers**.
   - `Engine.Process(cmd)` is a pure deterministic function (no wall clock, no randomness). Output IDs (`event_id`, `match_id`) are derived via `UUIDv5(nsEvent, cmd.ID || index)`. On crash, the engine restores the latest `engine_snapshots` row from Postgres, seeks Kafka to `next_offset`, and replays uncommitted commands to reproduce the exact same event stream.

4. **Idempotent Double-Entry Settlement (`ledger-service` `:8083`):**
   - Consumes `orders.events` and `trades.executed`.
   - Begins every PostgreSQL transaction with `INSERT INTO processed_events ... ON CONFLICT DO NOTHING` to discard duplicates produced during at-least-once replay.
   - Locks buyer, seller, and system fee accounts in sorted `user_id` order (eliminating deadlocks), settles `trade.qty`, refunds any buyer price improvement `(unit_reserve - trade.price) * trade.qty` immediately to `available`, applies maker/taker fees (`-1 bps` / `+5 bps` default), and writes balanced `DEBIT`/`CREDIT` rows to `ledger_entries`.
   - **End-to-end equation:** `Transactional Outbox (at-least-once) + Deterministic Engine (UUIDv5) + processed_events (dedup)` = **Exactly-Once Effects** without slow 2PC/XA transactions.

5. **Market Data & Real-Time Fan-Out (`marketdata-service` `:8084` + `api-gateway` WS Hub):**
   - `marketdata-service` blends real `trades.executed` with a Geometric Brownian Motion (GBM) tick stream (`market.ticks`) and aggregates `1m`, `5m`, `15m`, and `1h` OHLCV candlesticks (`market.candles.1m`).
   - `api-gateway` consumes `orders.events`, `trades.executed`, `market.ticks`, and `market.candles.1m` and fans them out to subscribed browsers over `/ws`.

---

## Services & Kafka Topics

| Service | Port | Responsibility |
|---|---|---|
| `web` | `5173` | React + TypeScript + Vite trading terminal (`OrderBook`, `PriceChart`, `OrderTicket`, `TradeTape`, `PositionsTable`) |
| `gateway` | `8080` | Argon2id + JWT auth (rotating refresh tokens), REST `/api/v1`, WebSocket `/ws` hub, per-user rate limiting |
| `order` | `8081` | Instrument validation, fund/share reservation, `Idempotency-Key`, transactional outbox relay |
| `matching` | `8082` | Single-writer per-partition B-tree order books, stop trigger book, LULD halts, deterministic replay & snapshots |
| `ledger` | `8083` | Idempotent consumer (`processed_events`), deadlock-free lock ordering, double-entry `ledger_entries`, maker/taker fees, price-improvement refund |
| `marketdata` | `8084` | Geometric Brownian Motion (GBM) price simulator & multi-timeframe (`1m`/`5m`/`15m`/`1h`) OHLCV candle aggregator |
| `botrunner` | `8085` | Autonomous market-maker bid/ask ladder bots and noise-trader bots |
| `prometheus` | `9090` | Metrics scraping across all 6 Go services (`/metrics`) |
| `grafana` | `3000` | Provisioned **NSE Exchange Health** dashboard (`admin` / `admin`) |

### Kafka Topics

| Topic | Partitions | Partition Key | Purpose |
|---|---:|---|---|
| `orders.commands` | 6 | `symbol` | `PLACE`, `CANCEL`, and `REPLACE` commands from `order-service` |
| `orders.events` | 6 | `order_id` | Order lifecycle events (`ACCEPTED`, `PARTIALLY_FILLED`, `FILLED`, `CANCELLED`, `REPLACED`, `REJECTED`, `SYMBOL_HALTED`) |
| `trades.executed` | 6 | `symbol` | Matched fill executions emitted by `matching-engine` |
| `market.ticks` | 3 | `symbol` | Simulated & trade-driven market price ticks |
| `market.candles.1m` | 3 | `symbol` | Compacted 1-minute OHLCV candlestick stream |
| `ledger.events` | 6 | `order_id` | Downstream ledger settlement notifications |
| `*.dlq` | 1 | — | Dead-letter queues (14-day retention) for poison messages |

---

## Measured Performance (AMD Ryzen 5 5600H · 4 vCPU VM · 15 GiB RAM · Go 1.26)

| Area | SDD Target | Measured Result |
|---|---|---|
| **Pure Engine Throughput** | — | **~276,000 commands/sec/core** (`3,623 ns/op`, `10 allocs/op`) |
| **Pure Match Latency** | p99 < 10 ms | **p50 = 2.74 µs · p95 = 9.25 µs · p99 = 25.00 µs (0.025 ms)** |
| **Full Processor Throughput** *(decode + match + encode + snapshots)* | 5,000+ orders/sec | **10,144 orders/sec** per partition (**60,000+ orders/sec** across 6 partitions) |
| **Full Processor Latency** | p99 < 10 ms | **p50 = 50.6 µs · p95 = 174.4 µs · p99 = 495.3 µs (0.495 ms)** |
| **Crash Recovery Time** *(snapshot restore + tail replay)* | < 10 s | **322.8 ms (0.32 s)** |
| **1,000,000-Command Invariant Run** | All invariants pass | **1,000,000 commands · 575,598 trades · 2,151,196 events** verified in **13.05 s** |

Full details and reproduction commands in [`docs/benchmarks.md`](docs/benchmarks.md).

---

## Quick Start (One Command on Windows / macOS / Linux)

```bash
# Start Postgres, Kafka (KRaft), migrations + topic init, all 6 Go services,
# market-maker bots, Prometheus, Grafana, and the React UI:
docker compose -f deploy/docker-compose.yml up -d --build --wait
```

> **Note:** If an older Docker Compose version attempts to pull `nse:dev` from Docker Hub before building `init`, run `docker compose -f deploy/docker-compose.yml build init` first (fixed automatically on Compose v2.20+ via `pull_policy: never`).

Then open:
- **Trading Terminal (React UI):** [http://localhost:5173](http://localhost:5173)
- **Grafana Exchange Health Dashboard:** [http://localhost:3000/d/nse-health](http://localhost:3000/d/nse-health) (`admin` / `admin`)
- **Prometheus:** [http://localhost:9090](http://localhost:9090)
- **Gateway Readiness Probe:** [http://localhost:8080/readyz](http://localhost:8080/readyz)

### Verify Live WebSocket Stream (`wscat`)

```bash
npx wscat -c ws://localhost:8080/ws
> {"op":"subscribe","channels":["book:AAPL","trades:AAPL"]}
```

### Run Chaos Test (`kill -9` on Matching Engine + Ledger Reconciliation)

```bash
./scripts/chaos.sh
# or manually:
docker compose -f deploy/docker-compose.yml kill -s SIGKILL matching
docker compose -f deploy/docker-compose.yml up -d --wait matching
docker compose -f deploy/docker-compose.yml exec -T ledger ofctl reconcile
```

### Run Tests & Benchmarks Locally

```bash
make test        # Unit, property, and PostgreSQL integration tests
make test-race   # Tests with Go race detector
make test-1m     # 1,000,000-command invariant verification
make bench       # Matching engine microbenchmarks
make load        # Loadgen engine + crash-recovery benchmark
```

---

## Milestones

| Milestone | Status |
|---|---|
| **M0** Skeleton (Monorepo, Compose, Migrations, Health/Metrics, CI) | ✅ |
| **M1** Matching Engine Core (B-Tree + Heap, Property Tests, 1M-Order Suite, Benchmarks) | ✅ |
| **M2** Orders → Transactional Outbox → Kafka → Partition Matching Engine | ✅ |
| **M3** Idempotent Double-Entry Ledger, Price-Improvement Refund & Reconciliation | ✅ |
| **M4** API Gateway (Argon2id, JWT + Refresh Rotation, Rate Limiting, WebSocket Hub) | ✅ |
| **M5** React + TypeScript Trading Dashboard (`web/`) | ✅ |
| **M6** GBM Market Data Simulator, Multi-Timeframe OHLCV Candles & Liquidity Bots | ✅ |
| **M7** Reliability (Snapshots, Deterministic Replay, DLQs, Chaos `kill -9` Test) | ✅ |
| **M8** Observability (Prometheus, Grafana Dashboard) & Load Generator (`cmd/loadgen`) | ✅ |
| **M9** Order Replace, Stop/Stop-Limit Trigger Book, Maker/Taker Fees, LULD Halts & Analytics | ✅ |
