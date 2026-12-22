# Quantitative Trading System

## Overview

This project is a modular, multi-process quantitative trading system built around Binance market data and execution APIs. The system separates data acquisition, strategy computation, and order execution into three independent processes, which communicate exclusively through Redis. This separation of concerns allows each component to be developed, tested, deployed, and scaled independently.

## System Architecture

### Overall Architecture

![Overall Architecture](./System_structure.jpg)
*Figure 1: Overall system architecture*

The system is composed of three independent processes:

1. **Data Collector** — implemented in Go.
2. **Math Calculator (Strategy Engine)** — implemented in Python. Individual strategy files are kept isolated from the core process and, in principle, may be implemented in other languages; they are exposed to the Math Calculator as Python-importable modules.
3. **B/S Action (Order Execution)** — implemented in Go.

All inter-process communication is handled through Redis, which hosts three logical data stores — two keys (a Stream and a Hash) and one Pub/Sub channel — used to hold or transmit the system's three core data types:

| Data | Redis Structure | Producer | Consumer | Write Command | Read Command |
|---|---|---|---|---|---|
| K-line data | Stream | Data Collector | Math Calculator | `XADD` | `XRANGE` |
| Account status | Hash | B/S Action | Math Calculator | `HSET` | `HGET` |
| Strategy signal | Pub/Sub Channel | Math Calculator | B/S Action | `PUBLISH` | `SUBSCRIBE` |

#### Data Collector

The Data Collector connects to Binance via WebSocket to receive k-line (candlestick) data in real time. After cleaning and normalizing the incoming stream, it writes the resulting k-line data into the Redis Stream using `XADD`.

#### Math Calculator

The Math Calculator reads k-line data from the Redis Stream (`XRANGE`) and the current account status from the Redis Hash (`HGET`). This data is fed into internal strategy threads, which compute trading signals. The resulting signals are published to the Redis Pub/Sub channel via `PUBLISH`.

#### B/S Action

The B/S Action process runs two primary threads:

- **Execution thread** — subscribes to the Redis channel (`SUBSCRIBE`) to receive trading signals from the Math Calculator, then forwards the corresponding orders to Binance for execution over WebSocket.
- **Account-sync thread** — retrieves the current account status from Binance over WebSocket and writes it into the Redis account-status Hash using `HSET`.

## Process-Level Architecture

Each of the three processes follows the same internal design philosophy: I/O logic is kept separate from the core program logic — and, in the case of the Math Calculator, from the strategy logic itself. Concretely, every process is organized into three layers:

```
I/O Layer  →  Main  →  I/O Layer
```

The `main` module is responsible for wiring the I/O layers together and driving the process's core control flow. In the Math Calculator, `main` additionally integrates the strategy layer with the I/O layers.

### Data Collector Architecture

![Data Collector Architecture](./data_collector_structure.jpg)
*Figure 2: Data Collector internal architecture*

- **Input I/O layer** — Binance WebSocket client; receives and cleans raw k-line data.
- **Main** — coordinates the input and output I/O layers.
- **Output I/O layer** — Redis client; writes the cleaned k-line data to the Redis Stream via `XADD`.

### Math Calculator Architecture

![Math Calculator Architecture](./calculate_module_structure.jpg)
*Figure 3: Math Calculator internal architecture*

- **Input I/O layer** — Redis client; reads k-line data from the Stream (`XRANGE`) and account status from the Hash (`HGET`).
- **Main** — integrates the I/O layers with the strategy layer, dispatching incoming data to the appropriate strategy threads.
- **Strategy layer** — pluggable strategy modules, isolated from both the I/O and core logic, exposed to `main` as Python libraries.
- **Output I/O layer** — Redis client; publishes the computed trading signal to the Pub/Sub channel via `PUBLISH`.

### B/S Action Architecture

![B/S Action Architecture](./action_module_structure.jpg)
*Figure 4: B/S Action internal architecture*

- **Input I/O layer** — Redis client, subscribing to the signal channel via `SUBSCRIBE`, and a Binance WebSocket client retrieving live account status.
- **Main** — coordinates the two threads and their respective I/O layers.
- **Output I/O layer** — Binance WebSocket client, submitting orders for execution, and a Redis client, writing account status to the Hash via `HSET`.
