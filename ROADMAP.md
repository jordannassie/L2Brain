# L2Brain Development Roadmap

Local, self-improving AI trading copilot for NinjaTrader 8. Learns from Level 2 order-book data and executed trades, discovers statistical edges, and surfaces candidate trades on the chart with EN/SL/TP and estimated success probability. Manual acceptance required for every entry.

## Architecture

| Layer | Technology |
|-------|------------|
| Platform | NinjaTrader 8 / C# / NinjaScript |
| AI brain | Python (local) |
| ML | LightGBM |
| Historical storage | Parquet |
| Research | DuckDB |
| Transport | Local TCP |
| Source control | GitHub |
| Dev | macOS · Run | Windows |

**Out of scope:** Netlify, Supabase, OpenAI or other paid cloud AI APIs.

## Final product requirements

- Live Level 2 and executed trade analysis
- Persistent AI memory
- Automatic research into potential trading edges
- Long and short predictions
- Minimum profit target of 20 NQ ticks
- Configurable risk limits
- Dynamic entry, stop loss, and take profit
- White EN, red SL, green TP virtual chart lines
- Estimated probability of success
- ACCEPT and SKIP on the NT8 chart
- Expiring predictions when the edge disappears
- Manual approval for every actual entry
- Protective orders after entry fills
- Simulation-only execution initially
- Automatic candidate retraining after market sessions
- Independent model validation and rollback
- Compatibility with existing Heikin Ashi charts

## Current status (2025-12-18)

| Area | Status |
|------|--------|
| Recorder + Parquet | **Shipped** — counter sync, queue depth in status, `goodbye` flush |
| Order book + features | **Shipped** — live reconstruction + rolling microstructure (Python) |
| ML / LightGBM | **Partial** — registry, train/validate/backtest CLIs; promotion requires validation report |
| Live predictions | **Gated** — only promoted+validated models; default `no_model` |
| NT8 HUD + preview lines | **Shipped** — requires Windows compile/UI verification |
| Sim101 execution | **Off by default** — `EnableSimExecution`; NT8 order API verify on Windows |
| Windows ZIP updates | **Shipped** — `Update.bat`, `Backup.bat`, `Restore.bat` at repo root |

Rollback git tag: `pre-phase5-20251218`.

## Phases

### 1. Project foundation
Repository layout, documentation, `.gitignore` for raw data and secrets, Python package, dependency pins, CI-ready tests, Windows batch scripts.

### 2. NinjaTrader Level 2 recorder
`L2Brain` indicator using `OnMarketDepth` and `OnMarketData`: bids/asks, resting qty, depth positions, add/update/remove, prints, BBO, timestamps, local sequence, instrument/contract, gaps and reconnects. Non-blocking processing, bounded queues, integrity checks. Works without a trained model.

### 3. Local Python communication service
Versioned TCP protocol (NT8 ↔ Python), connection lifecycle, heartbeats, backpressure, terminal status display.

### 4. Persistent market memory
Parquet schemas for depth and trades, partitioned storage, sequence integrity, replay-friendly layout (DuckDB wiring in phase 7).

### 5. Order-book reconstruction ✅ (live path)
`python/l2brain/book/orderbook.py` — in-memory book from depth events during ingest.

### 6. Feature engineering ✅ (live path)
`python/l2brain/features/engine.py` — imbalance, walls, absorption/replenish/stack-pull, aggression, sweeps, velocity/volatility across 500ms–10s windows.

### 7. Historical market replay
Time-ordered replay from Parquet/DuckDB for research.

### 8. Machine learning and edge discovery
LightGBM training, labels, candidate models.

### 9. Realistic backtesting
Fees, slippage, latency-aware simulation (not synthetic P&amp;L claims).

### 10. Live prediction engine
Real-time inference, edge expiry, min 20-tick TP logic.

### 11. NinjaTrader chart interface
EN/SL/TP lines, probability, ACCEPT/SKIP.

### 12. Manual trade execution and risk management
Simulation first; protective orders after fill.

### 13. Continuous learning and model validation
Post-session retrain, validation gate, rollback.

### 14. Performance optimization
Throughput, memory, disk.

### 15. Windows installation and integration testing
End-to-end on Windows with NT8; verified NinjaScript compile.