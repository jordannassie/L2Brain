# L2Brain

Local AI trading copilot for **NinjaTrader 8**: Level 2 recording, order-book features, local LightGBM research, and manual chart approval (Sim101 execution optional and **disabled by default**).

**Status:** Phases 1–8 in progress — recorder (atomic Parquet chunks), live book + features, ML pipeline skeleton, compact chart HUD. **Requires NT8 verification on Windows** for WPF buttons, preview lines, and `L2BrainSim` strategy.

## Permanent Windows install (`C:\L2Brain-main`)

ZIP installs (no git) should use the root launchers:

| Script | Purpose |
|--------|---------|
| `Update.bat` | Refresh code from extracted repo; **preserves** `data\`, `.venv`, models |
| `Backup.bat` | Zip `data\` (sessions, models, memory) |
| `Restore.bat` | Restore backup on another PC |
| `Start.bat` / `Stop.bat` | Start brain UI / request graceful shutdown |

After updating, copy:

- `ninjatrader\Indicators\L2Brain.cs` → NT8 `Custom\Indicators\`
- `ninjatrader\Strategies\L2BrainSim.cs` → NT8 `Custom\Strategies\` (optional Sim execution)

Press **F5** in NinjaScript Editor.

## Recording storage (chunk_v1)

Sessions are stored under `data\sessions\<session_id>\`:

- `chunks\depth_*.parquet` / `chunks\trade_*.parquet` — **atomic append-only** files (no read-and-rewrite)
- `manifest.json` — chunk index and session status

Corrupt legacy `depth_events.parquet` files are **quarantined** to `data\quarantine\sessions\` (never deleted). Quarantined data is excluded from ML training. A new NT8 session can start immediately after a storage failure.

## Dashboard HUD states

| Color | State |
|-------|--------|
| Orange | DISCONNECTED / ERROR |
| Blue | RECORDING (`no_model`) |
| Grey | WAITING (validated model, no active signal) |
| Green / Red | TRADE BUY / SELL (only when server sends a real opportunity) |

Counters show **rcv / cmt / pnd** (received, committed to Parquet, pending) from the Python service. Layout: [ninjatrader/Indicators/L2Brain_Dashboard.txt](ninjatrader/Indicators/L2Brain_Dashboard.txt). On TCP reconnect, `hello.last_market_seq` must match server `last_accepted_market_seq` (not the client’s local counter). Probabilities appear **only** when an opportunity object is present (never fabricated).

Hotkeys: **F8** Accept · **F9** Skip · **F10** Disable signals · **F11** Exit (requires optional `L2BrainSim` + explicit enable execution).

## Dev quick start

```bash
cd python
python3.11 -m venv .venv
source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -e ".[dev]"
pytest
python -m l2brain
```

ML training extras: `pip install -e ".[dev,ml]"`

## Rollback

Git tag: `rollback-pre-atomic-parquet-2026-12-18` (pre-chunk recorder).

## Documentation

- [ROADMAP.md](ROADMAP.md)
- [AGENTS.md](AGENTS.md)
- [python/l2brain/protocol/PROTOCOL.md](python/l2brain/protocol/PROTOCOL.md)

## Tested vs needs NT8

| Tested (automated) | Needs Windows NT8 |
|--------------------|-------------------|
| TCP protocol, heartbeats, status | NinjaScript compile |
| Atomic Parquet + quarantine | WPF ACCEPT/SKIP/EXIT placement |
| Order book + feature engine | Preview EN/TP/SL lines on chart |
| ML registry / no signal without validated model | Sim101 order flow via `L2BrainSim` |

## License

Proprietary — see repository owner.