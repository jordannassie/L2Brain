# L2Brain

Local AI trading copilot for **NinjaTrader 8**: Level 2 recording, order-book features, optional LightGBM inference, and a compact chart HUD.

**Install path (Windows ZIP):** `C:\L2Brain-main` — edit `scripts\update.bat` if yours differs.

## Rollback

```bat
git checkout pre-phase5-20251218
```

(Tag exists for git clones; ZIP users should keep a `Backup.bat` archive before updating.)

## Windows — simple operations

| Script | Purpose |
|--------|---------|
| `Start.bat` | Start Python brain (status UI) |
| `Stop.bat` | Graceful shutdown (flush Parquet) |
| `Update.bat` | Copy new code into `C:\L2Brain-main` **without touching `data\`** |
| `Backup.bat` | Zip `data\` (sessions, models, memory) to `backups\` |
| `Restore.bat` | `Restore.bat backups\l2brain-backup-....zip` |

### Update from a new GitHub ZIP

1. Extract the new ZIP to e.g. `C:\L2Brain-update`.
2. Open Command Prompt:
   ```bat
   cd C:\L2Brain-update
   Update.bat
   ```
   (If needed, edit `INSTALL=C:\L2Brain-main` inside `scripts\update.bat`.)
3. Copy `ninjatrader\Indicators\L2Brain.cs` → NT8 Custom\Indicators → **F5**.
4. `Stop.bat` then `Start.bat` on the install folder.

First-time setup: `scripts\setup.bat` inside `C:\L2Brain-main`.

## NT8 indicator

- Source: `ninjatrader/Indicators/L2Brain.cs` and identical `L2Brain.txt`.
- HUD: orange ERROR/DISCONNECTED, blue RECORDING, grey WAITING, green/red TRADE (only with server `prediction`).
- WPF buttons: ACCEPT, SKIP, EXIT + hotkeys **F8–F11**.
- Preview EN/SL/TP lines are **not orders**.
- **Enable sim execution** defaults **off**; restricted to **Sim101**.

## Python (dev)

```bash
cd python && pip install -e ".[dev]" && pytest
```

ML extras: `pip install -e ".[ml]"`

Train challenger (does not auto-promote):

```bash
python -m l2brain.ml.train --data-dir ../data --instrument NQ
```

## Tested vs needs Windows verification

| Component | Automated tests | Windows NT8 verify |
|-----------|-----------------|---------------------|
| Protocol / TCP / Parquet | ✅ pytest | — |
| Order book / features | ✅ pytest | — |
| Recorder counters / flush | ✅ pytest | Live L2 session recommended |
| HUD / WPF buttons / hotkeys | — | **Required** |
| `Draw.HorizontalLine` preview | — | **Required** |
| Sim101 order submit | — | **Required** with `EnableSimExecution=true` |

## Documentation

- [ROADMAP.md](ROADMAP.md)
- [AGENTS.md](AGENTS.md)