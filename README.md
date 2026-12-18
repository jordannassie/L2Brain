# L2Brain

Local AI trading copilot for **NinjaTrader 8**: Level 2 recording, Python brain, Parquet memory, and (roadmap) ML edge discovery with manual chart approval.

**Status:** Phases 1–4 — foundation, L2 recorder, TCP service, persistent storage.

## Quick start (Windows)

See [Windows installation](#windows-installation) at the end of this document.

## Quick start (dev — macOS/Linux)

```bash
cd python
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
pytest
python -m l2brain
```

Synthetic test client (no NT8 required):

```bash
python -m l2brain.tools.feed_fixtures
```

## Documentation

- [ROADMAP.md](ROADMAP.md) — phases and requirements
- [AGENTS.md](AGENTS.md) — instructions for developers and coding agents

## Windows installation

1. **Install Python 3.11+** from [python.org](https://www.python.org/downloads/windows/) and check **Add python.exe to PATH**.
2. **Clone the repo** (e.g. `git clone https://github.com/jordannassie/L2Brain.git` → `C:\L2Brain`).
3. Open **Command Prompt** and run:
   ```bat
   cd C:\L2Brain
   scripts\setup.bat
   scripts\start.bat
   ```
   `start.bat` launches `scripts\run_l2brain.cmd` with quoted `L2BRAIN_HOST` / `L2BRAIN_PORT` (avoids Windows `gaierror 11001`).
   A console window opens with the live status panel (connection, event rates, storage, integrity, `no_model`).
4. **Install the NinjaTrader indicator**
   - Copy `ninjatrader\Indicators\L2Brain.cs` to  
     `%USERPROFILE%\Documents\NinjaTrader 8\bin\Custom\Indicators\L2Brain.cs`
   - NinjaTrader → **New** → **NinjaScript Editor** → **F5** (compile). Resolve any errors in the editor output window.
5. **Chart setup**
   - Open an **NQ** (or other L2-enabled) chart.
   - Enable **Level II** data for your connection.
   - Add indicator **L2Brain** (defaults: host `127.0.0.1`, port `7878`).
6. **Verify recording**
   - Status UI shows **CONNECTED**, rising L2/trade counts, **integrity ok**.
   - Parquet files appear under `C:\L2Brain\data\sessions\<session_id>\` (gitignored).

**Stop service:** close the L2Brain console or run `scripts\stop.bat`.

**Test without NT8:** with the service running, `python -m l2brain.tools.feed_fixtures` from the activated venv.

## Remaining blockers

| Item | Notes |
|------|--------|
| NinjaScript compile | Not verified on Windows in this environment — you must compile in NT8 (step 4). |
| `OnConnectionStatusUpdate` | API availability depends on NT8 build; remove or adjust if compile fails. |
| Level II entitlement | Recorder needs live L2 from your broker/data feed. |
| Single TCP client | One active NT8 chart session per brain process (phase 3). |
| Python version on Windows | Use 3.11+; `setup.bat` uses `py -3` when the launcher is installed. |

## License

Proprietary — see repository owner.