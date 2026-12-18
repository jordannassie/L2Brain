# L2Brain — Agent Development Instructions

You are contributing to **L2Brain**, a **local** AI trading copilot for **NinjaTrader 8**. Read this file at the start of every session.

## Non-negotiable constraints

- **Local only:** Python brain on the same machine as NT8. No cloud AI APIs, Netlify, Supabase, or OpenAI keys in this project.
- **No secrets in git:** Raw market data, account info, and credentials live under `data/` (gitignored). Never commit Parquet from live sessions.
- **No synthetic profitability claims:** Test fixtures may be synthetic; never present fixture backtests as proof of edge.
- **Manual execution:** Sim101 only; `EnableSimExecution` defaults **false**. Never enable funded accounts.
- **No fabricated signals:** `signal_state` and `prediction` messages only from validated promoted models.
- **NT8 compile:** Do not claim NinjaScript compiles on Windows until verified there.

## Stack

| Component | Choice |
|-----------|--------|
| NT8 | C# NinjaScript indicator/strategy |
| Brain | Python 3.11+ |
| ML | LightGBM (`pip install -e "python/.[ml]"`) |
| Storage | Parquet (PyArrow) |
| Research (later) | DuckDB |
| Wire | TCP, length-prefixed JSON, protocol version in `python/l2brain/protocol/` |

## Repository layout

```
L2Brain/
  ROADMAP.md, AGENTS.md, README.md
  python/           # pip install -e ".[dev]"
  ninjatrader/      # copy into NT8 Custom tree
  scripts/          # setup.bat, start.bat, stop.bat (Windows)
  fixtures/         # synthetic protocol/storage fixtures for tests
  data/             # gitignored runtime storage
```

## NinjaTrader deployment

Copy `ninjatrader/Indicators/L2Brain.cs` to:

`Documents\NinjaTrader 8\bin\Custom\Indicators\L2Brain.cs`

Compile from NT8 (F5). Enable **L2Brain** on a chart with **Level II** data subscribed.

## Python service

- Default listen: `127.0.0.1:7878`
- Config: `L2BRAIN_HOST`, `L2BRAIN_PORT`, `L2BRAIN_DATA_DIR`
- Start: `scripts/start.bat` (Windows) or `python -m l2brain` from `python/`

## Protocol rules

1. Client (NT8) sends `hello` with `protocol_version` and instrument metadata.
2. Server responds with `hello_ack` or `error`.
3. Events: `depth_event`, `market_data`, `connection_event`, `gap_event`, `heartbeat`.
4. Each event carries `local_seq` (monotonic per session); server checks gaps.
5. Framing: 4-byte big-endian length + UTF-8 JSON body.

When changing messages, bump protocol version and keep backward-compatible readers when possible.

## Coding standards

- **Python:** type hints, `ruff`/`pytest`, asyncio for I/O; bounded `asyncio.Queue` for ingest.
- **C#:** NinjaScript conventions; never block the NT8 thread—enqueue and flush on a timer/background pattern as allowed by NT8 (see indicator).
- **Tests:** every protocol and storage change needs unit tests; integration test with synthetic client.

## Phase awareness

Check `ROADMAP.md` for current phase. Do not implement chart ACCEPT/SKIP, ML training, or execution unless that phase is active.

## macOS vs Windows

Develop Python on macOS; run NT8 and batch scripts on Windows. Cross-platform paths: use env vars, not hardcoded `C:\`.

## Commit messages

Imperative, scoped: `feat(recorder): …`, `fix(protocol): …`, `docs: …`.