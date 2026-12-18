# NinjaTrader 8 — L2Brain indicator

1. Copy `Indicators/L2Brain.cs` (or `L2Brain.txt`, same source) to:
   `%USERPROFILE%\Documents\NinjaTrader 8\bin\Custom\Indicators\L2Brain.cs`
2. Open NinjaTrader → **New** → **NinjaScript Editor** → press **F5** to compile.
3. On a chart with **Level II** data, add indicator **L2Brain**.
4. Ensure the Python service is running (`scripts\start.bat`) before enabling the indicator.

## Recorder thread model

`OnMarketDepth` / `OnMarketData` only perform a bounded `ConcurrentQueue` enqueue (drop + increment `client_dropped_events` when full). All TCP connect, send, ack pruning, and reconnect logic runs on the background **L2Brain-Sender** thread. Socket writes never run under locks shared with the market handlers.

## Chart HUD

- Fixed panel (default **top right**; change **Dashboard position** in indicator settings).
- **Orange** — disconnected or stale status / integrity failure.
- **Blue** — connected, integrity OK, recording (`model_status` = `no_model`).
- **Grey** — trained model loaded, waiting (`model_status` ≠ `no_model`, `signal_state` = `none`).
- **Green / red** — reserved for future `TRADE BUY` / `TRADE SELL` when server sets `signal_state` (not used until ML phase).
- Counts and model status come from Python (`heartbeat_ack`, `status_push`, `hello_ack`).

NinjaScript **must be compiled on Windows** in your NT8 install; compilation is not verified from macOS CI.