# L2Brain wire protocol v1

Transport: TCP, default `127.0.0.1:7878`.

Framing: 4-byte **big-endian** unsigned length, followed by UTF-8 JSON object.

## Handshake

Client → `hello`:

```json
{
  "type": "hello",
  "protocol_version": 1,
  "client": "ninjatrader8",
  "session_id": "unique-session-id",
  "instrument": "NQ 03-26",
  "contract": "NQ MAR26"
}
```

Server → `hello_ack` (includes live `depth_events`, `trade_events`, `model_status`, `integrity`, `integrity_ok`, `signal_state`) or `error`.

## Event messages

**Market events** (`depth_event`, `market_data`, `gap_event`) MUST include monotonic `local_seq` on the market stream only. Control messages (`heartbeat`, `connection_event`, `user_action`) MUST NOT carry `local_seq` (they must not advance market gap detection).

`hello` may include `last_market_seq` on TCP reconnect so the server resumes gap tracking. The client MUST set this from the server’s `last_accepted_market_seq` (last market event the server accepted), not from its locally generated sequence counter.

All status-bearing messages (`hello_ack`, `heartbeat_ack`, `status_push`, `stats`) include:

- `last_received_market_seq` — highest market `local_seq` enqueued on the server (client ack / retry watermark).
- `last_accepted_market_seq` — highest market `local_seq` processed by ingest (0 when none yet).
- `market_duplicates_suppressed` — replays dropped server-side without double-writing Parquet.

The NT8 client keeps unacked market frames until `last_received_market_seq` catches up, replays them after TCP reconnect, and sends `hello.last_market_seq` from the last server accepted seq.

- `depth_event` — L2 add/update/remove with `side`, `operation`, `position`, `price`, `volume`, BBO snapshot fields.
- `market_data` — last/bid/ask prints.
- `connection_event` — NT8 connection status changes.
- `gap_event` — client-detected time or sequence gap.
- `heartbeat` — client keepalive; server replies with `heartbeat_ack` (same status fields as below).
- `status_push` — server-initiated status every ~2s while connected.
- `stats_request` / `stats` — on-demand diagnostics (same status fields).
- `session_end` — server sent on disconnect after Parquet flush.

Status fields (never include fabricated probabilities):

- `service_connected`, `depth_events`, `trade_events`, `model_status`, `integrity`, `integrity_ok`
- `signal_state`: `none` | `buy` | `sell` (only when a validated prediction exists; default `none`)

## Versioning

Increment `protocol_version` when breaking required fields. Server rejects mismatched hello with `error`.