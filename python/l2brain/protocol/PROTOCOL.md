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

Server → `hello_ack` or `error`.

## Event messages

All post-handshake events SHOULD include monotonic `local_seq` per NT8 session.

- `depth_event` — L2 add/update/remove with `side`, `operation`, `position`, `price`, `volume`, BBO snapshot fields.
- `market_data` — last/bid/ask prints.
- `connection_event` — NT8 connection status changes.
- `gap_event` — client-detected time or sequence gap.
- `heartbeat` — optional keepalive.
- `stats_request` / `stats` — optional diagnostics.

## Versioning

Increment `protocol_version` when breaking required fields. Server rejects mismatched hello with `error`.