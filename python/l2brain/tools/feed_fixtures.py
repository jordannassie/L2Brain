from __future__ import annotations

import argparse
import asyncio
import json
import sys
from pathlib import Path

from l2brain.protocol.codec import decode_messages, encode_message


async def feed(host: str, port: int, fixture_path: Path) -> int:
    lines = fixture_path.read_text(encoding="utf-8").splitlines()
    messages = [json.loads(line) for line in lines if line.strip() and not line.strip().startswith("#")]

    reader, writer = await asyncio.open_connection(host, port)
    buf = bytearray()
    try:
        if not messages or messages[0].get("type") != "hello":
            print("fixture must start with hello", file=sys.stderr)
            return 1

        writer.write(encode_message(messages[0]))
        await writer.drain()

        acked = False
        for _ in range(50):
            chunk = await asyncio.wait_for(reader.read(4096), timeout=2.0)
            if not chunk:
                break
            buf.extend(chunk)
            decoded, buf = decode_messages(buf)
            for msg in decoded:
                if msg.get("type") == "hello_ack":
                    acked = True
                    break
                if msg.get("type") == "error":
                    print(msg, file=sys.stderr)
                    return 1
            if acked:
                break
        if not acked:
            print("no hello_ack", file=sys.stderr)
            return 1

        for payload in messages[1:]:
            writer.write(encode_message(payload))
            await writer.drain()
            await asyncio.sleep(0.001)
        return 0
    finally:
        writer.close()
        await writer.wait_closed()


def main() -> int:
    root = Path(__file__).resolve().parents[3]
    default_fixture = root / "fixtures" / "synthetic_session.jsonl"
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=7878)
    parser.add_argument("--fixture", type=Path, default=default_fixture)
    args = parser.parse_args()
    return asyncio.run(feed(args.host, args.port, args.fixture))


if __name__ == "__main__":
    raise SystemExit(main())