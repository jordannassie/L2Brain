from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from l2brain.config import Settings
from l2brain.server.tcp_server import run_server
from l2brain.state import ServiceState
from l2brain.ui.status import StatusDisplay


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="L2Brain local recording service")
    parser.add_argument("--no-ui", action="store_true", help="Disable terminal status UI")
    parser.add_argument("--log-level", default="WARNING", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    args = parser.parse_args(argv)

    logging.basicConfig(level=getattr(logging, args.log_level))

    settings = Settings.load()
    state = ServiceState()
    display = None if args.no_ui else StatusDisplay(state)

    async def runner() -> None:
        server_task = asyncio.create_task(run_server(settings, state))
        if display:
            display.start()
        try:
            while not server_task.done():
                if display:
                    display.refresh()
                await asyncio.sleep(0.25)
            await server_task
        except asyncio.CancelledError:
            server_task.cancel()
            raise
        finally:
            if display:
                display.stop()

    try:
        asyncio.run(runner())
    except KeyboardInterrupt:
        return 0
    return 0


if __name__ == "__main__":
    sys.exit(main())