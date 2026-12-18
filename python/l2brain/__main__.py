from __future__ import annotations

import argparse
import asyncio
import logging
import signal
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
    stop = asyncio.Event()

    async def runner() -> None:
        loop = asyncio.get_running_loop()

        def _request_stop() -> None:
            stop.set()

        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, _request_stop)
            except (NotImplementedError, RuntimeError):
                pass

        server_task = asyncio.create_task(run_server(settings, state, stop))
        if display:
            display.start()
        try:
            while not stop.is_set() and not server_task.done():
                if display:
                    display.refresh()
                await asyncio.sleep(0.25)
            if not stop.is_set():
                stop.set()
            await server_task
        except asyncio.CancelledError:
            stop.set()
            await server_task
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