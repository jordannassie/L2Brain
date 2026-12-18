"""Test harness for ingest + parquet flush without full TCP server."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor

from l2brain.config import Settings
from l2brain.server.session_hub import RecorderHub
from l2brain.server.tcp_server import (
    RecordingContext,
    drain_hub_ingest,
    ingest_worker,
    parquet_flush_loop,
)
from l2brain.state import ServiceState


class RecorderTestStack:
    def __init__(
        self,
        settings: Settings,
        state: ServiceState,
        *,
        start_flush: bool = True,
    ) -> None:
        self.settings = settings
        self.state = state
        self.hub = RecorderHub(settings=settings)
        self.recording = RecordingContext(hub=self.hub)
        self._flush_stop = asyncio.Event()
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="test-parquet")
        self.ingest_task = asyncio.create_task(
            ingest_worker(settings, state, self.hub, self.recording)
        )
        self.flush_task: asyncio.Task | None = None
        if start_flush:
            self.flush_task = asyncio.create_task(
                parquet_flush_loop(
                    settings, state, self.hub, self._executor, self._flush_stop
                )
            )

    async def drain(self, timeout_s: float = 20.0) -> None:
        await drain_hub_ingest(self.hub, timeout_s=timeout_s)
        for sess in self.hub.sessions.values():
            if sess.parquet:
                sess.parquet.flush()
                sess.last_durable_market_seq = sess.parquet.durable_market_seq
        self.hub.mirror_to_service_state(self.state)
        self.state.ingest_queue_depth = self.hub.ingest_queue.qsize()

    async def close(self) -> None:
        await self.drain()
        self._flush_stop.set()
        self.ingest_task.cancel()
        if self.flush_task:
            self.flush_task.cancel()
        for task in (self.ingest_task, self.flush_task):
            if task:
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        self._executor.shutdown(wait=True)