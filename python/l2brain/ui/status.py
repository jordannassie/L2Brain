from __future__ import annotations

from rich.console import Console, Group
from rich.live import Live
from rich.panel import Panel
from rich.table import Table
from rich.text import Text

from l2brain.state import ServiceState


def _format_duration(seconds: float) -> str:
    m, s = divmod(int(seconds), 60)
    h, m = divmod(m, 60)
    if h:
        return f"{h}h {m:02d}m {s:02d}s"
    return f"{m:02d}m {s:02d}s"


def _format_bytes(n: int) -> str:
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.1f} {unit}" if unit != "B" else f"{n} {unit}"
        n /= 1024
    return f"{n:.1f} TB"


def render_status(state: ServiceState) -> Panel:
    conn = "[green]CONNECTED[/]" if state.connected else "[red]DISCONNECTED[/]"
    table = Table(show_header=False, box=None, padding=(0, 1))
    table.add_column("key", style="cyan")
    table.add_column("value")
    table.add_row("Connection", conn)
    if state.client_addr:
        table.add_row("Client", state.client_addr)
    table.add_row("Instrument", state.instrument)
    table.add_row("Contract", state.contract)
    table.add_row("Session", state.session_id or "—")
    table.add_row("L2 depth events", str(state.depth_events))
    table.add_row("Executed trades", str(state.trade_events))
    table.add_row("Events/sec", f"{state.events_per_second:.1f}")
    table.add_row("Recording", _format_duration(state.recording_duration_s))
    table.add_row("Storage used", _format_bytes(state.storage_bytes))
    integrity_color = "green" if state.data_integrity == "ok" else "yellow"
    table.add_row("Data integrity", Text(state.data_integrity, style=integrity_color))
    table.add_row("AI model", state.model_status)
    if state.dropped_events:
        table.add_row("Dropped (queue full)", str(state.dropped_events))
    header = Text("L2Brain — local recorder service", style="bold")
    return Panel(Group(header, table), title="Status", border_style="blue")


class StatusDisplay:
    def __init__(self, state: ServiceState) -> None:
        self.state = state
        self.console = Console()
        self._live: Live | None = None

    def start(self) -> None:
        self._live = Live(render_status(self.state), console=self.console, refresh_per_second=4)
        self._live.start()

    def refresh(self) -> None:
        if self._live:
            self._live.update(render_status(self.state))

    def stop(self) -> None:
        if self._live:
            self._live.stop()
            self._live = None