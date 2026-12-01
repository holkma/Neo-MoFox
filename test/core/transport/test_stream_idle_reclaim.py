"""流空闲回收与缓存淘汰测试。"""

from __future__ import annotations

import time
from types import SimpleNamespace

import pytest

from src.core.components.base.chatter import Stop, Wait
from src.core.models.stream import StreamContext
from src.core.transport.distribution.loop import _is_stream_idle
from src.core.transport.distribution.stream_loop_manager import StreamLoopManager


def _context(
    *,
    unread: bool = False,
    processing: bool = False,
) -> StreamContext:
    context = StreamContext(stream_id="s")
    context.is_chatter_processing = processing
    if unread:
        context.unread_messages.append(SimpleNamespace(message_id="m"))
    return context


def test_stream_idle_when_no_wait_and_no_gene() -> None:
    manager = StreamLoopManager()
    context = _context()
    assert _is_stream_idle(manager, "s", context) is True


def test_stream_not_idle_when_chatter_gene_active() -> None:
    manager = StreamLoopManager()
    manager._chatter_genes["s"] = object()  # type: ignore[assignment]
    assert _is_stream_idle(manager, "s", _context()) is False


def test_stream_not_idle_when_unread_or_processing() -> None:
    manager = StreamLoopManager()
    assert _is_stream_idle(manager, "s", _context(unread=True)) is False
    assert _is_stream_idle(manager, "s", _context(processing=True)) is False


def test_stream_idle_waits_for_pending_resume() -> None:
    manager = StreamLoopManager()
    manager._pending_wait_resume_events["s"] = object()  # type: ignore[assignment]
    assert _is_stream_idle(manager, "s", _context()) is False


def test_stream_idle_after_stop_cooldown() -> None:
    manager = StreamLoopManager()
    manager._wait_states["s"] = (Stop(time=0.0), time.time() - 10, 0)
    assert _is_stream_idle(manager, "s", _context()) is True


def test_stream_not_idle_while_stop_cooldown_running() -> None:
    manager = StreamLoopManager()
    manager._wait_states["s"] = (Stop(time=3600.0), time.time(), 0)
    assert _is_stream_idle(manager, "s", _context()) is False


def test_stream_idle_when_waiting_for_user_message() -> None:
    manager = StreamLoopManager()
    manager._wait_states["s"] = (Wait(time=None), time.time(), 0)
    assert _is_stream_idle(manager, "s", _context()) is True


@pytest.mark.asyncio
async def test_prune_idle_streams_removes_only_safe_entries(monkeypatch) -> None:
    """只淘汰无任务、无未读、且超过空闲时长的最旧流。"""
    from src.core.managers.stream_manager import StreamManager

    manager = StreamManager()
    now = time.time()

    def make_stream(stream_id: str, *, active: bool, unread: bool = False):
        context = _context(unread=unread)
        if active:
            context.stream_loop_task = SimpleNamespace(done=lambda: False)  # type: ignore[assignment]
        return SimpleNamespace(
            stream_id=stream_id,
            context=context,
            last_active_time=now - 100,
        )

    manager._streams = {
        "idle-old": make_stream("idle-old", active=False),
        "idle-new": make_stream("idle-new", active=False),
        "active": make_stream("active", active=True),
        "unread": make_stream("unread", active=False, unread=True),
    }
    manager._streams["idle-new"].last_active_time = now

    forgotten: list[str] = []

    class FakeLoopManager:
        def forget_stream(self, stream_id: str) -> None:
            forgotten.append(stream_id)

    monkeypatch.setattr(
        "src.core.transport.distribution.stream_loop_manager.get_stream_loop_manager",
        lambda: FakeLoopManager(),
    )

    removed = manager.prune_idle_streams(max_streams=2, idle_seconds=10)

    assert removed == 1
    assert "idle-old" not in manager._streams
    assert "idle-new" in manager._streams
    assert "active" in manager._streams
    assert "unread" in manager._streams
    assert forgotten == ["idle-old"]
