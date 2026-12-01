"""消息分发串行队列测试。"""

from __future__ import annotations

import asyncio

import pytest

from src.core.models.message import Message
from src.core.transport.distribution import distributor


async def _wait_until(predicate, timeout: float = 2.0) -> None:
    """轮询等待条件成立。"""
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return
        await asyncio.sleep(0.01)
    raise AssertionError("等待条件超时")


@pytest.fixture(autouse=True)
async def _clean_dispatch_state():
    """隔离每个测试的分发队列状态。"""
    await distributor.shutdown_dispatch_workers()
    yield
    await distributor.shutdown_dispatch_workers()


@pytest.mark.asyncio
async def test_dispatch_queue_preserves_order_per_stream(monkeypatch) -> None:
    """同一 stream_id 的消息应按入队顺序串行处理。"""
    processed: list[str] = []

    async def fake_dispatch(message: Message) -> None:
        await asyncio.sleep(0.005)
        processed.append(message.message_id)

    monkeypatch.setattr(distributor, "_dispatch_message", fake_dispatch)

    for index in range(5):
        await distributor._enqueue_message(
            Message(
                message_id=f"msg-{index}",
                stream_id="stream-order-test",
                sender_id="user-1",
                platform="test",
            )
        )

    await _wait_until(lambda: len(processed) == 5)
    assert processed == [f"msg-{index}" for index in range(5)]


@pytest.mark.asyncio
async def test_dispatch_workers_are_isolated_by_stream(monkeypatch) -> None:
    """不同 stream_id 使用不同 worker，互不阻塞。"""
    started: list[str] = []
    release = asyncio.Event()

    async def fake_dispatch(message: Message) -> None:
        started.append(message.stream_id)
        if message.stream_id == "stream-a":
            await release.wait()

    monkeypatch.setattr(distributor, "_dispatch_message", fake_dispatch)

    await distributor._enqueue_message(
        Message(
            message_id="a-1",
            stream_id="stream-a",
            sender_id="user-1",
            platform="test",
        )
    )
    await distributor._enqueue_message(
        Message(
            message_id="b-1",
            stream_id="stream-b",
            sender_id="user-2",
            platform="test",
        )
    )

    await _wait_until(lambda: "stream-a" in started and "stream-b" in started)
    assert "stream-a" in distributor._dispatch_queues
    assert "stream-b" in distributor._dispatch_queues

    release.set()


@pytest.mark.asyncio
async def test_idle_dispatch_worker_exits(monkeypatch) -> None:
    """worker 空闲超过阈值后应自动退出并清理队列引用。"""
    monkeypatch.setattr(distributor, "_DISPATCH_IDLE_SECONDS", 0.05)
    processed: list[str] = []

    async def fake_dispatch(message: Message) -> None:
        processed.append(message.message_id)

    monkeypatch.setattr(distributor, "_dispatch_message", fake_dispatch)

    await distributor._enqueue_message(
        Message(
            message_id="idle-1",
            stream_id="stream-idle",
            sender_id="user-1",
            platform="test",
        )
    )

    await _wait_until(lambda: processed == ["idle-1"])
    await _wait_until(lambda: "stream-idle" not in distributor._dispatch_queues)
    assert "stream-idle" not in distributor._dispatch_tasks
