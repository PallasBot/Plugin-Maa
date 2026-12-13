from __future__ import annotations

import asyncio

import pytest
from nonebot import get_driver, init

try:
    get_driver()
except ValueError:
    init()

from pallas_plugin_maa import http_api
from pallas_plugin_maa.store import MaaStore, NotifyTarget, PendingTask

USER = "123456789"
DEVICE = "0123456789abcdef0123456789abcdef"


@pytest.mark.asyncio
async def test_failed_notification_is_retried_and_duplicate_report_is_ignored(monkeypatch) -> None:
    store = MaaStore()
    task = PendingTask("task-1", USER, DEVICE, "CaptureImage", None, NotifyTarget(1, int(USER)))
    store._pending[task.task_id] = task
    await store.pending_tasks_for(USER, DEVICE)
    monkeypatch.setattr(http_api, "maa_store", store)

    deliveries = 0

    async def deliver(*_args, **_kwargs) -> str | None:
        nonlocal deliveries
        deliveries += 1
        if deliveries == 1:
            raise RuntimeError("offline")
        return None

    monkeypatch.setattr(http_api, "deliver_maa_notify", deliver)
    report, available = await store.claim_report(task.task_id, USER, DEVICE, "SUCCESS", "image")
    assert available
    assert report is not None

    assert not await http_api.deliver_pending_report(report)
    duplicate, _ = await store.claim_report(task.task_id, USER, DEVICE, "SUCCESS", "image")
    assert duplicate is None

    retry = await store.claim_pending_reports(now=task.report_next_attempt_at + 1)
    assert len(retry) == 1
    assert await http_api.deliver_pending_report(retry[0])
    assert deliveries == 2

    duplicate, available = await store.claim_report(task.task_id, USER, DEVICE, "SUCCESS", "image")
    assert available
    assert duplicate is None
    assert deliveries == 2


@pytest.mark.asyncio
async def test_retry_worker_claims_reports_one_at_a_time_during_slow_send(monkeypatch) -> None:
    store = MaaStore()
    for task_id in ("task-1", "task-2"):
        store._pending[task_id] = PendingTask(
            task_id,
            USER,
            DEVICE,
            "CaptureImage",
            None,
            NotifyTarget(1, int(USER)),
            pulled_at=1.0,
            report_status="SUCCESS",
            report_payload="image",
            report_state="pending",
        )
    monkeypatch.setattr(http_api, "maa_store", store)

    send_started = asyncio.Event()
    release_send = asyncio.Event()
    deliveries = 0

    async def slow_send(*_args, **_kwargs) -> str | None:
        nonlocal deliveries
        deliveries += 1
        if deliveries == 1:
            send_started.set()
            await release_send.wait()
        return None

    monkeypatch.setattr(http_api, "deliver_maa_notify", slow_send)
    retry_worker = asyncio.create_task(http_api.retry_pending_reports_once())
    await send_started.wait()
    try:
        states = [task.report_state for task in store._pending.values()]
        assert states.count("sending") == 1
        assert states.count("pending") == 1
    finally:
        release_send.set()

    await retry_worker
    assert deliveries == 2
    assert all(task.report_state == "delivered" for task in store._pending.values())


@pytest.mark.asyncio
async def test_retry_worker_cancels_cleanly(monkeypatch) -> None:
    store = MaaStore()
    task = PendingTask(
        "task-1",
        USER,
        DEVICE,
        "CaptureImage",
        None,
        NotifyTarget(1, int(USER)),
        pulled_at=1.0,
        report_status="SUCCESS",
        report_payload="image",
        report_state="pending",
    )
    store._pending[task.task_id] = task
    monkeypatch.setattr(http_api, "maa_store", store)

    send_started = asyncio.Event()

    async def blocked_send(*_args, **_kwargs) -> str | None:
        send_started.set()
        await asyncio.Event().wait()
        return None

    monkeypatch.setattr(http_api, "deliver_maa_notify", blocked_send)
    worker = asyncio.create_task(http_api.retry_pending_reports())
    await send_started.wait()
    worker.cancel()

    with pytest.raises(asyncio.CancelledError):
        await worker
    assert task.report_state == "pending"
    assert task.report_next_attempt_at > 0
