from __future__ import annotations

import asyncio

import pytest
from nonebot import get_driver, init

try:
    get_driver()
except ValueError:
    init()

from pallas_plugin_maa.store import MaaStore, NotifyTarget, PendingTask

USER = "123456789"
OTHER_USER = "987654321"
DEVICE = "0123456789abcdef0123456789abcdef"
OTHER_DEVICE = "ffffffffffffffffffffffffffffffff"


@pytest.mark.asyncio
async def test_report_requires_task_to_be_returned_by_get_task() -> None:
    store = MaaStore()
    task = PendingTask("not-pulled", USER, DEVICE, "CaptureImage", None, NotifyTarget(1, int(USER)))
    store._pending[task.task_id] = task

    report, available = await store.claim_report(task.task_id, USER, DEVICE, "SUCCESS", "image")
    assert available
    assert report is None
    assert task.report_state == ""

    tasks = await store.pending_tasks_for(USER, DEVICE)
    assert [item["id"] for item in tasks] == [task.task_id]
    assert task.pulled_at is not None

    report, available = await store.claim_report(task.task_id, USER, DEVICE, "SUCCESS", "image")
    assert available
    assert report is not None


@pytest.mark.asyncio
async def test_concurrent_pull_and_clear_preserve_only_tasks_returned_to_maa() -> None:
    pull_first = MaaStore()
    pulled_task = PendingTask("pull-first", USER, DEVICE, "CaptureImage", None, NotifyTarget(1, int(USER)))
    pull_first._pending[pulled_task.task_id] = pulled_task

    await pull_first._lock.acquire()
    pull = asyncio.create_task(pull_first.pending_tasks_for(USER, DEVICE))
    clear = asyncio.create_task(pull_first.clear_pending(int(USER)))
    await asyncio.sleep(0)
    pull_first._lock.release()
    tasks, removed = await asyncio.gather(pull, clear)
    assert [item["id"] for item in tasks] == [pulled_task.task_id]
    assert removed == 0
    assert pulled_task.pulled_at is not None

    clear_first = MaaStore()
    queued_task = PendingTask("clear-first", USER, DEVICE, "CaptureImage", None, NotifyTarget(1, int(USER)))
    clear_first._pending[queued_task.task_id] = queued_task

    await clear_first._lock.acquire()
    clear = asyncio.create_task(clear_first.clear_pending(int(USER)))
    pull = asyncio.create_task(clear_first.pending_tasks_for(USER, DEVICE))
    await asyncio.sleep(0)
    clear_first._lock.release()
    removed, tasks = await asyncio.gather(clear, pull)
    assert removed == 1
    assert tasks == []
    assert queued_task.task_id not in clear_first._pending


@pytest.mark.asyncio
async def test_pulled_task_survives_clear_and_report_is_owned_and_idempotent() -> None:
    store = MaaStore()
    queued = PendingTask("queued", USER, DEVICE, "CaptureImage", None, NotifyTarget(1, int(USER)))
    pulled = PendingTask("pulled", USER, DEVICE, "CaptureImage", None, NotifyTarget(1, int(USER)))
    pulled.pulled_at = 1.0
    store._pending.update({queued.task_id: queued, pulled.task_id: pulled})

    assert await store.clear_pending(int(USER)) == 1
    assert [task["id"] for task in await store.pending_tasks_for(USER, DEVICE)] == ["pulled"]
    assert pulled.pulled_at is not None
    assert await store.clear_pending(int(USER)) == 0

    wrong_user, _ = await store.claim_report("pulled", OTHER_USER, DEVICE, "SUCCESS", "image")
    wrong_device, _ = await store.claim_report("pulled", USER, OTHER_DEVICE, "SUCCESS", "image")
    assert wrong_user is None
    assert wrong_device is None

    first, second = await asyncio.gather(
        store.claim_report("pulled", USER, DEVICE, "SUCCESS", "image", now=200.0),
        store.claim_report("pulled", USER, DEVICE, "SUCCESS", "image", now=200.0),
    )
    report = first[0] or second[0]
    assert report is not None
    assert sum(item is not None for item, _ in (first, second)) == 1

    assert await store.claim_pending_reports(now=1_000.0) == []
    slow_duplicate, _ = await store.claim_report("pulled", USER, DEVICE, "SUCCESS", "image", now=1_000.0)
    assert slow_duplicate is None

    assert await store.fail_report(report, now=1_001.0)
    assert await store.claim_pending_reports(now=1_005.0) == []
    retry = await store.claim_pending_reports(now=1_006.0)
    assert len(retry) == 1
    assert retry[0].payload == "image"
    assert await store.complete_report(retry[0])
    duplicate, available = await store.claim_report("pulled", USER, DEVICE, "SUCCESS", "image", now=1_020.0)
    assert available
    assert duplicate is None
