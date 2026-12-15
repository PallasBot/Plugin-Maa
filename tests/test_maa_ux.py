from __future__ import annotations

from importlib import import_module

import pytest
from nonebot import get_driver, init

try:
    get_driver()
except ValueError:
    init()

from pallas_plugin_maa import format_relative_time, http_api
from pallas_plugin_maa.store import (
    MaaStore,
    NotifyTarget,
    PendingReport,
    PendingTask,
    pending_task_from_dict,
    pending_task_to_dict,
)

tasks = import_module("pallas_plugin_maa.tasks")

USER = "123456789"
DEVICE = "4a635854d174483080293db8aca4d067"
OTHER_DEVICE = "ffffffffffffffffffffffffffffffff"


def test_device_id_input_tolerates_copies_from_maa_or_qq() -> None:
    for raw in (
        f"<{DEVICE}>",
        f"【{DEVICE}】",
        f"「{DEVICE}」",
        f'"{DEVICE}"',
        f"设备标识符：{DEVICE}",
        f"设备标识符：<{DEVICE}>",
        f"{DEVICE}。",
    ):
        assert tasks.normalize_device_id(raw) == DEVICE

    assert tasks.parse_bind_command_args(f"设备标识符：<{DEVICE}> 模拟器") == (DEVICE, "模拟器")
    assert tasks.parse_bind_command_args(f"设备 <{DEVICE}>") == (DEVICE, "")
    assert "QQ" in tasks.bind_device_id_error(f"<{USER}>", USER)


def test_task_display_names_distinguish_combat_and_farming() -> None:
    combat = tasks.MaaTaskSpec("LinkStart")
    stage = tasks.MaaTaskSpec("Settings-Stage1", "1-7")

    assert tasks.format_task_display(combat, "牛牛作战") == "作战"
    assert tasks.format_task_display(combat, "牛牛长草") == "长草"
    assert tasks.format_task_display(stage, "牛牛设置关卡 1-7") == "设置关卡 1-7"
    assert tasks.format_task_display(combat, "牛牛MAA任务 LinkStart") == "LinkStart"


def test_pending_task_round_trip_keeps_display_name() -> None:
    task = PendingTask(
        "task-1",
        USER,
        DEVICE,
        "LinkStart",
        None,
        NotifyTarget(1, int(USER)),
        display_name="作战",
    )
    restored = pending_task_from_dict(pending_task_to_dict(task))
    assert restored is not None
    assert restored.display_name == "作战"


@pytest.mark.asyncio
async def test_pending_breakdown_splits_queued_and_dispatched_tasks() -> None:
    store = MaaStore()
    notify = NotifyTarget(1, int(USER))
    queued = PendingTask("queued", USER, DEVICE, "LinkStart", None, notify, display_name="长草")
    pulled = PendingTask(
        "pulled",
        USER,
        DEVICE,
        "CaptureImage",
        None,
        notify,
        pulled_at=1.0,
        display_name="截图",
    )
    retrying = PendingTask(
        "retrying",
        USER,
        DEVICE,
        "CaptureImage",
        None,
        notify,
        pulled_at=1.0,
        report_status="SUCCESS",
        report_payload="image",
        report_state="pending",
    )
    other = PendingTask("other", USER, OTHER_DEVICE, "LinkStart", None, notify)
    store._pending.update(
        {task.task_id: task for task in (queued, pulled, retrying, other)}
    )

    assert await store.pending_breakdown(int(USER)) == (2, 1)
    assert await store.pending_breakdown(int(USER), device=DEVICE) == (1, 1)
    assert await store.pending_type_counts(int(USER), pulled=False) == {"LinkStart": 2}
    assert await store.pending_type_counts(int(USER), device=DEVICE, pulled=True) == {"CaptureImage": 1}
    assert await store.pending_report_count(int(USER)) == 1
    assert await store.task_display_label("queued") == "长草"


@pytest.mark.asyncio
async def test_last_seen_at_tracks_recent_polling() -> None:
    store = MaaStore()
    assert await store.last_seen_at(USER, DEVICE, 60) is None

    await store.touch_seen(USER, DEVICE, 60)
    assert await store.last_seen_at(USER, DEVICE, 60) is not None


@pytest.mark.asyncio
async def test_report_message_uses_friendly_task_names_and_status() -> None:
    task = PendingTask(
        "task-1",
        USER,
        DEVICE,
        "LinkStart",
        None,
        NotifyTarget(1, int(USER)),
        display_name="作战",
    )
    message = await http_api.report_message(PendingReport(task, "SUCCESS", "", 1))
    text = message[0].data["text"]
    assert text == "MAA「作战」已完成。"
    assert task.task_id not in text

    failed = await http_api.report_message(PendingReport(task, "FAILED", "模拟器未启动", 1))
    failed_text = failed[0].data["text"]
    assert "MAA「作战」执行失败。" in failed_text
    assert "详情：模拟器未启动" in failed_text


@pytest.mark.asyncio
async def test_report_message_handles_screenshot_and_heartbeat(monkeypatch: pytest.MonkeyPatch) -> None:
    notify = NotifyTarget(1, int(USER))
    shot = PendingTask("shot-1", USER, DEVICE, "CaptureImage", None, notify, display_name="截图")
    sent = await http_api.report_message(PendingReport(shot, "SUCCESS", "aW1n", 1))
    assert len(sent) == 2
    assert sent[0].data["text"] == "MAA「截图」已完成：\n截图如下："
    assert sent[1].type == "image"

    failed = await http_api.report_message(PendingReport(shot, "FAILED", "截图超时", 1))
    assert len(failed) == 1
    assert "MAA「截图」执行失败。" in failed[0].data["text"]
    assert "详情：截图超时" in failed[0].data["text"]

    store = MaaStore()
    target = PendingTask("target-1", USER, DEVICE, "LinkStart", None, notify, display_name="长草")
    store._pending[target.task_id] = target
    heartbeat = PendingTask("hb-1", USER, DEVICE, "HeartBeat", None, notify, display_name="心跳")
    monkeypatch.setattr(http_api, "maa_store", store)
    message = await http_api.report_message(PendingReport(heartbeat, "SUCCESS", target.task_id, 1))
    assert message[0].data["text"] == "MAA 心跳：正在执行「长草」。"
    idle = await http_api.report_message(PendingReport(heartbeat, "SUCCESS", "", 1))
    assert idle[0].data["text"] == "MAA 心跳：当前没有正在执行的顺序任务。"


def test_format_relative_time() -> None:
    assert format_relative_time(100.0, now=120.0) == "刚刚"
    assert format_relative_time(100.0, now=225.0) == "2 分钟前"
    assert format_relative_time(100.0, now=100.0 + 3 * 3600 + 10) == "3 小时前"
    assert format_relative_time(100.0, now=100.0 + 2 * 86400 + 10) == "2 天前"
