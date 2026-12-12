from __future__ import annotations

from importlib import import_module

from nonebot import get_driver, init

try:
    get_driver()
except ValueError:
    init()

tasks = import_module("pallas_plugin_maa.tasks")


def test_connection_address_uses_current_protocol_type_and_accepts_legacy_input() -> None:
    expected = tasks.MaaTaskSpec("Settings-ConnectAddress", "127.0.0.1:5555")

    assert tasks.parse_command_specs("牛牛设置连接 127.0.0.1:5555") == [expected]
    assert tasks.parse_maa_raw_task("牛牛MAA任务 Settings-ConnectAddress 127.0.0.1:5555") == expected
    assert tasks.parse_maa_raw_task("牛牛MAA任务 Settings-ConnectionAddress 127.0.0.1:5555") == expected
    assert tasks.maa_raw_task_validate("牛牛MAA任务 Settings-ConnectAddress 127.0.0.1:5555") == (expected, None)
    assert tasks.maa_raw_task_validate("牛牛MAA任务 Settings-ConnectionAddress 127.0.0.1:5555") == (expected, None)


def test_reclamation_uses_toolbox_type_and_accepts_legacy_alias() -> None:
    expected = tasks.MaaTaskSpec("Toolbox-Reclamation")

    assert "Toolbox-Reclamation" in tasks.ALLOWED_REMOTE_TASK_TYPES
    assert tasks.task_type_for_control_phrase("牛牛盐酸") == "Toolbox-Reclamation"
    assert tasks.parse_maa_raw_task("牛牛MAA任务 Toolbox-Reclamation") == expected
    assert tasks.parse_maa_raw_task("牛牛MAA任务 LinkStart-Reclamation") == expected
    assert tasks.maa_raw_task_validate("牛牛MAA任务 Toolbox-Reclamation") == (expected, None)
    assert tasks.maa_raw_task_validate("牛牛MAA任务 LinkStart-Reclamation") == (expected, None)


def test_payload_migrates_legacy_types_before_sending() -> None:
    assert tasks.build_task_payload("task-1", tasks.MaaTaskSpec("Settings-ConnectionAddress", "host")) == {
        "id": "task-1",
        "type": "Settings-ConnectAddress",
        "params": "host",
    }
    assert tasks.build_task_payload("task-2", tasks.MaaTaskSpec("LinkStart-Reclamation")) == {
        "id": "task-2",
        "type": "Toolbox-Reclamation",
    }
