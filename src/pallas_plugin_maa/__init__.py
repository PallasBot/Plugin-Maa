from __future__ import annotations

import asyncio
import time

from nonebot import get_app, get_driver, logger, on_message
from nonebot.adapters.onebot.v11 import (
    Bot,
    GroupMessageEvent,
    MessageEvent,
    PrivateMessageEvent,
)
from nonebot.plugin import PluginMetadata
from nonebot.rule import Rule
from pallas.api.config import (
    extract_command_tail_any,
    matches_text_prefix,
    peel_text_prefix,
)
from pallas.api.limits import is_command_cooldown_ready, refresh_command_cooldown
from pallas.api.logging import format_plugin_event, register_plugin_startup_ready
from pallas.api.perm import (
    permission_for_command,
    private_message_permission_for_command,
)
from pallas.api.platform import claim_group_handler, llm_command_tool_row
from pallas.product.llm.knowledge.declare import knowledge_source_row

from .command_match import (
    BIND_COMMAND,
    BIND_COMMAND_ALT,
    CLEAR_QUEUE_COMMAND,
    DEVICE_ALIAS_COMMAND,
    ENDPOINT_COMMAND,
    RAW_TASK_COMMAND,
    STATUS_COMMAND,
    SWITCH_DEVICE_COMMAND,
    maa_command_rule,
)
from .config import get_maa_config
from .endpoints import resolve_maa_http_endpoints
from .http_routes import current_maa_http_paths, remount_maa_http_routes
from .store import NotifyTarget, device_display_label, maa_store
from .tasks import (
    MAA_RAW_TASK_PREFIX,
    SETTINGS_CONNECTION_PREFIX,
    SETTINGS_STAGE_PREFIX,
    TASK_TYPES_WITHOUT_AUTO_SCREENSHOT,
    MaaTaskSpec,
    bind_device_id_error,
    expand_command_specs,
    format_maa_control_commands_help,
    format_maa_plugin_usage_brief,
    format_maa_raw_task_types_help,
    format_stage_plan,
    format_task_display,
    is_control_phrase_line,
    maa_raw_task_validate,
    normalize_device_id,
    parse_bind_command_args,
    parse_command_specs,
    parse_stage_setting_values,
    primary_stage_from_plan,
    task_type_label,
)
from .tasks import (
    is_combat_control_command as is_combat_control_command,
)

app = get_app()
store = maa_store


@get_driver().on_startup
async def _register_maa_plugin_coord() -> None:
    from pallas.core.platform.shard import context as shard_ctx
    from pallas.core.plugin_coord.maa import register_maa_coord

    from pallas_plugin_maa.endpoints import normalize_http_path

    register_maa_coord(
        normalize_device_id=normalize_device_id,
        get_maa_config=get_maa_config,
        normalize_http_path=normalize_http_path,
    )
    if not shard_ctx.sharding_active():
        from .http_api import retry_pending_reports

        asyncio.create_task(retry_pending_reports())


__plugin_meta__ = PluginMetadata(
    name="MAA 远控",
    description="在 QQ 里给已绑定的 MAA 下发远控任务并接收结果。",
    usage=format_maa_plugin_usage_brief()
    + "\n\n所需权限以「牛牛帮助」本插件功能详情为准（可由 WebUI「命令权限」覆盖）。",
    type="application",
    homepage="https://github.com/PallasBot/Pallas-Bot",
    supported_adapters={"~onebot.v11"},
    extra={
        "help_tag": "tool",
        "version": "3.0.0",
        "ingress_route": {"lane": "remote"},
        "command_permissions": [
            {"id": "maa.bind", "label": "牛牛绑定MAA", "default": "everyone"},
            {
                "id": "maa.switch_device",
                "label": "牛牛切换MAA设备",
                "default": "everyone",
            },
            {"id": "maa.device_alias", "label": "牛牛MAA设备名", "default": "everyone"},
            {"id": "maa.control", "label": "MAA 远控指令", "default": "everyone"},
            {"id": "maa.raw_task", "label": "牛牛MAA任务", "default": "everyone"},
            {
                "id": "maa.clear_queue",
                "label": "牛牛清空MAA队列",
                "default": "everyone",
            },
            {"id": "maa.status", "label": "牛牛MAA状态", "default": "everyone"},
            {"id": "maa.endpoint", "label": "牛牛MAA对接地址", "default": "everyone"},
        ],
        "command_limits": [
            {"id": "maa.bind", "cd_sec": 3},
            {"id": "maa.switch_device", "cd_sec": 2},
            {"id": "maa.device_alias", "cd_sec": 2},
            {"id": "maa.status", "cd_sec": 2},
            {"id": "maa.clear_queue", "cd_sec": 3},
            {"id": "maa.raw_task", "cd_sec": 3},
            {"id": "maa.control", "cd_sec": 2},
            {"id": "maa.endpoint", "cd_sec": 2},
        ],
        "llm_tools": [
            llm_command_tool_row(
                name="maa.control",
                command_id="maa.control",
                description=(
                    "向已绑定的 MAA 下发远控口令。phrase 须为完整口令，"
                    "如「牛牛长草」「牛牛作战」「牛牛公招」「牛牛基建」。须已绑定设备。"
                ),
                parameters={
                    "type": "object",
                    "properties": {
                        "phrase": {
                            "type": "string",
                            "description": "完整远控口令，例如 牛牛长草",
                        },
                    },
                    "required": ["phrase"],
                },
                command_template="{phrase}",
                hints=["maa", "长草", "公招", "基建", "作战", "远控"],
            ),
            llm_command_tool_row(
                name="maa.status",
                command_id="maa.status",
                description="查看 MAA 绑定与队列状态。",
                parameters={"type": "object", "properties": {}},
                command_template="牛牛MAA状态",
                hints=["maa状态", "MAA状态", "队列状态"],
            ),
        ],
        "menu_data": [
            {
                "func": "绑定设备",
                "group": "设备与绑定",
                "trigger_method": "on_cmd",
                "trigger_scene": "私聊",
                "trigger_condition": "牛牛绑定MAA <设备标识符> [别名]",
                "command_permission": "maa.bind",
                "brief_des": "绑定 MAA 与 QQ",
                "detail_des": (
                    "设备标识符在 MAA「远程控制」查看（32 位，复制时带尖括号也可）；"
                    "用户标识符填你的 QQ 号。须 MAA 已连上牛牛后再绑定，"
                    "对接地址可私聊发「牛牛MAA对接地址」查看。可选别名便于多台设备切换。"
                ),
            },
            {
                "func": "远控口令",
                "group": "任务与队列",
                "trigger_method": "on_message",
                "trigger_scene": "群内或私聊",
                "trigger_condition": "牛牛长草 / 牛牛作战 / 牛牛公招 等",
                "command_permission": "maa.control",
                "brief_des": "下发作战、长草等任务",
                "detail_des": format_maa_control_commands_help(),
            },
            {
                "func": "原始协议任务",
                "group": "任务与队列",
                "trigger_method": "on_cmd",
                "trigger_scene": "群内或私聊",
                "trigger_condition": "牛牛MAA任务 <type> [params]",
                "command_permission": "maa.raw_task",
                "brief_des": "高级：按协议 type 下发",
                "detail_des": format_maa_raw_task_types_help(),
            },
            {
                "func": "查看状态",
                "group": "状态与连接",
                "trigger_method": "on_cmd",
                "trigger_scene": "群内或私聊",
                "trigger_condition": "牛牛MAA状态",
                "command_permission": "maa.status",
                "brief_des": "设备与待执行任务",
                "detail_des": (
                    "查看已绑定设备、当前选用哪台、未拉取与已下发任务明细、最近轮询时间及作战关卡候选。"
                    "多台设备时用「牛牛切换MAA设备」；积压可「牛牛清空MAA队列」丢弃未拉取任务。"
                ),
            },
            {
                "func": "对接地址",
                "group": "状态与连接",
                "trigger_method": "on_cmd",
                "trigger_scene": "私聊",
                "trigger_condition": "牛牛MAA对接地址",
                "command_permission": "maa.endpoint",
                "brief_des": "输出 MAA 对接地址",
                "detail_des": (
                    "直接输出 MAA「远程控制」需填写的 getTask/reportStatus 端点与用户标识符，"
                    "实为二级帮助「MAA 对接地址」的快捷命令。"
                ),
            },
            {
                "func": "清空队列",
                "group": "任务与队列",
                "trigger_method": "on_cmd",
                "trigger_scene": "群内或私聊",
                "trigger_condition": "牛牛清空MAA队列 [当前]",
                "command_permission": "maa.clear_queue",
                "brief_des": "丢弃未拉取任务",
                "detail_des": "只清牛牛侧排队，不影响 MAA 正在跑的任务。加「当前」仅清当前设备。",
            },
            {
                "func": "切换设备",
                "group": "设备与绑定",
                "trigger_method": "on_cmd",
                "trigger_scene": "私聊",
                "trigger_condition": "牛牛切换MAA设备 <标识符或别名>",
                "command_permission": "maa.switch_device",
                "brief_des": "改远控目标设备",
                "detail_des": "不带参数会列出已绑定设备；可用完整设备 id、别名或至少 8 位 id 前缀。",
            },
            {
                "func": "设备别名",
                "group": "设备与绑定",
                "trigger_method": "on_cmd",
                "trigger_scene": "私聊",
                "trigger_condition": "牛牛MAA设备名 <设备> [别名]",
                "command_permission": "maa.device_alias",
                "brief_des": "给设备起名",
                "detail_des": "不写别名或填 - 可清除。设备参数规则同「牛牛切换MAA设备」。",
            },
            {
                "func": "MAA HTTP 轮询",
                "group": "状态与连接",
                "trigger_method": "http",
                "help_audience": "superuser",
                "trigger_condition": "POST /maa/getTask、/maa/reportStatus",
                "brief_des": "MAA 客户端轮询端点",
                "detail_des": "超管对照；用户只需在 MAA 填写二级帮助中的对接地址。",
            },
        ],
        "knowledge_sources": [
            knowledge_source_row(
                source_id="maa.faq",
                title="MAA 远控说明",
                description="QQ 内绑定与下发 MAA 任务",
                chunks=[
                    {
                        "title": "绑定设备",
                        "content": (
                            "私聊发送「牛牛绑定MAA <设备标识符> [别名]」绑定 MAA 与 QQ；"
                            "设备标识符在 MAA「远程控制」中查看，须 MAA 已连上牛牛后再绑定。"
                        ),
                        "keywords": "绑定,MAA,设备,牛牛绑定MAA",
                    },
                    {
                        "title": "常用远控口令",
                        "content": (
                            "绑定后可发送「牛牛长草」「牛牛作战」「牛牛公招」等口令下发任务；"
                            "「牛牛MAA状态」查看设备与队列；多台设备用「牛牛切换MAA设备」。"
                        ),
                        "keywords": "长草,作战,公招,状态,远控,任务",
                    },
                    {
                        "title": "高级与限制",
                        "content": (
                            "「牛牛MAA任务 <type>」为高级原始协议入口；"
                            "「牛牛清空MAA队列」只清牛牛侧排队，不影响 MAA 正在跑的任务。"
                        ),
                        "keywords": "原始任务,清空队列,高级,限制",
                    },
                ],
            ),
        ],
    },
)


remount_maa_http_routes(app)
get_path, report_path = current_maa_http_paths()
register_plugin_startup_ready(
    "maa",
    detail=f"MAA 远控 HTTP 路由已挂载：getTask [{get_path}]、reportStatus [{report_path}]",
)


def _notify_from_event(event: MessageEvent, bot: Bot) -> NotifyTarget:
    group_id = event.group_id if isinstance(event, GroupMessageEvent) else None
    return NotifyTarget(bot_id=int(bot.self_id), user_id=int(event.get_user_id()), group_id=group_id)


async def ensure_maa_group_message_owner(event: MessageEvent, bot: Bot) -> bool:
    """群内同一条消息仅一只牛处理。"""
    return await claim_group_handler("maa", event, int(bot.self_id))


def format_pending_type_counts(counts: dict[str, int], *, prefix: str = "待拉取明细：") -> str:
    if not counts:
        return ""
    parts = [f"{task_type_label(name)}×{n}" for name, n in sorted(counts.items())]
    return prefix + "、".join(parts)


def format_relative_time(timestamp: float, *, now: float | None = None) -> str:
    seconds = max(0, int((time.time() if now is None else now) - timestamp))
    if seconds < 60:
        return "刚刚"
    if seconds < 3600:
        return f"{seconds // 60} 分钟前"
    if seconds < 86400:
        return f"{seconds // 3600} 小时前"
    return f"{seconds // 86400} 天前"


async def format_queue_status_lines(
    qq: int,
    *,
    device: str | None = None,
    indent: str = "",
) -> tuple[list[str], bool]:
    split = await store.pending_breakdown(qq, device=device)
    if split is None:
        total = await store.pending_count_for_device(qq, device) if device else await store.pending_count_for_user(qq)
        if total == 0:
            return [f"{indent}待处理任务：无"], False
        lines = [f"{indent}待处理任务：{total} 项"]
        detail = format_pending_type_counts(
            await store.pending_type_counts(qq, device=device),
            prefix="任务明细：",
        )
        if detail:
            lines.append(f"{indent}{detail}")
        return lines, True
    queued, dispatched = split
    if queued + dispatched == 0:
        return [f"{indent}待处理任务：无"], False
    lines = [
        f"{indent}待处理任务：{queued + dispatched} 项（未拉取 {queued}，已下发待汇报 {dispatched}）",
    ]
    for pulled, title in ((False, "未拉取明细"), (True, "已下发明细")):
        counts = await store.pending_type_counts(qq, device=device, pulled=pulled)
        detail = format_pending_type_counts(counts, prefix="")
        if detail:
            lines.append(f"{indent}{title}：{detail}")
    return lines, queued > 0


async def guard_command_cooldown(event: MessageEvent, command_id: str) -> bool:
    if not await is_command_cooldown_ready(event, command_id):
        return False
    await refresh_command_cooldown(event, command_id)
    return True


bind_cmd = on_message(
    maa_command_rule(BIND_COMMAND_ALT, BIND_COMMAND),
    priority=5,
    block=True,
    permission=private_message_permission_for_command("maa.bind"),
)

endpoint_cmd = on_message(
    maa_command_rule(ENDPOINT_COMMAND),
    priority=5,
    block=True,
    permission=private_message_permission_for_command("maa.endpoint"),
)

status_cmd = on_message(
    maa_command_rule(STATUS_COMMAND),
    priority=5,
    block=True,
    permission=permission_for_command("maa.status"),
)

clear_queue_cmd = on_message(
    maa_command_rule(CLEAR_QUEUE_COMMAND),
    priority=5,
    block=True,
    permission=permission_for_command("maa.clear_queue"),
)

switch_device_cmd = on_message(
    maa_command_rule(SWITCH_DEVICE_COMMAND),
    priority=5,
    block=True,
    permission=private_message_permission_for_command("maa.switch_device"),
)

device_alias_cmd = on_message(
    maa_command_rule(DEVICE_ALIAS_COMMAND),
    priority=5,
    block=True,
    permission=private_message_permission_for_command("maa.device_alias"),
)


async def is_maa_control_msg(event: MessageEvent) -> bool:
    text = event.get_plaintext().strip()
    if is_control_phrase_line(text):
        return True
    if text in {SETTINGS_CONNECTION_PREFIX.strip(), SETTINGS_STAGE_PREFIX.strip()}:
        return True
    return matches_text_prefix(text, SETTINGS_CONNECTION_PREFIX) or matches_text_prefix(text, SETTINGS_STAGE_PREFIX)


maa_control_msg = on_message(
    Rule(is_maa_control_msg),
    priority=5,
    block=True,
    permission=permission_for_command("maa.control"),
)

maa_raw_task_cmd = on_message(
    maa_command_rule(RAW_TASK_COMMAND),
    priority=5,
    block=True,
    permission=permission_for_command("maa.raw_task"),
)


@bind_cmd.handle()
async def handle_bind(event: PrivateMessageEvent):
    if not await guard_command_cooldown(event, "maa.bind"):
        return
    arg_text = extract_command_tail_any(event.get_plaintext() or "", BIND_COMMAND_ALT, BIND_COMMAND)
    raw_device, bind_alias = parse_bind_command_args(arg_text)
    qq = str(event.get_user_id())
    from pallas.core.platform.shard.coord.maa_route_registry import (
        register_maa_user_route,
    )

    register_maa_user_route(qq)
    fmt_err = bind_device_id_error(raw_device, qq)
    if fmt_err:
        await bind_cmd.finish(fmt_err)
    device = normalize_device_id(raw_device)
    if device is None:
        await bind_cmd.finish(fmt_err or "设备标识符格式不正确。")

    err = await store.bind_device(
        int(event.get_user_id()),
        qq,
        device,
        get_maa_config().maa_seen_ttl_seconds,
        alias=bind_alias,
    )
    if err:
        await bind_cmd.finish(err)
    logger.info(
        format_plugin_event(
            "maa_bind",
            f"Bot [{event.self_id}] bound MAA device [{device}] for user [{event.get_user_id()}]",
        )
    )
    ep = resolve_maa_http_endpoints()
    hint = ""
    if ep.inferred_base:
        hint = "\n（地址由本机 host/port 推断，对外请让管理员配置 maa_public_base_url）"
    devices = await store.list_devices(int(event.get_user_id()))
    multi = len([d for d in devices if d.verified]) > 1
    extra = "\n已绑定多台时，远控口令发往本设备；可用「牛牛切换MAA设备」改选。" if multi else ""
    label = device
    if bind_alias.strip():
        label = f"{bind_alias.strip()}（{device}）"
    await bind_cmd.finish(
        f"已绑定设备 {label}（当前选用）。{extra}\n"
        f"请在 MAA「远程控制」中配置：\n"
        f"获取任务端点：{ep.get_task_url}\n"
        f"汇报任务端点：{ep.report_status_url}\n"
        f"用户标识符：{event.get_user_id()}{hint}"
    )


@endpoint_cmd.handle()
async def handle_endpoint(event: PrivateMessageEvent):
    if not await guard_command_cooldown(event, "maa.endpoint"):
        return
    ep = resolve_maa_http_endpoints()
    hint = ""
    if ep.inferred_base:
        hint = "\n（地址由本机 host/port 推断，对外请让管理员配置 maa_public_base_url）"
    await endpoint_cmd.finish(
        f"请在 MAA「远程控制」中配置：\n"
        f"获取任务端点：{ep.get_task_url}\n"
        f"汇报任务端点：{ep.report_status_url}\n"
        f"用户标识符：{event.get_user_id()}{hint}"
    )


@status_cmd.handle()
async def handle_status(bot: Bot, event: MessageEvent):
    if not await ensure_maa_group_message_owner(event, bot):
        return
    if not await guard_command_cooldown(event, "maa.status"):
        return
    qq = int(event.get_user_id())
    from pallas.core.platform.shard.coord.maa_route_registry import (
        register_maa_user_route,
    )

    register_maa_user_route(str(qq))
    devices = await store.list_devices(qq)
    active = await store.get_active_device(qq)
    verified = [d for d in devices if d.verified]
    if not verified:
        await status_cmd.finish(
            "尚未绑定 MAA 设备。请私聊发送「牛牛绑定MAA <设备标识符> [别名]」；对接地址可发「牛牛MAA对接地址」查看。"
        )

    lines = [
        "已绑定设备：",
        *[store.format_device_line(d, active=(d.device == active)) for d in verified],
    ]
    if len(verified) > 1 and not active:
        lines.append("（未选定当前设备，请「牛牛切换MAA设备 <标识符或别名>」）")

    queue_lines, has_queued = await format_queue_status_lines(qq)
    lines.extend(queue_lines)
    notify_wait = await store.pending_report_count(qq)
    if notify_wait:
        lines.append(f"待重发结果通知：{notify_wait} 项（发送失败会自动重试）")

    cfg = get_maa_config()
    if active:
        active_rec = next((d for d in verified if d.device == active), None)
        active_label = device_display_label(active, active_rec.alias if active_rec else "")
        if len(verified) > 1:
            lines.append(f"当前设备（{active_label}）：")
            active_lines, _ = await format_queue_status_lines(qq, device=active, indent="  ")
            lines.extend(active_lines)
        polling = await store.was_seen(str(qq), active, cfg.maa_seen_ttl_seconds)
        if polling:
            seen_at = await store.last_seen_at(str(qq), active, cfg.maa_seen_ttl_seconds)
            ago = f"（{format_relative_time(seen_at)}）" if seen_at else ""
            lines.append(f"MAA 轮询：最近已连上牛牛{ago}")
        else:
            lines.append("MAA 轮询：未检测到（请核对用户标识符=QQ、端点 URL、设备 id 与绑定一致）")
        if has_queued and len(verified) > 1:
            active_split = await store.pending_breakdown(qq, device=active)
            if active_split is not None and active_split[0] == 0:
                lines.append(
                    "提示：任务只发给当前选用设备；若 MAA 填写的设备 id 与它不一致，客户端 getTask 会一直为空。"
                )
        elif has_queued:
            split = await store.pending_breakdown(qq, device=active)
            if split is not None and split[0] == 0:
                lines.append("提示：待拉取任务都不在当前选用设备上；请「牛牛切换MAA设备」或核对 MAA 设备 id。")
    stage_plan = await store.get_stage_plan(qq)
    primary = primary_stage_from_plan(stage_plan)
    if primary:
        if len(stage_plan) > 1:
            lines.append(f"作战关卡候选：{format_stage_plan(stage_plan)}（主关卡 {primary}）")
        else:
            lines.append(f"作战关卡：{primary}")
    if has_queued:
        lines.append("积压过多可发「牛牛清空MAA队列」丢弃未拉取任务。")
    await status_cmd.finish("\n".join(lines))


@clear_queue_cmd.handle()
async def handle_clear_queue(bot: Bot, event: MessageEvent):
    if not await ensure_maa_group_message_owner(event, bot):
        return
    if not await guard_command_cooldown(event, "maa.clear_queue"):
        return
    qq = int(event.get_user_id())
    scope = extract_command_tail_any(event.get_plaintext() or "", CLEAR_QUEUE_COMMAND)
    device: str | None = None
    if scope:
        if scope.casefold() not in ("当前", "当前设备", "current"):
            await clear_queue_cmd.finish(
                "用法：牛牛清空MAA队列（清空本账号全部待拉取）；或 牛牛清空MAA队列 当前（仅当前选用设备）"
            )
        device = await store.get_active_device(qq)
        if not device:
            await clear_queue_cmd.finish("尚未选定当前 MAA 设备，请先发「牛牛切换MAA设备」或绑定设备。")
    removed = await store.clear_pending(qq, device=device)
    left = await store.pending_count_for_user(qq)
    split = await store.pending_breakdown(qq)
    logger.info("用户 [{}] 已清空 MAA 待拉取队列，删除 [{}] 条、剩余 [{}] 条", qq, removed, left)
    scope = "当前选用设备上 " if device else ""
    if removed == 0:
        if split is not None and split[1] > 0:
            await clear_queue_cmd.finish(
                f"{scope}没有可清空的未拉取任务；已下发待汇报 {split[1]} 项不会被清除，请等待 MAA 汇报。"
            )
        await clear_queue_cmd.finish(f"{scope}没有可清空的未拉取任务。")
    if split is not None:
        extra = f"未拉取 {split[0]} 项、已下发待汇报 {split[1]} 项。" if split[1] else f"当前待拉取 {split[0]} 项。"
    else:
        extra = f"本账号剩余待处理 {left} 项。"
    await clear_queue_cmd.finish(f"已清空{scope}{removed} 条待拉取任务。{extra}")


async def format_device_list(qq: int, *, include_usage: str = "") -> str:
    devices = await store.list_devices(qq)
    active = await store.get_active_device(qq)
    verified = [d for d in devices if d.verified]
    if not verified:
        return "尚未绑定 MAA 设备。请私聊发送「牛牛绑定MAA <设备标识符> [别名]」。"
    lines = [include_usage] if include_usage else []
    lines.append("已绑定设备：")
    lines.extend(store.format_device_line(d, active=(d.device == active)) for d in verified)
    return "\n".join(lines)


@switch_device_cmd.handle()
async def handle_switch_device(event: PrivateMessageEvent):
    if not await guard_command_cooldown(event, "maa.switch_device"):
        return
    ref = extract_command_tail_any(event.get_plaintext() or "", SWITCH_DEVICE_COMMAND)
    qq = int(event.get_user_id())
    if not ref:
        await switch_device_cmd.finish(
            await format_device_list(
                qq,
                include_usage="用法：牛牛切换MAA设备 <设备标识符、别名或 id 前缀（至少 8 位）>",
            )
        )
    err = await store.set_active_device(qq, ref)
    if err:
        await switch_device_cmd.finish(err)
    device, _ = await store.resolve_bound_device(qq, ref)
    recs = await store.list_devices(qq)
    rec = next((d for d in recs if d.device == device), None)
    label = device_display_label(device or ref, rec.alias if rec else "")
    await switch_device_cmd.finish(f"当前 MAA 远控目标已切换为：{label}")


@device_alias_cmd.handle()
async def handle_device_alias(event: PrivateMessageEvent):
    if not await guard_command_cooldown(event, "maa.device_alias"):
        return
    text = extract_command_tail_any(event.get_plaintext() or "", DEVICE_ALIAS_COMMAND)
    qq = int(event.get_user_id())
    if not text:
        await device_alias_cmd.finish(
            await format_device_list(
                qq,
                include_usage="用法：牛牛MAA设备名 <设备> <别名>（不写别名或填 - 可清除）",
            )
        )
    parts = text.split(maxsplit=1)
    ref = parts[0]
    alias = parts[1].strip() if len(parts) > 1 else ""
    if alias in {"-", "—", "清除", "清空"}:
        alias = ""
    device, resolve_err = await store.resolve_bound_device(qq, ref)
    if resolve_err:
        await device_alias_cmd.finish(resolve_err)
    if not device:
        await device_alias_cmd.finish("未找到该设备。")
    recs = await store.list_devices(qq)
    rec = next((d for d in recs if d.device == device), None)
    old_alias = rec.alias if rec else ""
    err = await store.set_device_alias(qq, ref, alias)
    if err:
        await device_alias_cmd.finish(err)
    if alias:
        previous = f"（原别名：{old_alias}）" if old_alias else ""
        await device_alias_cmd.finish(f"已为设备 {device_display_label(device)} 设置别名：{alias}{previous}。")
    suffix = f"（原别名：{old_alias}）" if old_alias else ""
    await device_alias_cmd.finish(f"已清除设备 {device_display_label(device)} 的别名{suffix}。")


async def enqueue_and_reply(
    bot: Bot,
    event: MessageEvent,
    specs: list[MaaTaskSpec],
    matcher,
    *,
    command_line: str = "",
    note: str = "",
) -> None:
    if not specs:
        return
    notify = _notify_from_event(event, bot)
    qq = int(event.get_user_id())
    cfg = get_maa_config()
    stage_plan = await store.get_stage_plan(qq)
    expanded_specs = expand_command_specs(
        specs,
        stage_plan=stage_plan,
        combat_auto_prepare=cfg.maa_combat_auto_prepare,
        command_line=command_line,
    )
    last = expanded_specs[-1]
    attach = cfg.maa_attach_screenshot and last.task_type not in TASK_TYPES_WITHOUT_AUTO_SCREENSHOT
    display_names = [format_task_display(spec, command_line) for spec in expanded_specs]
    task_ids, err = await store.enqueue(
        qq,
        expanded_specs,
        notify,
        attach_screenshot=attach,
        display_names=display_names,
    )
    if err:
        await matcher.finish(err)
    logger.info(
        format_plugin_event(
            "maa_enqueue",
            f"Bot [{bot.self_id}] queued MAA task(s) for user [{qq}], "
            f"types [{'、'.join(s.task_type for s in expanded_specs)}]",
        )
    )
    lines = [note] if note else []
    queued_text = " → ".join(display_names)
    suffix = "（完成后自动截图）" if attach else ""
    lines.append(f"已向 MAA 排队：{queued_text}{suffix}。稍后会推送执行结果。")
    active = await store.get_active_device(qq)
    if active and not await store.was_seen(str(qq), active, cfg.maa_seen_ttl_seconds):
        lines.append(
            "注意：最近未检测到当前设备向牛牛轮询 getTask，"
            "任务会一直处于「待拉取」直至 MAA 连上；请核对远程控制里的用户标识符、端点与设备 id。"
        )
    await matcher.finish("\n".join(lines))


@maa_control_msg.handle()
async def handle_control(bot: Bot, event: MessageEvent):
    if not await ensure_maa_group_message_owner(event, bot):
        return
    if not await guard_command_cooldown(event, "maa.control"):
        return
    text = event.get_plaintext().strip()
    qq = int(event.get_user_id())
    note = ""
    stage_command = matches_text_prefix(text, SETTINGS_STAGE_PREFIX) or text == SETTINGS_STAGE_PREFIX.strip()
    if stage_command:
        tail = peel_text_prefix(text, SETTINGS_STAGE_PREFIX)
        stages = parse_stage_setting_values(tail)
        if not stages:
            await maa_control_msg.finish(
                "用法：牛牛设置关卡 <关卡…>，最多 4 个候选，用 - 留空；例如：牛牛设置关卡 1-7 2-5"
            )
        await store.set_stage_plan(qq, stages)
        note = f"已保存作战关卡候选：{format_stage_plan(stages)}（主关卡 {primary_stage_from_plan(stages)}）。"
    connect_command = (
        matches_text_prefix(text, SETTINGS_CONNECTION_PREFIX) or text == SETTINGS_CONNECTION_PREFIX.strip()
    )
    if connect_command and not peel_text_prefix(text, SETTINGS_CONNECTION_PREFIX):
        await maa_control_msg.finish("用法：牛牛设置连接 <连接地址>，例如：牛牛设置连接 127.0.0.1:5555")
    specs = parse_command_specs(text)
    if not specs:
        if stage_command or connect_command:
            await maa_control_msg.finish(
                "用法：牛牛设置关卡 <关卡…>" if stage_command else "用法：牛牛设置连接 <连接地址>"
            )
        return
    await enqueue_and_reply(bot, event, specs, maa_control_msg, command_line=text, note=note)


@maa_raw_task_cmd.handle()
async def handle_raw_task(bot: Bot, event: MessageEvent):
    if not await ensure_maa_group_message_owner(event, bot):
        return
    if not await guard_command_cooldown(event, "maa.raw_task"):
        return
    arg_text = extract_command_tail_any(event.get_plaintext() or "", RAW_TASK_COMMAND)
    line = f"{MAA_RAW_TASK_PREFIX} {arg_text}".strip() if arg_text else MAA_RAW_TASK_PREFIX
    spec, err = maa_raw_task_validate(line)
    if err:
        await maa_raw_task_cmd.finish(err)
    if spec is None:
        await maa_raw_task_cmd.finish("用法：牛牛MAA任务 <type> [params]")
    await enqueue_and_reply(bot, event, [spec], maa_raw_task_cmd, command_line=line)
