from __future__ import annotations

import asyncio

from fastapi import HTTPException, Request
from nonebot import get_bot, logger
from nonebot.adapters.onebot.v11 import Message, MessageSegment
from pallas.api.logging import format_plugin_event
from pallas.core.foundation.logging import log_rate_limited
from pydantic import BaseModel, Field, ValidationError

from .config import get_maa_config
from .store import maa_store
from .tasks import format_task_label, normalize_device_id

MAA_HTTP_BODY_LIMIT = 80 * 1024 * 1024
REPORT_RETRY_INTERVAL_SEC = 5


class GetTaskRequest(BaseModel):
    user: str = Field(default="", max_length=20)
    device: str = Field(default="", max_length=64)


class GetTaskResponse(BaseModel):
    tasks: list[dict] = Field(default_factory=list)


class ReportStatusRequest(BaseModel):
    user: str = Field(default="", max_length=20)
    device: str = Field(default="", max_length=64)
    task: str = Field(default="", max_length=64)
    status: str = Field(default="", max_length=64)
    payload: str = Field(default="", max_length=MAA_HTTP_BODY_LIMIT)


async def parse_maa_request(request: Request, model: type[BaseModel]) -> BaseModel:
    content_length = request.headers.get("content-length")
    if content_length is not None:
        value = content_length.strip()
        if not value.isascii() or not value.isdigit():
            raise HTTPException(status_code=400, detail="Invalid Content-Length")
        if len(value) > 20 or int(value) > MAA_HTTP_BODY_LIMIT:
            raise HTTPException(status_code=413, detail="MAA request body too large")

    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > MAA_HTTP_BODY_LIMIT:
            raise HTTPException(status_code=413, detail="MAA request body too large")
        body.extend(chunk)
    try:
        return model.model_validate_json(body)
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail="Invalid MAA request body") from exc


async def maa_get_task(request: Request) -> GetTaskResponse:
    body = await parse_maa_request(request, GetTaskRequest)
    assert isinstance(body, GetTaskRequest)
    user = body.user.strip()
    device = normalize_device_id(body.device)
    if not user.isascii() or not user.isdecimal() or len(user) > 20 or not device:
        return GetTaskResponse()

    from pallas.core.platform.shard.coord.maa_route_registry import (
        register_maa_user_route,
    )

    register_maa_user_route(user)
    cfg = get_maa_config()
    await maa_store.touch_seen(user, device, cfg.maa_seen_ttl_seconds)
    if not await maa_store.is_device_verified(user, device):
        return GetTaskResponse(tasks=[])
    tasks = await maa_store.pending_tasks_for(user, device)
    if tasks:
        log_rate_limited(
            logger,
            "info",
            "maa.get_task",
            "MAA getTask served user=[{}] device=[{}] tasks=[{}]",
            user,
            device[:8],
            len(tasks),
        )
    return GetTaskResponse(tasks=tasks)


async def maa_report_status(request: Request) -> dict[str, str]:
    body = await parse_maa_request(request, ReportStatusRequest)
    assert isinstance(body, ReportStatusRequest)
    report, available = await maa_store.claim_report(
        body.task,
        body.user,
        body.device,
        body.status,
        body.payload,
    )
    if not available:
        raise HTTPException(status_code=503, detail="MAA report storage unavailable")
    if not report:
        if body.task:
            logger.debug(
                "MAA reportStatus ignored unknown, mismatched, or already-reported task [{}]",
                body.task,
            )
        return {"message": "ok"}

    await deliver_pending_report(report)
    return {"message": "ok"}


REPORT_STATUS_LABELS = {"SUCCESS": "成功", "FAILED": "失败"}


def format_report_status(status: str) -> str:
    raw = (status or "").strip()
    return REPORT_STATUS_LABELS.get(raw.upper(), raw or "未知")


def task_result_header(label: str, status: str) -> str:
    raw = (status or "").strip().upper()
    if raw == "SUCCESS":
        return f"MAA「{label}」已完成。"
    if raw == "FAILED":
        return f"MAA「{label}」执行失败。"
    return f"MAA「{label}」已结束：{format_report_status(status)}。"


async def report_message(report) -> list[MessageSegment]:
    task = report.task
    status_raw = (report.status or "").strip()
    status_upper = status_raw.upper()
    payload = (report.payload or "").strip()
    label = task.display_name or format_task_label(task.task_type, task.params)

    if task.task_type == "HeartBeat":
        if status_upper not in {"", "SUCCESS"}:
            detail = payload[:500] or "未返回详情"
            return [MessageSegment.text(f"MAA 心跳{format_report_status(status_raw)}：{detail}。")]
        if payload:
            target = await maa_store.task_display_label(payload)
            detail = f"正在执行「{target}」" if target else f"正在执行任务 {payload[:120]}"
        else:
            detail = "当前没有正在执行的顺序任务"
        return [MessageSegment.text(f"MAA 心跳：{detail}。")]

    if task.task_type in {"CaptureImage", "CaptureImageNow"}:
        if status_upper == "SUCCESS" and payload:
            return [
                MessageSegment.text(f"MAA「{label}」已完成：\n截图如下："),
                MessageSegment.image(f"base64://{payload}"),
            ]
        lines = [
            f"MAA「{label}」已完成，但未返回截图数据。"
            if status_upper == "SUCCESS"
            else task_result_header(label, status_raw),
        ]
        if payload:
            lines.append(f"详情：{payload[:500]}")
        return [MessageSegment.text("\n".join(lines))]

    lines = [task_result_header(label, status_raw)]
    if payload:
        lines.append(f"详情：{payload[:500]}")
    return [MessageSegment.text("\n".join(lines))]


async def deliver_pending_report(report) -> bool:
    try:
        message = await report_message(report)
        notify_error = await deliver_maa_notify(
            report.task.notify,
            message,
            task_id=report.task.task_id,
        )
    except asyncio.CancelledError:
        await maa_store.fail_report(report)
        raise
    except Exception:
        logger.exception("MAA report delivery failed for task [{}]", report.task.task_id)
        notify_error = "message delivery failed"
    if notify_error:
        await maa_store.fail_report(report)
        return False
    if not await maa_store.complete_report(report):
        logger.warning(
            "MAA report notification was sent but its completion state was not saved for task [{}]",
            report.task.task_id,
        )
        return False
    notify = report.task.notify
    logger.info(
        format_plugin_event(
            "maa_task_result",
            f"Bot [{notify.bot_id}] delivered MAA {report.task.task_type} result ({report.status}) "
            f"to user [{notify.user_id}] in group [{notify.group_id or '-'}]",
        )
    )
    return True


async def retry_pending_reports_once() -> None:
    while True:
        reports = await maa_store.claim_pending_reports()
        if not reports:
            return
        report = reports[0]
        try:
            await deliver_pending_report(report)
        except Exception:
            logger.exception("MAA report retry failed for task [{}]", report.task.task_id)


async def retry_pending_reports() -> None:
    while True:
        try:
            await retry_pending_reports_once()
        except Exception:
            logger.exception("MAA report retry worker failed")
        await asyncio.sleep(REPORT_RETRY_INTERVAL_SEC)


async def deliver_maa_notify(
    notify,
    segments,
    *,
    task_id: str = "",
) -> str | None:
    from pallas.api.platform import bot_has_local_connection
    from pallas.core.platform.shard import context as shard_ctx

    bot_id = int(notify.bot_id)
    if shard_ctx.sharding_active() and not bot_has_local_connection(bot_id):
        from pallas.api.platform import (
            send_group_message_as_bot,
            send_private_msg_as_bot,
        )

        message = Message(segments)
        try:
            if notify.group_id:
                ok = await send_group_message_as_bot(
                    bot_id,
                    int(notify.group_id),
                    message,
                )
            else:
                ok = await send_private_msg_as_bot(
                    bot_id,
                    int(notify.user_id),
                    message,
                )
            if not ok:
                logger.warning(
                    format_plugin_event(
                        "maa_notify_shard_failed",
                        f"MAA shard notify failed bot=[{bot_id}] task=[{task_id}]",
                    )
                )
                return "shard send failed"
            return None
        except Exception as exc:
            logger.warning(
                format_plugin_event(
                    "maa_notify_shard_error",
                    f"MAA shard notify errored bot=[{bot_id}] task=[{task_id}]: {exc}",
                )
            )
            return str(exc)[:500] or "shard send failed"

    try:
        bot = get_bot(str(bot_id))
    except Exception:
        logger.warning(
            format_plugin_event(
                "maa_notify_bot_offline",
                f"MAA notify skipped, bot [{bot_id}] offline task=[{task_id}]",
            )
        )
        return "Bot is offline"

    try:
        if notify.group_id:
            await bot.send_group_msg(group_id=notify.group_id, message=segments)
        else:
            await bot.send_private_msg(user_id=notify.user_id, message=segments)
    except Exception as exc:
        logger.warning(
            format_plugin_event(
                "maa_notify_failed",
                f"MAA notify failed task=[{task_id}]: {exc}",
            )
        )
        return str(exc)[:500] or "message delivery failed"
    return None


def current_maa_http_paths() -> tuple[str, str]:
    from .endpoints import normalize_http_path

    cfg = get_maa_config()
    return (
        normalize_http_path(cfg.maa_get_task_path),
        normalize_http_path(cfg.maa_report_status_path),
    )
