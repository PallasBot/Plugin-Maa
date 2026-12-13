from __future__ import annotations

import pytest
from fastapi import HTTPException
from nonebot import get_driver, init
from starlette.requests import Request

try:
    get_driver()
except ValueError:
    init()

from pallas_plugin_maa import http_api
from pallas_plugin_maa.http_api import GetTaskRequest


def _request(body: bytes, *, content_length: bool = False) -> Request:
    headers = [(b"content-type", b"application/json")]
    if content_length:
        headers.append((b"content-length", str(len(body)).encode()))
    scope = {
        "type": "http",
        "method": "POST",
        "path": "/maa/getTask",
        "headers": headers,
    }
    chunks = [body[:3], body[3:]]

    async def receive() -> dict:
        if chunks:
            return {"type": "http.request", "body": chunks.pop(0), "more_body": bool(chunks)}
        return {"type": "http.request", "body": b"", "more_body": False}

    return Request(scope, receive)


@pytest.mark.asyncio
async def test_worker_accepts_exact_body_limit_and_rejects_one_byte_over(monkeypatch) -> None:
    body = b'{"user":""}'
    monkeypatch.setattr(http_api, "MAA_HTTP_BODY_LIMIT", len(body))
    parsed = await http_api.parse_maa_request(_request(body), GetTaskRequest)
    assert parsed.user == ""

    with pytest.raises(HTTPException) as exc:
        await http_api.parse_maa_request(_request(body + b" "), GetTaskRequest)

    assert exc.value.status_code == 413


@pytest.mark.asyncio
async def test_content_length_precheck_rejects_oversized_body(monkeypatch) -> None:
    monkeypatch.setattr(http_api, "MAA_HTTP_BODY_LIMIT", 8)

    with pytest.raises(HTTPException) as exc:
        await http_api.parse_maa_request(_request(b'{"user":""}', content_length=True), GetTaskRequest)

    assert exc.value.status_code == 413


def test_limit_matches_maas_tens_of_megabytes_screenshot_protocol() -> None:
    assert http_api.MAA_HTTP_BODY_LIMIT == 80 * 1024 * 1024
