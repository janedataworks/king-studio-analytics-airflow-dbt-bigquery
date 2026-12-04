"""TikTok: authentication, error handling (HTTP is always 200) and page-based pagination."""
from __future__ import annotations

import re
from typing import Any, Iterator

from ..base import require_env
from ..http_client import ApiClient, ApiError
from . import config


def classify(status: int, payload: Any, headers: Any) -> float | None:
    """None on success, seconds to wait on rate limit, ApiError otherwise. The body `code` decides."""
    if not isinstance(payload, dict):
        raise ApiError(f"tiktok HTTP {status}: unexpected response")
    code = payload.get("code")
    if code == config.SUCCESS_CODE:
        return None
    if code == config.RATE_LIMIT_CODE:
        m = re.search(r"retry after (\d+)", payload.get("message", ""), re.IGNORECASE)
        return float(m.group(1)) if m else float(config.RATE_LIMIT_WAIT_SECONDS)
    raise ApiError(f"tiktok error code={code}: {payload.get('message')}")


def make_client() -> ApiClient:
    return ApiClient("tiktok", classify)


def auth_headers() -> dict[str, str]:
    return {"Access-Token": require_env(config.TOKEN_ENV)}


def get(client: ApiClient, path: str, params: dict | None = None) -> dict:
    """GET a TikTok endpoint (path must end with '/') and return its `data` object."""
    payload = client.request("GET", f"{config.BASE_URL}{path}", headers=auth_headers(), params=params)
    return payload["data"]


def get_pages(client: ApiClient, path: str, params: dict) -> Iterator[list[dict]]:
    """Yield the `list` of every page, from page 1 until page_info.total_page."""
    page = 1
    while True:
        data = get(client, path, {**params, "page": page})
        yield data.get("list", [])
        if page >= data.get("page_info", {}).get("total_page", 0):
            return
        page += 1
