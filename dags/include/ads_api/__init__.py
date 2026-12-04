"""Clients for the 3 marketing source APIs (Meta, TikTok, Google Ads).

Each platform package has the same layout:
    config.py   base URL, /health URL, fields to request
    client.py   authentication, error handling, pagination
    extract.py  fetch_<platform>(start, end) -> FetchResult
"""
from .base import FetchResult
from .google import config as google_config
from .google.extract import fetch_google
from .meta import config as meta_config
from .meta.extract import fetch_meta
from .tiktok import config as tiktok_config
from .tiktok.extract import fetch_tiktok

PLATFORMS = ("meta", "tiktok", "google")

FETCHERS = {
    "meta": fetch_meta,
    "tiktok": fetch_tiktok,
    "google": fetch_google,
}

HEALTH_URLS = {
    "meta": meta_config.HEALTH_URL,
    "tiktok": tiktok_config.HEALTH_URL,
    "google": google_config.HEALTH_URL,
}

__all__ = ["FETCHERS", "HEALTH_URLS", "PLATFORMS", "FetchResult"]
