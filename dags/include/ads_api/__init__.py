from . import google, meta, tiktok

PLATFORMS = ("meta", "tiktok", "google")
FETCHERS = {"meta": meta.fetch_meta, "tiktok": tiktok.fetch_tiktok, "google": google.fetch_google}
HEALTH_URLS = {"meta": meta.HEALTH_URL, "tiktok": tiktok.HEALTH_URL, "google": google.HEALTH_URL}
