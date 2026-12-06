"""Smoke test for the 3 marketing source APIs (Meta, TikTok, Google Ads).

For each platform: health check (if any), list accounts, and pull a small
ad-level report for one game (CCS) on the latest available report date.

Reads tokens from .env at the repo root. Tokens are never printed.
Standard library only, run from the repo root:

    python3 scripts/test_api_connections.py
    python3 scripts/test_api_connections.py --date 2026-12-01
"""
from __future__ import annotations

import argparse
import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

META_BASE = "https://graph.huydata.com/v21.0"
META_HEALTH = "https://graph.huydata.com/health"
TIKTOK_BASE = "https://business-api.huydata.com/open_api/v1.3"
GOOGLE_BASE = "https://googleads.huydata.com/v18"
GOOGLE_HEALTH = "https://googleads.huydata.com/health"
GOOGLE_LOGIN_CUSTOMER_ID = "9990001111"

# Test game: Candy Crush Saga (see docs/source-api-notes.md)
META_ACCOUNT = "act_199454714457591"
TIKTOK_ADVERTISER = "7643153585721644371"
GOOGLE_CUSTOMER = "5423891542"

REQUIRED_VARS = ["META_ACCESS_TOKEN", "TIKTOK_ACCESS_TOKEN", "GOOGLE_ACCESS_TOKEN", "GOOGLE_DEVELOPER_TOKEN"]


def load_env(path: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        env[key.strip()] = value.strip().strip('"').strip("'")
    return env


def http(method: str, url: str, headers: dict[str, str] | None = None, body: dict | None = None):
    """Return (status, parsed_json_or_text, response_headers). Never raises on HTTP errors."""
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(url, data=data, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw, status, resp_headers = resp.read(), resp.status, dict(resp.headers)
    except urllib.error.HTTPError as e:
        raw, status, resp_headers = e.read(), e.code, dict(e.headers)
    except urllib.error.URLError as e:
        return None, f"network error: {e.reason}", {}
    try:
        return status, json.loads(raw), resp_headers
    except json.JSONDecodeError:
        return status, raw.decode(errors="replace")[:300], resp_headers


def show(label: str, ok: bool, detail: str = "") -> bool:
    print(f"  [{'OK ' if ok else 'ERR'}] {label}{(': ' + detail) if detail else ''}")
    return ok


def sample(rows: list, n: int = 1) -> None:
    for row in rows[:n]:
        print("        sample row:", json.dumps(row, ensure_ascii=False)[:600])


def health(url: str) -> str | None:
    status, payload, _ = http("GET", url)
    if status == 200 and isinstance(payload, dict):
        show("health", True, f"status={payload.get('status')} latest_report_date={payload.get('latest_report_date')}")
        return payload.get("latest_report_date")
    show("health", False, f"HTTP {status} {payload}")
    return None


def test_meta(token: str, day: str) -> bool:
    print("\n== Meta ==")
    auth = {"Authorization": f"Bearer {token}"}  # header, so the token never appears in URLs
    ok = True

    status, p, _ = http("GET", f"{META_BASE}/me/adaccounts?" + urllib.parse.urlencode(
        {"fields": "id,name,currency,timezone_name", "limit": 500}), auth)
    if status == 200 and "data" in p:
        show("list ad accounts", True, f"{len(p['data'])} accounts")
        sample(p["data"])
    else:
        err = p.get("error", p) if isinstance(p, dict) else p
        ok = show("list ad accounts", False, f"HTTP {status} {json.dumps(err)}")

    params = {
        "level": "ad",
        "fields": "campaign_id,campaign_name,adset_id,ad_id,ad_name,spend,impressions,clicks,actions,action_values",
        "breakdowns": "country",
        "time_range": json.dumps({"since": day, "until": day}),
        "time_increment": 1,
        "limit": 500,
    }
    status, p, _ = http("GET", f"{META_BASE}/{META_ACCOUNT}/insights?" + urllib.parse.urlencode(params), auth)
    if status == 200 and "data" in p:
        has_next = "next" in p.get("paging", {})
        show(f"insights {META_ACCOUNT} {day}", True, f"{len(p['data'])} rows on first page, more pages: {has_next}")
        sample(p["data"])
    else:
        err = p.get("error", p) if isinstance(p, dict) else p
        ok = show(f"insights {META_ACCOUNT} {day}", False, f"HTTP {status} {json.dumps(err)}")
    return ok


def test_tiktok(token: str, day: str) -> bool:
    print("\n== TikTok ==")
    auth = {"Access-Token": token}
    ok = True

    status, p, _ = http("GET", f"{TIKTOK_BASE}/oauth2/advertiser/get/", auth)
    if isinstance(p, dict) and p.get("code") == 0:
        lst = p.get("data", {}).get("list", [])
        show("list advertisers", True, f"{len(lst)} advertisers")
        sample(lst)
    else:
        ok = show("list advertisers", False, f"HTTP {status} {p}")

    params = {
        "advertiser_id": TIKTOK_ADVERTISER,
        "report_type": "BASIC",
        "data_level": "AUCTION_AD",
        "dimensions": json.dumps(["ad_id", "stat_time_day", "country_code"]),
        "metrics": json.dumps(["campaign_id", "campaign_name", "adgroup_id", "ad_name",
                               "spend", "impressions", "clicks", "conversion", "purchase", "total_purchase_value"]),
        "start_date": day,
        "end_date": day,
        "page_size": 1000,
    }
    status, p, _ = http("GET", f"{TIKTOK_BASE}/report/integrated/get/?" + urllib.parse.urlencode(params), auth)
    if isinstance(p, dict) and p.get("code") == 0:
        data = p.get("data", {})
        info = data.get("page_info", {})
        show(f"report {TIKTOK_ADVERTISER} {day}", True,
             f"{len(data.get('list', []))} rows, total_number={info.get('total_number')}, "
             f"total_page={info.get('total_page')}")
        sample(data.get("list", []))
    else:
        ok = show(f"report {TIKTOK_ADVERTISER} {day}", False, f"HTTP {status} {p}")
    return ok


def test_google(token: str, dev_token: str, day: str) -> bool:
    print("\n== Google Ads ==")
    headers = {
        "Authorization": f"Bearer {token}",
        "developer-token": dev_token,
        "login-customer-id": GOOGLE_LOGIN_CUSTOMER_ID,
        "Content-Type": "application/json",
    }
    ok = True

    status, p, _ = http("GET", f"{GOOGLE_BASE}/customers:listAccessibleCustomers", headers)
    if status == 200 and isinstance(p, dict) and "resourceNames" in p:
        show("list accessible customers", True, f"{len(p['resourceNames'])} customers")
        print("        sample:", p["resourceNames"][:3])
    else:
        ok = show("list accessible customers", False, f"HTTP {status} {json.dumps(p)[:400]}")

    query = (
        "SELECT segments.date, segments.geo_target_country, campaign.id, campaign.name, "
        "ad_group.id, ad_group_ad.ad.id, ad_group_ad.ad.name, metrics.impressions, metrics.clicks, "
        "metrics.cost_micros, metrics.conversions, metrics.conversions_value, metrics.all_conversions "
        f"FROM ad_group_ad WHERE segments.date = '{day}'"
    )
    url = f"{GOOGLE_BASE}/customers/{GOOGLE_CUSTOMER}/googleAds:searchStream"
    status, p, _ = http("POST", url, headers, {"query": query})
    if status == 200 and isinstance(p, list):
        rows = [r for batch in p for r in batch.get("results", [])]
        show(f"searchStream {GOOGLE_CUSTOMER} {day}", True, f"{len(rows)} rows in {len(p)} batch(es)")
        sample(rows)
    else:
        ok = show(f"searchStream {GOOGLE_CUSTOMER} {day}", False, f"HTTP {status} {json.dumps(p)[:400]}")
    return ok


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--date", help="report date YYYY-MM-DD (default: latest_report_date from /health)")
    args = parser.parse_args()

    env_path = Path(__file__).resolve().parent.parent / ".env"
    if not env_path.exists():
        print(f"Missing {env_path}")
        return 1
    env = load_env(env_path)
    missing = [k for k in REQUIRED_VARS if not env.get(k)]
    if missing:
        print("Missing in .env:", ", ".join(missing))
        return 1

    print("== Health ==")
    latest_meta = health(META_HEALTH)
    latest_google = health(GOOGLE_HEALTH)
    yesterday = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
    day = args.date or latest_meta or latest_google or yesterday
    print(f"Using report date: {day}")

    results = {
        "meta": test_meta(env["META_ACCESS_TOKEN"], day),
        "tiktok": test_tiktok(env["TIKTOK_ACCESS_TOKEN"], day),
        "google": test_google(env["GOOGLE_ACCESS_TOKEN"], env["GOOGLE_DEVELOPER_TOKEN"], day),
    }
    print("\n== Summary ==")
    for name, ok in results.items():
        print(f"  {name:7s} {'OK' if ok else 'FAILED'}")
    return 0 if all(results.values()) else 1


if __name__ == "__main__":
    sys.exit(main())
