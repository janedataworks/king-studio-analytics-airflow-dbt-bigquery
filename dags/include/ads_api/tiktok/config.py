"""TikTok API settings. Fields follow the Big Project 2 solution notebook."""

BASE_URL = "https://business-api.huydata.com/open_api/v1.3"
HEALTH_URL = "https://business-api.huydata.com/health"
TOKEN_ENV = "TIKTOK_ACCESS_TOKEN"

PAGE_SIZE = 1000  # max rows per page

DIMENSIONS = ["ad_id", "stat_time_day", "country_code"]
METRICS = [
    "campaign_id", "campaign_name", "adgroup_id", "adgroup_name", "ad_name",
    "spend", "impressions", "clicks",
    "conversion",            # installs
    "purchase",              # purchases
    "total_purchase_value",  # revenue
]

SUCCESS_CODE = 0
RATE_LIMIT_CODE = 40100  # "Too many requests. Please retry after N seconds."
RATE_LIMIT_WAIT_SECONDS = 60  # used when N cannot be read from the message
