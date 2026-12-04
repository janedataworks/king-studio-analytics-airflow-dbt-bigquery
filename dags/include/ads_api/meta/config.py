"""Meta (Facebook / Instagram) API settings. Fields follow the Big Project 2 solution notebook."""

BASE_URL = "https://graph.huydata.com/v21.0"
HEALTH_URL = "https://graph.huydata.com/health"
TOKEN_ENV = "META_ACCESS_TOKEN"

PAGE_LIMIT = 500  # max rows per page

ACCOUNT_FIELDS = "id,account_id,name,currency,timezone_name"

INSIGHT_FIELDS = ",".join([
    "account_id", "account_name",
    "campaign_id", "campaign_name", "adset_id", "adset_name", "ad_id", "ad_name",
    "spend", "impressions", "clicks",
    "actions",        # installs: mobile_app_install, purchases: app_custom_event.fb_mobile_purchase
    "action_values",  # revenue: app_custom_event.fb_mobile_purchase
])

RATE_LIMIT_ERROR_CODE = 17  # "User request limit reached", no Retry-After header
RATE_LIMIT_WAIT_SECONDS = 60
