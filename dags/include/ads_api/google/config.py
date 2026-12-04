"""Google Ads API settings. Queries follow the Big Project 2 solution notebook."""

BASE_URL = "https://googleads.huydata.com/v18"
HEALTH_URL = "https://googleads.huydata.com/health"
ACCESS_TOKEN_ENV = "GOOGLE_ACCESS_TOKEN"
DEVELOPER_TOKEN_ENV = "GOOGLE_DEVELOPER_TOKEN"
LOGIN_CUSTOMER_ID = "9990001111"  # King Studio manager account, sent on every request

# Ad x country x day performance
AD_QUERY = """
SELECT campaign.id, campaign.name, ad_group.id, ad_group.name, ad_group_ad.ad.id, ad_group_ad.ad.name,
       segments.date, segments.geo_target_country,
       metrics.cost_micros, metrics.impressions, metrics.clicks,
       metrics.conversions, metrics.all_conversions, metrics.conversions_value
FROM ad_group_ad
WHERE segments.date BETWEEN '{start}' AND '{end}'
""".strip()

# listAccessibleCustomers returns ids only: names come from the customer resource
CUSTOMER_QUERY = (
    "SELECT customer.id, customer.descriptive_name, customer.currency_code, customer.time_zone FROM customer"
)

# geoTargetConstants/<id> -> ISO-2 country code
GEO_QUERY = (
    "SELECT geo_target_constant.id, geo_target_constant.country_code, geo_target_constant.name "
    "FROM geo_target_constant"
)

RATE_LIMIT_STATUS = 429  # with a Retry-After header (seconds)
RATE_LIMIT_WAIT_SECONDS = 60  # used when Retry-After is missing
