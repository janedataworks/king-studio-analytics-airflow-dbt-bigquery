# Ghi chú API nguồn Marketing

Tóm tắt từ https://ads-docs.huydata.com và notebook "Big Project 2 | Solution" (đọc ngày 2026-12-04). Khi có mâu thuẫn, tài liệu gốc là chuẩn.

## Quy tắc chung (cả 3 nền tảng)

| Quy tắc | Hệ quả cho pipeline |
|---|---|
| Số liệu ngày D có lúc ~00:10 UTC ngày D+1. Mọi tài khoản dùng UTC | Lịch DAG chạy sau 00:10 UTC (ví dụ 01:00 UTC = 08:00 giờ VN). Không có dữ liệu "hôm nay" |
| Spend, impressions, clicks chốt ngay. Installs, purchases còn tăng trong 3 ngày (attribution window) | Mỗi lần chạy kéo lại **3 report date gần nhất** (D-3..D-1) và **ghi đè partition** từng ngày |
| Không có dòng cho ngày/ad không hoạt động | Thiếu dòng không phải lỗi. Không giả định mỗi ad có một dòng mỗi ngày |
| Dữ liệu sớm nhất: 2026-06-30. Ngày cũ hơn bị bỏ qua, không báo lỗi | Backfill bắt đầu từ 2026-06-30 |
| Rate limit: 60 request / 60 giây trượt / token / nền tảng | Backoff rồi retry. Không dùng nhiều token để lách |
| Tiền tệ USD ở mọi tài khoản | Không cần quy đổi tiền tệ |

## So sánh 3 nền tảng

| | Meta | TikTok | Google Ads |
|---|---|---|---|
| Base URL | `https://graph.huydata.com/v21.0` | `https://business-api.huydata.com/open_api/v1.3` | `https://googleads.huydata.com/v18` |
| Xác thực | `Authorization: Bearer` hoặc query `access_token` | Header `Access-Token` (không nhận qua query) | Header `Authorization: Bearer`, `developer-token`, `login-customer-id: 9990001111` |
| Biến `.env` | `META_ACCESS_TOKEN` | `TIKTOK_ACCESS_TOKEN` | `GOOGLE_ACCESS_TOKEN`, `GOOGLE_DEVELOPER_TOKEN` |
| Report | `GET /act_<id>/insights` | `GET /report/integrated/get/` (bắt buộc `/` cuối) | `POST /customers/{id}/googleAds:searchStream` với body GAQL |
| Mức ad × ngày | `level=ad`, `time_increment=1` | `data_level=AUCTION_AD`, dimension `stat_time_day` | `FROM ad_group_ad`, `segments.date` |
| Khoảng ngày | `time_range={"since","until"}` | `start_date`, `end_date` | `WHERE segments.date BETWEEN ...` |
| Quốc gia | `breakdowns=country` (ISO-2) | dimension `country_code` (ISO-2) | `segments.geo_target_country` = `geoTargetConstants/<id>`, cần map sang ISO-2 |
| Phân trang | Cursor: gọi `paging.next` đến khi không còn | `page` / `page_size` (≤1000), lặp đến `total_page` | `searchStream` trả hết, gộp `results` của **mọi** batch |
| Kiểu số | Chuỗi | Chuỗi | Chuỗi int64, `conversions` là double |
| Spend | `spend` (USD) | `spend` (USD) | `costMicros` / 1.000.000 |
| Installs | `actions[action_type=mobile_app_install].value` | `conversion` | `conversions` (làm tròn) |
| Purchases | `actions[app_custom_event.fb_mobile_purchase]` (không cộng thêm `omni_purchase`) | `purchase` | `allConversions - conversions` |
| Revenue | `action_values[app_custom_event.fb_mobile_purchase]` | `total_purchase_value` | `conversionsValue` (USD, không phải micros) |
| Lỗi rate limit | HTTP 400, `error.code=17` (subcode 2446079), không có Retry-After: chờ 60s | HTTP 200, `code=40100`, số giây nằm trong message | HTTP 429, header `Retry-After` |
| Lỗi token | `error.code` 104, 190 | `code` 40105 | 401 `UNAUTHENTICATED` |
| `/health` | `GET https://graph.huydata.com/health` | `GET https://business-api.huydata.com/health` | `GET https://googleads.huydata.com/health` |

Không retry các lỗi do request sai (tham số, token, quyền). Chỉ retry rate limit và lỗi mạng/5xx.

## Map game ↔ tài khoản

Không nền tảng nào có cột "game". Map theo tên tài khoản (`"<Game> (<OS>)"`) hoặc theo store app id. Bảng này là nguồn cho seed `dim_game`.

| Code | Game | OS | Store app id | Meta account | TikTok advertiser_id | Google customer id |
|---|---|---|---|---|---|---|
| CCS | Candy Crush Saga | Android | com.king.candycrushsaga | act_199454714457591 | 7643153585721644371 | 5423891542 |
| SOD | Candy Crush Soda Saga | Android | com.king.candycrushsodasaga | act_195371095837700 | 7548458757843580535 | 8340496580 |
| PRS | Pet Rescue Saga | Android | com.king.petrescuesaga | act_121809552335695 | 7990946724050865085 | 2375371730 |
| FHS | Farm Heroes Saga | iOS | id608206510 | act_125122534005354 | 7561433009497335594 | 1163385796 |
| BBS | Blossom Blast Saga | iOS | id973482525 | act_150990802394697 | 7755758027591177377 | 3250885192 |
| BW3 | Bubble Witch 3 Saga | Android | com.king.bubblewitch3 | act_193125515079317 | 7436278374244249510 | 6919164314 |
| DDS | Diamond Diaries Saga | iOS | id1313343774 | act_156105482446855 | 7630439642943145867 | 2405781364 |
| JEL | Candy Crush Jelly Saga | Android | com.king.candycrushjellysaga | act_105449962451954 | 7527443712373077953 | 8230886562 |
| CSL | Candy Crush Solitaire | iOS | id6474685626 | act_180249870419075 | 7191695088502038359 | 2325394968 |
| CCF | Candy Crush Friends Saga | Android | com.king.candycrush4 | act_163968967411649 | 7066703854022184882 | 9516973558 |

Tên campaign theo mẫu `{GAME}_{FB|TT|GG}_{OS}_{GEO}_{OBJECTIVE}_{YYYYMM}`, ví dụ `CCS_FB_AND_T1_INSTALL_202604`.

## Ước tính số request mỗi ngày

10 tài khoản × 3 ngày (gộp thành 1 khoảng ngày mỗi request) ≈ 10 request/nền tảng, cộng thêm vài request phân trang. Con số này nằm xa dưới giới hạn 60 request/phút.

## Lưu ý code

- Giữ mọi id dưới dạng chuỗi (17–19 chữ số).
- Không log URL `paging.next` của Meta vì nó chứa token.
- Ở bronze giữ nguyên JSON/các cột như nguồn trả về. Việc tách `actions`, đổi micros sang USD, map quốc gia làm ở staging (dbt).

## Bảng bronze (`bronze_marketing`)

| Bảng | Nguồn | Cách ghi |
|---|---|---|
| `meta_ad_insights` | `/act_<id>/insights`, `level=ad`, `breakdowns=country`, `time_increment=1` | Ghi đè theo partition `report_date` |
| `tiktok_ad_report` | `/report/integrated/get/`, `AUCTION_AD`, dimensions `ad_id, stat_time_day, country_code` | Ghi đè theo partition `report_date` |
| `google_ads_ad_report` | GAQL `FROM ad_group_ad` | Ghi đè theo partition `report_date` |
| `meta_ad_accounts` | `/me/adaccounts` | Thay toàn bộ mỗi lần chạy |
| `tiktok_advertisers` | `/oauth2/advertiser/get/` | Thay toàn bộ mỗi lần chạy |
| `google_customers` | GAQL `FROM customer` (tên tài khoản) | Thay toàn bộ mỗi lần chạy |
| `google_geo_target_constants` | GAQL `FROM geo_target_constant` (mã số → ISO-2) | Thay toàn bộ mỗi lần chạy |

Bảng chung theo mục 1.9 của notebook (`report_date, platform, account_id/name, campaign/adset/ad id+name, country_code, spend_usd, impressions, clicks, installs, purchases, purchase_value_usd`) được dựng ở tầng staging/silver bằng dbt, khoá duy nhất `(report_date, platform, ad_id, country_code)`.
