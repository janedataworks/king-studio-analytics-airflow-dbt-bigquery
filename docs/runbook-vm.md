# Runbook: GCP VM chạy Airflow (prod)

VM chạy Docker Compose (Airflow + Cosmos + dbt) với `DBT_TARGET=prod`, ghi vào các dataset không có tiền tố
`dev_` (`stg_*`, `silver_*`, `gold_*`). Power BI đọc `gold_*`. Máy local vẫn dùng `dev`.

| Thành phần | Giá trị |
|---|---|
| VM | `king-studio-airflow`, `asia-southeast1-b`, `e2-standard-2` (2 vCPU, 8 GB), Ubuntu 24.04 LTS, đĩa 30 GB |
| IP | IP tĩnh (static external IP) |
| Thư mục code | `/opt/king-studio`, chủ sở hữu user `deploy` |
| Deploy | GitHub Actions `Deploy` (sau khi `CI` xanh trên `main`) SSH vào `deploy@VM_HOST`, chạy `scripts/deploy.sh` |
| Airflow UI | Không mở cổng 8080 ra internet. Xem qua SSH tunnel (mục 4) |

## 1. Tạo VM (GCP Console)

1. Compute Engine → VM instances → **Create instance**.
2. Name `king-studio-airflow`, Region `asia-southeast1 (Singapore)`, Zone `asia-southeast1-b`.
3. Machine: series **E2**, type **e2-standard-2**.
4. OS and storage → Change: **Ubuntu**, **Ubuntu 24.04 LTS** (x86/64), Balanced persistent disk **30 GB**.
5. Security → Identity and API access: Service account **No service account**.
   Airflow và dbt dùng file key trong `secrets/`, VM không cần quyền GCP riêng.
6. Networking → Firewall: **không** tick Allow HTTP / HTTPS.
7. Create.

IP tĩnh: VPC network → IP addresses → dòng IP External của VM → **Promote to static IP address**,
đặt tên `king-studio-airflow-ip`.

## 2. SSH key cho GitHub Actions (user `deploy`)

Trên máy Mac:

```bash
ssh-keygen -t ed25519 -f ~/.ssh/king_studio_deploy -C deploy -N ""
cat ~/.ssh/king_studio_deploy.pub          # public key: thêm vào VM
```

VM → Edit → Security and access → SSH keys → **Add item** → dán nguyên dòng public key
(kết thúc bằng ` deploy`) → Save. GCP tạo user `deploy` trên VM từ key này.

```bash
ssh-keyscan -t ed25519 <IP_TINH>           # dòng này là secret VM_KNOWN_HOSTS
ssh -i ~/.ssh/king_studio_deploy deploy@<IP_TINH> 'echo ok'   # thử đăng nhập
```

GitHub → Settings → Secrets and variables → Actions:

| Secret | Giá trị |
|---|---|
| `VM_HOST` | IP tĩnh |
| `VM_USER` | `deploy` |
| `VM_SSH_KEY` | toàn bộ nội dung `~/.ssh/king_studio_deploy` (private key, từ `-----BEGIN` đến `END-----`) |
| `VM_KNOWN_HOSTS` | dòng in ra bởi `ssh-keyscan` |

## 3. Cài đặt trên VM (một lần)

Mở SSH bằng nút **SSH** trên trang VM (đăng nhập bằng user Google của bạn, có sudo):

```bash
curl -fsSL https://raw.githubusercontent.com/janedataworks/king-studio-analytics-airflow-dbt-bigquery/main/scripts/vm_setup.sh | bash
```

Đưa `.env` và key lên VM. Từ máy Mac, ở thư mục project:

```bash
scp -i ~/.ssh/king_studio_deploy .env deploy@<IP_TINH>:/opt/king-studio/.env
scp -i ~/.ssh/king_studio_deploy secrets/gcp-sa.json deploy@<IP_TINH>:/opt/king-studio/secrets/gcp-sa.json
```

Sửa `.env` trên VM cho prod:

```bash
ssh -i ~/.ssh/king_studio_deploy deploy@<IP_TINH>
cd /opt/king-studio
chmod 600 .env secrets/gcp-sa.json
sed -i "s/^DBT_TARGET=.*/DBT_TARGET=prod/; s/^AIRFLOW_UID=.*/AIRFLOW_UID=$(id -u)/" .env
grep -E '^(DBT_TARGET|AIRFLOW_UID)=' .env
bash scripts/deploy.sh                      # lần deploy đầu tiên, mất ~5 phút (build image)
```

Từ đây mỗi lần merge vào `main`, GitHub Actions tự deploy.

## 4. Mở Airflow UI

```bash
ssh -i ~/.ssh/king_studio_deploy -N -L 8080:localhost:8080 deploy@<IP_TINH>
```

Giữ cửa sổ đó mở, vào http://localhost:8080 (user/password trong `.env` của VM).

## 5. Lần chạy prod đầu tiên

Làm theo thứ tự (Trigger DAG w/ config, điền params):

1. `dbt_manual_shared` (không params): seeds + `dim_date`, `dim_game`, `dim_country`.
2. `marketing_daily`, backfill bronze từ ngày đầu, chia khúc (mỗi task ingest có giới hạn 45 phút):
   `{"start": "2026-06-30", "end": "2026-08-31"}`, rồi `{"start": "2026-09-01", "end": "2026-10-26"}`,
   rồi `{"start": "2026-10-27", "end": "<hôm qua>"}`.
   Lần đầu dbt prod chưa có bảng nên xây toàn bộ lịch sử từ bronze; các lần sau chỉ xây lại window.
3. `product_daily`: `{"start": "<ngày đầu bronze còn thiếu>", "end": "<hôm qua>"}`.
   Chỉ copy được các ngày còn trong `raw_zone` (bảng tự xoá sau 30 ngày). Bronze đã giữ các ngày cũ hơn.
4. Kiểm tra số dòng `gold_*`, rồi **unpause** `marketing_daily` và `product_daily`
   (`dbt_manual_shared` để paused, chỉ chạy tay). Lần chạy lúc 01:00 UTC kế tiếp là **ngày 1** của chuỗi 7 ngày.

## 6. Vận hành

- **Bằng chứng 7 ngày**: mỗi ngày chụp Grid view, graph Cosmos của run mới nhất; cuối kỳ chạy query số dòng mỗi partition.
- **DAG lỗi một ngày**: sửa nguyên nhân, Clear task lỗi (Cosmos chạy lại đúng model đó).
- **VM dừng vài ngày**: bật lại, trigger từng DAG với params `start` = ngày đầu bị lỡ, `end` = hôm qua.
  Product phải backfill **trong vòng 30 ngày** (bảng `raw_zone` tự xoá), quá hạn là mất dữ liệu ngày đó.
- **Seed thay đổi** (game, account, event mới): merge, rồi trigger `dbt_manual_shared`.
- **Xem log container**: `cd /opt/king-studio && docker compose ps && docker compose logs --tail 100 airflow-scheduler`.
- **Kết thúc**: chụp đủ bằng chứng, refresh Power BI lần cuối, rồi **Stop** (chỉ tính tiền đĩa) hoặc **Delete** VM.
  Power BI (Import) vẫn hiển thị dữ liệu của lần refresh cuối. Trả lại IP tĩnh nếu xoá VM (IP tĩnh không gắn vào VM vẫn tính tiền).
