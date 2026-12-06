# Playbook: dựng data platform Airflow + dbt + Cosmos + BigQuery + Power BI

Sườn tái sử dụng rút ra từ Big Project 2 (King Studio). Mỗi phase gồm: **mục tiêu**, **làm gì**, **file chính**,
**kiểm tra xong khi nào**, **bẫy đã gặp**. Project sau: đi lần lượt từ Phase 0, thay tên nguồn / bảng.

---

## 0. Bức tranh tổng thể

```mermaid
flowchart LR
    subgraph SRC[Nguồn]
        API[Ads API<br/>Meta / TikTok / Google]
        GA4[GA4 export<br/>raw_zone, tự xoá sau 30 ngày]
    end
    subgraph VM[GCP VM - Docker Compose]
        AF[Airflow 3<br/>LocalExecutor]
        COS[Cosmos<br/>mỗi model/test = 1 task]
        DBT[dbt venv]
        AF --> COS --> DBT
    end
    subgraph BQ[BigQuery]
        BR[bronze_*<br/>bản gốc, không xoá]
        ST[stg_*<br/>view]
        SI[silver_*<br/>incremental]
        GO[gold_*<br/>star schema]
        BR --> ST --> SI --> GO
    end
    subgraph PBI[Power BI Pro]
        M1[Marketing Model] --> R1[Marketing Dashboard]
        M2[Product Model] --> R2[Product Dashboard]
    end
    API -->|ingest Python| BR
    GA4 -->|copy Python| BR
    DBT -->|SQL| ST
    GO -->|Import, refresh| M1
    GO --> M2
    GH[GitHub<br/>PR -> CI -> merge -> CD] -->|SSH deploy| VM
```

Nguyên tắc xuyên suốt:

| Nguyên tắc | Nghĩa là |
|---|---|
| Idempotent | Chạy lại cùng một ngày cho cùng kết quả: **ghi đè partition**, không append |
| Window | Mỗi run xử lý N ngày gần nhất (ở đây 3) vì số liệu nguồn còn thay đổi; backfill bằng params `start`/`end` |
| Logic ở dbt, lịch ở Airflow | DAG Python chỉ lo lịch, thứ tự, retry; biến đổi dữ liệu nằm trong SQL dbt |
| dev / prod tách riêng | Cùng code, `DBT_TARGET` chọn dataset (`dev_gold_*` vs `gold_*`) |
| Quyền tối thiểu | Mỗi máy / dịch vụ một service account, chỉ đúng quyền cần |
| Không commit bí mật | `.env`, `secrets/` trong `.gitignore`; key chỉ đi qua GitHub Secrets hoặc `scp` |

---

## 1. Lộ trình các phase

```mermaid
flowchart TD
    P0[Phase 0<br/>Khảo sát nguồn + chốt quyết định] --> P1[Phase 1<br/>Hạ tầng local: Docker Compose Airflow]
    P1 --> P2[Phase 2<br/>Ingest DAG -> bronze]
    P2 --> P3[Phase 3<br/>Khung dbt: project, profiles, seeds, macros]
    P3 --> P4[Phase 4<br/>Staging]
    P4 --> P5[Phase 5<br/>Silver]
    P5 --> P6[Phase 6<br/>Gold star schema]
    P6 --> P7[Phase 7<br/>Cosmos: dbt trong DAG]
    P7 --> P8[Phase 8<br/>CI GitHub Actions + bảo vệ main]
    P8 --> P9[Phase 9<br/>VM + CD]
    P9 --> P10[Phase 10<br/>Prod lần đầu + chạy 7 ngày]
    P10 --> P11[Phase 11<br/>Power BI]
```

---

## Phase 0. Khảo sát nguồn và chốt quyết định

**Mục tiêu:** hiểu dữ liệu trước khi viết code.

1. Đọc tài liệu API, chạy thử từng endpoint: [scripts/test_api_connections.py](../scripts/test_api_connections.py)
   (chỉ thư viện chuẩn, không in token). Ghi lại vào [docs/source-api-notes.md](source-api-notes.md):
   phân trang, giới hạn, khi nào dữ liệu ngày D được công bố, cửa sổ attribution.
2. Với nguồn BigQuery có sẵn (GA4): xem schema, số dòng/ngày, **hạn tự xoá bảng** (`expires`), ngày đầu tiên.
3. Chốt và ghi lại các quyết định:

| Quyết định | Ở project này |
|---|---|
| Thứ tự tầng | bronze -> staging -> silver -> gold |
| Grain của từng fact | ngày x ad x quốc gia; ngày x user; ngày x user x level x độ khó |
| Chuẩn đặt tên | cột `snake_case`; **giá trị** Title Case (`Meta`, `Android`); tên hiển thị đặt ở Power BI |
| Window | 3 ngày (attribution ads, event GA4 đến muộn) |
| Mô hình Power BI | Option C: 1 semantic model mỗi mảng + thin report |
| Phạm vi | Bỏ retention (dữ liệu GA4 lặp theo tuần) |

**Bẫy:** dữ liệu mô phỏng có đặc điểm lạ (GA4 lặp chu kỳ 7 ngày, chỉ 1 quốc gia, 1 game). Kiểm tra sớm, hỏi mentor, ghi chú trên dashboard.

---

## Phase 1. Hạ tầng local

**Mục tiêu:** Airflow chạy trên máy bằng đúng file sẽ dùng trên VM.

| File | Nội dung |
|---|---|
| [docker-compose.yml](../docker-compose.yml) | Từ file chính thức của đúng phiên bản Airflow; LocalExecutor (bỏ redis/celery/flower); `restart: always`; mount `dags`, `dbt`, `logs`, `secrets:ro`; `FERNET_KEY` chung; `DAGBAG_IMPORT_TIMEOUT=120` |
| [airflow/Dockerfile](../airflow/Dockerfile) | Airflow + Cosmos trong môi trường chính (ghim `apache-airflow==`); **dbt trong venv riêng** `/opt/airflow/dbt_venv` |
| [.env.example](../.env.example) | Danh sách biến (không có giá trị thật). `.env` thật không commit |
| [.gitignore](../.gitignore) | `.env`, `secrets/*`, `dbt/*/target`, `dbt_packages`, `logs` |

```bash
cp .env.example .env            # điền giá trị
docker compose up airflow-init  # migrate DB, tạo admin, dbt deps
docker compose up -d
```

**Xong khi:** http://localhost:8080 đăng nhập được.
**Bẫy:** biến trong `.env` để trống (`DBT_TARGET=`) làm dbt báo profile sai: điền mặc định rồi `docker compose up -d` lại.

---

## Phase 2. Ingest -> bronze

**Mục tiêu:** mỗi ngày kéo dữ liệu nguồn vào bronze, giữ nguyên bản gốc.

```mermaid
flowchart LR
    RW[resolve_window<br/>3 ngày hoặc params] --> I1[ingest_meta]
    RW --> I2[ingest_tiktok]
    RW --> I3[ingest_google]
    RW --> WS[wait_for_source<br/>sensor] --> LB[load_bronze]
```

| File | Việc |
|---|---|
| [dags/include/window.py](../dags/include/window.py) | Tính window theo UTC; kiểm tra params backfill |
| [dags/include/ads_api/](../dags/include/ads_api/) | Gọi API, phân trang; `ApiError` (không retry) vs `DataNotReadyError` (retry) |
| [dags/include/bigquery/load.py](../dags/include/bigquery/load.py) | Ghi **một partition mỗi ngày** (ghi đè), thêm `_loaded_at`, `_source` |
| [dags/include/firebase/events.py](../dags/include/firebase/events.py) | Copy bảng GA4 ngày D vào partition D, đối chiếu số dòng |

Quy tắc DAG: `catchup=False`, `max_active_runs=1`, `retries` cho lỗi tạm thời, `AirflowFailException` cho lỗi không sửa được bằng retry, `execution_timeout`, docstring chứa chữ "airflow" và "dag".

**Xong khi:** chạy `airflow dags test <dag> -c '{"start":"...","end":"..."}'`, số dòng bronze = số dòng nguồn.
**Bẫy:** backfill dài vượt `execution_timeout` -> chia khúc (vd. 2 tháng/khúc). `end` luôn là **hôm qua**, không phải hôm nay.

---

## Phase 3. Khung dbt

| File | Việc |
|---|---|
| [dbt_project.yml](../dbt/king_studio/dbt_project.yml) | Materialization + schema + tag theo thư mục; `vars: start_date/end_date`; `+on_schema_change: fail` |
| [profiles.yml](../dbt/king_studio/profiles.yml) | Mọi giá trị qua `env_var()`; target `dev`/`prod` dùng chung anchor |
| [macros/generate_schema_name.sql](../dbt/king_studio/macros/generate_schema_name.sql) | prod -> `gold_marketing`; dev -> `dev_gold_marketing` |
| [macros/run_window.sql](../dbt/king_studio/macros/run_window.sql) | Điều kiện ngày cho incremental (vars hoặc 3 ngày gần nhất) |
| [seeds/](../dbt/king_studio/seeds/) | Danh sách tĩnh: game, account, quốc gia, event GA4 |
| [packages.yml](../dbt/king_studio/packages.yml) | `dbt_utils` |
| [selectors.yml](../dbt/king_studio/selectors.yml) | `marketing`, `product`, `shared` (`shared` dùng `indirect_selection: cautious`) |

```bash
D="docker compose exec -T -w /opt/airflow/dbt/king_studio airflow-scheduler /opt/airflow/dbt_venv/bin/dbt"
$D debug && $D deps && $D seed && $D build --selector marketing
```

---

## Phase 4. Staging (view)

**Mục tiêu:** mỗi bảng bronze một model, các nguồn "nói chung một ngôn ngữ".

- Đổi tên cột về chuẩn, ép kiểu (`SAFE_CAST`), tách JSON (`JSON_VALUE`; mảng: subquery trên `UNNEST`, tránh nhân dòng).
- Thêm cột chung (`platform`, `game_code`, `country_name`) qua seed; không join giữa các nguồn.
- Test: `unique`/`not_null` khoá, `accepted_values`, `relationships` -> seed; test đối soát staging = bronze.
- Test trên view quét toàn bronze: giới hạn bằng `where: run_window:<cột>` ([macros/get_where_subquery.sql](../dbt/king_studio/macros/get_where_subquery.sql)).

**Xong khi:** tổng spend / số dòng staging khớp bronze và khớp số liệu tham chiếu (notebook mentor).

---

## Phase 5. Silver (incremental)

- `insert_overwrite` theo partition ngày, chỉ xây lại `run_window`.
- Gộp (union) các nền tảng, loại trùng (`qualify row_number() ... = 1`), partition + cluster.
- Bảng tổng hợp trung gian (vd. `user_daily`: ngày x user).

**Bẫy:** thêm cột vào bảng incremental cần `dbt build --select <model> --full-refresh` (`on_schema_change: fail` sẽ nhắc).

---

## Phase 6. Gold (star schema)

```mermaid
erDiagram
    dim_date ||--o{ fct_ad_performance_daily : date_key
    dim_game ||--o{ fct_ad_performance_daily : game_key
    dim_country ||--o{ fct_ad_performance_daily : country_key
    dim_platform ||--o{ fct_ad_performance_daily : platform_key
    dim_campaign ||--o{ fct_ad_performance_daily : campaign_key
    dim_ad ||--o{ fct_ad_performance_daily : ad_key
    dim_date ||--o{ fct_user_activity_daily : date_key
    dim_game ||--o{ fct_user_activity_daily : game_key
    dim_country ||--o{ fct_user_activity_daily : country_key
    dim_user ||--o{ fct_user_activity_daily : user_key
    dim_date ||--o{ fct_level_daily : date_key
    dim_game ||--o{ fct_level_daily : game_key
    dim_user ||--o{ fct_level_daily : user_key
```

- Fact chỉ chứa giá trị **cộng được** (spend, installs, sessions). Tỷ lệ (CPI, CTR, ROAS, DAU, win rate) tính bằng DAX.
- Khoá: `dbt_utils.generate_surrogate_key`; `date_key` dạng `YYYYMMDD`.
- Dim dùng chung (`dim_date`, `dim_game`, `dim_country`) nằm ở `gold_shared`, build bằng DAG riêng.
- Test: grain duy nhất, `relationships` fact -> dim, singular test silver = gold.

---

## Phase 7. Cosmos: dbt trong DAG

```mermaid
flowchart LR
    RW[resolve_window] --> ING[ingest / load_bronze]
    ING --> FR[source freshness]
    FR --> S[stg .run] --> ST[stg .test] --> SV[silver .run] --> SVT[silver .test] --> G[gold .run] --> GT[gold .test]
    GT --> REC[test đối soát<br/>+ fact -> dim]
```

| File | Việc |
|---|---|
| [dags/include/dbt_config.py](../dags/include/dbt_config.py) | `ProjectConfig(install_dbt_deps=False)`, `ProfileConfig` (target từ env), `ExecutionConfig(venv)`, `RenderConfig(DBT_LS, selector, AFTER_EACH, WITH_TESTS_OR_FRESHNESS, should_detach_multiple_parents_tests)`, `operator_args={"vars": window từ XCom}` |
| [dags/dbt_manual_shared.py](../dags/dbt_manual_shared.py) | `schedule=None`: seeds + dim dùng chung |

**Xong khi:** `airflow dags test` cả 3 DAG xanh; graph hiện từng model/test.
**Bẫy:** chạy 2 lệnh `dags test` song song -> trùng khoá metadata DB (chạy lần lượt). Dev "có sẵn mọi thứ" che lỗi chỉ lộ ở prod mới.

---

## Phase 8. CI + bảo vệ `main`

```mermaid
flowchart LR
    B[branch] --> PR[Pull Request] --> CI{CI<br/>lint+test / DAG import / dbt}
    CI -->|xanh| M[Merge vào main]
    CI -->|đỏ| B
```

| Thành phần | Chi tiết |
|---|---|
| [.github/workflows/ci.yml](../.github/workflows/ci.yml) | Job 1: `ruff` + `pytest`. Job 2: build đúng Dockerfile, import mọi DAG trong image. Job 3: `dbt deps/parse`, kiểm tra selector, `dbt compile` (version dbt đọc từ Dockerfile) |
| [tests/](../tests/) | Unit test window; test toàn vẹn DAG (`max_active_runs=1`, dbt nhận window, dim chung không lọt vào DAG ngày) |
| [pyproject.toml](../pyproject.toml) | Cấu hình ruff + pytest |
| Service account `github-ci` | BigQuery Job User + Metadata Viewer (không đọc được dữ liệu) |
| Secrets | `GCP_SA_KEY`, `GCP_PROJECT_ID`, `BQ_LOCATION` |
| Branch protection | Bắt buộc PR + 3 check xanh |

**Bẫy:** `! cmd` trong bash không làm fail step khi có `set -e` (dùng `if`); `runner.temp` không dùng được ở `env` cấp job; kiểm tra workflow bằng `actionlint`.

---

## Phase 9. VM + CD

```mermaid
sequenceDiagram
    participant Dev as Bạn
    participant GH as GitHub
    participant VM as GCP VM
    Dev->>GH: merge PR vào main
    GH->>GH: CI chạy trên main
    GH->>VM: Deploy: SSH deploy@VM (host key pinned)
    VM->>VM: git reset --hard <commit CI đã test>
    VM->>VM: scripts/deploy.sh (build, airflow-init, up -d, kiểm tra DAG)
    VM-->>GH: Deploy OK
```

1. VM: `e2-standard-2` (8 GB), Ubuntu 24.04 LTS x86, đĩa 30 GB, cùng region BigQuery, **No service account**,
   không mở HTTP/HTTPS, không snapshot, không Ops Agent. **Promote IP thành static.**
2. Key deploy: `ssh-keygen -t ed25519 -f ~/.ssh/<tên> -C deploy -N ""`; public key (kết thúc bằng `deploy`) gắn vào VM.
3. Secrets: `VM_HOST`, `VM_USER`, `VM_SSH_KEY` (private key), `VM_KNOWN_HOSTS` (`ssh-keyscan`).
4. [scripts/vm_setup.sh](../scripts/vm_setup.sh) (Docker + clone vào `/opt/<app>`), `scp` `.env` + key, đặt `DBT_TARGET=prod`, chạy [scripts/deploy.sh](../scripts/deploy.sh).
5. [.github/workflows/deploy.yml](../.github/workflows/deploy.yml): chạy sau CI xanh trên `main`.
6. UI qua tunnel: `ssh -i <key> -N -L 8081:localhost:8080 deploy@<IP>` -> http://localhost:8081 (8080 để cho Airflow local).

Chi tiết: [docs/runbook-vm.md](runbook-vm.md).
**Bẫy:** chạy `ssh -i ~/.ssh/...` từ **trong VM** (key chỉ có trên Mac); merge PR khi backfill đang chạy có thể làm restart container (LocalExecutor) -> chờ backfill xong mới merge.

---

## Phase 10. Prod lần đầu + chạy 7 ngày

| Bước | Việc | Ghi chú |
|---|---|---|
| G1 | Trigger `dbt_manual_shared` | seeds + dim chung; chọn **Drain** khi DAG đang paused |
| G2 | Backfill marketing theo khúc (params `start`/`end`) | trigger liền nhiều khúc, `max_active_runs=1` tự xếp hàng |
| G3 | Product cho các ngày bronze còn thiếu | chỉ trong 30 ngày `raw_zone` còn giữ |
| G4 | Unpause 2 DAG hằng ngày | lần chạy 01:00 UTC kế tiếp là **ngày 1** |

Bằng chứng nộp: Grid + graph Cosmos mỗi ngày, số dòng mỗi partition, kết quả test, run Deploy có `Deploy OK`.
Kết thúc: refresh Power BI lần cuối, Stop/Delete VM, trả IP tĩnh. Power BI Import vẫn giữ dữ liệu.

---

## Phase 11. Power BI (option C)

1. Service account `powerbi-reader`: Job User + Read Session User (project), Data Viewer (chỉ 3 dataset `gold_*`).
2. `Marketing Model.pbix`: Get data -> Google BigQuery -> Import 7 bảng -> quan hệ 1-nhiều, ẩn khoá, `dim_date` là Date table -> measure DAX -> publish.
3. `Marketing Dashboard.pbix`: Get data -> Power BI semantic models -> vẽ -> publish. Lặp lại cho Product (6 bảng).
4. Task cuối DAG gọi refresh 2 semantic model sau khi dbt test xanh.

---

## Phụ lục A. Cấu trúc repo

```
.github/workflows/ci.yml, deploy.yml      CI và CD
airflow/Dockerfile, requirements.txt      image Airflow + Cosmos, dbt venv riêng
dags/                                     marketing_daily, product_daily, dbt_manual_shared
dags/include/                             ads_api/, bigquery/, firebase/, window.py, dbt_config.py
dbt/king_studio/                          dbt_project.yml, profiles.yml, selectors.yml, packages.yml
  models/staging|silver|gold/<mảng>/      SQL + _*.yml (mô tả, test)
  seeds/  macros/  tests/ tests/generic/
docs/                                     ghi chú nguồn, runbook VM, playbook này
scripts/                                  test API, vm_setup.sh, deploy.sh
tests/                                    pytest: window, DAG integrity
docker-compose.yml  .env.example  pyproject.toml
```

## Phụ lục B. Ba service account

| Service account | Dùng ở | Quyền |
|---|---|---|
| Airflow | VM, local | đọc nguồn, ghi bronze -> gold |
| `github-ci` | GitHub Actions | Job User + Metadata Viewer |
| `powerbi-reader` | Power BI | Job User + Read Session User + Data Viewer trên `gold_*` |

## Phụ lục C. Lỗi đã gặp và cách xử lý

| Triệu chứng | Nguyên nhân | Xử lý |
|---|---|---|
| dbt: profile invalid, target `''` | biến `.env` để trống | điền giá trị, `docker compose up -d` |
| BigQuery syntax error với `unnest(...) as l(x)` | cú pháp alias không hỗ trợ | CTE `select x from unnest([...]) as x` |
| `relationships` warn: event lạ | event GA4 mới chưa có trong seed | bổ sung seed |
| Thêm cột incremental không có tác dụng | dbt bỏ qua cột mới | `on_schema_change: fail` + `--full-refresh` |
| Test staging tốn ~1,6 GiB/test | test quét toàn bronze | `where: run_window:<cột>` |
| `dags test` song song lỗi trùng khoá | cùng đăng ký DAG mới | chạy lần lượt |
| Test DAG lỗi `get_dag` cần DB | CI không có metadata DB | dùng `dagbag.dags[...]` |
| Script chạy ở Python 3.9 lỗi `datetime.UTC` | ruff tự sửa sang alias 3.11 | `per-file-ignores` UP017 cho `scripts/` |
| `dbt_manual_shared` prod lỗi 17 test | eager selection kéo test của stg/fct chưa tồn tại | `indirect_selection: cautious` + kiểm tra trong CI |
| Retention D7 ~85% | dữ liệu GA4 lặp theo tuần | báo mentor, bỏ retention |
| `raw_zone` mất ngày cũ | bảng nguồn tự xoá sau 30 ngày | bronze giữ bản gốc; backfill trong 30 ngày |
| `Permission denied (publickey)` | chạy ssh từ trong VM | chạy từ Terminal trên Mac |
| Tunnel 8080 trùng | Airflow local dùng 8080 | tunnel ra 8081 |

## Phụ lục D. Checklist cho project sau

- [ ] Phase 0: ghi chú nguồn, hạn xoá dữ liệu, ngày đầu tiên, quyết định grain / window / tên
- [ ] Repo + `.gitignore` + `.env.example` trước khi có bí mật đầu tiên
- [ ] Compose + Dockerfile chạy local
- [ ] Ingest idempotent + window + backfill params, test bằng `dags test`
- [ ] dbt: schema dev/prod, seeds, staging -> silver -> gold, test mỗi tầng, đối soát giữa tầng
- [ ] Cosmos + selectors + DAG chạy tay cho dim chung
- [ ] CI + service account CI + branch protection, từ đó làm qua PR
- [ ] VM + key deploy + secrets + CD; deploy tay lần đầu
- [ ] Prod bootstrap (shared -> backfill -> unpause), bằng chứng chạy N ngày
- [ ] Power BI: model theo mảng, measure DAX, refresh sau dbt
- [ ] Kết thúc: dọn VM, IP, key không dùng
