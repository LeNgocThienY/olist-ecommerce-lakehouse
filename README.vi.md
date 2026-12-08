# Olist E-commerce Lakehouse

[![CI](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE)

[English](README.md) | **Tiếng Việt**

Pipeline dữ liệu dạng batch, biến [bộ dữ liệu thương mại điện tử Olist](https://github.com/olist/work-at-olist-data) (khoảng 100 nghìn đơn hàng thật, 8 bảng nguồn) thành một lakehouse sẵn sàng cho phân tích. Các extract hằng tháng được nạp tăng dần qua các bảng Delta Bronze, Silver, Gold bằng PySpark, được kiểm tra chất lượng, lập lịch bằng Airflow, rồi phục vụ cho dashboard Streamlit và MongoDB.

**[Dashboard trực tuyến](https://olist-lakehouse-demo.streamlit.app)**

![Dashboard](docs/images/dashboard.gif)

## Điểm nổi bật

- **Nạp tăng dần.** Mỗi extract hằng tháng được gộp vào bảng Delta bằng `MERGE`: cập nhật trạng thái của đơn cũ và đánh giá đến muộn thay thế dòng cũ thay vì nhân đôi. Tầng Gold chỉ tính lại các đơn và các tháng mà batch chạm tới.
- **Chất lượng dữ liệu.** 20 quy tắc theo dòng với hai mức độ (lỗi `error` được đưa vào bảng quarantine kèm lý do, `warn` được đếm) và 14 kiểm tra toàn vẹn trên star schema sau mỗi lần nạp.
- **Mô hình chiều.** Bảng fact đơn hàng và dòng hàng phân vùng theo tháng, dimension khách hàng SCD Type 2 được join với đơn hàng theo ngày đặt.
- **Idempotent và theo dõi được.** Batch đã chạy thành công sẽ được bỏ qua; mỗi lần chạy được ghi log kèm số dòng và thời gian từng tầng.
- **Điều phối.** DAG Airflow hằng tháng backfill các extract theo thứ tự, sau đó đẩy mart sang MongoDB và gộp file bảng fact.
- **Có kiểm thử.** 16 test pytest, trong đó có test khẳng định nạp tăng dần và dựng lại toàn bộ cho ra bảng Gold giống hệt nhau; CI chạy lint, test và nạp dữ liệu thật ở mỗi lần push.

## Kiến trúc

```mermaid
flowchart LR
    SRC["Extract hằng tháng<br/>8 file CSV"] --> BR[("Bronze<br/>chuỗi thô + metadata batch")]
    BR --> DQ{"20 quy tắc theo dòng<br/>error / warn"}
    DQ -- error --> QT[("Quarantine<br/>dòng lỗi + quy tắc vi phạm")]
    DQ -- valid --> SV[("Silver<br/>8 bảng đã ép kiểu, MERGE theo khóa nghiệp vụ")]
    SV --> DIM[("Dimension<br/>customer = SCD2")]
    SV --> FCT[("fact_orders / fact_order_items<br/>phân vùng theo tháng, MERGE")]
    DIM --> FCT
    FCT --> MT[("Mart<br/>theo tháng: replaceWhere · toàn kỳ: dựng lại")]
    FCT --> IC{"14 kiểm tra toàn vẹn"}
    IC --> OPS[("ops: pipeline_runs, dq_results")]
    MT --> DB["Streamlit"]
    MT --> MG["MongoDB"]
    FCT --> TS["Thrift Server<br/>Power BI / JDBC"]
    AF(["Airflow<br/>hằng tháng, catchup"]) -.-> SRC
```

<details>
<summary>Star schema</summary>

```mermaid
erDiagram
    fact_orders }o--|| dim_customer : "customer_key (phiên bản hiệu lực vào ngày đặt)"
    fact_orders }o--|| dim_date : date_key
    fact_order_items }o--|| fact_orders : order_id
    fact_order_items }o--|| dim_product : product_key
    fact_order_items }o--|| dim_seller : seller_key
    fact_order_items }o--|| dim_customer : customer_key
    fact_order_items }o--|| dim_date : date_key

    fact_orders {
        string order_id PK
        date order_month "partition"
        string order_status
        double items_value
        double freight_value
        double payment_value
        double delivery_days
        double delay_days
        boolean is_late
        double review_score
    }
    fact_order_items {
        string order_id PK
        int order_item_id PK
        date order_month "partition"
        double price
        double freight_value
    }
    dim_customer {
        bigint customer_key PK
        string customer_unique_id
        string zip_prefix
        string city
        string state
        date valid_from
        date valid_to
        boolean is_current
    }
    dim_product {
        bigint product_key PK
        string product_id
        string category
    }
    dim_seller {
        bigint seller_key PK
        string seller_id
        string state
    }
    dim_date {
        int date_key PK
        date full_date
    }
```

</details>

Các lựa chọn thiết kế được giải thích trong [docs/design-decisions.md](docs/design-decisions.md) (tiếng Anh).

## Kết quả

**Tăng dần so với dựng lại toàn bộ** (`scripts/benchmark.py`, cùng mã nguồn và dữ liệu, Spark chế độ local, 4 vCPU):

- Qua 10 lần nạp hằng tháng, Gold tăng dần **ghi ít hơn 92% số dòng fact** (139.794 so với 1.728.699); extract cuối cập nhật 7 đơn và ghi đúng 7 dòng thay vì 212.091.
- Ở quy mô 100 nghìn đơn, cách này không nhanh hơn (khoảng 40 giây so với 35 giây cho Gold mỗi batch) vì chi phí cố định của Spark cho mỗi truy vấn chiếm phần lớn. Chi phí dựng lại toàn bộ tăng theo kích thước bảng, còn chi phí tăng dần theo kích thước batch.

<details>
<summary>Số liệu từng batch</summary>

| Batch | Số đơn bị ảnh hưởng | Số tháng bị ảnh hưởng | Dòng fact phải ghi, full | Dòng fact phải ghi, incremental | Thời gian Gold, full | Thời gian Gold, incremental |
|---|---|---|---|---|---|---|
| 2017_12 | 45,430 | 15 | 96,664 | 96,664 | 35 s | 39 s |
| 2018_01 | 9,896 | 4 | 112,141 | 18,103 | 26 s | 37 s |
| 2018_02 | 10,119 | 6 | 126,541 | 17,791 | 30 s | 39 s |
| 2018_03 | 11,321 | 5 | 141,969 | 19,536 | 32 s | 40 s |
| 2018_04 | 10,928 | 6 | 156,883 | 18,903 | 33 s | 41 s |
| 2018_05 | 10,114 | 6 | 171,681 | 18,037 | 36 s | 40 s |
| 2018_06 | 8,705 | 5 | 184,926 | 15,782 | 34 s | 42 s |
| 2018_07 | 8,178 | 6 | 198,310 | 15,259 | 36 s | 39 s |
| 2018_08 | 9,070 | 5 | 212,070 | 16,303 | 36 s | 40 s |
| 2018_09 | 72 | 5 | 212,087 | 73 | 35 s | 41 s |
| 2018_10 | 7 | 4 | 212,091 | 7 | 48 s | 44 s |

</details>

**Phát hiện từ dữ liệu:**

- Đơn giao trễ từ 8 ngày trở lên chỉ đạt trung bình **1,7 sao** (79% đánh giá 1–2 sao), so với 4,3 sao cho đơn giao sớm một tuần.
- Giao trễ khác nhau theo vùng: 4,5% ở São Paulo, 12,1% ở Rio de Janeiro, 21,4% ở Alagoas.
- 96.096 khách đặt 99.441 đơn; chỉ 3% từng đặt lại lần hai.

## Công nghệ

| Mảng | Công cụ |
|---|---|
| Xử lý | PySpark 3.5, Delta Lake 3.2 (MERGE, deletion vectors, time travel, OPTIMIZE / Z-order) |
| Điều phối | Apache Airflow 2.10 |
| Phục vụ | Streamlit + delta-rs, MongoDB, Spark Thrift Server (JDBC/ODBC cho công cụ BI) |
| Chất lượng | pytest, ruff, GitHub Actions |
| Đóng gói | Docker Compose |

## Chạy thử

### Docker

```bash
docker compose up --build                                  # nạp mọi tháng, dashboard ở http://localhost:8501
docker compose --profile airflow up --build airflow mongo  # nạp như trên do Airflow lập lịch, UI ở http://localhost:8080
```

### Máy cục bộ

Cần Python 3.10 hoặc 3.11 và Java 17 trở lên.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
make install
make demo          # tải Olist (~64 MB), cắt thành extract hằng tháng, nạp theo thứ tự
make dashboard     # http://localhost:8501
make test
```

Một số lệnh hữu ích:

| Lệnh | Mục đích |
|---|---|
| `python -m lakehouse run --batch DIR [DIR ...]` | Nạp các extract theo thứ tự (`--full-refresh`, `--force`) |
| `python -m lakehouse history --table fact_orders` | Transaction log Delta kèm số liệu `MERGE` |
| `python -m lakehouse time-travel --table silver_orders --version 0` | So sánh một phiên bản cũ của bảng với bản mới nhất |
| `python -m lakehouse optimize [--vacuum]` | Gộp file nhỏ và Z-order bảng fact |
| `python -m lakehouse export-mongo` | Đẩy các mart sang MongoDB |

Cấu hình nằm trong `config/local.yaml`; `gold.mode: full` chuyển sang dựng lại toàn bộ.

## Điều phối

![Airflow](docs/images/airflow.gif)

DAG chạy hằng tháng từ tháng 1/2018 với `catchup=True` và mỗi lúc một lần chạy, nên các tháng được áp dụng đúng thứ tự:
`wait_for_extract` → `is_first_run` → `load_initial_extract` (chỉ tháng đầu) → `load_month` → `publish_to_mongodb` + `optimize_facts`.
Mỗi task retry hai lần; xóa trạng thái và chạy lại bất kỳ tháng nào đều an toàn.

## Cấu trúc dự án

```
├── airflow/                 # DAG và image Airflow
├── config/                  # Cấu hình YAML (local, HDFS)
├── dashboard/               # App Streamlit + bản dữ liệu cho demo trực tuyến
├── docs/                    # Quyết định thiết kế, hình ảnh
├── scripts/                 # Tải và tái hiện dữ liệu Olist, benchmark, Thrift Server
├── src/lakehouse/
│   ├── bronze.py            # Nạp dữ liệu kèm metadata batch
│   ├── silver.py            # Ép kiểu, khử trùng lặp, khóa nghiệp vụ
│   ├── quality.py           # Quy tắc dòng, quarantine, kiểm tra toàn vẹn
│   ├── gold/                # Dimension (SCD2), fact, mart, RFM và cohort
│   ├── pipeline.py          # Điều phối lần chạy, idempotency, log
│   └── cli.py
└── tests/
```

## Giới hạn

- Chạy trên một máy (Spark chế độ local); `config/hdfs.yaml` trỏ cùng mã nguồn sang HDFS.
- Các mart toàn kỳ (RFM, cohort, người bán) vẫn được dựng lại mỗi lần nạp.
- Extract hằng tháng được tái hiện từ một snapshot nên không có các trạng thái trung gian của đơn hàng.

## Dữ liệu

Olist Brazilian E-commerce Public Dataset ([olist/work-at-olist-data](https://github.com/olist/work-at-olist-data)), phát hành theo giấy phép [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). Dữ liệu được tải khi chạy; `dashboard/snapshot` chỉ giữ bản sao 3 MB của các mart Gold và log chạy để phục vụ demo trực tuyến.

## Giấy phép

Mã nguồn: [MIT](LICENSE).
