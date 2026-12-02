# Global E-commerce Lakehouse

[English](README.md) | **Tiếng Việt**

Pipeline dữ liệu dạng batch, chuyển các file đơn hàng e-commerce thô thành một lakehouse sẵn sàng cho phân tích, xây dựng bằng PySpark và Delta Lake. Các file mới hằng tháng được nạp **tăng dần (incremental)**: đơn hàng được upsert bằng `MERGE`, lịch sử khách hàng được lưu theo **SCD Type 2**, còn dòng không hợp lệ được chuyển vào bảng **quarantine** thay vì làm hỏng cả lần chạy. Mỗi lần chạy đều idempotent, được ghi log và phải qua bước kiểm tra trước khi được tính là thành công.

Tầng Gold cung cấp star schema, 13 bảng mart nghiệp vụ (gồm phân khúc RFM và cohort retention), dashboard Streamlit, các collection MongoDB và endpoint Spark Thrift Server cho công cụ BI.

## Kiến trúc

```mermaid
flowchart LR
    SRC["File CSV<br/>nạp lần đầu + batch hằng tháng"] --> BR[("Bronze<br/>dữ liệu thô + metadata batch")]
    BR --> DQ{"Quy tắc chất lượng<br/>theo dòng"}
    DQ -- không hợp lệ --> QT[("Quarantine<br/>kèm lý do lỗi")]
    DQ -- hợp lệ --> SV[("Silver orders<br/>MERGE theo Order_ID")]
    SV --> ST[("Gold star schema<br/>fact_sales + 7 dimension<br/>dim_customer = SCD2")]
    SV --> MT[("Gold marts<br/>doanh số · RFM · cohort")]
    ST --> IC{"Kiểm tra toàn vẹn"}
    MT --> DB["Dashboard Streamlit"]
    MT --> MG["MongoDB"]
    ST --> TS["Spark Thrift Server<br/>Power BI / JDBC"]
    IC --> OPS[("ops: pipeline_runs, dq_results")]
```

| Tầng | Bảng | Cách ghi |
|---|---|---|
| Bronze | `bronze/orders` | Append. Giữ mọi cột dạng chuỗi, thêm `_batch_id`, `_source_file`, `_ingested_at` |
| Silver | `silver/orders`, `silver/orders_quarantine` | Ép kiểu, làm giàu dữ liệu, `MERGE` theo `Order_ID`; dòng lỗi được append vào quarantine |
| Gold | `fact_sales`, `dim_customer` | `MERGE` (fact theo `Order_ID`, customer theo SCD Type 2) |
| Gold | `dim_product`, `dim_location`, `dim_payment`, `dim_shipping`, `dim_order_status`, `dim_date`, 13 bảng `mart_*` | Dựng lại từ Silver mỗi lần chạy |
| Ops | `pipeline_runs`, `dq_results` | Append, mỗi lần chạy / mỗi phép kiểm tra một dòng |

## Điểm nổi bật

- **Nạp tăng dần.** Mỗi file nguồn là một batch. Silver và `fact_sales` được cập nhật bằng Delta `MERGE`, nên khi trạng thái đơn thay đổi muộn (ví dụ *Processing → Delivered*) thì đơn cũ được cập nhật thay vì bị nhân đôi.
- **Dimension khách hàng SCD Type 2.** Mỗi lần `Customer_Segment` thay đổi sẽ tạo một phiên bản mới có `valid_from` / `valid_to` / `is_current`, thực hiện trong một lệnh `MERGE` duy nhất. Bảng fact dùng phép join theo thời điểm (point-in-time), nên mỗi đơn hàng gắn với phiên bản khách hàng còn hiệu lực vào ngày đặt hàng.
- **Chất lượng dữ liệu và quarantine.** Mười quy tắc khai báo theo dòng (null, khoảng giá trị, trạng thái hợp lệ, `revenue = price × qty × (1 − discount)`). Dòng lỗi được ghi vào quarantine kèm danh sách quy tắc bị vi phạm. Sau mỗi lần chạy có mười một phép kiểm tra toàn vẹn trên star schema, gồm số dòng fact khớp Silver, khóa duy nhất, khóa ngoại mồ côi và mỗi khách hàng chỉ có một phiên bản hiện hành. Một phép kiểm tra thất bại sẽ làm lần chạy thất bại.
- **Idempotent và dễ theo dõi.** Batch đã chạy thành công sẽ được bỏ qua. Mỗi lần chạy được ghi vào `pipeline_runs` (số dòng vào / merge / quarantine, thời gian, trạng thái, lỗi).
- **Surrogate key ổn định.** Khóa dimension là `xxhash64` của khóa tự nhiên, không đổi giữa các lần chạy, nên fact có thể merge mà không phải sinh lại khóa.
- **Tính năng Delta Lake.** Schema enforcement, lịch sử giao dịch và time travel đều dùng được qua CLI (`history`, `time-travel`).
- **Phân tích khách hàng.** Điểm RFM (1–5, theo phân vị) ánh xạ vào bảy phân khúc, cùng cohort retention theo tháng.
- **Tái lập được.** Docker Compose chạy toàn bộ demo cùng MongoDB và dashboard; GitHub Actions chạy lint, 12 test và demo end-to-end ở mỗi lần push.

## Dashboard

| Doanh số | Khách hàng | Pipeline & chất lượng dữ liệu |
|---|---|---|
| ![Sales](docs/images/dashboard_1.png) | ![Customers](docs/images/dashboard_2.png) | ![Ops](docs/images/dashboard_3.png) |

## Chạy nhanh

### Docker (khuyến nghị)

```bash
docker compose up --build
```

Lệnh này nạp dữ liệu ban đầu, sinh hai batch tháng 1 và tháng 2/2025, xử lý tăng dần rồi đẩy các mart sang MongoDB. Sau đó mở dashboard tại http://localhost:8501.

### Chạy trên máy

Cần Python 3.10 hoặc 3.11 và Java 17 trở lên.

```bash
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
make install
make demo          # nạp ban đầu -> sinh 2 batch -> nạp tăng dần
make dashboard     # http://localhost:8501
make test
```

Không dùng `make`:

```bash
python -m lakehouse run --full-refresh --input data/raw/EcommerceSalesDataset.csv
python scripts/generate_batch.py --month 2025-01
python -m lakehouse run --input data/incoming/orders_2025_01.csv
```

Kết quả mẫu:

```
[initial] EcommerceSalesDataset: 10000 landed, 10000 merged, 0 quarantined, silver now 10000 orders
[incremental] orders_2025_01: 285 landed, 280 merged, 5 quarantined, silver now 10250 orders
[incremental] orders_2025_02: 285 landed, 280 merged, 5 quarantined, silver now 10500 orders
```

## CLI

| Lệnh | Mục đích |
|---|---|
| `python -m lakehouse run --input FILE [FILE ...]` | Xử lý các file theo thứ tự. Tùy chọn: `--full-refresh`, `--force`, `--batch-id` |
| `python -m lakehouse history --table silver_orders` | Xem transaction log của Delta (`WRITE`, `MERGE`, số dòng) |
| `python -m lakehouse time-travel --table silver_orders --version 0` | So sánh một phiên bản cũ với phiên bản mới nhất |
| `python -m lakehouse export-mongo` | Đẩy các bảng Gold mart sang MongoDB |
| `python scripts/start_thrift_server.py` | Phục vụ các bảng Gold qua JDBC/ODBC |

Cấu hình nằm trong `config/local.yaml`. `config/hdfs.yaml` ghi dữ liệu lên HDFS và đăng ký các bảng Gold vào Hive metastore cho Thrift Server. Các biến môi trường `LAKEHOUSE_BASE_PATH`, `MONGO_URI`, `MONGO_ENABLED` sẽ ghi đè giá trị trong file.

## Bộ sinh batch

`scripts/generate_batch.py` mô phỏng dữ liệu nguồn của một tháng mới để kiểm tra mọi nhánh của pipeline:

| Nội dung | Phần được kiểm tra |
|---|---|
| ~250 đơn mới, 70% từ khách hàng cũ | Silver `MERGE` (insert), fact `MERGE` |
| Một số khách hàng cũ được nâng hạng | SCD Type 2 |
| 30 đơn *Processing* cũ được cập nhật trạng thái cuối | Silver `MERGE` (update) |
| 5 dòng lỗi (số lượng âm, ngày sai, trạng thái lạ, doanh thu sai, thiếu khách hàng) | Quy tắc chất lượng và quarantine |

## Cấu trúc dự án

```
├── config/                  # Cấu hình YAML (local, HDFS)
├── data/raw/                # Bộ dữ liệu nguồn (10.000 đơn, 2021-2024)
├── src/lakehouse/
│   ├── bronze.py            # Ingest kèm metadata batch
│   ├── silver.py            # Ép kiểu, làm sạch, làm giàu dữ liệu
│   ├── quality.py           # Quy tắc theo dòng, quarantine, kiểm tra toàn vẹn Gold
│   ├── gold/
│   │   ├── dimensions.py    # Dimension + MERGE SCD Type 2 cho khách hàng
│   │   ├── facts.py         # Dựng fact theo thời điểm + MERGE
│   │   ├── marts.py         # Các mart nghiệp vụ
│   │   └── customer_analytics.py  # RFM và cohort retention
│   ├── pipeline.py          # Điều phối, idempotency, log lần chạy
│   ├── mongo_export.py
│   └── cli.py
├── scripts/                 # Bộ sinh batch, khởi động Thrift Server
├── dashboard/app.py         # Streamlit (đọc Delta bằng delta-rs, không cần Spark)
├── tests/                   # pytest: biến đổi, quy tắc, SCD2, phân tích, end-to-end
├── Dockerfile, docker-compose.yml, Makefile
└── .github/workflows/ci.yml
```

## Dữ liệu

`data/raw/EcommerceSalesDataset.csv` là bộ dữ liệu mô phỏng gồm 10.000 đơn hàng (01/2021 đến 12/2024), trải trên 4 khu vực, 18 quốc gia, 70 sản phẩm và 5.348 khách hàng, với 26 cột về khách hàng, sản phẩm, giá, vận chuyển, thanh toán và trạng thái đơn.

## Giấy phép

[MIT](LICENSE)
