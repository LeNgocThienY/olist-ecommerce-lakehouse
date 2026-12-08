# Olist E-commerce Lakehouse

[![CI](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE)

Pipeline batch nạp các extract hằng tháng của [bộ dữ liệu thương mại điện tử Olist](https://github.com/olist/work-at-olist-data) (khoảng 100 nghìn đơn hàng thật, 8 bảng) vào lakehouse Delta Lake bằng PySpark, kiểm tra chất lượng dữ liệu và chạy theo lịch hằng tháng bằng Airflow.

[English](README.md) · **Tiếng Việt** · **[Dashboard trực tuyến](https://olist-lakehouse-demo.streamlit.app)**

![Dashboard](.github/assets/dashboard.gif)

## Tổng quan

**Bài toán.** Trạng thái đơn hàng Olist còn thay đổi nhiều tuần, đánh giá đến muộn, mỗi đơn sinh một customer id mới và một số dòng vi phạm quy tắc nghiệp vụ. Nạp một lần thì dễ; giữ mô hình phân tích luôn đúng khi dữ liệu tháng mới liên tục đổ về mới là bài toán thật.

**Giải pháp.** Mỗi extract hằng tháng đi qua các bảng Delta Bronze → Silver → Gold bằng `MERGE`: đơn thay đổi được cập nhật, dòng lỗi được tách riêng kèm lý do, Gold chỉ tính lại phần thay đổi, và mỗi lần nạp phải qua kiểm tra mới được tính là thành công.

## Kết quả chính

- **Ghi ít hơn 92% số dòng** mỗi lần nạp so với dựng lại toàn bộ (tháng cuối ghi 7 dòng thay vì 212.091), có test chứng minh hai cách cho ra bảng giống hệt nhau
- **11 lần nạp, 99.441 đơn hàng, không lần nạp nào lỗi**: 20 quy tắc theo dòng và 14 kiểm tra toàn vẹn ở mỗi lần nạp, lịch sử khách hàng SCD Type 2
- **Airflow backfill 10 tháng** không task nào lỗi; chạy lại một tháng vẫn an toàn (nạp idempotent)
- **Phát hiện:** đơn giao trễ từ 8 ngày trở lên chỉ đạt **1,7 sao**, so với 4,3 sao cho đơn giao sớm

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

## Chạy nhanh

```bash
git clone https://github.com/LeNgocThienY/global-ecommerce-lakehouse.git
cd global-ecommerce-lakehouse
docker compose up --build        # nạp mọi tháng (~15 phút), dashboard ở http://localhost:8501
```

## Chi tiết

<details>
<summary><b>Bài toán chi tiết</b></summary>

Olist là một sàn thương mại điện tử của Brazil. Bộ dữ liệu công khai của Olist có khoảng 100 nghìn đơn hàng thật (2016–2018), nằm ở 8 bảng: đơn hàng, dòng hàng, khách hàng, thanh toán, đánh giá, sản phẩm, người bán và bảng dịch tên danh mục.

Dữ liệu có đủ các vấn đề của một nguồn thật:
- trạng thái đơn hàng còn thay đổi nhiều tuần sau khi đặt, đánh giá đến sau khi giao;
- mỗi đơn sinh ra một customer id mới, nên cùng một người xuất hiện dưới nhiều id;
- một số dòng vi phạm quy tắc nghiệp vụ (thiếu danh mục, tổng thanh toán không khớp, đơn đã giao nhưng không có ngày giao).

Mục tiêu là một pipeline nạp dữ liệu mới mỗi tháng mà vẫn giữ mô hình phân tích luôn đúng:
1. nạp mỗi extract hằng tháng theo kiểu **tăng dần**, cập nhật đơn đã thay đổi thay vì nhân đôi;
2. **kiểm tra** từng dòng và tách riêng dòng lỗi kèm lý do;
3. mô hình hóa dữ liệu thành **star schema** có lưu lịch sử khách hàng;
4. **lập lịch** các lần nạp hằng tháng và cho phép chạy lại an toàn;
5. **phục vụ** kết quả cho dashboard, MongoDB và công cụ BI.

</details>

<details>
<summary><b>Các tầng dữ liệu</b></summary>

| Tầng | Nội dung | Cách ghi |
|---|---|---|
| Bronze | Dòng thô của từng extract dạng chuỗi, thêm `_batch_id`, `_source_file`, `_ingested_at` | Append, phân vùng theo batch |
| Silver | 8 bảng đã ép kiểu và khử trùng lặp; dòng vi phạm quy tắc mức error vào `silver/_quarantine` | `MERGE` theo khóa nghiệp vụ |
| Gold | `fact_orders`, `fact_order_items`, `dim_customer` (SCD2), `dim_product`, `dim_seller`, `dim_date`, 9 mart | Fact: `MERGE` trên các tháng bị ảnh hưởng; mart theo tháng: `replaceWhere`; mart toàn kỳ: dựng lại |
| Ops | `pipeline_runs` (mỗi lần chạy một dòng, kèm thời gian) và `dq_results` (mỗi phép kiểm tra một dòng) | Append |

</details>

<details>
<summary><b>Star schema</b></summary>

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

<details>
<summary><b>Benchmark: tăng dần và dựng lại toàn bộ</b></summary>

Cùng mã nguồn và dữ liệu, chỉ khác `gold.mode` (Spark chế độ local, 4 vCPU). Cách tăng dần ghi ít hơn 92% số dòng fact nhưng không nhanh hơn ở quy mô 100 nghìn đơn, vì chi phí cố định của Spark cho mỗi truy vấn chiếm phần lớn: chi phí dựng lại toàn bộ tăng theo kích thước bảng, còn chi phí tăng dần theo kích thước batch.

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

<details>
<summary><b>Phát hiện từ dữ liệu</b></summary>

- Đơn giao trễ từ 8 ngày trở lên chỉ đạt trung bình **1,7 sao** (79% đánh giá 1–2 sao), so với 4,3 sao cho đơn giao sớm một tuần.
- Giao trễ khác nhau theo vùng: 4,5% ở São Paulo, 12,1% ở Rio de Janeiro, 21,4% ở Alagoas.
- 96.096 khách đặt 99.441 đơn; chỉ 3% từng đặt lại lần hai.
- 610 sản phẩm không có danh mục và 312 đơn có tổng thanh toán lệch quá 1 BRL so với tiền hàng + phí vận chuyển; các dòng này được giữ lại và đánh dấu.

</details>

<details>
<summary><b>Cấu trúc dự án</b></summary>

| Đường dẫn | Chức năng |
|---|---|
| `src/lakehouse/config.py` | Đọc `config/*.yaml` và biến môi trường; ánh xạ tên bảng sang đường dẫn lưu trữ |
| `src/lakehouse/spark.py` | Tạo Spark session có bật Delta Lake |
| `src/lakehouse/delta_io.py` | Hàm tiện ích đọc, ghi đè, append và `MERGE` bảng Delta |
| `src/lakehouse/bronze.py` | Đọc 8 file CSV của một extract dạng chuỗi và append kèm metadata batch |
| `src/lakehouse/silver.py` | Ép kiểu, làm sạch, khử trùng lặp từng bảng; định nghĩa khóa nghiệp vụ |
| `src/lakehouse/quality.py` | 20 quy tắc theo dòng (error / warn), quarantine, 14 kiểm tra toàn vẹn tầng Gold |
| `src/lakehouse/gold/dimensions.py` | Dimension sản phẩm, người bán, ngày; dimension khách hàng SCD Type 2 |
| `src/lakehouse/gold/facts.py` | `fact_orders` và `fact_order_items`, chỉ MERGE các đơn và tháng bị ảnh hưởng |
| `src/lakehouse/gold/marts.py` | Mart theo tháng (cập nhật từng tháng) và mart toàn kỳ |
| `src/lakehouse/gold/customer_analytics.py` | Phân khúc RFM và tỷ lệ quay lại theo cohort |
| `src/lakehouse/pipeline.py` | Chạy một batch qua mọi tầng; idempotency; ghi log lần chạy |
| `src/lakehouse/mongo_export.py` | Đẩy các mart sang MongoDB |
| `src/lakehouse/cli.py` | Dòng lệnh: `run`, `history`, `time-travel`, `optimize`, `export-mongo` |
| `scripts/prepare_olist.py` | Tải Olist và cắt thành các extract hằng tháng trong `data/batches/` |
| `scripts/demo.sh` | Chuẩn bị dữ liệu và nạp mọi extract (dùng trong Docker) |
| `scripts/benchmark.py` | Nạp mọi extract ở chế độ tăng dần và dựng lại toàn bộ rồi so sánh |
| `scripts/export_dashboard_snapshot.py` | Sao chép các mart Gold vào `dashboard/snapshot/` cho demo trực tuyến |
| `scripts/start_thrift_server.py` | Bật Spark Thrift Server cho công cụ BI (JDBC/ODBC) |
| `airflow/dags/olist_lakehouse.py` | DAG hằng tháng: chờ extract, nạp, đẩy sang MongoDB, tối ưu bảng |
| `airflow/Dockerfile` | Image Airflow có Java và pipeline cài sẵn |
| `dashboard/app.py` | Dashboard Streamlit (doanh số, giao hàng và đánh giá, khách hàng, pipeline và chất lượng dữ liệu) |
| `dashboard/snapshot/` | Bản sao 3 MB của các mart Gold, dùng khi chưa có lakehouse cục bộ |
| `config/local.yaml`, `config/hdfs.yaml` | Cấu hình chạy cục bộ và chạy trên HDFS có Hive metastore |
| `tests/` | 16 test pytest: ép kiểu và quy tắc chất lượng, SCD2, fact, RFM, tái hiện dữ liệu, chạy end-to-end |
| `Dockerfile`, `docker-compose.yml` | Container pipeline, dashboard, MongoDB và (tùy chọn) Airflow |
| `Makefile` | Lệnh tắt: `install`, `data`, `demo`, `dashboard`, `test`, `lint`, `benchmark` |

</details>

<details>
<summary><b>Hướng dẫn chạy từng phần</b></summary>

Có hai cách: **Docker** (không cần cài gì thêm) hoặc **Python cục bộ** (Python 3.10/3.11 và Java 17 trở lên).

#### 1. Chạy toàn bộ bằng Docker

```bash
git clone https://github.com/LeNgocThienY/global-ecommerce-lakehouse.git
cd global-ecommerce-lakehouse
docker compose up --build
```

Lệnh này tải dữ liệu, nạp cả 11 tháng (khoảng 15 phút), đẩy các mart sang MongoDB và bật dashboard ở http://localhost:8501. Dừng bằng `Ctrl+C`, rồi chạy `docker compose down`.

#### 2. Cài đặt cục bộ

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
make install                       # hoặc: pip install -r requirements.txt -e ".[dev]"
```

#### 3. Chuẩn bị dữ liệu

```bash
python scripts/prepare_olist.py    # tải Olist (~64 MB) vào data/raw/, tạo data/batches/2017_12 ... 2018_10
```

#### 4. Chạy pipeline

```bash
python -m lakehouse run --batch data/batches/2017_12    # nạp lịch sử
python -m lakehouse run --batch data/batches/2018_01    # nạp một tháng
python -m lakehouse run --batch data/batches/2018_*     # các tháng còn lại theo thứ tự; tháng đã nạp được bỏ qua (glob của bash; trên PowerShell liệt kê từng thư mục)
```

Mỗi lần chạy in ra số dòng nhận vào, số dòng MERGE, số dòng bị quarantine và thời gian từng tầng. Bảng được ghi vào `lakehouse/`. `--force` nạp lại một batch, `--full-refresh` bắt đầu từ bảng rỗng.

#### 5. Xem các bảng Delta

```bash
python -m lakehouse history --table fact_orders                    # mỗi lần nạp một phiên bản, kèm số liệu MERGE
python -m lakehouse time-travel --table silver_orders --version 0  # trạng thái đơn hàng lúc đầu so với hiện tại
python -m lakehouse optimize                                       # gộp file nhỏ và Z-order bảng fact
```

#### 6. Dashboard

```bash
streamlit run dashboard/app.py     # http://localhost:8501
```

Dashboard đọc `lakehouse/` nếu đã chạy pipeline, nếu chưa thì đọc bản snapshot trong `dashboard/snapshot/`. Bản trực tuyến: https://olist-lakehouse-demo.streamlit.app.

#### 7. MongoDB

```bash
docker compose up -d mongo                                  # hoặc MongoDB bất kỳ ở localhost:27017
python -m lakehouse export-mongo                            # ghi 9 collection vào database "ecommerce"
docker compose exec mongo mongosh ecommerce --eval "db.getCollectionNames()"
```

#### 8. Airflow

```bash
docker compose --profile airflow up --build airflow mongo
```

Mở http://localhost:8080 (user `admin`, mật khẩu in trong log ở dòng `Login with username: admin  password: ...`). DAG `olist_lakehouse_monthly` backfill từ tháng 1 đến tháng 10/2018, mỗi lần một tháng. Xóa thư mục `lakehouse/` trước nếu muốn xem nạp lại từ đầu.

#### 9. Kiểm thử và lint

```bash
make test     # pytest, khoảng 5 phút (Spark)
make lint     # ruff check + kiểm tra format
```

#### 10. Benchmark

```bash
make benchmark    # nạp toàn bộ hai lần (tăng dần và dựng lại), khoảng 30 phút, in ra bảng ở trên
```

#### 11. Công cụ BI (tùy chọn)

Khi có HDFS ở `localhost:9000`, chạy pipeline với `--config config/hdfs.yaml` (đăng ký các bảng Gold vào Hive metastore), sau đó chạy `python scripts/start_thrift_server.py` và kết nối Power BI hoặc DBeaver tới `localhost:10001`.

**Cấu hình** nằm trong `config/local.yaml`. `gold.mode: full` chuyển sang dựng lại toàn bộ; các biến môi trường `LAKEHOUSE_BASE_PATH`, `GOLD_MODE`, `MONGO_URI`, `MONGO_ENABLED` ghi đè file cấu hình.

</details>

<details>
<summary><b>Airflow</b></summary>

![Airflow](.github/assets/airflow.gif)

```bash
docker compose --profile airflow up --build airflow mongo
```

Mở http://localhost:8080 (user `admin`, mật khẩu in trong log ở dòng `Login with username: admin  password: ...`). DAG `olist_lakehouse_monthly` backfill từ tháng 1 đến tháng 10/2018, mỗi lần một tháng. Xóa thư mục `lakehouse/` trước nếu muốn xem nạp lại từ đầu.

</details>

<details>
<summary><b>Giới hạn</b></summary>

- Chạy trên một máy (Spark chế độ local).
- Các mart toàn kỳ (RFM, cohort, người bán) vẫn được dựng lại mỗi lần nạp.
- Extract hằng tháng được tái hiện từ một snapshot nên không có các trạng thái trung gian của đơn hàng.

</details>

## Công nghệ

PySpark 3.5 · Delta Lake 3.2 · Apache Airflow 2.10 · Streamlit · delta-rs · MongoDB · Docker Compose · pytest · ruff · GitHub Actions

## Dữ liệu và giấy phép

Olist Brazilian E-commerce Public Dataset ([olist/work-at-olist-data](https://github.com/olist/work-at-olist-data)), phát hành theo giấy phép [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/). Dữ liệu được tải khi chạy; `dashboard/snapshot` chỉ giữ bản sao 3 MB của các mart Gold và log chạy để phục vụ demo trực tuyến.

Mã nguồn: [MIT](LICENSE).
