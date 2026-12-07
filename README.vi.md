# Olist E-commerce Lakehouse

[![CI](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11-blue)
![Spark](https://img.shields.io/badge/Apache%20Spark-3.5-E25A1C)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD4)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE)

[English](README.md) | **Tiếng Việt**

Lakehouse nạp tăng dần cho [bộ dữ liệu thương mại điện tử Olist](https://github.com/olist/work-at-olist-data) (khoảng 100 nghìn đơn hàng thật, 8 bảng nguồn, 2016–2018), xây dựng bằng PySpark và Delta Lake, lập lịch bằng Airflow.

## Bài toán

Dữ liệu Olist nằm rải rác ở 8 bảng và có đủ các vấn đề của nguồn thật: mỗi đơn hàng sinh ra một customer id mới, trạng thái đơn còn thay đổi nhiều tuần sau khi đặt, đánh giá đến sau khi giao, vài trăm dòng vi phạm quy tắc nghiệp vụ, một số danh mục không có tên tiếng Anh. Nạp một lần thì dễ. Giữ cho mô hình phân tích luôn đúng khi extract hằng tháng liên tục đổ về mới là công việc thực sự.

## Pipeline làm gì

- Tái hiện snapshot thành **11 extract hằng tháng** (một lần nạp lịch sử + 10 tháng), gồm cả cập nhật trạng thái của đơn cũ và đánh giá đến muộn ([lý do và cách làm](docs/design-decisions.md#replaying-a-snapshot-as-monthly-extracts)).
- Nạp từng extract qua các bảng Delta **Bronze → Silver → Gold** bằng `MERGE`, nên bản cập nhật thay thế dòng cũ thay vì nhân đôi.
- Kiểm tra mọi dòng theo **20 quy tắc** với hai mức độ: `error` đưa dòng vào bảng quarantine kèm lý do, `warn` chỉ được đếm.
- Mô hình **star schema** với hai bảng fact ở hai mức chi tiết và dimension khách hàng **SCD Type 2** theo dõi khách hàng qua các địa chỉ.
- Tính lại Gold **tăng dần**: chỉ các đơn hàng và các tháng mà batch chạm tới, dùng deletion vectors để `MERGE` chỉ ghi các dòng thay đổi.
- Chạy **14 kiểm tra toàn vẹn** sau mỗi lần nạp (số dòng khớp Silver, khóa duy nhất, khóa ngoại mồ côi, tính hợp lệ của SCD2, đối soát thanh toán). Lỗi mức `error` làm lần chạy thất bại.
- **Idempotent**: batch đã nạp sẽ được bỏ qua, nên Airflow có thể retry và backfill an toàn.

## Kết quả

**Tăng dần và dựng lại toàn bộ.** `scripts/benchmark.py` nạp cả 11 extract hai lần với cùng mã nguồn và dữ liệu, chỉ khác `gold.mode`. Spark chế độ local, 4 vCPU.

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

- Qua 10 lần nạp hằng tháng, Gold tăng dần **ghi ít hơn 92% số dòng fact** (139.794 so với 1.728.699). Extract cuối chỉ cập nhật 7 đơn và ghi đúng 7 dòng thay vì 212.091.
- **Ở kích thước này nó không nhanh hơn**: khoảng 40 giây cho Gold mỗi batch so với 35 giây khi dựng lại toàn bộ. Gold mất cùng thời gian cho 7 đơn và cho 10.000 đơn, nên thời gian chủ yếu là chi phí cố định của Spark cho mỗi truy vấn chứ không phải do dữ liệu; `MERGE` với deletion vectors còn thêm việc mà ghi đè thông thường không phải làm.
- Chi phí dựng lại toàn bộ tăng theo kích thước bảng (số dòng phải ghi tăng mỗi tháng ở bảng trên), còn chi phí tăng dần chỉ phụ thuộc vào kích thước batch.

**Phát hiện từ dữ liệu** (từ các mart Gold):

- **Giao trễ là nguyên nhân chính của đánh giá xấu.** Đơn giao sớm hơn dự kiến từ 7 ngày trở lên đạt trung bình 4,31 sao, 9% đánh giá 1–2 sao; đơn trễ từ 8 ngày trở lên chỉ đạt 1,70 sao, 79% đánh giá 1–2 sao.
- **Giao hàng là vấn đề theo vùng.** Tỷ lệ giao trễ chung là 6,8%: São Paulo 4,5%, Rio de Janeiro 12,1%, Alagoas 21,4%, nơi thời gian giao trung vị là 22 ngày so với 7 ngày ở São Paulo.
- **Gần như không ai quay lại.** 99.441 đơn đến từ 96.096 khách; chỉ 0,45% khách của một cohort đặt tiếp vào tháng sau. Khách mua lặp lại chiếm 3% số khách và 6% doanh thu, nên mart RFM chấm điểm tần suất theo số đơn lặp lại thực tế và chia khách mua một lần theo giá trị giỏ hàng và độ gần đây.
- **Nguồn phần lớn sạch, nhưng không hoàn toàn.** Không dòng nào vi phạm quy tắc mức `error`, nhưng 610 sản phẩm không có danh mục, 312 đơn có tổng thanh toán lệch quá 1 BRL so với tiền hàng + phí vận chuyển, và 8 đơn ở trạng thái `delivered` nhưng không có ngày giao. Các dòng này được giữ lại và đếm trong `ops/dq_results`.
- **Khách hàng có chuyển địa chỉ.** 223 khách đặt hàng từ nhiều địa chỉ, nên `dim_customer` có 96.326 phiên bản cho 96.096 khách.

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

### Star schema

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

Các lựa chọn thiết kế (hai mức chi tiết fact, SCD2 theo địa chỉ, hash key, Gold tăng dần, mức độ quy tắc) được giải thích trong [docs/design-decisions.md](docs/design-decisions.md) (tiếng Anh).

## Dashboard

| Doanh số | Giao hàng & đánh giá | Khách hàng | Pipeline & chất lượng dữ liệu |
|---|---|---|---|
| ![Sales](docs/images/dashboard_1.png) | ![Delivery](docs/images/dashboard_2.png) | ![Customers](docs/images/dashboard_3.png) | ![Ops](docs/images/dashboard_4.png) |

## Chạy thử

### Docker

```bash
docker compose up --build                                  # nạp mọi tháng, dashboard ở :8501
docker compose --profile airflow up --build airflow mongo  # nạp như trên, do Airflow lập lịch, UI ở :8080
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

Nạp từng tháng:

```bash
python scripts/prepare_olist.py
python -m lakehouse run --batch data/batches/2017_12        # nạp lịch sử
python -m lakehouse run --batch data/batches/2018_01        # nạp tăng dần
python -m lakehouse time-travel --table silver_orders --version 0
```

## Điều phối

`airflow/dags/olist_lakehouse.py` chạy hằng tháng từ tháng 1/2018 với `catchup=True` và `max_active_runs=1`, nên Airflow backfill lần lượt từng tháng đúng như lịch chạy thật:

`wait_for_extract` (file sensor) → `is_first_run` → `load_initial_extract` → `load_month` → `publish_to_mongodb` + `optimize_facts`

Mỗi task retry hai lần. Vì batch idempotent nên xóa trạng thái và chạy lại bất kỳ tháng nào đều an toàn.

## CLI

| Lệnh | Mục đích |
|---|---|
| `python -m lakehouse run --batch DIR [DIR ...]` | Nạp các extract theo thứ tự. `--full-refresh`, `--force` |
| `python -m lakehouse history --table fact_orders` | Transaction log Delta kèm số liệu `MERGE` |
| `python -m lakehouse time-travel --table silver_orders --version 0` | So sánh một phiên bản cũ với bản mới nhất |
| `python -m lakehouse optimize [--vacuum]` | Gộp file nhỏ và Z-order bảng fact |
| `python -m lakehouse export-mongo` | Đẩy các mart sang MongoDB |
| `python scripts/start_thrift_server.py` | Mở bảng Gold qua JDBC/ODBC (Power BI) |

Cấu hình nằm trong `config/local.yaml`; `gold.mode: full` chuyển sang dựng lại toàn bộ. Biến môi trường `LAKEHOUSE_BASE_PATH`, `GOLD_MODE`, `MONGO_URI`, `MONGO_ENABLED` ghi đè file cấu hình.

## Kiểm thử

16 test bao phủ ép kiểu, quarantine và mức độ quy tắc, SCD2 (khởi tạo, merge, chạy lại), chỉ số fact và join theo thời điểm, RFM và cohort, việc tái hiện snapshot, và chạy end-to-end. Một test nạp cùng các batch ở chế độ incremental và full rồi khẳng định mọi bảng Gold giống hệt nhau. CI chạy lint, test và nạp dữ liệu thật ở mỗi lần push.

## Giới hạn và hướng phát triển

- **Quy mô.** 100 nghìn đơn vừa với một laptop, và ở kích thước này chi phí cố định của Spark cho mỗi truy vấn chiếm phần lớn thời gian chạy. Thiết kế tăng dần có lợi rõ nhất ở lượng dữ liệu phải ghi lại (xem benchmark) hơn là ở số giây; khoảng cách thời gian sẽ lớn dần theo dữ liệu.
- **Chưa phải mọi thứ đều tăng dần.** Các mart toàn kỳ (tổng quan, người bán, RFM, cohort) và các kiểm tra toàn vẹn vẫn đọc toàn bộ fact mỗi lần chạy. Bước tiếp theo: chỉ cập nhật chúng từ các khách hàng và tháng bị ảnh hưởng.
- **Tái hiện, không phải nguồn trực tiếp.** Extract hằng tháng được dựng lại từ một snapshot, nên lịch sử một đơn hàng chỉ có những trạng thái snapshot còn giữ (không có trạng thái trung gian, không có dòng bị xóa).
- **Một máy.** Chạy Spark ở chế độ local. `config/hdfs.yaml` trỏ cùng mã nguồn sang HDFS; phần dựng cluster không nằm trong repository này.

## Cấu trúc dự án

```
├── airflow/                 # DAG + image Airflow
├── config/                  # Cấu hình YAML (local, HDFS)
├── dashboard/app.py         # Streamlit, đọc Delta bằng delta-rs (không cần Spark)
├── docs/                    # Quyết định thiết kế, ảnh chụp
├── scripts/
│   ├── benchmark.py         # So sánh Gold tăng dần và dựng lại toàn bộ
│   ├── prepare_olist.py     # Tải dữ liệu + tái hiện extract hằng tháng
│   └── start_thrift_server.py
├── src/lakehouse/
│   ├── bronze.py            # Nạp dữ liệu kèm metadata batch
│   ├── silver.py            # Ép kiểu, khử trùng lặp, khóa nghiệp vụ
│   ├── quality.py           # Quy tắc dòng, quarantine, kiểm tra toàn vẹn Gold
│   ├── gold/
│   │   ├── dimensions.py    # Sản phẩm, người bán, ngày, khách hàng SCD2
│   │   ├── facts.py         # fact_orders, fact_order_items
│   │   ├── marts.py         # Mart theo tháng (tăng dần) và toàn kỳ
│   │   └── customer_analytics.py
│   ├── pipeline.py          # Điều phối lần chạy, idempotency, log
│   └── cli.py
└── tests/
```

## Dữ liệu

Olist Brazilian E-commerce Public Dataset, tải từ [olist/work-at-olist-data](https://github.com/olist/work-at-olist-data). Olist phát hành dữ liệu theo giấy phép [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/); dữ liệu được tải khi chạy và không lưu trong repository này.

## Giấy phép

Mã nguồn: [MIT](LICENSE).
