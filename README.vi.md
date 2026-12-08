# Olist E-commerce Lakehouse

Pipeline xử lý theo lô, biến dữ liệu thô hằng tháng của một sàn thương mại điện tử Brazil (100 nghìn đơn hàng thật) thành star schema đã được kiểm thử, phục vụ phân tích doanh thu, giao hàng và khách hàng.

[![CI](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11-3776AB?logo=python&logoColor=white)
![Spark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-3.2-00ADD4)
![Airflow](https://img.shields.io/badge/Airflow-2.10-017CEE?logo=apacheairflow&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-7-47A248?logo=mongodb&logoColor=white)
![Streamlit](https://img.shields.io/badge/Streamlit-1.40-FF4B4B?logo=streamlit&logoColor=white)
![Docker](https://img.shields.io/badge/Docker_Compose-2496ED?logo=docker&logoColor=white)

[**Dashboard trực tuyến**](https://olist-lakehouse-demo.streamlit.app) · [English](README.md)

<img src=".github/assets/architecture.png" alt="Kiến trúc" width="100%">

## Mục lục

- [Bài toán](#bài-toán)
- [Kết quả](#kết-quả)
- [Mô hình dữ liệu](#mô-hình-dữ-liệu)
- [Quyết định thiết kế](#quyết-định-thiết-kế)
- [Chạy nhanh](#chạy-nhanh)
- [Cách chạy từng phần](#cách-chạy-từng-phần)
- [Kiểm thử](#kiểm-thử)
- [Cấu trúc dự án](#cấu-trúc-dự-án)
- [Hạn chế và hướng phát triển](#hạn-chế-và-hướng-phát-triển)

## Bài toán

[Olist](https://github.com/olist/work-at-olist-data) là một sàn thương mại điện tử Brazil. Bộ dữ liệu công khai của họ có khoảng 100 nghìn đơn hàng (2016–2018) trong 8 bảng. Ở đây dữ liệu được dựng lại thành **11 bản trích xuất hằng tháng**, giống cách một hệ thống nguồn gửi dữ liệu.

- **Nguồn:** 8 file CSV mỗi tháng (đơn hàng, sản phẩm trong đơn, thanh toán, đánh giá, khách hàng, sản phẩm, người bán, danh mục)
- **Người dùng dữ liệu:** dashboard doanh thu và giao hàng, nhà phân tích dùng SQL/BI, ứng dụng đọc MongoDB
- **Mục tiêu:** nạp mỗi tháng khi dữ liệu đến và giữ các bảng phân tích luôn đúng dù dữ liệu nguồn liên tục thay đổi

| Đặc điểm của dữ liệu nguồn | Cách pipeline xử lý |
|---|---|
| Đơn hàng đổi trạng thái trong nhiều tuần, đánh giá đến sau khi giao | Delta `MERGE` cập nhật đơn tại chỗ; Gold chỉ tính lại các đơn và tháng liên quan |
| Cùng một người nhận mã khách hàng mới ở mỗi đơn, và có thể đổi địa chỉ | Khách hàng định danh bằng `customer_unique_id`, lịch sử địa chỉ lưu theo SCD Type 2 |
| Một số dòng vi phạm quy tắc nghiệp vụ (thiếu danh mục, thanh toán không khớp) | 20 quy tắc: lỗi nặng đưa vào bảng quarantine kèm quy tắc bị vi phạm, cảnh báo được ghi log |

## Kết quả

**Pipeline**

| Pipeline làm được gì | Bằng chứng |
|---|---|
| Nạp đủ mọi bản trích xuất hằng tháng | 11 / 11 lần nạp thành công, 99.441 đơn |
| Chặn dữ liệu lỗi trước khi vào phân tích | 20 quy tắc trên mọi dòng; cảnh báo được ghi lại (ví dụ 610 sản phẩm thiếu danh mục) |
| Giữ star schema nhất quán | 14 / 14 kiểm tra toàn vẹn đạt sau mỗi lần nạp: số dòng, khóa không trùng, không có khóa mồ côi |
| Chỉ ghi lại phần thay đổi | Lần nạp cuối: 7 đơn thay đổi, ghi đúng 7 dòng fact |
| Chạy lại an toàn | Tháng đã nạp được bỏ qua; `--force` nạp lại mà không tạo dữ liệu trùng |
| Giữ lịch sử địa chỉ khách hàng | 223 khách đổi địa chỉ; 96.326 phiên bản trong `dim_customer` (SCD Type 2) |
| Chạy theo lịch | Airflow backfill tháng 1 đến tháng 10/2018: 10 / 10 tháng, không task nào lỗi |

**Độ trễ giao hàng và điểm đánh giá**

| Giao hàng so với ngày hẹn | Số đơn | Điểm TB | Tỷ lệ 1–2 sao |
|---|---:|---:|---:|
| Sớm từ 7 ngày | 75.770 | 4,31 | 9,0% |
| Sớm 0–7 ngày | 13.681 | 4,17 | 10,7% |
| Trễ 1–3 ngày | 1.850 | 3,29 | 32,2% |
| Trễ 4–7 ngày | 1.749 | 2,10 | 67,6% |
| Trễ từ 8 ngày | 2.780 | 1,70 | 79,2% |

Đơn giao đúng hẹn được trung bình trên 4 sao. Từ trễ 4 ngày trở lên, phần lớn đánh giá chỉ 1–2 sao.

<img src=".github/assets/dashboard.gif" alt="Dashboard" width="100%">

<table>
  <tr>
    <td width="50%"><img src=".github/assets/dashboard-sales.png" alt="Doanh thu"><br><b>Doanh thu</b>: doanh thu, số đơn, bang và danh mục dẫn đầu</td>
    <td width="50%"><img src=".github/assets/dashboard-delivery.png" alt="Giao hàng và đánh giá"><br><b>Giao hàng & đánh giá</b>: điểm đánh giá theo độ trễ</td>
  </tr>
  <tr>
    <td width="50%"><img src=".github/assets/dashboard-customers.png" alt="Khách hàng"><br><b>Khách hàng</b>: phân khúc RFM và tỷ lệ quay lại theo cohort</td>
    <td width="50%"><img src=".github/assets/dashboard-pipeline.png" alt="Lần chạy pipeline"><br><b>Pipeline</b>: mỗi lần nạp một dòng, kèm số dòng và thời gian</td>
  </tr>
</table>

<details>
<summary><b>Số dòng ghi mỗi lần nạp</b></summary>

`make benchmark`, Spark local mode, 4 vCPU.

| Batch | Đơn bị chạm | Tháng bị chạm | Dòng fact được ghi | Thời gian Gold |
|---|---:|---:|---:|---:|
| 2017_12 (lịch sử) | 45.430 | 15 | 96.664 | 39 s |
| 2018_01 | 9.896 | 4 | 18.103 | 37 s |
| 2018_02 | 10.119 | 6 | 17.791 | 39 s |
| 2018_03 | 11.321 | 5 | 19.536 | 40 s |
| 2018_04 | 10.928 | 6 | 18.903 | 41 s |
| 2018_05 | 10.114 | 6 | 18.037 | 40 s |
| 2018_06 | 8.705 | 5 | 15.782 | 42 s |
| 2018_07 | 8.178 | 6 | 15.259 | 39 s |
| 2018_08 | 9.070 | 5 | 16.303 | 40 s |
| 2018_09 | 72 | 5 | 73 | 41 s |
| 2018_10 | 7 | 4 | 7 | 44 s |

</details>

## Mô hình dữ liệu

| Lớp | Nội dung | Cách ghi |
|---|---|---|
| **Bronze** | Dòng thô của từng bản trích xuất (dạng chuỗi), kèm `_batch_id`, `_source_file`, `_ingested_at` | Append, phân vùng theo batch |
| **Silver** | 8 bảng đã ép kiểu, khử trùng lặp; dòng vi phạm lỗi nặng vào `silver/_quarantine` | `MERGE` theo khóa nghiệp vụ |
| **Gold** | Star schema và các mart bên dưới | Fact: `MERGE` trên các tháng bị chạm · mart tháng: `replaceWhere` |
| **Ops** | `pipeline_runs` (mỗi lần chạy một dòng), `dq_results` (mỗi kiểm tra một dòng) | Append |

Các bảng Gold chính:

| Bảng | Mỗi dòng là | Khóa |
|---|---|---|
| `fact_orders` | một đơn hàng | `order_id`, phân vùng theo `order_month` |
| `fact_order_items` | một dòng sản phẩm trong đơn | `order_id`, `order_item_id` |
| `dim_customer` | một phiên bản địa chỉ của khách (SCD Type 2) | `customer_key` |
| `dim_product`, `dim_seller`, `dim_date` | sản phẩm, người bán, ngày | `product_key`, `seller_key`, `date_key` |
| 9 mart | tháng, bang, danh mục, phân khúc, cohort... | dashboard và MongoDB dùng |

<details>
<summary><b>Star schema</b></summary>

```mermaid
erDiagram
    fact_orders }o--|| dim_customer : "customer_key (phiên bản hiệu lực vào ngày đặt)"
    fact_orders }o--|| dim_date : date_key
    fact_order_items }o--|| fact_orders : order_id
    fact_order_items }o--|| dim_product : product_key
    fact_order_items }o--|| dim_seller : seller_key

    fact_orders {
        string order_id PK
        date order_month "partition"
        string order_status
        double payment_value
        double delivery_days
        double delay_days
        boolean is_late
        double review_score
    }
    fact_order_items {
        string order_id PK
        int order_item_id PK
        double price
        double freight_value
    }
    dim_customer {
        bigint customer_key PK
        string customer_unique_id
        string city
        string state
        date valid_from
        date valid_to
        boolean is_current
    }
    dim_product {
        bigint product_key PK
        string category
    }
    dim_seller {
        bigint seller_key PK
        string state
    }
    dim_date {
        int date_key PK
        date full_date
    }
```

</details>

## Quyết định thiết kế

| Quyết định | Lý do |
|---|---|
| Delta Lake `MERGE` theo khóa nghiệp vụ | Đơn hàng được gửi lại khi thay đổi; `MERGE` cập nhật thay vì nhân đôi |
| Gold chỉ tính lại các đơn và tháng bị ảnh hưởng | Mỗi lần nạp chỉ chạm khoảng 10 nghìn đơn; với deletion vectors, `MERGE` chỉ ghi các dòng thay đổi thay vì cả phân vùng |
| `customer_unique_id` + SCD Type 2 theo địa chỉ | Olist tạo `customer_id` mới cho mỗi đơn; fact nối với địa chỉ có hiệu lực vào ngày đặt hàng |
| Quarantine thay vì dừng hoặc bỏ dòng | Lần nạp vẫn tiếp tục, dòng bị loại được giữ kèm quy tắc vi phạm để sửa và nạp lại |
| Xử lý theo lô hằng tháng, Spark local mode | Dữ liệu đến theo file hằng tháng và 100 nghìn đơn chạy vừa một máy; `config/hdfs.yaml` chạy cùng code trên HDFS với Hive metastore |

## Chạy nhanh

Chỉ cần cài [Docker Desktop](https://www.docker.com/products/docker-desktop/).

```bash
git clone https://github.com/LeNgocThienY/global-ecommerce-lakehouse.git
cd global-ecommerce-lakehouse
docker compose up --build
```

Lệnh này tải dữ liệu, nạp đủ 11 tháng (khoảng 15 phút), đưa các mart sang MongoDB và mở dashboard tại **http://localhost:8501**. Dừng bằng `Ctrl+C`, sau đó `docker compose down`.

## Cách chạy từng phần

Cài đặt cục bộ (Python 3.10/3.11 và Java 17+):

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
make install                     # hoặc: pip install -r requirements.txt -e ".[dev]"
```

| Phần | Lệnh | Kết quả |
|---|---|---|
| 1. Chuẩn bị dữ liệu | `python scripts/prepare_olist.py` | Tải Olist (~64 MB), tạo `data/batches/2017_12` … `2018_10` |
| 2. Nạp một tháng | `python -m lakehouse run --batch data/batches/2018_01` | Bronze → Silver → Gold trong `lakehouse/`, in số dòng và thời gian |
| 3. Nạp tất cả | `python -m lakehouse run --batch data/batches/*` | Nạp lần lượt; tháng đã nạp được bỏ qua |
| 4. Lịch sử bảng | `python -m lakehouse history --table fact_orders` | Mỗi lần nạp một phiên bản Delta, kèm số liệu `MERGE` |
| 5. Time travel | `python -m lakehouse time-travel --table silver_orders --version 0` | So trạng thái đơn lúc đầu và hiện tại |
| 6. Dashboard | `streamlit run dashboard/app.py` | http://localhost:8501 |
| 7. MongoDB | `docker compose up -d mongo` rồi `python -m lakehouse export-mongo` | 9 collection trong database `ecommerce` |
| 8. Airflow | `docker compose --profile airflow up --build airflow mongo` | http://localhost:8080, DAG hằng tháng có backfill |
| 9. Test / lint | `make test` · `make lint` | pytest (khoảng 5 phút) · ruff |
| 10. Benchmark | `make benchmark` | Số dòng ghi và thời gian mỗi lần nạp |

<details>
<summary><b>Tùy chọn khác</b></summary>

- `--force` nạp lại một batch đã xong; `--full-refresh` bắt đầu lại từ bảng rỗng.
- Trên PowerShell, liệt kê từng thư mục batch thay vì dùng `*`.
- Đăng nhập Airflow: user `admin`, mật khẩu in trong log dạng `Login with username: admin  password: ...`. Xóa thư mục `lakehouse/` trước nếu muốn xem DAG nạp từ đầu.
- Cấu hình nằm trong `config/local.yaml`. Các biến `LAKEHOUSE_BASE_PATH`, `GOLD_MODE`, `MONGO_URI`, `MONGO_ENABLED` ghi đè file này.
- Công cụ BI: khi có HDFS ở `localhost:9000`, chạy với `--config config/hdfs.yaml` (đăng ký bảng Gold vào Hive metastore), rồi `python scripts/start_thrift_server.py` và kết nối Power BI hoặc DBeaver tới `localhost:10001`.

</details>

<details>
<summary><b>DAG Airflow</b></summary>

<img src=".github/assets/airflow.gif" alt="Airflow" width="100%">

</details>

## Kiểm thử

16 test pytest (`make test`), chạy cùng lint ở mỗi lần push bằng [GitHub Actions](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml):

- **Silver và chất lượng:** ép kiểu, giữ số 0 đầu mã bưu chính, dòng cuối thắng khi trùng khóa, lỗi nặng vào quarantine còn cảnh báo chỉ đếm
- **Gold:** các phiên bản SCD Type 2, khóa khách hàng đúng thời điểm trong fact, phân khúc RFM, cohort
- **End to end:** nạp lần đầu rồi nạp tăng dần có cập nhật muộn và một dòng lỗi; Gold tăng dần trùng khớp với dựng lại toàn bộ; nạp lại bằng `--force` không tạo dữ liệu trùng
- **Khác:** dựng lại dữ liệu nguồn theo tháng, tài liệu MongoDB
- **CI trên dữ liệu thật:** tải Olist và nạp 3 bản trích xuất ở mỗi lần push

## Cấu trúc dự án

```text
global-ecommerce-lakehouse/
├── src/lakehouse/
│   ├── bronze.py              # đọc 8 file CSV của một bản trích xuất, ghi kèm thông tin batch
│   ├── silver.py              # ép kiểu, làm sạch, khử trùng lặp, MERGE theo khóa nghiệp vụ
│   ├── quality.py             # 20 quy tắc dòng, quarantine, 14 kiểm tra toàn vẹn Gold
│   ├── gold/
│   │   ├── dimensions.py      # dim sản phẩm, người bán, ngày, khách hàng SCD Type 2
│   │   ├── facts.py           # fact_orders, fact_order_items (chỉ các tháng bị ảnh hưởng)
│   │   ├── marts.py           # mart theo tháng và mart toàn thời gian
│   │   └── customer_analytics.py   # phân khúc RFM, cohort
│   ├── pipeline.py            # chạy một batch qua mọi lớp, ghi log, chống nạp trùng
│   ├── mongo_export.py        # đưa mart sang MongoDB
│   ├── cli.py                 # run, history, time-travel, optimize, export-mongo
│   └── config.py, spark.py, delta_io.py   # cấu hình, Spark session, hàm Delta
├── airflow/
│   ├── dags/olist_lakehouse.py  # DAG hằng tháng: chờ dữ liệu → nạp → MongoDB → optimize
│   └── Dockerfile
├── dashboard/
│   ├── app.py                 # dashboard Streamlit (4 tab)
│   └── snapshot/              # bản sao 3 MB của bảng Gold cho bản demo online
├── scripts/
│   ├── prepare_olist.py       # tải Olist, cắt thành các bản trích xuất theo tháng
│   ├── demo.sh                # chuẩn bị + nạp tất cả các tháng (Docker dùng)
│   ├── benchmark.py           # số dòng ghi và thời gian mỗi lần nạp
│   ├── export_dashboard_snapshot.py
│   └── start_thrift_server.py # cổng JDBC/ODBC cho công cụ BI
├── config/                    # local.yaml, hdfs.yaml
├── tests/                     # 16 test pytest, gồm cả chạy end-to-end
├── docker-compose.yml, Dockerfile, Makefile
└── .github/workflows/ci.yml   # lint, test, chạy end-to-end trên dữ liệu thật
```

## Hạn chế và hướng phát triển

- Chạy trên một máy (Spark local mode); bước tiếp theo là chạy trên cluster hoặc dịch vụ Spark có quản lý.
- Các mart toàn thời gian (RFM, cohort, người bán) vẫn tính lại ở mỗi lần nạp; có thể cập nhật tăng dần như mart theo tháng.
- Các bản trích xuất tháng được dựng lại từ một snapshot, nên trạng thái trung gian của đơn được suy ra từ các mốc thời gian.

## Giấy phép

Mã nguồn: [MIT](LICENSE). Dữ liệu: [Olist Brazilian E-commerce Public Dataset](https://github.com/olist/work-at-olist-data), [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/), được tải khi chạy; `dashboard/snapshot` giữ bản sao 3 MB của bảng Gold cho bản demo online.
