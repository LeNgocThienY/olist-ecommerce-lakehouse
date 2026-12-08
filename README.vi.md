# Olist E-commerce Lakehouse

Pipeline xử lý theo lô hằng tháng, nạp 100 nghìn đơn hàng thật của một sàn thương mại điện tử Brazil vào star schema đã kiểm thử, phục vụ phân tích doanh thu và giao hàng.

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

[Olist](https://github.com/olist/work-at-olist-data) công bố khoảng 100 nghìn đơn hàng từ 2016 đến 2018 trong 8 bảng. Dự án dựng lại dữ liệu thành 11 bản trích xuất hằng tháng và nạp từng bản khi nó đến.

- **Nguồn:** 8 file CSV mỗi tháng, gồm đơn hàng, sản phẩm trong đơn, thanh toán, đánh giá, khách hàng, sản phẩm, người bán và danh mục.
- **Người dùng dữ liệu:** Dashboard Streamlit, công cụ SQL và BI, ứng dụng đọc MongoDB.
- **Mục tiêu:** Giữ các bảng phân tích luôn đúng dù dữ liệu nguồn liên tục thay đổi.

| Đặc điểm dữ liệu nguồn | Cách pipeline xử lý |
|---|---|
| Đơn hàng đổi trạng thái trong nhiều tuần, đánh giá đến sau khi giao. | Delta `MERGE` cập nhật từng đơn tại chỗ, Gold chỉ tính lại các tháng bị ảnh hưởng. |
| Mỗi đơn có một mã khách hàng mới, và khách có thể đổi địa chỉ. | Khách hàng định danh bằng `customer_unique_id`, lịch sử địa chỉ lưu theo SCD Type 2. |
| Một số dòng vi phạm quy tắc nghiệp vụ. | 20 quy tắc đưa dòng lỗi vào bảng quarantine và ghi lại cảnh báo. |

## Kết quả

### Pipeline

| Khả năng | Bằng chứng |
|---|---|
| Nạp đủ mọi bản trích xuất hằng tháng. | 11/11 lần nạp thành công, tổng cộng 99.441 đơn. |
| Chặn dữ liệu lỗi trước khi vào phân tích. | Mọi dòng đều qua 20 quy tắc. Cảnh báo được ghi lại, ví dụ 610 sản phẩm thiếu danh mục. |
| Giữ star schema nhất quán. | Cả 14 kiểm tra toàn vẹn đều đạt sau mỗi lần nạp. |
| Chỉ ghi lại phần thay đổi. | Lần nạp cuối có 7 đơn thay đổi và ghi đúng 7 dòng fact. |
| Chạy lại an toàn. | Tháng đã nạp được bỏ qua, `--force` nạp lại mà không tạo dữ liệu trùng. |
| Giữ lịch sử địa chỉ khách hàng. | 223 khách đổi địa chỉ, `dim_customer` lưu 96.326 phiên bản. |
| Chạy theo lịch. | Airflow backfill từ tháng 1 đến tháng 10/2018, không task nào lỗi. |

### Độ trễ giao hàng và điểm đánh giá

| Giao hàng so với ngày hẹn | Số đơn | Điểm TB | Tỷ lệ 1–2 sao |
|---|---:|---:|---:|
| Sớm từ 7 ngày | 75.770 | 4,31 | 9,0% |
| Sớm 0–7 ngày | 13.681 | 4,17 | 10,7% |
| Trễ 1–3 ngày | 1.850 | 3,29 | 32,2% |
| Trễ 4–7 ngày | 1.749 | 2,10 | 67,6% |
| Trễ từ 8 ngày | 2.780 | 1,70 | 79,2% |

Đơn giao đúng hẹn được trung bình trên 4 sao. Từ trễ 4 ngày, phần lớn đánh giá chỉ còn 1–2 sao.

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
| Bronze | Dòng thô của từng bản trích xuất dạng chuỗi, kèm mã batch, tên file và thời điểm nạp. | Append, phân vùng theo batch. |
| Silver | 8 bảng đã ép kiểu và khử trùng lặp. Dòng vi phạm lỗi nặng vào `silver/_quarantine`. | `MERGE` theo khóa nghiệp vụ. |
| Gold | Star schema và các mart. | Fact dùng `MERGE` trên các tháng bị chạm, mart tháng dùng `replaceWhere`. |
| Ops | `pipeline_runs` ghi mỗi lần chạy một dòng, `dq_results` ghi mỗi kiểm tra một dòng. | Append. |

| Bảng Gold | Mỗi dòng là | Khóa |
|---|---|---|
| `fact_orders` | Một đơn hàng | `order_id`, phân vùng theo `order_month` |
| `fact_order_items` | Một dòng sản phẩm trong đơn | `order_id`, `order_item_id` |
| `dim_customer` | Một phiên bản địa chỉ của khách | `customer_key` |
| `dim_product`, `dim_seller`, `dim_date` | Sản phẩm, người bán, ngày | `product_key`, `seller_key`, `date_key` |
| 9 mart | Tháng, bang, danh mục, phân khúc hoặc cohort | Dashboard và MongoDB đọc |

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

- **Delta `MERGE` theo khóa nghiệp vụ:** Đơn hàng được gửi lại khi thay đổi. `MERGE` cập nhật đơn thay vì tạo bản trùng.
- **Gold tăng dần:** Mỗi lần nạp chạm khoảng 10 nghìn đơn. Gold chỉ tính lại các đơn đó và tháng của chúng, deletion vectors giúp `MERGE` chỉ ghi các dòng thay đổi.
- **SCD Type 2 theo địa chỉ khách hàng:** Olist tạo `customer_id` mới cho mỗi đơn. Fact nối với địa chỉ có hiệu lực vào ngày đặt hàng.
- **Quarantine thay vì dừng pipeline:** Lần nạp vẫn tiếp tục, mỗi dòng bị loại được lưu kèm quy tắc vi phạm để sửa và nạp lại.
- **Spark trên một máy:** 100 nghìn đơn chạy vừa một máy. `config/hdfs.yaml` chạy cùng code trên HDFS với Hive metastore.

## Chạy nhanh

Chỉ cần cài [Docker Desktop](https://www.docker.com/products/docker-desktop/).

```bash
git clone https://github.com/LeNgocThienY/global-ecommerce-lakehouse.git
cd global-ecommerce-lakehouse
docker compose up --build
```

Lệnh này tải dữ liệu, nạp đủ 11 tháng trong khoảng 15 phút, đưa các mart sang MongoDB và mở dashboard tại **http://localhost:8501**. Để dừng, nhấn `Ctrl+C` rồi chạy `docker compose down`.

## Cách chạy từng phần

Cài đặt cục bộ cần Python 3.10 hoặc 3.11 và Java 17 trở lên.

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
make install                     # hoặc: pip install -r requirements.txt -e ".[dev]"
```

| Bước | Lệnh | Kết quả |
|---|---|---|
| 1. Chuẩn bị dữ liệu | `python scripts/prepare_olist.py` | Tải Olist (64 MB) và tạo 11 thư mục tháng trong `data/batches/`. |
| 2. Nạp một tháng | `python -m lakehouse run --batch data/batches/2018_01` | Chạy Bronze, Silver, Gold vào `lakehouse/` và in số dòng, thời gian. |
| 3. Nạp tất cả | `python -m lakehouse run --batch data/batches/*` | Nạp lần lượt các tháng, bỏ qua tháng đã nạp. |
| 4. Lịch sử bảng | `python -m lakehouse history --table fact_orders` | Hiện mỗi lần nạp một phiên bản Delta, kèm số liệu `MERGE`. |
| 5. Time travel | `python -m lakehouse time-travel --table silver_orders --version 0` | So trạng thái đơn ở phiên bản cũ với hiện tại. |
| 6. Dashboard | `streamlit run dashboard/app.py` | Mở dashboard tại http://localhost:8501. |
| 7. MongoDB | `docker compose up -d mongo`, rồi `python -m lakehouse export-mongo` | Ghi 9 collection vào database `ecommerce`. |
| 8. Airflow | `docker compose --profile airflow up --build airflow mongo` | Mở Airflow tại http://localhost:8080 và backfill DAG hằng tháng. |
| 9. Test và lint | `make test`, `make lint` | Chạy pytest trong khoảng 5 phút, rồi ruff. |
| 10. Benchmark | `make benchmark` | Báo số dòng ghi và thời gian mỗi lần nạp. |

<details>
<summary><b>Tùy chọn khác</b></summary>

- **Nạp lại một tháng:** `--force` nạp lại batch đã xong, `--full-refresh` bắt đầu từ bảng rỗng.
- **PowerShell:** Liệt kê từng thư mục batch thay vì dùng `*`.
- **Đăng nhập Airflow:** User là `admin`, mật khẩu in trong log của container. Xóa `lakehouse/` trước nếu muốn xem DAG nạp từ đầu.
- **Cấu hình:** Sửa `config/local.yaml`. Các biến `LAKEHOUSE_BASE_PATH`, `GOLD_MODE`, `MONGO_URI`, `MONGO_ENABLED` ghi đè file này.
- **Công cụ BI:** Khi có HDFS ở `localhost:9000`, chạy với `--config config/hdfs.yaml`, mở `python scripts/start_thrift_server.py` và kết nối Power BI hoặc DBeaver tới `localhost:10001`.

</details>

<details>
<summary><b>DAG Airflow</b></summary>

<img src=".github/assets/airflow.gif" alt="Airflow" width="100%">

</details>

## Kiểm thử

`make test` chạy 16 test pytest. [GitHub Actions](https://github.com/LeNgocThienY/global-ecommerce-lakehouse/actions/workflows/ci.yml) chạy chúng cùng lint ở mỗi lần push.

- **Silver và chất lượng:** Ép kiểu, mã bưu chính giữ số 0 đầu, khóa trùng, phân biệt quarantine và cảnh báo.
- **Gold:** Các phiên bản SCD Type 2, khóa khách hàng đúng thời điểm, phân khúc RFM, cohort.
- **End to end:** Nạp lần đầu, rồi nạp một batch có cập nhật muộn và một dòng lỗi. Gold tăng dần phải khớp với dựng lại toàn bộ, `--force` không được tạo dữ liệu trùng.
- **Dữ liệu thật trong CI:** Mỗi lần push đều tải Olist và nạp 3 bản trích xuất.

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

- **Một máy:** Spark chạy ở local mode. Bước tiếp theo là cluster hoặc dịch vụ Spark có quản lý.
- **Mart toàn thời gian:** Các mart RFM, cohort và người bán tính lại ở mỗi lần nạp. Có thể cập nhật tăng dần như mart theo tháng.
- **Nguồn dựng lại:** Các bản trích xuất tháng lấy từ một snapshot, nên trạng thái trung gian của đơn được suy ra từ các mốc thời gian.

## Giấy phép

- **Mã nguồn:** [MIT](LICENSE).
- **Dữ liệu:** [Olist Brazilian E-commerce Public Dataset](https://github.com/olist/work-at-olist-data), [CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/), được tải khi chạy. `dashboard/snapshot` giữ bản sao 3 MB của bảng Gold cho bản demo online.
