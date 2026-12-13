# Lakehouse Project — DE

Pipeline phân tích đơn hàng TPC-H từ Oracle và tệp CSV trên MinIO. Dự án dùng kiến trúc **Bronze → Silver → Gold** để nạp dữ liệu theo batch, kiểm tra chất lượng và xây dựng mô hình phân tích có thể truy vấn bằng Trino.

[Kiến trúc][architecture] · [Luồng dữ liệu][flow] · [Khởi chạy][setup] · [Truy vấn Gold][query] · [Cấu trúc repository][repo]

## Kiến trúc nền tảng

![Sơ đồ nền tảng gồm Airflow, Spark, MinIO, Polaris, PostgreSQL và Trino][img-platform]

| Thành phần | Vai trò trong pipeline |
| --- | --- |
| Apache Airflow | Điều phối các batch và phụ thuộc giữa các DAG. Celery worker nhận task qua Redis, PostgreSQL lưu metadata và Flower theo dõi worker. |
| MinIO và NGINX | NGINX chuyển tiếp yêu cầu S3 và Console đến hai node MinIO. Bucket `landing` nhận dữ liệu nguồn, còn `lakehouse` chứa dữ liệu bảng Iceberg. |
| Apache Polaris | Cung cấp Iceberg REST Catalog, quản lý quyền truy cập và lưu metadata catalog trong PostgreSQL. |
| Apache Spark và JupyterLab | Spark Standalone có một master và hai worker để chạy job Silver. JupyterLab dùng chung cụm Spark cho notebook thử nghiệm. |
| Trino và dbt | Trino có một coordinator và hai worker. dbt chạy SQL trên Trino để xây dựng và kiểm thử các mô hình Gold. |

Polaris quản lý warehouse `lakehouse` tại `s3://lakehouse/`. Cùng warehouse này có tên `lakehouse` trong Spark SQL, `iceberg` trong Trino và profile `polaris` trong PyIceberg. Cấu hình triển khai nằm trong [Docker Compose][compose].

### Sơ đồ từng cụm

<details>
<summary>Airflow · Scheduler, Redis, Celery và Flower</summary>

![Airflow gửi task vào broker để hai worker xử lý và Flower theo dõi][img-airflow]

Airflow master chạy API server, scheduler, triggerer và DAG processor. Hai Celery worker lấy task từ Redis. Flower cung cấp giao diện theo dõi task và worker.

</details>

<details>
<summary>MinIO · NGINX và hai node lưu trữ</summary>

![Bộ cân bằng tải phân phối yêu cầu S3 đến hai node MinIO][img-minio]

NGINX là điểm truy cập S3 API và Console. Hai node MinIO phục vụ các bucket dùng cho dữ liệu nguồn và các bảng Iceberg.

</details>

<details>
<summary>Polaris · REST Catalog và PostgreSQL</summary>

![Client gọi Iceberg REST API và Catalog lưu metadata trong cơ sở dữ liệu][img-polaris]

PyIceberg, Spark và Trino kết nối Polaris qua REST API. Polaris dùng PostgreSQL để lưu trạng thái catalog, còn các engine truy cập dữ liệu bảng qua S3 API của MinIO.

</details>

<details>
<summary>Spark · JupyterLab, master và hai worker</summary>

![Jupyter gửi job đến Spark master, master điều phối hai worker][img-spark]

Sơ đồ minh họa job đến từ JupyterLab. Trong pipeline, Airflow gửi các job PySpark qua `SparkSubmitOperator` đến cùng Spark master.

</details>

<details>
<summary>Trino · Coordinator và hai worker</summary>

![Trino coordinator điều phối hai worker và các worker trao đổi dữ liệu][img-trino]

Coordinator lập kế hoạch truy vấn và phân công công việc cho các worker. Cả dbt lẫn SQL client đều kết nối qua coordinator.

</details>

## Tổng quan kiến trúc dự án 

![Sơ đồ dữ liệu từ Oracle và CSV qua các tầng Bronze, Silver và Gold đến Trino][img-data]


| Thành phần | Mô tả |
|---|---|
| **Tích hợp nguồn dữ liệu** | Hệ thống tiếp nhận dữ liệu từ hai nguồn Oracle Database và CSV trên MinIO, sử dụng Python và PyIceberg để trích xuất, chuyển đổi cấu trúc và ghi dữ liệu vào Bronze. |
| **Kiến trúc lưu trữ** | MinIO đóng vai trò lưu trữ tập trung, sử dụng Apache Iceberg làm định dạng bảng dữ liệu và tổ chức thành ba tầng Bronze, Silver và Gold theo kiến trúc Medallion. |
| **Xử lý và chuyển đổi dữ liệu** | Apache Spark thực hiện chuẩn hóa và làm sạch dữ liệu từ Bronze đến Silver. dbt kết hợp với Trino thực hiện chuyển đổi và mô hình hóa dữ liệu từ Silver đến Gold. |
| **Kiểm soát chất lượng dữ liệu** | Great Expectations và dbt Test được tích hợp vào các giai đoạn xử lý nhằm kiểm định dữ liệu trước khi chuyển sang tầng tiếp theo hoặc đưa vào khai thác. |
| **Quản lý Catalog và Metadata** | Apache Polaris cung cấp Catalog dùng chung để Python/PyIceberg, Spark và Trino truy cập, cập nhật và quản lý các bảng Iceberg. PostgreSQL đảm nhận lưu trữ trạng thái của Catalog. |
| **Điều phối và thực thi** | Apache Airflow quản lý toàn bộ luồng xử lý theo ngày nghiệp vụ, xác định quan hệ phụ thuộc và điều kiện thực thi giữa các tác vụ. Celery đảm nhận phân phối và thực thi tác vụ. |
| **Khai thác dữ liệu** | Trino cung cấp khả năng truy vấn SQL trên các tầng dữ liệu, trong đó Gold là lớp dữ liệu được thiết kế chuyên biệt để phục vụ báo cáo, Dashboard và phân tích nghiệp vụ |

### Data Lineage 

![data lineage](./imgs/data-lineage.png)



Sơ đồ Data Lineage thể hiện luồng dữ liệu từ tám bảng nguồn, trải qua Bronze và Silver, đến các bảng Dimension và Fact tại Gold

- **Source đến Bronze:** Phần lớn các bảng được ánh xạ trực tiếp 1–1. Riêng LINEITEM kết hợp với ORDERS để xác định ngày nghiệp vụ và phạm vi trích xuất mà không làm thay đổi mức độ chi tiết của dữ liệu.

- **Bronze đến Silver:** Duy trì quan hệ ánh xạ 1–1 giữa các bảng sau khi chuẩn hóa và kiểm định chất lượng dữ liệu.

- **Silver đến Gold:** Kết hợp nhiều bảng để hình thành mô hình Star Schema. DIM_CUSTOMER và DIM_SUPPLIER được bổ sung thông tin địa lý từ NATION và REGION. FACT_LINEITEM được tham chiếu dữ liệu giao dịch từ LINEITEM, thông tin đơn hàng từ ORDERS, giá vốn từ PARTSUPP và các khóa từ Dimension.

## Khởi chạy cục bộ

Chạy các lệnh từ thư mục gốc của repository. Cần Docker Engine, Docker Compose, quyền tải các image được khai báo và bộ dữ liệu TPC-H để nạp vào Oracle và MinIO. [Cấu hình Docker Compose][compose]

### 1. Cấu hình Airflow

```bash
cp -n env/airflow.env.example env/airflow.env
```

Bổ sung các biến dưới đây vào `env/airflow.env`. Các script ingestion đọc thông tin kết nối từ tệp này.

| Nhóm | Biến và giá trị |
| --- | --- |
| PyIceberg | `PYICEBERG_HOME=/workspace/airflow` và `ICEBERG_CATALOG=polaris`. Xem [profile PyIceberg][pyiceberg]. |
| MinIO | `MINIO_ENDPOINT=minio:9000`, `AIRFLOW_ACCESS_KEY` và `AIRFLOW_SECRET_KEY`. |
| Oracle | `ORACLE_USER`, `ORACLE_PASSWORD` và `ORACLE_DSN`. Với Oracle trong Compose, có thể dùng DSN `oracle:1521/FREEPDB1`. |
| Bảng Oracle | Điền tên bảng hoặc `SCHEMA.TABLE` cho `ORACLE_NATION_TABLE`, `ORACLE_REGION_TABLE`, `ORACLE_CUSTOMER_TABLE`, `ORACLE_PARTSUPP_TABLE`, `ORACLE_ORDERS_TABLE` và `ORACLE_LINEITEM_TABLE`. |
| Thông báo | Job Silver đọc `SLACK_TOKEN` và `SLACK_CHANNEL` khi gửi báo cáo chất lượng. Callback Airflow dùng `AIRFLOW_URL` để tạo liên kết đến DAG và task. |

### 2. Khởi tạo hạ tầng và chuẩn bị nguồn

```bash
docker compose up -d postgres minio1 minio2 nginx redis oracle
docker compose exec -T postgres pg_isready -U postgres
```

Khi PostgreSQL sẵn sàng, chạy lệnh tạo database và role cho Airflow và Polaris một lần trên volume mới.

```bash
docker compose exec -T postgres psql -U postgres -v ON_ERROR_STOP=1 < pg.session.sql
```

Chuẩn bị dữ liệu trước khi chạy DAG.

- **Oracle** — Nạp dữ liệu cho sáu bảng nguồn theo tên đã cấu hình. Tài khoản ingestion cần đọc được dữ liệu nguồn và thực hiện truy vấn Flashback theo SCN đối với các bảng mà script đọc theo snapshot.
- **MinIO** — Tạo bucket `landing` và `lakehouse`. Tải tệp nguồn lên `s3://landing/part/part.csv` và `s3://landing/supplier/supplier.csv` qua [MinIO Console][minio-ui].
- **Định dạng CSV** — Dùng dấu `|`, không có dòng tiêu đề và giữ đúng thứ tự cột trong [script nạp part][part-ingest] và [script nạp supplier][supplier-ingest]. Đặt một tệp cho mỗi tiền tố vì script ghi đè phân vùng batch sau mỗi tệp.

### 3. Tạo Iceberg catalog

```bash
docker compose up -d polaris
docker compose logs --tail=50 polaris
```

Sau khi Polaris REST API sẵn sàng, áp dụng cấu hình catalog và principal.

```bash
docker compose cp infra/polaris/command.sh polaris:/tmp/lakehouse-polaris-setup.sh
docker compose exec -w /workspace polaris bash /tmp/lakehouse-polaris-setup.sh
```

Khi đổi thông tin OAuth2 của principal, cập nhật các cấu hình client tương ứng trước khi chạy batch. [Script Polaris][polaris-setup] · [PyIceberg][pyiceberg] · [Spark][spark-config] · [Trino][trino-config]

### 4. Chạy batch đầu tiên

```bash
docker compose up -d
docker compose ps
```

Đăng nhập [Airflow UI][airflow-ui] bằng tài khoản cục bộ được tạo trong [script khởi động Airflow][airflow-entrypoint]. Kiểm tra hai connection dùng trong DAG.

| Connection ID | Cấu hình |
| --- | --- |
| `aws_default` | Loại Amazon Web Services, dùng access key và secret key có quyền đọc bucket `landing`. Extra là `{"endpoint_url":"http://minio:9000","region_name":"us-east-1"}`. |
| `spark_default` | Loại Spark, Host `spark://spark-master`, Port `7077`. |

1. Bật `dag_master` và bảy DAG con gồm `dag_nation_region`, `dag_customer`, `dag_supplier`, `dag_part`, `dag_partsupp`, `dag_orders` và `dag_lineitem`.
2. Trigger `dag_master` từ Airflow UI. DAG chính truyền cùng logical date, `batch_date` và `process_date` cho các DAG con. Các sensor chờ bảng nguồn hoặc task Silver phụ thuộc.
3. Kiểm tra trạng thái hoàn thành trong Airflow và dùng `batch_date` từ cấu hình run của DAG con để đối chiếu dữ liệu Oracle và Gold.

`dag_master` khai báo lịch `@daily` và dùng mốc **1995-02-14** để quy đổi ngày chạy sang khoảng thời gian dữ liệu TPC-H. [DAG chính][dag-master] · [Các DAG con][dags-lineage]

## Truy vấn Gold

Kết nối SQL client đến Trino tại `http://localhost:8080`. Sau khi batch hoàn tất, truy vấn dưới đây tổng hợp số dòng hàng, doanh thu và lợi nhuận theo ngày.

```sql
SELECT
    order_date,
    COUNT(*) AS line_items,
    SUM(net_revenue_amt) AS net_revenue,
    SUM(cogs_amt) AS cost_of_goods_sold,
    SUM(gross_profit_amt) AS gross_profit
FROM iceberg.gold.fact_lineitem
GROUP BY order_date
ORDER BY order_date DESC
LIMIT 10;
```

Để chạy lại phần Gold, dùng ngày đã có dữ liệu Silver và thay giá trị `batch_date` bên dưới. [Dự án dbt][dbt-project] yêu cầu dbt Core từ `1.12.0` đến dưới `1.13.0`.

```bash
docker compose exec -w /workspace/serving/tpch_gold airflow-celery-1 \
  /workspace/dbt-venv/bin/dbt build --profiles-dir . --target local \
  --vars '{"batch_date":"1995-02-14"}'
```

### Theo dõi và dừng dịch vụ

| Dịch vụ | Địa chỉ từ máy chạy Docker |
| --- | --- |
| Airflow UI | [localhost:8082][airflow-ui] |
| Flower | [localhost:5555][flower-ui] |
| Spark Master UI | [localhost:8079][spark-ui] |
| JupyterLab | [localhost:8888][jupyter-ui] |
| MinIO Console và S3 API | [localhost:9001][minio-ui] · `http://localhost:9000` |
| Polaris REST Catalog | `http://localhost:8181/api/catalog` |
| Trino | `http://localhost:8080` |
| PostgreSQL và Oracle | `localhost:5433` · `localhost:1521` |

Dùng `docker compose logs --tail=100 <service>` để xem log container. Dùng `docker compose down` để dừng môi trường và giữ lại các named volume.

## Cấu trúc repository

```text
.
├── env/
├── infra/
│   ├── airflow/
│   ├── minio/
│   ├── polaris/
│   ├── spark/
│   └── trino/
├── src/
│   ├── dags/
│   │   ├── dag_lineage/
│   │   └── utils/
│   ├── ingestion/
│   ├── transform/
│   └── serving/
│       └── tpch_gold/
│           ├── models/
│           │   ├── staging/
│           │   ├── intermediate/
│           │   └── marts/
│           ├── snapshots/
│           └── tests/
├── notebooks/
├── test_data_quality/
└── imgs/
```

| Đường dẫn | Nội dung |
| --- | --- |
| [`env/`][environment] | Cấu hình môi trường cho Airflow, Oracle và Polaris. |
| [`infra/`][infra] | Dockerfile, cấu hình dịch vụ và script khởi động cho Airflow, MinIO qua NGINX, Polaris, Spark và Trino. |
| [`src/dags/`][dags] | [`dag_lineage/`][dags-lineage] chứa DAG điều phối và các DAG theo bảng. `utils/` chứa callback Slack và mã hỗ trợ kiểm thử. |
| [`src/ingestion/`][ingestion] | Các script Python đọc Oracle và CSV từ MinIO rồi ghi bảng Iceberg ở tầng Bronze. |
| [`src/transform/`][transform] | Job PySpark chuẩn hóa và kiểm tra Silver. |
| [`src/serving/tpch_gold/`][serving] | Dự án dbt dùng Trino. `models/staging/` khai báo nguồn Silver và chuẩn hóa đầu vào, `intermediate/` làm giàu dòng hàng, `marts/` chứa fact và dimension. `snapshots/` lưu lịch sử dimension và `tests/` kiểm tra công thức nghiệp vụ. |
| [`notebooks/`][notebooks] | Notebook thử nghiệm xử lý dữ liệu TPC-H bằng PySpark và Spark SQL. |
| [`test_data_quality/`][quality] | Dự án dbt thử nghiệm riêng với các bài kiểm tra dữ liệu Gold. |
| [`imgs/`][imgs] | Ảnh sơ đồ hạ tầng, kiến trúc dữ liệu và lineage được dùng trong README. |

[architecture]: #kiến-trúc-nền-tảng
[flow]: #luồng-dữ-liệu
[setup]: #khởi-chạy-cục-bộ
[query]: #truy-vấn-gold
[repo]: #cấu-trúc-repository
[img-platform]: imgs/platform-architecture.png
[img-data]: imgs/data-architecture.png
[img-lineage]: imgs/data-linage.png
[img-airflow]: imgs/airflow-cluster.png
[img-minio]: imgs/minio-cluster.png
[img-polaris]: imgs/polaris-cluster.png
[img-spark]: imgs/spark-cluster.png
[img-trino]: imgs/trino-cluster.png
[compose]: docker-compose.yaml
[pyiceberg]: infra/airflow/home/.pyiceberg.yaml
[part-ingest]: src/ingestion/ingest_part_csv.py
[supplier-ingest]: src/ingestion/ingest_supplier_csv.py
[polaris-setup]: infra/polaris/command.sh
[spark-config]: infra/spark/spark-defaults.conf
[trino-config]: infra/trino/config/catalog/iceberg.properties
[airflow-entrypoint]: infra/airflow/scripts/master-entrypoint.sh
[dag-master]: src/dags/dag_lineage/dag_master.py
[dags-lineage]: src/dags/dag_lineage/
[dbt-project]: src/serving/tpch_gold/dbt_project.yml
[enriched]: src/serving/tpch_gold/models/intermediate/int_lineitem_enriched.sql
[fact]: src/serving/tpch_gold/models/marts/fact_lineitem.sql
[dbt-tests]: src/serving/tpch_gold/tests/
[airflow-ui]: http://localhost:8082
[flower-ui]: http://localhost:5555
[spark-ui]: http://localhost:8079
[jupyter-ui]: http://localhost:8888
[minio-ui]: http://localhost:9001
[infra]: infra/
[dags]: src/dags/
[ingestion]: src/ingestion/
[transform]: src/transform/
[serving]: src/serving/tpch_gold/
[notebooks]: notebooks/
[quality]: test_data_quality/
[imgs]: imgs/
[environment]: env/

# Airflow with dbt using Astronomer Cosmos

> Phạm vi: dbt Core 1., 
> Airflow 3., 
> Astronomer Cosmos 1.. 


## 1. Vì sao cần orchestration cho dbt?


**dbt (data build tool)** cho phép định nghĩa các dbt model để biến đổi dữ liệu, được viết bằng SQL và Jinja. 

Các khả năng chính:

- Quản lý dependency graph và lineage dựa trên của các dbt models
- Materialization: view, table, incremental, ephemeral
- Data tests, snapshots, seeds, macros, packages.

dbt Core có thể tự chạy được graph, quản lý dependencies và thực thi models song song mà không cần tới Airflow. Ví dụ `dbt build` thực thi models, tests, snapshots và seeds theo dependency graph. Vấn đề không phải dbt thiếu dependency graph, mà là Airflow không trực tiếp nhìn thấy và quản lý graph đó ở cấp độ từng task


## 2. Trước khi có Cosmos

Không có Cosmos, dbt vẫn hoạt động được với BashOperator (phổ biến)

### 2.1. Airflow BashOperator: cả dbt project là một task 

```python
from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG("dbt_build", schedule="0 6 * * *", start_date=datetime(2025, 1, 1)) as dag:
    BashOperator(
        task_id="dbt_build",
        bash_command="dbt build --project-dir /path/to/dbt_project",
    )
```
Khi chạy `dbt build`, dbt vẫn hiểu dependency, test và có thể chạy song song theo threads. Nhưng đối với Airflow, toàn bộ kết quả chỉ thuộc về một task.

Nếu dbt project quản lý vài chục model trong 1 project, nhưng nếu 1 model gặp lỗi

- Airflow đánh dấu task `dbt_build` là failed; không thể retry model đó, không xem được model nào lỗi trên Airflow UI, phải mở log hoặc xem `run_results.json` để biết model nào lỗi, không thể hiện được dependencies giữa các dbt model và các task Airflow
- Airflow retry mặc định gọi lại nguyên command, thực hiện lại từ đầu và nhiều resources.

Đơn giản nên còn nhiều hạn chế 


## 3. Astronomer Cosmos giải quyết vấn đề 

**Astronomer Cosmos** là Python package mã nguồn mở, phát triển bởi Astronomer theo Apache License 2.0. Cài package `astronomer-cosmos`, import dưới tên `cosmos`. Mục đích là biến dbt graph thành Airflow DAG hoặc TaskGroup tự động và thực thi dbt theo cấu hình.


### 3.1. Trước và Sau khi dùng Cosmos

![Cosmos Architecture](./imgs/cosmos_before_after.png)

Trước khi sử dụng Cosmos, một cách phổ biến để tích hợp dbt với Apache Airflow là dùng BashOperator để thực thi các lệnh như dbt run hoặc dbt build

Mặc dù bên trong dbt project có nhiều models, seeds, snapshots, tests và các mối quan hệ phụ thuộc phức tạp, Airflow chỉ nhìn thấy chúng dưới dạng một task duy nhất ( như trong hình là dbt model)

Cosmos giải quyết vấn đề bằng cách tự động chuyển đổi dependency graph của dbt project thành các Airflow tasks và Task Groups

tách các dbt models thành những tasks có thể được quan sát và quản lý trực tiếp trong Airflow





## 4. Kiến trúc và cơ chế hoạt động

Astronomer Cosmos hoạt động như một **lớp tích hợp (Integration Layer) giữa dbt và Apache Airflow**. Cosmos sử dụng metadata của dbt project để tự động xây dựng Airflow DAG hoặc TaskGroup.

Về cơ bản, Cosmos thực hiện bốn chức năng chính:

1. **Parsing:** Phân tích dbt project để xác định các resource và dependencies.

2. **Rendering** Sau khi thu thập metadata, Cosmos xây dựng dependency graph nội bộ và chuyển đổi các dbt resources thành những Airflow tasks và thiết lập quan hệ phụ thuộc.

3. **Authentication:** Cấu hình kết nối giữa dbt và data warehouse. Sau khi xác định những dbt tasks cần thực thi, Cosmos cần biết dbt sẽ kết nối đến data warehouse nào, sử dụng credentials và target nào

4. **Execution:** Thực thi các lệnh dbt. Sau khi DAG được render, Airflow Scheduler chịu trách nhiệm xác định task nào đủ điều kiện thực thi dựa trên schedule, dependencies, task state

| Thành phần | Trách nhiệm |
|---|---|
| dbt | Định nghĩa logic transformation và dependencies. |
| Cosmos | Map dbt graph sang Airflow tasks, tích hợp dbt execution. |
| Airflow | Orchestration, scheduling, retries, monitoring. |
| Warehouse | Thực thi SQL transformations do adapter gửi đến. |

### DbtDag vs DbtTaskGroup

| | `DbtDag` | `DbtTaskGroup` |
|---|---|---|
| Output | Một DAG Airflow | Một TaskGroup trong DAG  |
| Khi dùng | Workflow chủ yếu là dbt | Pipeline ELT gồm ingestion, transformation, publish,.. |
| Schedule | Cấu hình ngay tại DbtDag | Cấu hình trên DAG cha |



### Core Configuration Components

Astronomer Cosmos cung cấp bốn thành phần cấu hình cốt lõi để kiểm soát quá trình phân tích, chuyển đổi, kết nối và thực thi dbt project trong Apache Airflow.

| Configuration | Trách nhiệm |
|---|---|
| `ProjectConfig` | Xác định dbt project và các artifacts liên quan. |
| `RenderConfig` | Điều khiển quá trình parsing, resource selection và rendering dbt project thành Airflow DAG hoặc TaskGroup. |
| `ProfileConfig` | Quản lý cấu hình kết nối và thông tin xác thực giữa dbt và data warehouse. |
| `ExecutionConfig` | Xác định môi trường và phương thức thực thi các dbt commands. |

Trong đó:

- **ProjectConfig:** dbt project nào sẽ được sử dụng.
- **RenderConfig:** dbt project được phân tích và chuyển đổi thành Airflow DAG như thế nào.
- **ProfileConfig:** dbt sẽ kết nối đến data warehouse nào.
- **ExecutionConfig:** dbt commands sẽ được thực thi ở đâu và bằng phương thức nào.

## 5. Ứng dụng Airflow with dbt using Cosmos vào dự án
---