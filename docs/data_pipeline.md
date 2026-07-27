# Data Pipeline — Offline Lakehouse Processing

## 1. Mục tiêu và kiến trúc đã chạy

Pipeline offline biến synthetic historical source thành curated analytics,
feature và label cho bài toán product discovery. Lakehouse dùng MinIO + Delta
Lake; Hive Metastore làm catalog và Trino để query/kiểm chứng. Spark chạy trong
container riêng, còn DP1 dùng Python Delta-RS nên không cần Spark.

```mermaid
flowchart LR
  A["Generated Parquet"] --> B["MinIO source landing\nimmutable run_id"]
  B --> C["DP1 Python Delta-RS\nBronze raw_*"]
  C --> D["DP2 Spark\nCurated Silver"]
  D --> E["Gold OBT funnel"]
  D --> F["DP3 feature + label"]
  G["Hive Metastore"] --- C
  G --- D
  G --- E
  G --- F
  H["Trino"] --> C
  H --> D
  H --> E
  H --> F
```

`data/generated/` là local artifact tái sinh được. Source landing là dữ liệu
đầu vào immutable; Bronze là raw Delta có audit; Silver là lớp canonical/dim/
fact; Gold là OBT và feature/label. Chi tiết table/column/key ở
[schema_design.md](schema_design.md).

## 2. Hạ tầng và storage layout

| Thành phần | Vai trò đã dùng |
|---|---|
| MinIO | Source bucket `src-ecommerce-offline` và lakehouse bucket `lakehouse` |
| Delta Lake | Transaction log `_delta_log` cho Bronze, Silver, Gold trên MinIO |
| Hive Metastore + PostgreSQL | Catalog metadata cho Delta table |
| Spark 4.0.1 | DP2/Gold/DP3 batch transform |
| Trino | Query và kiểm chứng output Delta |

Compose được tách theo capability: `compose.yaml` cho MinIO/source,
`infra/compose.offline.yaml` cho metastore/Hive/Trino, và
`infra/compose.spark.yaml` cho Spark Master/Worker. Cấu hình Spark giữ Delta,
S3A MinIO, Hive catalog và giới hạn resource local trong
`infra/spark/conf/spark-defaults.conf`.

## 3. DP1 — Historical source landing → Bronze

`pipelines/offline/dp1_ingest_bronze.py` đọc 10 source table Parquet của một
`run_id` từ MinIO, thêm audit metadata rồi ghi Delta `raw_*`:

```text
users                         → raw_users
user_preferences              → raw_user_preferences
products / product_snapshots  → raw_products / raw_product_snapshots
sessions                      → raw_sessions
recommendation requests       → raw_recommendation_requests
recommendation impressions    → raw_recommendation_impressions
behavior events               → raw_behavior_events
orders / order_items          → raw_orders / raw_order_items
```

Audit field là `source_run_id`, `source_file`, `ingest_ts`, `batch_id`. DP1
giữ business column gốc và chạy full-history overwrite idempotent theo scope
mini coursework. Nó không canonicalize hay deduplicate business data; đó là
nhiệm vụ DP2.

## 4. DP2 — Bronze → Curated Silver

DP2 được tách thành entrypoint điều phối và `build_silver_tables.py` chứa
business transform. Job đọc 10 Bronze Delta table, validate, ghi/register 8
Silver Delta table sau đây:

| Output | Grain | Transform |
|---|---|---|
| `stg_behavior_events` | event | Canonical v1/v2; newest `ingestion_ts` theo `event_id`; validate session/product/time |
| `stg_quarantine_events` | rejected event row | Giữ duplicate/relation rejection và lineage |
| `stg_recommendation_requests` | request | Normalize timestamp/context |
| `stg_recommendation_impressions` | exposure | Normalize timestamp, dedup `impression_id` |
| `fact_order_item` | order line | Join header/order item, giữ paid/revenue fields |
| `dim_product` | product version | Baseline + snapshot SCD Type 2 |
| `stg_users` | user | Curated copy |
| `stg_user_preferences` | user preference | Curated copy cho cold start |

`sessions` là lookup để kiểm tra behavior event; `orders` là header để dựng
`fact_order_item`, vì vậy hai source table này không được materialize thành
Silver table riêng.

### Data quality xử lý bởi Spark

| Vấn đề | Rule DP2 | Kết quả run 90 ngày |
|---|---|---:|
| Schema evolution | Cast explicit canonical v1/v2, field v1 nullable | 2.954 v1; 9.824 v2 |
| Duplicate event | Window `event_id`, giữ latest ingestion, reject remainder | 12.778 raw = 12.527 clean + 251 quarantine |
| Residual event duplicate | Unique `event_id` sau canonical | 0 |
| Impression/order integrity | Dedup ID, join order header | duplicate/missing header = 0 |
| Product SCD2 | One current row, effective range hợp lệ | 1.100 version; violation = 0 |

## 5. Gold OBT — Product Discovery Funnel

`dp2_gold_obt_entrypoint.py` đọc clean impression, canonical behavior và paid
order item từ Silver rồi ghi `gold.obt_product_discovery_funnel`. Grain là
`product_id × funnel_date × surface`; funnel date lấy từ impression để giữ
denominator nhất quán.

Attribution yêu cầu behavior khớp `impression_id`, user và product; purchase
cần thêm order item PAID khớp `order_id`, user và product. OBT có các measure:
`impression_count`, `view_count`, `add_to_cart_count`, `purchase_count`,
`attributed_order_item_count`, `attributed_unit_count`, `attributed_revenue`.

Run 90 ngày: 25.087 impression tạo 16.725 OBT row, 9.191 view, 2.340 cart, 996
purchase, 996 paid order item, 185.787,11 revenue; attribution mismatch và
funnel gap bằng 0.

## 6. DP3 — Offline feature và conversion label

`dp3_offline_features_entrypoint.py` đọc Curated Silver, không dùng OBT làm
input. Output Gold gồm:

| Table | Input | Contract |
|---|---|---|
| `feat_user_behavior_sequence` | behavior | Bounded history tối đa 50 action đến anchor event |
| `feat_user_engagement` | behavior | View/cart/purchase windows 30 phút, 24 giờ, 7 ngày |
| `feat_product_discovery` | behavior + product SCD2 | Product signal enriched bằng version as-of event time |
| `label_impression_conversion` | impression + behavior | Positive nếu cart/purchase cùng user/product trong 24 giờ sau impression |

Feature chỉ dùng data đến anchor event; label dùng window sau
`prediction_timestamp`, do đó validation kiểm tra không positive label nào
nằm ngoài 24 giờ. Run 90 ngày tạo 12.527 row mỗi feature event-grain, 25.087
label, 2.537 positive label; duplicate key/null timestamp/SCD2 unmatched đều 0.

## 7. Spark baseline và optimization evidence

Baseline read-only `dp2_bronze_to_silver.py` đọc 10 Bronze table với AQE tắt
và không ghi Silver. Production DP2 bật AQE, adaptive coalescing và broadcast
lookup `sessions`/`products` nhỏ trong quality join.

Optional flag `--optimization-proof` nằm trong chính DP2, không tạo benchmark
pipeline/bucket table riêng. Nó đọc raw Bronze behavior/product trước
Silver/cache, chạy cùng join-aggregate theo `product_id` với AQE OFF rồi ON và
so output signature. Cùng proof profile `countDistinct(event_id)` và
`approx_count_distinct(event_id, 0.05)` cho high cardinality.

| Metric proof hiện tại | Giá trị |
|---|---:|
| Raw behavior input / product group / max group | 12.778 / 918 / 242 |
| AQE OFF / ON runtime | 9,054396s / 1,368383s |
| Exact / approximate distinct event ID | 12.527 / 12.384 |
| Approximate observed error | 1,1415% |
| Output reconciliation | Pass |

Hai lượt AQE chạy tuần tự trên laptop nên lượt sau hưởng lợi từ warm
metadata/file-system cache. Vì vậy số trên chứng minh cùng input/output và
plan OFF/ON có thể tái lập; chúng không được diễn giải là AQE luôn nhanh hơn
6,62 lần. Với key near-unique ở demo scale, hash partition mặc định là phù hợp;
không materialize bucketing/salting chỉ để tạo code benchmark không có consumer.

## 8. Evidence và phạm vi chưa triển khai

Mỗi job ghi JSON evidence vào `reports/dp1/`, `reports/dp2/`, hoặc `reports/dp3/`;
Trino đã được dùng để kiểm tra output row count và invariant. Unit/contract test
đã pass 41 test ở lần kiểm tra gần nhất.

Airflow orchestration, compaction/query benchmark, DataHub lineage/contract,
PostgreSQL app/CDC/Kafka và Flink streaming chưa được triển khai. Chúng không
được mô tả như capability đã chạy trong báo cáo này.
