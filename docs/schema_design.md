# Schema Design — E-commerce Product Discovery Platform

## 1. Phạm vi và quy ước

Tài liệu này mô tả schema vật lý và logical relationship của phần đã triển khai
trong mini coursework: generated source, MinIO landing, Bronze Delta, Curated
Silver Delta và Gold Delta. PostgreSQL application/CDC, Kafka/Flink, Airflow,
DataHub và feature store chưa được triển khai nên không được tính là table hiện
hữu ở đây.

- Timestamp: UTC, physical type `timestamp(us, tz=UTC)` ở source.
- Tiền: `decimal(18,2)`; không dùng `float` cho price/amount.
- Key: ID synthetic ổn định theo `run_id`; PK/FK ở lakehouse là **logical
  contract** được Spark validate, Delta Lake không enforce FK như OLTP.
- Business time: `event_timestamp`, `request_timestamp`,
  `impression_timestamp`. `ingestion_ts` là thời điểm platform nhận event.

## 2. Table inventory và naming

| Zone | Số table | Entity hiện có |
|---|---:|---|
| Generated source / MinIO landing | 10 | `users`, `user_preferences`, `products`, `product_snapshots`, `sessions`, `recommendation_requests`, `recommendation_impressions`, `behavior_events`, `orders`, `order_items` |
| Bronze Delta | 10 | `raw_` + tên source tương ứng |
| Curated Silver Delta | 8 | `stg_behavior_events`, `stg_quarantine_events`, `stg_recommendation_requests`, `stg_recommendation_impressions`, `fact_order_item`, `dim_product`, `stg_users`, `stg_user_preferences` |
| Gold Delta | 5 | `obt_product_discovery_funnel`, `feat_user_behavior_sequence`, `feat_user_engagement`, `feat_product_discovery`, `label_impression_conversion` |

| Role | Quy ước | Ví dụ |
|---|---|---|
| Source | Business name | `behavior_events` |
| Bronze | `raw_<source>` | `raw_behavior_events` |
| Silver staging/reject | `stg_<subject>` | `stg_quarantine_events` |
| Silver dimension/fact | `dim_` / `fact_` | `dim_product`, `fact_order_item` |
| Gold analytics | `obt_` | `obt_product_discovery_funnel` |
| Gold feature/label | `feat_` / `label_` | `feat_user_engagement`, `label_impression_conversion` |

## 3. Zone lineage

```mermaid
flowchart LR
  G["Generator\n10 source datasets"] --> L["MinIO source landing\nParquet + manifest"]
  L -->|"DP1 Python / Delta-RS"| B["Bronze Delta\nraw_*"]
  B -->|"DP2 Spark"| S["Curated Silver Delta\nstg_*, dim_*, fact_*"]
  S -->|"DP2 Gold"| O["Gold OBT\nobt_product_discovery_funnel"]
  S -->|"DP3 Spark"| F["Gold feature/label\nfeat_*, label_*"]
  H["Hive Metastore"] --- B
  H --- S
  H --- O
  H --- F
  T["Trino"] --> B
  T --> S
  T --> O
  T --> F
```

Bronze giữ nguyên business column của source và thêm audit column
`source_run_id`, `source_file`, `ingest_ts`, `batch_id`. Source landing là
immutable theo `run_id`; Bronze/Silver/Gold là Delta table trên MinIO.

## 4. Source và Bronze contract

Schema-as-code nằm tại `src/ecommerce_generator/schemas.py`. Bảng dưới ghi tất
cả physical field source; `?` nghĩa nullable. Bronze giữ các field này và thêm
bốn audit field nêu trên.

### 4.1 User và catalog

| Table / grain / PK | Columns |
|---|---|
| `users` — một user; PK `user_id` | `user_id:int64`, `signup_ts:timestamp`, `city:string`, `segment:string`, `age_bucket:int16`, `is_active:boolean`, `created_ts:timestamp`, `updated_ts:timestamp` |
| `user_preferences` — một preference/user; PK `user_preference_id` | `user_preference_id:string`, `user_id:int64` FK, `preference_type:string`, `preference_value:string`, `preference_weight:double`, `source:string`, `created_ts:timestamp`, `updated_ts:timestamp` |
| `products` — baseline product; PK `product_id` | `product_id:int64`, `product_name:string`, `category_id:int64`, `category_name:string`, `brand_id:int64`, `brand_name:string`, `base_price:decimal`, `current_price:decimal`, `price_bucket:int16`, `popularity_weight:double`, `is_active:boolean`, `created_ts:timestamp`, `updated_ts:timestamp` |
| `product_snapshots` — product state change; PK `product_snapshot_id` | `product_snapshot_id:string`, `product_id:int64` FK, `snapshot_timestamp:timestamp`, `current_price:decimal`, `price_bucket:int16`, `popularity_weight:double`, `is_active:boolean`, `change_reason:string`, `campaign_id:string?`, `created_ts:timestamp`, `snapshot_date:date` |

`products` chỉ giữ baseline. Mọi thay đổi giá, availability hay popularity sau
đó được append vào `product_snapshots`; vì vậy DP2 có thể dựng `dim_product`
SCD2 và DP3 có thể join state đúng tại thời điểm event.

### 4.2 Session, request và exposure

| Table / grain / PK | Columns |
|---|---|
| `sessions` — browsing session; PK `session_id` | `session_id:string`, `user_id:int64` FK, `session_start_ts:timestamp`, `session_end_ts:timestamp`, `entry_source:string`, `session_end_reason:string`, `created_ts:timestamp`, `updated_ts:timestamp` |
| `recommendation_requests` — request recommendation; PK `request_id` | `request_id:string`, `user_id:int64` FK, `session_id:string` FK, `request_timestamp:timestamp`, `surface:string`, `context_product_id:int64?` FK, `context_category_id:int64?`, `device_type:string`, `campaign_id:string?`, `created_ts:timestamp`, `request_date:date` |
| `recommendation_impressions` — candidate exposure; PK `impression_id` | `impression_id:string`, `request_id:string` FK, `user_id:int64` FK, `session_id:string` FK, `impression_timestamp:timestamp`, `candidate_product_id:int64` FK, `rank_position:int32`, `candidate_source:string`, `surface:string`, `retrieval_score:double`, `created_ts:timestamp` |

`request_id` là point-in-time boundary của recommendation. `impression_id` là
attribution key nối candidate đã hiển thị với action và purchase downstream.

### 4.3 Behavior và commerce transaction

| Table / grain / PK | Columns |
|---|---|
| `behavior_events` — emitted action; dedup key `event_id` | `event_id:string`, `event_type:string`, `event_timestamp:timestamp`, `created_ts:timestamp`, `ingestion_ts:timestamp`, `user_id:int64` FK, `session_id:string` FK, `product_id:int64` FK, `category_id:int64`, `brand_id:int64`, `request_id:string?` FK, `impression_id:string?` FK, `order_id:string?` FK, `price:decimal`, `quantity:int32`, `page_context:string?`, `rank_position:int32?`, `device_type:string?`, `campaign_id:string?`, `payload_hash:string`, `event_date:date`, `schema_version:int16` |
| `orders` — order header; PK `order_id` | `order_id:string`, `user_id:int64` FK, `session_id:string` FK, `order_timestamp:timestamp`, `status:string`, `gross_amount:decimal`, `discount_amount:decimal`, `net_amount:decimal`, `coupon_code:string?`, `order_date:date`, `created_ts:timestamp`, `updated_ts:timestamp` |
| `order_items` — product line; PK `order_item_id` | `order_item_id:string`, `order_id:string` FK, `product_id:int64` FK, `quantity:int32`, `unit_price:decimal`, `discount_amount:decimal`, `line_amount:decimal`, `created_ts:timestamp` |

Raw `behavior_events` cố ý cho phép trùng `event_id` để mô phỏng duplicate.
`payload_hash` phân biệt exact replay với conflicting payload; Silver không
dùng hash làm key, mà deduplicate theo `event_id` và `ingestion_ts`.

### 4.4 Relationship contract

```mermaid
erDiagram
  USERS ||--o{ USER_PREFERENCES : declares
  USERS ||--o{ SESSIONS : starts
  USERS ||--o{ RECOMMENDATION_REQUESTS : makes
  USERS ||--o{ BEHAVIOR_EVENTS : generates
  USERS ||--o{ ORDERS : places
  PRODUCTS ||--o{ PRODUCT_SNAPSHOTS : versions
  PRODUCTS ||--o{ RECOMMENDATION_IMPRESSIONS : candidate
  PRODUCTS ||--o{ BEHAVIOR_EVENTS : interacted
  PRODUCTS ||--o{ ORDER_ITEMS : purchased
  SESSIONS ||--o{ RECOMMENDATION_REQUESTS : contains
  SESSIONS ||--o{ BEHAVIOR_EVENTS : contains
  RECOMMENDATION_REQUESTS ||--|{ RECOMMENDATION_IMPRESSIONS : returns
  RECOMMENDATION_IMPRESSIONS o|--o{ BEHAVIOR_EVENTS : attributes
  ORDERS ||--|{ ORDER_ITEMS : contains
  ORDERS o|--o{ BEHAVIOR_EVENTS : purchase_event
```

Hard invariants: session end không trước start; event thuộc session hợp lệ và
`created_ts >= event_timestamp`; purchase có order; order item total bằng order
net amount; request có ít nhất một impression; event attributed phải khớp
user/product của impression; snapshot dùng tại event time phải là version gần
nhất không ở tương lai.

## 5. Curated Silver, dim/fact và Gold

| Output | Logical key/grain | Direct upstream | Transform chính |
|---|---|---|---|
| `stg_behavior_events` | `event_id` | `raw_behavior_events` + session/product lookup | canonical v1/v2, valid relation, newest ingestion event |
| `stg_quarantine_events` | rejected row | `raw_behavior_events` | duplicate/relation reject + reason/lineage |
| `stg_recommendation_requests` | `request_id` | `raw_recommendation_requests` | timestamp/context normalization |
| `stg_recommendation_impressions` | `impression_id` | `raw_recommendation_impressions` | timestamp normalization, ID dedup |
| `fact_order_item` | `order_item_id` | `raw_orders` + `raw_order_items` | order header join, paid line/revenue fields |
| `dim_product` | (`product_id`, `valid_from_ts`) | `raw_products` + `raw_product_snapshots` | SCD2 version history |
| `stg_users` | `user_id` | `raw_users` | curated copy |
| `stg_user_preferences` | `user_preference_id` | `raw_user_preferences` | curated copy |
| `obt_product_discovery_funnel` | product × date × surface | Silver impression/event/order item | attributed funnel aggregate |
| `feat_user_behavior_sequence` | user × anchor event | Silver behavior | bounded action history |
| `feat_user_engagement` | user × anchor event | Silver behavior | rolling engagement windows |
| `feat_product_discovery` | product × anchor event | behavior + `dim_product` | discovery signal + SCD2 point-in-time enrich |
| `label_impression_conversion` | impression × candidate product | impression + downstream behavior | conversion in 24h label window |

`sessions` chỉ là DP2 lookup; `orders` là header của `fact_order_item`, nên
không có Silver session/order-header table độc lập. Đây là quyết định giảm table
không có consumer, không phải mất dữ liệu source.

### 5.1 Curated relationship và downstream lineage

```mermaid
erDiagram
  STG_USERS {
    bigint user_id PK
    timestamp signup_ts
  }
  STG_USER_PREFERENCES {
    string user_preference_id PK
    bigint user_id FK
    string preference_type
    string preference_value
  }
  DIM_PRODUCT {
    bigint product_id PK
    timestamp valid_from_ts PK
    timestamp valid_to_ts
    boolean is_current
  }
  STG_RECOMMENDATION_REQUESTS {
    string request_id PK
    bigint user_id FK
    string session_id
    timestamp request_timestamp
  }
  STG_RECOMMENDATION_IMPRESSIONS {
    string impression_id PK
    string request_id FK
    bigint user_id FK
    bigint candidate_product_id FK
    timestamp impression_timestamp
  }
  STG_BEHAVIOR_EVENTS {
    string event_id PK
    bigint user_id FK
    bigint product_id FK
    string impression_id FK
    string order_id
    timestamp event_timestamp
  }
  FACT_ORDER_ITEM {
    string order_item_id PK
    string order_id FK
    bigint user_id FK
    bigint product_id FK
    decimal line_amount
  }
  OBT_PRODUCT_DISCOVERY_FUNNEL {
    bigint product_id PK
    date funnel_date PK
    string surface PK
    bigint impression_count
    bigint purchase_count
  }
  LABEL_IMPRESSION_CONVERSION {
    string impression_id PK
    bigint candidate_product_id PK
    timestamp prediction_timestamp
    int label
  }

  STG_USERS ||--o{ STG_USER_PREFERENCES : has
  STG_USERS ||--o{ STG_RECOMMENDATION_REQUESTS : makes
  STG_USERS ||--o{ STG_RECOMMENDATION_IMPRESSIONS : sees
  STG_USERS ||--o{ STG_BEHAVIOR_EVENTS : generates
  DIM_PRODUCT ||--o{ STG_BEHAVIOR_EVENTS : state_as_of_event
  DIM_PRODUCT ||--o{ FACT_ORDER_ITEM : purchased_product
  STG_RECOMMENDATION_REQUESTS ||--|{ STG_RECOMMENDATION_IMPRESSIONS : returns
  STG_RECOMMENDATION_IMPRESSIONS o|--o{ STG_BEHAVIOR_EVENTS : attributes
  STG_RECOMMENDATION_IMPRESSIONS ||--o{ LABEL_IMPRESSION_CONVERSION : labels
  STG_BEHAVIOR_EVENTS ||--o{ OBT_PRODUCT_DISCOVERY_FUNNEL : aggregates
  FACT_ORDER_ITEM ||--o{ OBT_PRODUCT_DISCOVERY_FUNNEL : revenue
```

| Output | Upstream và relationship |
|---|---|
| `stg_behavior_events` | `raw_behavior_events` left-semi checks session/product; window `event_id` ordered by newest `ingestion_ts` |
| `stg_quarantine_events` | Rejected row từ cùng raw event window, giữ rejection reason |
| `stg_recommendation_requests` | One-to-one conformed projection của `raw_recommendation_requests` |
| `stg_recommendation_impressions` | One-to-one conformed projection/dedup của `raw_recommendation_impressions` |
| `fact_order_item` | `raw_order_items` inner join `raw_orders` theo `order_id` |
| `dim_product` | Union product baseline với snapshot, tạo effective interval theo `product_id` |
| `obt_product_discovery_funnel` | Impression join attributed behavior qua impression/user/product, rồi paid order item qua order/user/product |
| `feat_*` | `stg_behavior_events`; `feat_product_discovery` join thêm SCD2 as-of event time |
| `label_impression_conversion` | Impression left join future cart/purchase cùng user/product trong cửa sổ 24 giờ |

### 5.2 SCD Type 2 `dim_product`

`valid_from_ts` là thời điểm version có hiệu lực; `valid_to_ts` là bắt đầu của
version kế tiếp, `NULL` cho current version; `is_current` là cờ derived được
lưu/validate. Mỗi `product_id` phải có đúng một current row và không overlap
validity range. DP3 join product state theo:

```sql
event.product_id = dim.product_id
AND event.event_timestamp >= dim.valid_from_ts
AND (event.event_timestamp < dim.valid_to_ts OR dim.valid_to_ts IS NULL)
```

### 5.3 Feature timestamp và label contract

| Table | Entity/key | Point-in-time field | Audit field | Leakage rule |
|---|---|---|---|---|
| `feat_user_behavior_sequence` | `user_id`, anchor event | `event_timestamp` | `created_ts` | chỉ action không muộn hơn anchor |
| `feat_user_engagement` | `user_id`, anchor event | `event_timestamp` | `created_ts` | rolling windows kết thúc tại anchor |
| `feat_product_discovery` | `product_id`, anchor event | `event_timestamp` | `created_ts` | SCD2 as-of event time |
| `label_impression_conversion` | `impression_id`, candidate product | `prediction_timestamp` | `created_ts` | action positive trong `(prediction_timestamp, +24h]` |

## 6. Partition và data quality

Source Parquet partition theo date khi có temporal grain: `snapshot_date`,
`session_date`, `request_date`, `impression_date`, `event_date`, `order_date`.
Silver `stg_behavior_events` partition theo `event_date`; Gold feature output
partition theo `feature_date`; OBT partition theo `funnel_date`.

Run 90 ngày đã xác nhận: 12.778 raw behavior row = 12.527 clean + 251
quarantine; residual duplicate event ID, duplicate impression/order item,
missing order header và product SCD2 violation đều bằng 0. Đây là contract được
Spark validation/report ghi lại, không phải ràng buộc database tự động.
