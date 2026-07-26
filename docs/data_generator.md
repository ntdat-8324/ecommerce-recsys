# Data Generator — Synthetic E-commerce Recommendation Data

## 1. Mục tiêu

Generator Python tạo dữ liệu synthetic tái lập được cho bài toán **Product
Discovery & Conversion Analytics**. Mục tiêu không phải tạo record ngẫu nhiên
độc lập, mà mô phỏng journey user thấy candidate product rồi có thể view,
add-to-cart và purchase. Vì vậy dữ liệu có thể dùng để kiểm tra relationship,
Spark transformation, attribution và feature/label point-in-time.

Profile laptop đang dùng seed `42`, 3.000 user, 1.000 product, 40 category, 150
brand và 90 ngày history. Volume được giảm để chạy local nhưng vẫn giữ temporal
window 7/30 ngày, lifecycle user, catalog version và các tỷ lệ data challenge.

## 2. Causal DAG và thứ tự generate

```mermaid
flowchart TD
  C["Config + seed"] --> U["Users + lifecycle"]
  U --> P["Onboarding preferences"]
  C --> I["Products baseline"]
  I --> V["Product snapshots / state at time t"]
  U --> S["Sessions"]
  P --> R["Recommendation request"]
  S --> R
  V --> M["Candidate impressions\nrank, surface, popularity"]
  R --> M
  M --> F["Funnel state machine\nview → cart → purchase/abandon"]
  P --> F
  V --> F
  F --> E["Behavior events"]
  F --> O["Orders + order items"]
  E --> X["Fault injection + stream replay"]
  O --> Q["Validation + Parquet/JSONL + manifest"]
  X --> Q
```

1. Validate config, khởi tạo NumPy RNG từ `random_seed` và tạo `run_id`.
2. Generate `users`, lifecycle `new`/`regular`/`vip` và onboarding
   `user_preferences`.
3. Generate `products` baseline, sau đó append `product_snapshots` cho price,
   availability hoặc popularity change.
4. Generate `sessions` cho user active; tạo request rồi 5–8 candidate
   impression/request.
5. Resolve product state **as of event time**; funnel state machine quyết định
   action. Purchase mới sinh `orders` và `order_items`.
6. Inject data issue vào raw output, validate invariant, ghi Parquet/JSONL,
   manifest và quality report.

## 3. Domain behavior được mô phỏng

| Signal | Cách ảnh hưởng funnel |
|---|---|
| Onboarding category/brand affinity | Candidate hợp preference có xác suất view/cart cao hơn |
| Latent price sensitivity | Trait nội bộ làm user nhạy giá ít mua price bucket cao; không ghi thành source column |
| Product state | Price, active state, popularity phải hợp lệ tại event time |
| Rank và surface | Rank cao/homepage/PDP/cart thay đổi exposure-to-view probability |
| Campaign/flash sale | Tăng traffic và conversion trong window xác định |
| Lifecycle segment | `new` ít history; `regular` baseline; `vip` tenure/activity/purchase history cao hơn |

User `new` có onboarding preference để mô phỏng cold start. VIP đủ thâm niên
được bảo đảm có activity trải trên history và ít nhất một historical purchase.
Do đó purchase không được sinh độc lập: nó là outcome cuối của impression và
funnel event hợp lệ.

## 4. Config chính

`config/generator.yaml` là source of truth; loader validate kiểu, range và key
không được khai báo. Các nhóm config quan trọng:

| Nhóm | Key tiêu biểu | Giá trị demo / ý nghĩa |
|---|---|---|
| Replay | `profile`, `random_seed`, `timezone`, `history_start_date`, `days_history` | `demo`, `42`, UTC, 90 ngày |
| Catalog | `n_users`, `n_products`, `n_categories`, `n_brands` | 3.000 / 1.000 / 40 / 150 |
| Lifecycle | `segment_weights`, `active_user_rate`, `new_user_signup_window_days`, `vip_*` | new 20%, regular 70%, VIP 10% |
| Catalog state | `product_snapshot_change_rate`, `price_change_min_max` | 10% product có snapshot change |
| Skew | `hot_product_fraction`, `hot_product_interaction_share` | top 5% product giữ 70% popularity mass |
| Journey | `daily_active_user_rate`, `sessions_per_active_user`, `requests_per_session`, `impressions_per_request` | 1 session/request active user, 5–8 impression/request |
| Funnel | `view_after_impression_base`, `cart_after_view_base`, `purchase_after_cart_base` | base probability, còn bị điều chỉnh bởi signal domain |
| Offline issue | `schema_evolution_offset_days`, `duplicate_rate_offline`, `conflicting_duplicate_rate_offline` | cutover ngày 45; 2% duplicate tổng, trong đó 0,5% conflict |
| Streaming issue | `burst_multiplier`, `burst_windows`, `late_arrival_rate`, `late_delay_min_max`, `out_of_order_rate`, `duplicate_rate_stream` | 25×, late 12%, delay 5–45 phút, replay 1,5% |

`segment_weights` là phân phối population để mô phỏng domain; workload skew cho
Spark đến từ hot `product_id`, không phải từ segment.

## 5. Output và source boundary

| Artifact | Format / đường dẫn | Vai trò |
|---|---|---|
| Historical source | Parquet tại `data/generated/<run_id>/historical/` | 10 source table cho offline backfill |
| Stream replay | JSONL `stream_replay/behavior_events.jsonl` | Delivery order có burst/late/out-of-order/replay |
| Manifest | JSON | `run_id`, config fingerprint, schema, count, path, elapsed time |
| Quality report | Markdown | Re-measure output bằng consumer view |
| Source landing | `s3://src-ecommerce-offline/offline/run_id=<run_id>/` | Historical Parquet + manifest sau loader |

Generator chỉ ghi artifact local. `source_loader.py` upload historical Parquet
và manifest lên MinIO, đặt SHA-256 vào object metadata; object cùng key/cùng
content được skip, khác content fail thay vì overwrite. Đây là source boundary
giữa generator và lakehouse, không phải Bronze.

## 6. Data challenge được tạo và cách đo

| Challenge | Cơ chế generate | Output evidence |
|---|---|---|
| Skew | Weighted candidate selection ưu tiên top 5% hot product | Hot-product interaction share |
| High cardinality | session/request/impression/event/order ID gần unique | Distinct ratio theo key |
| Schema evolution | Event v1 thiếu `device_type`/`campaign_id`; v2 có nullable rollout field | Version count/null rate |
| Offline duplicate | Exact replay và conflicting payload cùng `event_id` | Count/rate theo payload và event ID |
| Burst | Flash-sale delivery rate 25× | Event/minute peak so với baseline |
| Late | `created_ts` muộn 5–45 phút | Lateness distribution |
| Out-of-order | Delivery order có business timestamp lùi | Inversion theo JSONL order |
| Stream duplicate | Replay `event_id` trên JSONL | Distinct event ID ratio |

`faults.py` chỉ inject/serialize fault có chủ đích. `quality_report.py` đọc lại
Parquet/JSONL đã ghi và đo output; nó không dùng state trong memory của generator.

## 7. Validation và reproducibility

Generator fail run nếu hard invariant không đúng: FK user/product/session/
request/impression/order, session chronology, request có impression, event
attribution, purchase-to-order, order arithmetic, snapshot as-of và preference
weight. Test cùng seed/config cho output deterministic; đổi seed tạo catalog
khác nhưng vẫn giữ distribution/rule contract.

Chạy generator và report:

```bash
uv run python -B -m src.ecommerce_generator.cli --checkpoint issues
uv run python -B -m src.ecommerce_generator.quality_report --run-id <run_id>
uv run python -m src.ecommerce_generator.source_loader --run-id <run_id>
```

Run 90 ngày đã dùng cho offline evidence là `catalog-42-f211831e32d3`. Quality
metric chi tiết của run này nằm tại [quality_report.md](quality_report.md).

## 8. Ranh giới hiện tại

JSONL replay đã tồn tại nhưng PostgreSQL app, Debezium, Kafka và Flink chưa
được triển khai. Vì vậy report hiện chứng minh **khả năng tạo** data streaming,
không claim đã xử lý streaming end-to-end.
