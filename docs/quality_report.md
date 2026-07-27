# Quality Report — Synthetic E-commerce Data

## Phạm vi đo

Báo cáo này ghi nhận chất lượng của output generator run 90 ngày. Chỉ số được
đo lại từ Parquet/JSONL đã persist, không lấy từ biến trong memory hay count do
fault injector tự khai báo. Xử lý Spark Silver được báo cáo riêng trong
`data_pipeline.md`.

- **Run ID:** `catalog-42-f211831e32d3`
- **Nguồn đo:** `data/generated/catalog-42-f211831e32d3` (đọc lại Parquet và JSONL đã ghi)
- **Cấu hình:** profile `demo`, seed `42`, fingerprint `f211831e32d3`

> Báo cáo này không dùng object generator trong RAM hoặc `01.3.2_issue_injection_report.json`. Mọi chỉ số bên dưới được tính lại từ file output, theo góc nhìn của consumer downstream.

## 1. Lưu trữ và volume

Historical output gồm **586 Parquet part** (~5.72 MiB), theo layout `historical/table=<table>/[date-partition]/part-00000.parquet`.
Stream output là `stream_replay/behavior_events.jsonl`, theo thứ tự simulated producer delivery.

| Bảng quan trọng | Số row raw |
|---|---:|
| users | 3,000 |
| sessions | 3,858 |
| recommendation_requests | 3,858 |
| recommendation_impressions | 25,087 |
| behavior_events | 12,778 |
| orders | 927 |

## 2. Offline data problems

### 2.1 Skew và high cardinality

| Kiểm tra skew | Thiết kế | Đo từ Parquet output |
|---|---:|---:|
| Top 5% hot product | 70% popularity mass | 50 product tạo 58.94% raw interaction |

| ID / bảng | Số row raw | Distinct ID | Distinct ratio |
|---|---:|---:|---:|
| sessions / session_id | 3,858 | 3,858 | 100.00% |
| recommendation_requests / request_id | 3,858 | 3,858 | 100.00% |
| recommendation_impressions / impression_id | 25,087 | 25,087 | 100.00% |
| behavior_events / event_id | 12,778 | 12,527 | 98.04% |
| orders / order_id | 927 | 927 | 100.00% |

Hot-product interaction share không bắt buộc bằng đúng popularity mass: candidate còn bị ảnh hưởng bởi onboarding preference, rank, availability và funnel conversion. Giá trị đo được vẫn cho thấy concentration đủ mạnh để tạo skew cho Spark xử lý ở phase sau.

### 2.2 Schema evolution và duplicate

| Kiểm tra | Thiết kế | Đo từ Parquet output |
|---|---:|---:|
| Event schema v1 / v2 | cutover sau 45 ngày | 2,954 / 9,824 |
| `device_type` null ở v1 / v2 | 100% / ~0% | 100.00% / 0.00% |
| `campaign_id` null ở v1 / v2 | 100% / optional theo campaign context | 100.00% / 91.52% |
| Exact duplicate | 1.5% của clean events | 188 (1.50%) |
| Conflicting duplicate | 0.5% của clean events | 63 (0.50%) |

`device_type` là field bắt buộc ở v2 nên null-rate v1/v2 chứng minh cutover rõ
ràng. `campaign_id` là context tùy chọn: null ở v2 không đồng nghĩa field không
tồn tại. Duplicate được phân loại bằng `event_id` và payload (`event_type`,
event time, product, price, payload hash), không dựa vào count do generator
công bố. Với input Bronze của run 90 ngày, Spark Silver đã reconcile 12.778 raw
row thành 12.527 clean row và 251 quarantine row, không còn duplicate `event_id`.

## 3. Streaming data problems

| Kiểm tra | Thiết kế | Đo từ JSONL replay output |
|---|---:|---:|
| Stream rows / distinct event ID | — | 12,715 / 12,527 |
| Burst peak / baseline / multiplier | 25× | 25 / 1 event/phút / 25.00× |
| Late arrival | 12.0%, delay 5–45 phút | 1,524 (12.17%) |
| Out-of-order theo delivery order | 8.0% được inject metadata | 2,527 inversion (19.88%) |
| Stream duplicate replay | 1.5% của clean events | 188 (1.50%) |

Late arrival được đo bằng `created_ts - event_timestamp` lớn hơn hoặc bằng delay tối thiểu cấu hình. Out-of-order được đo lại bằng số lần business `event_timestamp` lùi khi đọc JSONL theo delivery order; vì burst và late cùng tác động arrival order, chỉ số này là hiện tượng consumer thật nhìn thấy, không nhất thiết bằng đúng tỷ lệ injection metadata.

## 4. Cách tái lập và giới hạn hiện tại

```bash
uv run python -B -m src.ecommerce_generator.cli --checkpoint issues
uv run python -m src.ecommerce_generator.source_loader --run-id <run_id>
uv run python -B -m src.ecommerce_generator.quality_report --run-id catalog-42-f211831e32d3
```

Báo cáo này chỉ đo lại local Parquet/JSONL đã ghi, không đo object MinIO. Historical landing được kiểm chứng riêng bằng object count, byte size và SHA-256 metadata; Kafka output thật, Spark/Flink mới là nơi chứng minh xử lý skew, canonical schema, duplicate, watermark và late sink.
