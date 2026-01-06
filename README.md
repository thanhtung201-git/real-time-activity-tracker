#  GitHub Activity Tracker – Real-time Data Pipeline

##  Tổng quan
**GitHub Activity Tracker** là dự án xây dựng một **pipeline xử lý dữ liệu thời gian thực (real-time streaming)** nhằm thu thập, xử lý và phân tích **các sự kiện hoạt động công khai từ GitHub**.

Dự án được thiết kế theo tư duy **Data Engineer thực tế**, mô phỏng một hệ thống streaming gần với môi trường production, tập trung vào:
- Streaming ingestion
- Xử lý dữ liệu phân tán
- Khả năng chịu lỗi (fault-tolerant)
- Khả năng mở rộng (scalable)

---

##  Bài toán đặt ra
GitHub liên tục tạo ra số lượng lớn các sự kiện như:
- PushEvent
- PullRequestEvent
- ForkEvent
- WatchEvent ...

**Yêu cầu bài toán:**
- Thu thập dữ liệu **liên tục theo thời gian**
- Phân tích **thời điểm GitHub hoạt động cao nhất**
- Lưu trữ dữ liệu phục vụ phân tích và dashboard
- Hệ thống **không mất dữ liệu khi xảy ra lỗi**

➡ Vì vậy, dự án sử dụng **kiến trúc streaming** thay vì batch truyền thống.

---

##  Kiến trúc hệ thống
GitHub API
↓
Kafka (Raw Events Topic)
↓
Spark Structured Streaming
↓
Processing & Aggregation
↓
PostgreSQL / Kafka ...
↓
Dashboard

### Các tầng kiến trúc
- **Ingestion Layer**  
  Thu thập dữ liệu từ GitHub API và đẩy vào Kafka

- **Processing Layer**  
  Spark Structured Streaming xử lý dữ liệu, áp dụng watermark và aggregation

- **Storage Layer**
  - PostgreSQL: serving layer cho dashboard & truy vấn
  - Kafka : lưu trữ và truyền tải dữ liệu thời gian thực giữa các hệ thống

- **Analytics Layer**
  - Dashboard trực quan hóa dữ liệu theo thời gian thực

---

## Luồng dữ liệu (Data Flow)
1. Kafka Producer gọi GitHub API để lấy dữ liệu sự kiện
2. Dữ liệu thô (JSON) được đẩy vào Kafka topic
3. Spark Structured Streaming đọc dữ liệu từ Kafka
4. Parse, làm sạch và transform dữ liệu
5. Áp dụng **watermark** để xử lý dữ liệu đến muộn (late events)
6. Tổng hợp dữ liệu theo **ngày và giờ**
7. Ghi dữ liệu ra PostgreSQL và Kafka
8. Dashboard truy vấn PostgreSQL để hiển thị dữ liệu real-time
9. Checkpoint giúp Spark khôi phục trạng thái khi có sự cố

---

## Dashboard & Phân tích dữ liệu
Dashboard được xây dựng nhằm **theo dõi và phân tích hoạt động GitHub theo thời gian thực**, bao gồm:
- Tổng số sự kiện theo thời gian
- Phân bố sự kiện theo giờ trong ngày
- Xác định khung giờ GitHub hoạt động cao điểm
- So sánh các loại sự kiện (Push, PR, Fork, …)

➡ Dashboard đóng vai trò **Analytics & Presentation Layer**, giúp dữ liệu dễ hiểu và phục vụ decision-making.

---

## Vì sao sử dụng Kafka?
Kafka được lựa chọn vì:
- Tách biệt ingestion và processing
- Chịu được throughput cao
- Hỗ trợ replay dữ liệu
- Phù hợp cho streaming real-time
- Là chuẩn công nghiệp trong hệ thống dữ liệu lớn

➡ Nếu Spark hoặc Dashboard dừng, dữ liệu **vẫn an toàn trong Kafka**.

---

##  Vì sao sử dụng Spark Structured Streaming?
Spark Structured Streaming phù hợp vì:
- API thống nhất cho batch & streaming
- Hỗ trợ window, aggregation và watermark
- Đảm bảo exactly-once semantics
- Dễ mở rộng khi dữ liệu tăng
- Phù hợp cho hệ thống phân tích real-time

---

## Xử lý lỗi & đảm bảo dữ liệu (Failure Handling)
Hệ thống được thiết kế theo hướng **fault-tolerant**:
- Kafka lưu trữ message → không mất dữ liệu
- Spark sử dụng checkpoint để khôi phục offset
- Watermark hạn chế xử lý lại dữ liệu cũ
- Dữ liệu aggregate được ghi an toàn vào storage

➡ Khi Spark crash hoặc restart, pipeline vẫn tiếp tục xử lý chính xác.

---

##  Khả năng mở rộng (Scaling)
**Hiện tại:**
- Một Kafka topic
- Một Spark streaming job
- Một dashboard phục vụ phân tích

**Hướng mở rộng:**
- Tăng số partition Kafka
- Chạy Spark ở cluster mode
- Tách topic raw / processed / aggregated
- Thêm nhiều dashboard theo use-case
- Monitoring & alerting hệ thống

##  Cấu trúc thư mục dự án
```text
real_time_activity_tracker/
│
├── ingestion_layer/ # Tầng thu thập dữ liệu
│ ├── logs/
│ ├── config.py # Cấu hình ingestion
│ ├── extract_api.py # Gọi GitHub API
│ ├── kafka_admin.py # Quản lý Kafka topic
│ ├── kafka_producer.py # Đẩy event vào Kafka
│ ├── parser.py # Parse dữ liệu JSON
│ ├── schema.py # Schema dữ liệu raw
│ └── requirements.txt
│
├── processing_layer/ # Tầng xử lý streaming
│ ├── logs/
│ ├── spark_session.py # Khởi tạo SparkSession
│ ├── kafka_reader.py # Đọc dữ liệu từ Kafka
│ ├── transformer.py # Làm sạch & transform dữ liệu
│ ├── aggregations.py # Aggregation theo time window
│ ├── data_quality.py # Kiểm tra chất lượng dữ liệu
│ ├── pipeline.py # Orchestrate Spark pipeline
│ ├── schema.py # Schema dữ liệu đã xử lý
│ ├── config.py # Cấu hình processing
│ └── requirements.txt
│
├── storage_layer/ # Tầng lưu trữ dữ liệu
│ ├── base/
│ ├── console/
│ │ └── console_write.py # Ghi dữ liệu ra console (debug)
│ ├── kafka/
│ │ └── kafka_writer.py # Ghi dữ liệu sang Kafka topic khác
│ ├── postgres/
│ │ ├── ddl.sql # Khởi tạo bảng PostgreSQL
│ │ └── postgres_writer.py # Ghi dữ liệu vào PostgreSQL
│ └── s3/
│ └── config.py # Cấu hình ghi dữ liệu lên S3
│
├── dashboard/ # Tầng trực quan hóa
│ ├── app.py # Dashboard chính
│ ├── chart.py # Biểu đồ & visualization
│ ├── data_loader.py # Load dữ liệu từ PostgreSQL
│ ├── config.py # Cấu hình dashboard
│ └── requirements.txt
│
├── observability/ # Logging & monitoring
│ ├── logs/
│ └── metrics_logger.py # Thu thập metric pipeline
│
├── checkpoints/ # Spark checkpoint
├── logs/ # Log toàn hệ thống
│ ├── logger_config.py
│ └── main.log
│
├── vol/ # Volume cho Docker
│ └── config/
│
├── docker-compose.yml # Orchestration services
├── main.py # Entry point pipeline
├── test.py
├── requirements.txt
├── .env
└── README.md
'''