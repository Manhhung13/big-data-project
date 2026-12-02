# Nền tảng phân tích sự kiện chứng khoán Việt Nam

Bản tích hợp local tại `D:\BigData`: **crawler VN30 + CafeF/VnExpress → Kafka → HDFS/Spark Batch B1–B7 + Spark Structured Streaming → Elasticsearch → Streamlit**.

- Crawler và reference doanh nghiệp lấy từ `origin/crawl-data` (`52a937d`).
- Batch lấy từ `origin/Batch-layer` (`e2dcd16`); Serving từ `ce14a67`.
- Mã và kiểm thử Speed của nhóm được giữ trong `stream_processing/` (`488978f`). Đây là prototype file/SQLite. Luồng Kafka/HDFS/Elasticsearch dùng `src/stock_pipeline/`, chia sẻ công thức và baseline với Batch để tránh hai cách tính khác nhau.
- Hướng dẫn cài đặt, chạy, kiểm chứng và giới hạn: [docs/LAMBDA_LOCAL.md](docs/LAMBDA_LOCAL.md).

Trên máy đã chuẩn bị dữ liệu và build image:

```powershell
cd D:\BigData
.\scripts\start_system.ps1 -Live -Speed -Dashboard -Watch
```

Dashboard: http://localhost:8501. HDFS: http://localhost:9870. Dữ liệu tích hợp mới dùng HDFS `/data/current` và index `lambda-current-real-*`; các index cũ được giữ nguyên.

Lần đầu cần chuẩn bị lịch sử và chạy `sync_live.ps1`; watcher sau đó tự đồng bộ khi crawler thấy ngày giao dịch mới. Kết quả đo nằm trong `artifacts/current/` và được tạo lại tại máy chạy; không dùng báo cáo cũ để khẳng định trạng thái đang chạy. Không đưa môi trường Python, log vận hành hoặc cấu hình bí mật lên Git.

Hướng dẫn riêng cho crawler và hợp đồng dữ liệu: [data_ingestion/README.md](data_ingestion/README.md). Snapshot nguồn của nhóm tiếp tục nằm trong `data/bronze/`, phân vùng theo `year=YYYY/month=MM`; bản tích hợp lưu dữ liệu thu thập mới vào namespace và volume riêng.
