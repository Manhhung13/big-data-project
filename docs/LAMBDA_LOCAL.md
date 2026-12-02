# Cài đặt và vận hành hệ thống Lambda local

## Các phần đã nối

```mermaid
flowchart LR
    C[Crawler VN30 của nhóm] --> K[Kafka]
    N[CafeF và RSS VnExpress] --> K
    P[Parquet lịch sử của nhóm] --> H[HDFS Bronze]
    K --> R[Raw archive HDFS]
    K --> B[Ingest Batch]
    B --> H
    H --> J[Spark Batch B1–B7]
    J --> G[Silver và Gold]
    G --> BL[Baseline công bố]
    K --> S[Spark Structured Streaming]
    BL --> S
    G --> E[Elasticsearch]
    S --> E
    E --> D[Streamlit]
    K --> F[Bronze Parquet theo tháng]
```

Có một broker Kafka dùng KRaft; không khởi động thêm stack Kafka/Zookeeper riêng của crawler. `KAFKA_BROKERS=kafka:9092` áp dụng cho mọi container trong bản tích hợp. Elasticsearch dùng lại volume/network của Serving có sẵn.

Mã crawler lấy từ `origin/crawl-data` tại `52a937d9a6cf65a58fe1e06a28d8ca3c05f5e610`; Batch tại `e2dcd16`, Serving tại `ce14a67`. Mã `stream_processing/` của nhánh `488978f` được giữ để đối chiếu và chạy kiểm thử prototype độc lập. Prototype đó sử dụng file/SQLite, công thức return trong window và chính sách baseline riêng. Luồng tích hợp sử dụng `src/stock_pipeline/streaming.py` với Kafka thật, baseline đã publish từ B5 và cùng transforms với Batch. Không chạy đồng thời hai engine vào cùng index/checkpoint.

`data_ingestion/envelopes.py` bổ sung `schema_version`, `bar_start`, `source_price_unit`, `content_text`, chuẩn hóa UTC và giữ timestamp nguồn. VNDirect/DNSE trả nghìn VND; crawler Mirae đã chia 1000 trước khi gửi. Batch chuyển giá sang VND. Nguồn chưa rõ đơn vị phải khai báo, không suy đoán từ độ lớn giá. Cache crawler chỉ cập nhật sau khi từng Future Kafka được xác nhận. Tin thiếu giờ đăng giữ null và `time_quality=MISSING`; không dùng giờ crawl làm bằng chứng xuất bản hay để tính burst.

## Chuẩn bị lần đầu

Dùng Docker Desktop Linux containers, Docker Compose hỗ trợ `!override`/`!reset`, Python 3.11/3.12. Không thay đổi Parquet/bản Word gốc. Tại `D:\BigData`:

```powershell
py -3.12 -m venv stock_market_serving_dashboard_v2/.venv
.\stock_market_serving_dashboard_v2\.venv\Scripts\python.exe -X utf8 -m pip install -r stock_market_serving_dashboard_v2/requirements.txt
```

Bỏ bước tạo venv nếu đã có môi trường chạy được. Các dependency crawler cài trong image riêng; không cần cài `vnstock` vào venv dashboard. Nguồn VNDirect/DNSE/Mirae không yêu cầu API key trong cấu hình này. Fallback `vnstock` là tùy chọn qua build arg `INCLUDE_VNSTOCK=true` và cấu hình nguồn/key của nhóm.

Nếu chưa có `data/bronze`, lấy snapshot từ remote; lệnh trong điều kiện tránh ghi đè dữ liệu đang có:

```powershell
git fetch origin
if (-not (Test-Path data/bronze)) { git restore --source=origin/crawl-data -- data }
```

Chuẩn bị dữ liệu phục vụ (mặc định 365 ngày cuối nguồn, đủ 30 mã):

```powershell
.\stock_market_serving_dashboard_v2\.venv\Scripts\python.exe -X utf8 scripts/prepare_real.py --data-root data --out artifacts/current --days 365 --price-unit THOUSAND_VND
.\scripts\start_system.ps1 -Live
```

`prepare_real.py` nhận cả layout cũ lẫn layout tháng `year=YYYY/month=MM`. Nó ghi hash, số dòng và khoảng ngày trong `artifacts/current/source_manifest.json`. Thêm `--days 0` để xử lý toàn bộ lịch sử; `--symbols FPT HPG VNM` để thu nhỏ khi chẩn đoán. Thư mục nguồn `stock_market_serving_dashboard_v2/big-data-project-crawl-data/` vẫn được giữ nguyên.

Lưu nguyên snapshot Parquet lên HDFS và chạy B1–B7:

```powershell
docker compose -f docker-compose.yml -f compose.integration.yaml --profile tools run --rm pipeline --config artifacts/current/config.yml archive-source --snapshot crawl-52a937d
.\scripts\run_real_batch.ps1
.\scripts\backfill_events.ps1
```

Archive kiểm SHA-256 từng file sau khi copy; không ghi đè file khác nội dung. Raw toàn bộ lịch sử nằm dưới `/data/current/bronze/source_snapshots/crawl-52a937d/`. `run_real_batch.ps1` tính Silver/Gold cho 365 ngày đã chọn và chạy B6/B7 cho ngày cuối. `backfill_events.ps1` tiếp tục B5–B7 theo từng tháng cho toàn khoảng lịch sử đã chọn, sau đó nạp sự kiện lên Serving; marker thành công ở `event_backfill.json`. Baseline học tối đa 60 ngày giao dịch trước ngày chấm; các ngày đầu chưa đủ dữ liệu giữ UNKNOWN, không tự điền cờ bình thường. Hai script dừng Speed để dành bộ nhớ; bước đồng bộ bên dưới sẽ bật lại.

Lần cài đặt ngày 02/12/2026 đã lưu và kiểm hash đủ 1.124 file nguồn (khoảng ba năm), xử lý khoảng 27/11/2025–26/11/2026 với 240 ngày giao dịch quan sát và hoàn tất backfill 8.834 sự kiện lịch sử. Phạm vi xử lý một năm khác với phạm vi snapshot ba năm; số sự kiện có thể đổi khi đồng bộ thêm dữ liệu hậu sự kiện. Đây là kết quả của lần chạy đã lưu, cần kiểm tra runtime riêng để xác nhận dịch vụ đang chạy.

## Bật dữ liệu trực tiếp

Crawler gửi nến mới của 30 mã và tin CafeF; `news-collector` lấy RSS kinh doanh VnExpress mỗi 60 giây. Bronze sink lưu một bản Parquet phụ trong `artifacts/live-bronze/` mỗi giờ. Bản tin JSON hỏng được giữ tại `_rejected/kafka.jsonl`, không làm consumer kẹt ở một offset. HDFS raw archive của Speed vẫn giữ bytes Kafka độc lập.

Sau khi Batch lịch sử hoàn tất, đồng bộ dữ liệu Kafka và baseline của ngày đang quan sát:

```powershell
.\scripts\sync_live.ps1
# Có thể chỉ định khoảng ngày:
# .\scripts\sync_live.ps1 -Start 2026-11-26 -End 2026-12-02
```

Script dừng Speed, ingest Kafka theo offset đã commit, bổ sung ngày có nến thật vào lịch pilot, chạy B1–B4, hoàn tất B5–B7 cho các ngày trước ngày cuối, dựng/publish B5 cho ngày cuối rồi đưa dữ liệu sang Serving và bật lại collector/Speed. Ngày cuối mặc định lấy từ dữ liệu đã quan sát, không tự dùng ngày cuối tuần/ngày nghỉ trên đồng hồ. Trạng thái thành công lưu trong `live_sync.json`. Chạy script tuần tự, không mở hai Batch writer cùng lúc; không xóa checkpoint để chạy lại trên index đang sử dụng.

Sau lần đồng bộ đầu thành công, bật watcher để tự phát hiện ngày mới từ cache nến đã được Kafka xác nhận:

```powershell
.\scripts\start_live_watch.ps1
```

Watcher là process PowerShell chạy ẩn trên máy host, mỗi 60 giây kiểm tra ngày của nến crawler; chỉ gọi đồng bộ khi ngày quan sát lớn hơn ngày đã đồng bộ. File lock ngăn hai watcher cùng chạy. Log/PID ở `artifacts/current/live-watch*`. Có thể bật lại sau khi mở máy bằng `start_system.ps1 -Live -Speed -Dashboard -Watch`. Đây là worker local; sau khi khởi động lại Windows vẫn cần chạy lệnh khởi động, chưa cài Windows Service. Khi đổi ngày mới có khoảng chờ dựng baseline; hệ thống không chấm bằng baseline sai ngày.

Lịch pilot dùng phiên HOSE 09:00–11:30 và 13:00–14:45, chỉ thêm ngày đã thấy nến thật. Chưa phải lịch nghỉ/lịch ATC chính thức; bản ghi đúng 14:45 bị quarantine theo hợp đồng phiên nửa mở. Alias lấy từ dictionary của nhóm, bỏ alias HPG `Dung Quất`; ticker VND cần ngữ cảnh để không nhầm đơn vị tiền. Cần xác nhận thêm adjusted-price và ý nghĩa volume nếu dùng cho nghiên cứu định lượng.

Bộ đo runtime kiểm độ mới của **nến liên tục**, lấy mốc kết thúc chiều 14:30 theo [quy định HOSE](https://staticfile.hsx.vn/Uploads/UploadDocuments/2453338/HTGD_Quy%20dinh%20can%20biet%20khi%20GDCK%20tren%20HOSE_T2.2026.pdf). Nó vẫn ghi tuổi nến theo đồng hồ và khoảng thiếu so với toàn phiên pilot 14:45. Trong lần kiểm cuối ngày 02/12, nến liên tục cuối là 14:29; collector đã nhận bản tin 14:45 nhưng bản tin này chỉ được giữ ở raw/quarantine. PASS của runtime không có nghĩa đã hỗ trợ giá đóng cửa ATC; cần thiết kế hợp đồng pha đấu giá riêng trước khi sử dụng dữ liệu đó trong lớp chuẩn hóa.

Speed lưu query archive không watermark và query detection có watermark 10 phút/checkpoint riêng trên HDFS. Nó chỉ đọc baseline bất biến đã công bố, ghim theo ngày; thiếu/sparse baseline giữ trạng thái UNKNOWN và cờ null. Không có stock frontier vẫn có thể phục vụ tin tức. Một query chết sẽ làm service báo lỗi, tránh chạy âm thầm thiếu một nhánh.

Document Batch của ngày hiện tại có `batch_finalized=false`, cho phép Speed cập nhật giá/feature/mật độ tin mới. Khi Batch hoàn tất ngày cũ, `batch_finalized=true` bảo vệ kết quả đã chốt. Grid mật độ tin tương lai vẫn cần trong lake cho Batch nhưng không được đưa lên dashboard như dữ liệu đã quan sát. Sau mỗi microbatch chỉ giữ ba snapshot tính toán gần nhất; raw archive, catalog và checkpoint Spark được giữ để phục hồi.

Mỗi microbatch đang tính lại tối đa hai ngày quan sát gần nhất để dùng chung transforms với Batch; chưa tối ưu aggregation state theo từng mã cho tải lớn. Vì vậy phải đo độ trễ thực tế, không suy ra từ trigger 30 giây. OPEN chuyển COMPLETED theo event-time khi đã có dữ liệu sau sự kiện; cuối phiên có thể chờ dữ liệu phiên sau hoặc Batch.

## Dashboard

```powershell
docker compose -f docker-compose.yml -f compose.integration.yaml --profile dashboard up -d --build dashboard
```

Mở http://localhost:8501. Dashboard có bốn tab: tổng quan, chi tiết cổ phiếu/sự kiện, tin tức, phân tích lịch sử. Có thể chọn `Gần hiện tại (24 giờ)` để xem luồng trực tiếp. Tin thiếu giờ đăng hiển thị riêng giờ crawl và chất lượng thời gian; không tự gắn vào tin liên quan sự kiện.

Cách chạy bằng venv nếu không dùng container dashboard:

```powershell
$env:ES_INDEX_PREFIX = 'lambda-current-'
.\stock_market_serving_dashboard_v2\.venv\Scripts\python.exe -m streamlit run stock_market_serving_dashboard_v2/dashboard.py --server.address=127.0.0.1
```

Chỉ chạy một dashboard trên cổng 8501. `ES_INDEX_PREFIX` và `PIPELINE_DATA_ROOT` có thể đổi qua biến môi trường; mẫu ở `.env.example`. Mặc định index `lambda-current-real-*`, lake `/data/current`; namespace cũ `lambda-*` và `real-*` không bị xóa.

## Kiểm chứng

```powershell
docker compose -f docker-compose.yml -f compose.integration.yaml stop speed
docker compose -f docker-compose.yml -f compose.integration.yaml --profile tools run --rm --entrypoint python3 spark-job -m pytest -q -p no:cacheprovider tests/unit tests/contract tests/integration
Push-Location stock_market_serving_dashboard_v2
$env:RUN_ES_TESTS = '1'
.\.venv\Scripts\python.exe -X utf8 -m unittest discover -s tests -v
Pop-Location
$asOf = (Get-Content -Raw artifacts/current/live_sync.json | ConvertFrom-Json).end
docker compose -f docker-compose.yml -f compose.integration.yaml --profile tools run --rm pipeline --config artifacts/current/config.yml audit --allow-speed --provisional-from $asOf --out artifacts/current/verification.json
docker compose -f docker-compose.yml -f compose.integration.yaml --profile streaming up -d speed
.\stock_market_serving_dashboard_v2\.venv\Scripts\python.exe -X utf8 scripts/check_dashboard.py
.\stock_market_serving_dashboard_v2\.venv\Scripts\python.exe -X utf8 scripts/verify_system.py
```

Báo cáo trong `artifacts/current/`: `source_manifest.json`, `verification.json`, `dashboard-verification.json`, `runtime-verification.json`. Audit đối chiếu số lượng lịch sử trước ngày đang mở, đồng thời kiểm OHLCV mẫu và baseline không rò rỉ tương lai; ngày hiện tại có thể được Speed cập nhật. Runtime kiểm cả việc Speed ghi giá và mật độ tin. Độ mới dùng lịch phiên pilot, vẫn ghi riêng tuổi nến theo đồng hồ để không hiểu nhầm giờ nghỉ trưa là độ trễ xử lý. Test Elasticsearch chỉ tạo/xóa index `serving-test-*`. Test giao diện cũ yêu cầu cả real/demo có thể skip; `check_dashboard.py` kiểm trực tiếp namespace tích hợp, không seed giả vào real. Hive metastore ngoài chỉ kiểm khi có cấu hình. Suite transform dùng `NO_CODEGEN` và tắt whole-stage codegen để kiểm ngữ nghĩa SQL; pipeline dữ liệu thật chạy riêng với codegen mặc định. Trên máy Docker khoảng 8 GB RAM, chạy tuần tự các bước: dừng riêng Speed → test Spark/audit → bật lại Speed → AppTest/runtime. Kafka vẫn đệm dữ liệu khi Speed tạm dừng. Tránh chạy audit Spark và AppTest cùng lúc vì đã ghi nhận vượt thời gian chờ giao diện khi cạnh tranh tài nguyên.

Theo dõi và dừng dịch vụ dự án:

```powershell
docker compose -f docker-compose.yml -f compose.integration.yaml --profile live --profile streaming --profile dashboard ps
docker compose -f docker-compose.yml -f compose.integration.yaml logs --tail 100 speed collector news-collector bronze-sink
docker compose -f docker-compose.yml -f compose.integration.yaml --profile live --profile streaming --profile dashboard stop
```

Watcher host có PID trong `artifacts/current/live-watch.pid`; khi dừng hẳn dự án, chỉ dừng PID đó sau khi xác nhận command line chứa `D:\BigData\scripts\watch_live.ps1` bằng `Get-CimInstance Win32_Process`. Lệnh Compose trên chỉ dừng container.

Không chạy `down -v` khi cần giữ dữ liệu. Đây là triển khai local một broker/một DataNode/Elasticsearch một node; kiểm thử phần mềm và luồng dữ liệu không phải bằng chứng vận hành production hoặc độ chính xác tài chính.
