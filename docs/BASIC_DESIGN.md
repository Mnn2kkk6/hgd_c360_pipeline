# Thiết kế cơ bản – Pipeline HGD → Customer 360

## 1. Mục tiêu và phạm vi

Đồng bộ dữ liệu Hộ gia đình – Nhân khẩu từ Oracle nguồn sang vùng Mirror, chuẩn hóa thành Customer 360 (mỗi mã công dân tối đa một dòng), cập nhật gần thời gian thực, đối soát dữ liệu và cung cấp Data Mart, dashboard BI, REST API.

Quy mô 138 triệu dòng và độ trễ 1–2 phút là mục tiêu nghiệm thu trên môi trường thật. Bộ lab mặc định sinh khoảng 100.000 dòng nhân khẩu; kết quả lab không chứng minh được hiệu năng ở quy mô này.

## 2. Kiến trúc

```mermaid
flowchart LR
  VSS[Oracle VSS nguồn]
  DEB[Debezium Oracle]
  K[Kafka]
  SINK[JDBC Sink]
  MIR[Oracle MIRROR<br/>4 bảng + SYNC_TS]
  TR[Trigger]
  Q[C360_QUEUE<br/>chỉ chứa khóa]
  MAP[Map DBHC + view chuẩn hóa]
  C360[Oracle C360<br/>C360 + Sync + Recon + Data Mart]
  BI[Dashboard BI]
  API[REST API]
  AF[Airflow điều phối]

  VSS -->|CDC| DEB --> K --> SINK --> MIR
  VSS -->|Full Load Python hoặc Spark| MIR
  MIR --> TR --> Q -->|NRT theo lô| C360
  MIR --> MAP -->|Full Load C360| C360
  C360 --> BI
  C360 --> API
  AF -. lịch chạy .-> C360
```

## 3. Thành phần

| Thành phần | Công nghệ | Vai trò |
|---|---|---|
| Nguồn, Mirror, C360 | Oracle, ba schema `VSS`, `MIRROR`, `C360` | Lưu nguồn, bản sao phục vụ CDC và dữ liệu Customer 360 |
| Danh mục | CSV trong `data/dm/` | Dân tộc, quốc tịch, địa bàn hành chính; DBHC dùng ngày hiệu lực và ngày hết hiệu lực |
| Full Load Mirror | Python `oracledb` hoặc PySpark JDBC | Chia khoảng theo `MA_CD`, ghi tiến độ từng khối, hỗ trợ `--resume` |
| CDC | Debezium Oracle LogMiner, Kafka, Debezium JDBC Sink | Ghi nhận và phát lại thay đổi vào Mirror theo khóa nguồn |
| Chuẩn hóa | PL/SQL package, view, procedure | Dùng chung quy tắc chuẩn hóa cho Full Load C360 và NRT |
| Điều phối | Apache Airflow | Lịch chuẩn cho NRT mỗi phút, bảo trì, đối soát và quy trình Full Load |
| API | FastAPI, `python-oracledb` pool | Tra cứu, tìm kiếm và phân trang thay đổi; xác thực API key, ghi audit |
| BI | Streamlit, Oracle Data Mart | Dashboard nhân khẩu/địa bàn, chất lượng dữ liệu và trạng thái đồng bộ |

## 4. Nguyên tắc thiết kế

1. **Một nguồn logic chuẩn hóa:** Full Load C360 và NRT cùng đọc `V_C360_NORMALIZED`.
2. **Mirror giữ dữ liệu nguồn:** chuẩn hóa thực hiện ở C360; đối soát nguồn–Mirror dựa trên bản sao dữ liệu.
3. **Lũy đẳng:** Sink upsert theo khóa nguồn; NRT MERGE theo `MA_SO_BHXH`.
4. **Bật CDC trước khi nạp nền:** Debezium bắt đầu giữ thay đổi trong Kafka trước Full Load Mirror; Sink chỉ phát thay đổi sang Mirror sau khi Full Load C360 hoàn tất.
5. **Queue chỉ giữ khóa công dân:** trigger nhẹ; NRT đọc trạng thái mới nhất từ Mirror khi xử lý.
6. **Giữ dữ liệu bẩn, gắn cờ DQ:** dữ liệu không bị loại chỉ vì lỗi định dạng; ngoại lệ nghiệp vụ được lọc theo quy tắc đã định nghĩa.
7. **Tách trạng thái kiểm chứng:** unit test không thay cho kiểm thử Oracle/Kafka hay benchmark quy mô thật.

## 5. Luồng xử lý

### Dựng lần đầu

Chạy theo đúng thứ tự trong `Makefile` (`initial-load` hoặc `initial-load-py`):

1. Chuẩn bị Mirror: tắt trigger, bỏ index cần tạo lại sau Full Load.
2. Tạo Debezium source connector với `snapshot.mode=no_data` để Kafka bắt đầu lưu thay đổi mới.
3. Nạp nền bốn bảng từ nguồn vào Mirror bằng Python hoặc Spark; khi hoàn tất tạo unique/index cần thiết.
4. Làm mới Map DBHC rồi chạy Full Load C360 từ Mirror.
5. Tạo trigger Mirror để đưa thay đổi vào Queue, sau đó tạo Debezium sink connector để phát lại dữ liệu Kafka sang Mirror.
6. Làm mới Data Mart và chạy đối soát.

Không đảo thứ tự các bước 2–5. Trong thời gian nạp Mirror, CDC vẫn lưu thay đổi trong Kafka; sink phát chúng sau Full Load C360 để trạng thái cuối cùng hội tụ và tránh Queue bị đẩy đầy bởi nạp nền.

### Vận hành thường kỳ

Nguồn thay đổi → Debezium → Kafka → JDBC Sink → Mirror → trigger → `C360_QUEUE` → DAG Airflow `hgd_c360_nrt` → NRT MERGE/DELETE C360. DAG bảo trì làm mới Map/Data Mart và DAG đối soát ghi nhận chênh lệch.

`DBMS_SCHEDULER` là phương án thay thế cho DAG NRT. Chỉ bật một trong hai cơ chế để tránh chạy trùng.

### Full Load Mirror

Full Load chia theo khoảng `MA_CD`, không dùng `ORA_HASH`. Sổ `MIRROR_LOAD_CHUNK` lưu trạng thái từng khối; `--resume` bỏ qua khối đã hoàn tất và nạp lại khối dở. Cách chia theo khóa giảm việc quét toàn bảng ở mỗi luồng, nhưng vẫn cần đo I/O và thời gian trên môi trường thật; có thể đánh giá chia theo ROWID nếu quyền và cấu trúc Oracle cho phép.

### Chuẩn hóa địa bàn

CSV DBHC cung cấp cấu trúc nguồn thực tế; bộ hiện có có 15.325 dòng và không có cột `STATUS`. Dòng hiệu lực phải thỏa `TINH_TRANG='1'`, `NGAY_HIEU_LUC IS NULL OR <= thời điểm chạy`, và `NGAY_HET_HIEU_LUC IS NULL OR > thời điểm chạy`. SQL Map, bản tham chiếu Python và generator cần dùng cùng quy tắc này. Mã xã cũ được phân loại thành `HIEN_HANH`, `SAP_NHAP` hoặc `MO_HO`; ca MO_HO được tạo giả trong lab do snapshot danh mục không có ca đó.

## 6. Phi chức năng và giới hạn nghiệm thu

- NRT mặc định lấy tối đa 20.000 khóa mỗi lô và có ngân sách chạy 50 giây mỗi lượt; đây là tham số cấu hình, không phải cam kết thông lượng đã benchmark.
- API `/thay-doi` dùng cursor `(SYNC_DATE, ID)` và ngưỡng trễ tính trong Oracle để hỗ trợ phân trang ổn định. Hiện API chỉ trả bản ghi còn tồn tại; sự kiện xóa/tombstone chưa được triển khai.
- Mật khẩu lấy từ `.env`; API key chỉ lưu SHA-256; cấp quyền chỉ đọc cho dịch vụ API.
- `C360_SYNC_LOG`, `V_MIRROR_SYNC_LAG`, Queue backlog và kết quả recon là nguồn giám sát. Dashboard cần kiểm tra trực tiếp trên lab Oracle.
- Mục tiêu quy mô 138 triệu dòng, độ trễ CDC, phục hồi sau lỗi và toàn bộ giao tiếp Oracle/Kafka/Airflow cần được chạy theo [kế hoạch kiểm thử](TEST_PLAN.md) trên môi trường có dịch vụ thật.

## 7. Tài liệu liên quan

- [Thiết kế chi tiết](DETAIL_DESIGN.md)
- [Các câu hỏi và quyết định QA](QA.md)
- [Kế hoạch kiểm thử](TEST_PLAN.md)
- [Trạng thái nghiệm thu hiện tại](ACCEPTANCE_STATUS.md)

