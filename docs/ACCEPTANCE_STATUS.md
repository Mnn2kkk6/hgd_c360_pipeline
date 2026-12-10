# Trạng thái nghiệm thu

Ngày rà soát: 10/12/2026. Đây là trạng thái theo repo và bộ CSV danh mục chủ bài đã xác nhận; không thay cho biên bản chạy trên hệ thống Oracle/Kafka của đơn vị.

## Đã tự kiểm tra được

| Hạng mục | Kết quả | Bằng chứng |
|---|---|---|
| Bộ CSV danh mục | Khớp các file trong `data/dm/`: 59 dân tộc, 243 quốc tịch, 15.325 địa bàn; bộ dựng địa bàn tạo 36 tỉnh/đơn vị cấp tỉnh và 3.322 xã đang hiệu lực | `tests/test_generator.py::test_geo_matches_file`; Q1/Q4 trong [QA](QA.md) |
| Biên ngày hiệu lực DBHC | Đã sửa generator để loại dòng chưa đến ngày hiệu lực, đã hết hạn tại đúng mốc, hoặc không hoạt động; áp dụng cùng quy tắc cho dữ liệu MO_HO giả | `hgd/generator/geo.py`; `test_geo_and_mo_ho_respect_effective_date_window` |
| Unit test không cần dịch vụ ngoài | **77 passed** với Python 3.11 và các dependency trong `requirements-test.txt` | `python -m pytest tests -q`; thời gian chạy 1m53s |
| CI cho unit test | Đã thêm workflow chạy khi push `main` hoặc mở pull request | `.github/workflows/unit-tests.yml`; workflow run #1 đã PASS trên [commit e1bc3c3](https://github.com/Mnn2kkk6/hgd_c360_pipeline/commit/e1bc3c39658f6a6b57055ca2429db85dffe559ea) |
| Thiết kế cơ bản | Đã sửa thứ tự dựng pipeline và mô tả Full Load theo khoảng `MA_CD`; đã phân biệt mục tiêu hiệu năng với kết quả benchmark | [BASIC_DESIGN.md](BASIC_DESIGN.md) |

Test suite có một cảnh báo `StarletteDeprecationWarning` về `httpx` trong `TestClient`; hiện không làm test thất bại.

## Chưa được nghiệm thu trong checkout này

Các test T1–T16 trong [TEST_PLAN.md](TEST_PLAN.md) cần môi trường Oracle và/hoặc Kafka/Debezium, Airflow, Spark. Ở đây chưa có kết quả chạy dịch vụ thật, nên các mục sau **chưa được đánh dấu đạt**:

- Tạo schema/PLSQL và kiểm tra object INVALID.
- Nạp nguồn, Full Load Mirror, CDC/Sink, Map, Full Load C360 và đối soát Oracle–Python.
- NRT, xử lý Queue, phục hồi sau lỗi, API nối Oracle, Data Mart và dashboard.
- Độ trễ CDC thực tế, phục hồi khi Full Load/Sink gián đoạn và benchmark quy mô 138 triệu dòng.

## Cần chốt hoặc xác nhận trước biên bản cuối

| QA | Việc cần làm |
|---|---|
| Q5 | Xác nhận Bộ Quốc phòng (`97`) và Bộ Công an (`98`) được xem là đơn vị cấp tỉnh hợp lệ trong báo cáo nghiệp vụ. |
| Q7 | Kiểm tra nguồn thật có `MA_HO_GD` NULL không; nếu có, thống nhất khóa Oracle/Debezium thay thế trước khi chạy CDC. |
| Q8 | Chốt mã `GIOI_TINH` và cách nhóm giá trị ngoài danh mục. |
| Q10 | Xác nhận địa chỉ liên hệ/khai sinh để trống là hợp lệ và không phát cờ DQ. |
| Q11 | Xác nhận mốc năm sinh tối thiểu 1900. |
| Q13 | API `/thay-doi` hiện không phát sự kiện xóa. Chốt hợp đồng có cần tombstone hay không; nếu có thì bổ sung bảng log xóa, cursor/API và kiểm thử CDC trước khi nghiệm thu endpoint này. |
| Q14 | Xác nhận phiên bản/cấu hình Oracle đích. Lab XE 21c không chứng minh khả năng đáp ứng khối lượng thật. |
| Q17 | Thống nhất múi giờ DB và cách hệ thống nhận diễn giải timestamp `DATE` không có offset; bên nhận cần lưu cursor opaque. |
| Q19 | Benchmark Full Load C360 trên cấu hình đích; lưu thời gian, kế hoạch thực thi, tài nguyên và so với SLA. |
| Q24 | Đo Full Load Mirror ở quy mô đích và quyết định range theo khóa hiện tại có đủ hay chuyển sang ROWID. |

## Trình tự để chốt nghiệm thu

1. Người phụ trách xác nhận các quyết định Q5/Q7/Q8/Q10/Q11/Q13/Q14/Q17; cập nhật hợp đồng API nếu Q13 yêu cầu truyền xóa.
2. Dựng Oracle/Kafka theo [README](../README.md), chạy T1–T16 theo đúng thứ tự ở [TEST_PLAN.md](TEST_PLAN.md), lưu log và truy vấn kết quả vào biên bản.
3. Chạy các kịch bản thay đổi CDC, kiểm tra manifest và reconciliation; thử khởi động lại sau lỗi Full Load/Sink.
4. Chạy benchmark cho 138 triệu dòng hoặc khối lượng nghiệm thu được chỉ định; ghi rõ cấu hình và SLA.
5. Kiểm tra GitHub Actions xanh trên commit bàn giao và ký xác nhận các mục nghiệp vụ/hạ tầng còn lại.

