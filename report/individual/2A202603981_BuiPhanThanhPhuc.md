# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Bùi Phan Thanh Phúc
- MSSV: 2A202603981
- Lớp: L3 · Track 2
- Repo bài nộp: https://github.com/Jancaster1234/K5-L3L4-Track2-DAY18-BuiPhanThanhPhuc-2A202603981-Data-Pipelines
- Commit code: `a286b8ac59dc91acca12c9aae9e53709562e1096`; báo cáo và log chạy lại nằm ở commit sau đó trên nhánh `main`
- Python, hệ điều hành và phiên bản dependency thực tế: Python 3.12.0, Windows 10 Pro 10.0.19045, pytest 8.4.2

## 2. Tóm tắt cách làm

Thay đổi trong database được ghi vào WAL rồi đọc qua CDC. Với order mới, order và event outbox được ghi trong cùng transaction; router đưa event lên topic, consumer đọc topic rồi ghi vào bảng COD.

M3 có bốn lượt: merge hoặc append, mỗi kiểu chạy không crash và crash sau message thứ 4. Mỗi lượt dùng broker và sink mới. SQLite, Kafka, WAL, replication slot và schema registry trong bài đều là mô phỏng; tôi không chạy các dịch vụ thật.

## 3. Kết quả và bằng chứng

Code nằm ở [template.py](../../lab/src/template.py). [pytest-core.txt](../../lab/results/pytest-core.txt) là lượt chạy autograder, 10 test đạt. [pytest-edge.txt](../../lab/results/pytest-edge.txt) là lượt chạy kiểm tra biên và FROZEN, 18 test đạt. [frozen.txt](../../lab/results/frozen.txt) ghi 17/17 file khóa khớp. Hai log pytest chạy gộp nhưng có tên từng test, test của mỗi M bắt đầu bằng `test_m1` đến `test_m5`; các lệnh `-k` bên dưới dùng để chạy lại riêng từng phần.

### M1 — Delete Visibility

- Lệnh lọc: `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v` · Log riêng: [pytest-m1.txt](../../lab/results/pytest-m1.txt) · Số liệu: [evidence-m1-m4-m5.txt](../../lab/results/evidence-m1-m4-m5.txt)
- Commit: `a286b8a` · Code: [template.py](../../lab/src/template.py) · Log tổng thể: [pytest-core.txt](../../lab/results/pytest-core.txt)

Sau khi nạp 10 vận đơn rồi xóa `LX-DEL-001`, batch còn 9. Batch chỉ đọc trạng thái cuối nên không còn dòng đã xóa và cũng không thấy trạng thái trung gian `DELIVERY_FAILED` của `LX-HOP-001`.

CDC đọc các thay đổi trong WAL: có một event delete và một tombstone cho `LX-DEL-001`, cùng bốn trạng thái của `LX-HOP-001` — `CREATED`, `IN_TRANSIT`, `DELIVERY_FAILED`, `COD_COLLECTED`.

### M2 — Transactional Outbox

- Lệnh lọc: `python lab/tools/test_lab.py lab/tests/autograder -k m2 -v` · Log riêng: [pytest-m2.txt](../../lab/results/pytest-m2.txt)
- Commit: `a286b8a` · Code: [template.py](../../lab/src/template.py) · Log tổng thể: [pytest-core.txt](../../lab/results/pytest-core.txt) · Headers: [m2-headers.txt](../../lab/results/m2-headers.txt), test bổ sung [test_m2_headers.py](../../lab/results/test_m2_headers.py), log [pytest-m2-headers.txt](../../lab/results/pytest-m2-headers.txt)

Nếu order và outbox được ghi ở hai transaction, lỗi giữa hai lần ghi có thể để lại order mà không có event. Khi ghi chung transaction, lỗi làm cả hai bảng rỗng. Router dùng `aggregateid` làm key; cùng key đi vào cùng partition, nơi thứ tự event được giữ. Autograder không kiểm headers nên có thêm test bổ sung do Claude Code viết, 2 test đạt; test này nằm ngoài bộ test được cấp. Ngoài ra, một lần gọi `route_outbox_event` được lưu trong m2-headers.txt cho topic `logix.outbox.event.Shipment`, key `LX-1` và headers `event_id=evt-1`, `event_type=ShipmentCreated`.

### M3 — Crash-and-Replay Proof

- Commit: `a286b8a` · Code: [template.py](../../lab/src/template.py) · Log: [pytest-core.txt](../../lab/results/pytest-core.txt)
- Lệnh lọc: `python lab/tools/test_lab.py lab/tests/autograder -k m3 -v` · Log riêng: [pytest-m3.txt](../../lab/results/pytest-m3.txt)
- Kiểm tra biên: [pytest-edge.txt](../../lab/results/pytest-edge.txt) · Số liệu bốn lượt: [m3-four-runs.json](../../lab/results/m3-four-runs.json)

| Lượt chạy                  | Số dòng |        Tổng COD |                                                  So với golden |
| -------------------------- | ------: | --------------: | -------------------------------------------------------------: |
| Golden: merge, không crash |       5 |  2.650.000 đồng |                                                  Mốc đối chiếu |
| Merge, crash rồi replay    |       5 |  2.650.000 đồng |                                      Khớp golden; cùng SHA-256 |
| Append, không crash        |      12 |  7.850.000 đồng |                        So với golden: +7 dòng, +5.200.000 đồng |
| Append, crash rồi replay   |      16 | 10.900.000 đồng | So với append không crash: replay thêm 4 dòng, +3.050.000 đồng |

Sau khi ghi bốn message vào sink, consumer crash trước khi commit offset nên replay đọc lại LSN 101–104. Bốn message này tạo thêm bốn dòng và 3.050.000 đồng ở lượt append.

Merge giữ một dòng cho mỗi `shipment_id`: bỏ event có LSN cũ hơn dòng hiện tại, còn LSN bằng thì ghi lại cùng giá trị. Sau xóa, chỉ nhận event có LSN lớn hơn mốc xóa. Kết quả merge khớp golden, cùng SHA-256 `f5f29671…`.

Append tạo dòng mới cho mỗi event c/u, kể cả event trùng, và bỏ qua delete. Không crash, kết quả tăng từ 5 lên 12 dòng (+7 dòng, +5.200.000 đồng): `LX-2001` và `LX-2002` dư hai dòng mỗi mã; `LX-2003`, `LX-2004`, `LX-2005` dư một dòng mỗi mã. Trong đó một dòng dư của `LX-2002` do event trùng LSN 109, dòng dư của `LX-2003` do bỏ qua delete, còn lại do update. Replay thêm bốn dòng, đưa tổng số lên 16.

### M4 — Replication Slot Hygiene

- Lệnh lọc: `python lab/tools/test_lab.py lab/tests/autograder -k m4 -v` · Log riêng: [pytest-m4.txt](../../lab/results/pytest-m4.txt) · Số liệu: [evidence-m1-m4-m5.txt](../../lab/results/evidence-m1-m4-m5.txt)
- Commit: `a286b8a` · Code: [template.py](../../lab/src/template.py) · Log tổng thể: [pytest-core.txt](../../lab/results/pytest-core.txt)

Khi connector dừng, slot không tiến nên WAL phải được giữ lại. Sau 12 lần ghi, lag đạt 50.918 byte, vượt ngưỡng 32.768. Khi connector chạy lại, heartbeat đẩy `confirmed_flush_lsn` lên và lag về 0. Drop slot rồi reclaim đưa WAL còn giữ về 0, nhưng mất vị trí đọc; để tiếp tục CDC cần slot mới và snapshot lại.

### M5 — Schema Evolution BACKWARD

- Lệnh lọc: `python lab/tools/test_lab.py lab/tests/autograder -k m5 -v` · Log riêng: [pytest-m5.txt](../../lab/results/pytest-m5.txt) · Số liệu: [evidence-m1-m4-m5.txt](../../lab/results/evidence-m1-m4-m5.txt)
- Commit: `a286b8a` · Code: [template.py](../../lab/src/template.py) · Log tổng thể: [pytest-core.txt](../../lab/results/pytest-core.txt)

v1 và v2 được nhận nên registry có hai version. v3 bị từ chối vì thêm trường bắt buộc `customs_clearance_code` không có default; v4 bị từ chối vì đổi `cod_amount_vnd` từ int sang string. Phần kiểm tra trong lab không xét trường bị xóa.

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Không thực hiện.

## 4. Quyết định kỹ thuật

Consumer ghi sink trước rồi mới commit offset. Cách này tránh mất message nếu crash, nhưng có thể đọc lại message đã ghi, vì vậy sink cần xử lý lặp an toàn. Trong lab, crash chỉ là exception và mốc xóa nằm trong RAM; ở production, sink, offset và mốc xóa cần được lưu bền.

## 5. Khó khăn và cách xử lý

Tôi không gặp vướng mắc lớn khi làm bài. Điều làm tôi bất ngờ là ở thử nghiệm B, chuyển commit offset vào `finally` vẫn cho autograder 10/10 và merge vẫn khớp golden: bốn message đã nằm trong sink trước lúc crash. Tôi chạy lại thử nghiệm B trên bản sao bằng lệnh Claude Code đưa và nhận cùng kết quả. Khi gộp autograder với kiểm tra biên, có 1 fail và 14 pass. Test append bắt được lỗi vì offset đã commit nên không còn message để replay, lượt append có crash chỉ còn 12 dòng. Kết quả này cho thấy chỉ nhìn merge chưa đủ để biết replay có hoạt động đúng.

## 6. Tự đánh giá và sử dụng AI

**Tự đánh giá**

- CP1: đạt. Hai test M1 đạt; batch còn 9 vận đơn, CDC có 1 delete, 1 tombstone và đủ bốn trạng thái.
- CP2: đạt phần transaction, topic và key theo ba test M2. Headers đạt test bổ sung (test_m2_headers.py), ngoài autograder.
- CP3: đạt. Merge khớp golden (5 dòng, 2.650.000 đồng, cùng SHA-256); append từ 12 lên 16 dòng.
- CP4: đạt. Lag 50.918 byte, về 0 sau heartbeat; WAL còn giữ về 0 sau drop và reclaim.
- CP5: đạt. v1, v2 được nhận; v3, v4 bị từ chối và nêu đúng tên trường.
- Còn thiếu: code M1–M5 nằm chung một commit, không tách theo milestone.

**AI đã làm**

Claude Code viết code của bảy TODO và test bổ sung cho headers, tạo commit a286b8a cùng bản log đầu tiên, tạo khung và metadata báo cáo, soạn một bản báo cáo trước đó, đưa ghi chú từng mục và sửa một số câu trong bản này (mục 1, 3 và 6). Claude Code cũng chạy các thử nghiệm sửa code trên bản sao để hiểu lỗi (gồm thử nghiệm B ở mục 5), viết hướng dẫn, đưa lệnh chạy và review nhiều lần.

**Tôi tự kiểm tra**

Tôi tự chạy lại test, lưu log và lấy số liệu trong `lab/results` bằng các lệnh Claude Code đưa. Tôi cùng Claude Code soạn và sửa nội dung bản báo cáo này theo dàn ý của mình.

Tôi chạy `python lab/tools/check_frozen.py`, `python lab/tools/test_lab.py lab/tests/autograder -v` và `python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -v`; kết quả lưu trong repo là 17/17 file FROZEN khớp, 10 test autograder đạt và 18 test kiểm tra biên/FROZEN đạt. Tôi cũng chạy lại thử nghiệm B trên bản sao bằng lệnh Claude Code đưa và nhận cùng kết quả. Tôi đọc và giải thích được `consume_batch_with_sink`: hàm ghi message vào sink trước, chỉ commit offset sau khi xử lý xong cả batch; nếu crash ở giữa thì offset chưa tiến, nên message có thể được đọc lại.

## 7. Tài liệu tham khảo

Tài liệu, dữ liệu và test trong repo Lab 18.
