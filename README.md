# Lab 07 · Session Proxy cho tính nhất quán phía Client

| Thông tin | Nội dung |
|---|---|
| Trường | Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh |
| Khoa | Công nghệ Thông tin 2 |
| Học phần | INT1405 Hệ thống Phân tán |
| Nhóm học phần | Nhóm 2 |
| Sinh viên | Trần Ngọc Tiến |
| MSSV | N23DCCN062 |
| Lớp | D23CQCNPM01-N |
| Email | n23dccn062@student.ptithcm.edu.vn |
| Giảng viên | Lê Hà Thanh |

**[Bài làm câu hỏi cuối Lecture 07 (PDF)](Cau_hoi_lecture07.pdf)**

## 1. Đề bài chương 7

Lecture 07, slide 37–38 (*Client-Centric Consistency Session Proxy*). Xây dựng một Session Proxy nằm giữa ứng dụng client và 3 máy chủ bản sao (`S1`, `S2`, `S3`) để giữ các đảm bảo nhất quán cho cùng một phiên làm việc của người dùng:

1. Proxy lưu và cập nhật hai vector phiên là `V_read` và `V_write`.
2. Cài đặt cơ chế đảm bảo **Monotonic Reads** và **Read-Your-Writes** khi client chuyển qua lại giữa các bản sao có độ trễ khác nhau.
3. Chứng minh proxy biết tạm dừng yêu cầu đọc và kéo các bản ghi còn thiếu (*write sets*) từ bản sao khác nếu bản sao được chọn đang bị lạc hậu.

## 2. Cài đặt và chạy thử

Cài [Python 3.10 trở lên](https://www.python.org/downloads/). Chương trình chạy hoàn toàn bằng thư viện chuẩn.

```sh
git clone https://github.com/n23dccn062-ngoctien/INT1405-Lab07.git
cd INT1405-Lab07
```

| Mục đích | Windows | macOS và Linux |
|---|---|---|
| Chạy mô phỏng | `py demo.py` | `python3 demo.py` |
| Chạy kiểm thử | `py -m unittest -v` | `python3 -m unittest -v` |

## 3. Cách em tổ chức Session Proxy và cụm bản sao

```mermaid
flowchart LR
    C[Client App] --> P["Session Proxy<br/>V_read, V_write"]
    P -->|Write W1| S1["Replica S1<br/>Clock (1,0,0)"]
    P -->|Route Read R1| S2["Replica S2<br/>Clock (0,0,0)"]
    S2 -.->|"Validation Failed: (0,0,0) < (1,0,0)"| P
    P -->|Fetch missing Write Set W1| S1
    P -->|"Apply W1, Clock (1,0,0)"| S2
    P -.->|Peer S3| S3["Replica S3"]
```

Trong [session_proxy.py](session_proxy.py), em chia hệ thống thành cụm `ReplicaCluster` (gồm 3 `ReplicaServer` là `S1`, `S2`, `S3`) và lớp `SessionProxy`:

- Mỗi `ReplicaServer` giữ đồng hồ vector 3 phần tử `clock`, từ điển dữ liệu `store` và danh sách các thao tác đã thực thi `write_log` (`WriteOp`). Hàm `propagate(src, dst)` dùng để giả lập việc đồng bộ bất đồng bộ bị trễ giữa các server.
- `SessionProxy` lưu `v_read` và `v_write` cho phiên của client. Mỗi lần `write()` xong ở một server, proxy cập nhật `v_write` bằng phép lấy `max` từng phần tử với đồng hồ của server đó. Trước khi `read()` ở server đích, proxy so sánh `server.clock` với cả `v_write` (để giữ Read-Your-Writes) lẫn `v_read` (để giữ Monotonic Reads).

## 4. Cách xử lý khi gặp bản sao lạc hậu

| Đảm bảo phiên | Điều kiện cần ở server | Tình huống lỗi nếu tắt proxy | Cách proxy khắc phục |
|---|---|---|---|
| Read-Your-Writes | `S_clock >= V_write` | Ghi mật khẩu hoặc tên mới trên `S1`, chuyển ngay sang `S2` đọc lại bị ra `None`. | Phát hiện `S2 (0,0,0) < V_write (1,0,0)`, kéo `W1` từ `S1` sang `S2` rồi mới đọc. |
| Monotonic Reads | `S_clock >= V_read` | Đọc được `5 emails (v2)` trên `S1`, tải lại trang bị chuyển sang `S3` mới chỉ có bản `v1`. | Phát hiện `S3 (1,0,0) < V_read (2,0,0)`, kéo `W2` từ `S1` sang `S3` để không đọc thụt lùi. |
| Writes-Follow-Reads | `S_clock >= V_read` trước khi ghi | Gửi bình luận trả lời trên `S2` khi `S2` chưa nhận được bài viết gốc đã đọc từ `S1`. | Tùy chọn `enforce_wfr=True` giúp đồng bộ bài gốc sang `S2` trước khi ghi phản hồi. |

Khi cần đồng bộ bù, hàm `_sync_server` duyệt nhật ký `write_log` trên các server ngang hàng để tìm các `WriteOp` mà server đích chưa có, sắp xếp theo tổng vector để giữ đúng thứ tự nhân quả rồi áp dụng vào server đích. Sau khi đọc thành công, proxy cập nhật lại `v_read = vec_max(v_read, server_clock)`.

## 5. Kết quả chạy thử

Trong [demo.py](demo.py), em chạy 3 kịch bản nối tiếp (bản ghi đầy đủ ở [demo_trace.txt](results/demo_trace.txt)):

1. **Read-Your-Writes & Monotonic Reads:** Client ghi `Profile Name = 'Alice'` lên `S1` rồi đọc ở `S2` đang trống `(0,0,0)`; proxy chặn lại, kéo `W1` từ `S1` sang `S2` và trả về `'Alice'`. Ở phần tiếp theo, client đọc `'5 emails (v2)'` từ `S1` (`V_read = (2, 0, 0)`) rồi chuyển sang `S3` mới có `(1, 0, 0)`; proxy phát hiện thiếu `W2`, đồng bộ từ `S1` và giữ nguyên được kết quả `'5 emails (v2)'`.

![Kết quả đảm bảo Read-Your-Writes và Monotonic Reads](screenshots/01_session_proxy_trace.png)

2. **So sánh khi tắt và bật proxy:** Khi đặt `enforce=False`, client vừa đổi mật khẩu trên `S1` xong đọc ở `S2` bị trả về `None`; khi bật proxy lại trên `S3`, hệ thống tự kéo `W1` và trả đúng `'new-pass-2026'`.

![So sánh khi tắt và bật proxy](screenshots/02_proxy_comparison.png)

## 6. Kiểm thử và giới hạn mô phỏng

Em kiểm tra lại bằng [7 unit test](test_lab07.py) cho các phép tính vector, Read-Your-Writes, Monotonic Reads, tắt proxy bị đọc cũ, chuỗi cập nhật nối tiếp `S1 -> S2 -> S3`, Writes-Follow-Reads và trường hợp báo lỗi khi không tìm thấy bản ghi bù trên các peer. Cả 7 test đều đạt ([unit_tests.txt](results/unit_tests.txt) · [Workflow macOS](.github/workflows/macos.yml)).

![Kết quả kiểm thử](screenshots/03_unit_tests.png)

Mô phỏng chạy trong một tiến trình để tập trung vào luồng đối chiếu vector `V_read`, `V_write` và đồng bộ write set, chưa tách các server thành tiến trình mạng riêng và dữ liệu chỉ giữ trên RAM.
