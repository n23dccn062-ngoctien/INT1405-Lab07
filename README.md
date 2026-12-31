# Lab 07 · Consistency Models — Client-Centric Session Proxy Simulator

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

**Lecture 07: Consistency Models in Distributed Systems** (slide 37–38, *Practical Lab Specifications: Client-Centric Session Proxy*). Xây dựng **Client-Centric Consistency Session Proxy** đặt giữa ứng dụng client và 3 máy chủ bản sao (`S1`, `S2`, `S3`):

1. Proxy theo dõi hai vector phiên của client: $V_{\text{read}}$ (các phiên bản mới nhất client đã đọc) và $V_{\text{write}}$ (các thao tác ghi mới nhất client đã thực hiện).
2. Thực thi đảm bảo **Monotonic Reads** (không đọc ngược thời gian khi chuyển replica) và **Read-Your-Writes** (luôn nhìn thấy bản cập nhật do chính mình vừa ghi).
3. Mô phỏng độ trễ/sai lệch giữa `S1`, `S2`, `S3`.
4. Kiểm chứng proxy biết chặn (stall) và tải bổ sung tập ghi (*write sets*) còn thiếu khi client bị định tuyến sang replica lạc hậu (*stale replica*).

## 2. Cài đặt và chạy chương trình

Cài [Python 3](https://www.python.org/downloads/) phiên bản 3.10 trở lên. Chương trình chỉ dùng thư viện chuẩn (`dataclasses`, `unittest`).

```sh
git clone https://github.com/n23dccn062-ngoctien/INT1405-Lab07.git
cd INT1405-Lab07
```

| Mục đích | Windows | macOS và Linux |
|---|---|---|
| Chạy toàn bộ mô phỏng | `py demo.py` | `python3 demo.py` |
| Chạy kiểm thử | `py -m unittest -v` | `python3 -m unittest -v` |

## 3. Kiến trúc Session Proxy và cơ chế đồng bộ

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

Trong [session_proxy.py](session_proxy.py):
- `ReplicaServer` (`S1`, `S2`, `S3`) duy trì vector clock 3 phần tử `clock`, kho dữ liệu `store`, và nhật ký thao tác `write_log` (`WriteOp`). `ReplicaCluster.propagate(src, dst)` mô phỏng lan truyền bất đồng bộ có độ trễ giữa các replica.
- `SessionProxy` duy trì cặp vector `v_read` và `v_write` cho phiên làm việc của client:
  - **Khi `write()`:** gửi thao tác ghi tới replica đích, cập nhật `v_write = vec_max(v_write, server_clock)`.
  - **Khi `read()`:** kiểm tra điều kiện `server.clock >= v_write` (**Read-Your-Writes**) và `server.clock >= v_read` (**Monotonic Reads**). Nếu replica đích bị lạc hậu (`not vec_ge(server.clock, required)`), `_sync_server()` tìm các `WriteOp` còn thiếu từ các replica ngang hàng, sắp xếp theo thứ tự nhân quả, áp dụng lên replica đích cho tới khi thỏa điều kiện rồi mới phục vụ lệnh đọc và cập nhật `v_read = vec_max(v_read, server_clock)`.

## 4. Giải thích hành vi các đảm bảo phiên (Design Report)

| Đảm bảo (Session Guarantee) | Điều kiện kiểm tra tại Proxy | Bất thường khi tắt Proxy | Hành vi khôi phục khi bật Proxy |
|---|---|---|---|
| **Read-Your-Writes** | $V_{\text{server}} \ge V_{\text{write}}$ | Ghi `Alice` hoặc mật khẩu mới ở `S1`, chuyển sang `S2` đọc lại ra `None` / dữ liệu cũ. | Proxy phát hiện `S2 < V_write`, tải `W1` từ `S1`, nâng `S2` lên `(1, 0, 0)` rồi trả kết quả đúng. |
| **Monotonic Reads** | $V_{\text{server}} \ge V_{\text{read}}$ | Đọc `5 emails (v2)` ở `S1`, refresh trang bị chuyển sang `S3` chỉ có `v1`, email biến mất. | Proxy phát hiện `S3 (1,0,0) < V_read (2,0,0)`, kéo `W2` từ `S1`, đồng bộ `S3` lên `(2, 0, 0)`. |
| **Writes-Follow-Reads** *(mở rộng)* | $V_{\text{server}} \ge V_{\text{read}}$ trước khi ghi | Ghi phản hồi trên `S2` trước khi `S2` có bài viết gốc đã đọc từ `S1`. | Proxy đồng bộ `W1` sang `S2` trước khi thực thi `W2` (`enforce_wfr=True`). |

## 5. Kết quả thực nghiệm và ảnh chụp màn hình

[demo.py](demo.py) chạy 3 kịch bản (log đầy đủ tại [demo_trace.txt](results/demo_trace.txt)):

1. **Read-Your-Writes & Monotonic Reads:** Tái hiện đúng luồng kiểm chứng trên slide 38 (`W1` tại `S1` -> đọc tại `S2` lạc hậu -> Proxy chặn và đồng bộ từ `S1` -> trả về `'Alice'`) và kịch bản chuyển replica từ `S1` sang `S3` bị trễ trong tình huống hộp thư email.

![Trace Read-Your-Writes và Monotonic Reads](screenshots/01_session_proxy_trace.png)

2. **So sánh khi không có Proxy vs. Có Proxy:** Chứng minh nếu tắt proxy (`enforce=False`), `S2` trả về `None` ngay sau khi client vừa cập nhật mật khẩu trên `S1`; khi bật proxy, `S3` tự động đồng bộ `W1` và trả về đúng `'new-pass-2026'`.

![So sánh có và không có Session Proxy](screenshots/02_proxy_comparison.png)

## 6. Kiểm thử

[7 unit tests](test_lab07.py) kiểm tra đầy đủ: phép so sánh và hợp nhất vector (`vec_ge`, `vec_max`), Read-Your-Writes, Monotonic Reads, đọc cũ khi tắt proxy, đồng bộ chuỗi nhân quả nhiều bước (`S1 -> S2 -> S3`), Writes-Follow-Reads, và xử lý lỗi khi không tìm thấy write set. Tất cả đều PASS ([unit_tests.txt](results/unit_tests.txt) · [Workflow macOS](.github/workflows/macos.yml)).

![Kết quả unit tests](screenshots/03_unit_tests.png)

## 7. Đối chiếu Rubric chấm điểm

| Tiêu chí Rubric | Trọng số | Phần cài đặt tương ứng |
|---|---:|---|
| Session Vector Tracking & Validation Logic | 40% | `v_read`, `v_write`, `vec_ge`, `vec_max` trong [session_proxy.py](session_proxy.py) |
| Monotonic Reads & Read-Your-Writes Enforcement | 30% | `SessionProxy.read` và các kịch bản kiểm chứng trong [demo.py](demo.py), [test_lab07.py](test_lab07.py) |
| Stale Replica Write-Set Fetching & Recovery | 20% | `SessionProxy._sync_server` và `ReplicaServer.apply_write_op` |
| Code Documentation & Design Report | 10% | Docstring/comment sạch sẽ, báo cáo thiết kế & trace tại [README.md](README.md), [demo_trace.txt](results/demo_trace.txt) |
