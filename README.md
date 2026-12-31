# BÀI TẬP 07 – CLIENT-CENTRIC SESSION PROXY SIMULATOR

## 1. Thông tin chung

| Mục | Thông tin |
|---|---|
| Trường | Học viện Công nghệ Bưu chính Viễn thông – Phân viện Thành phố Hồ Chí Minh |
| Khoa | Công nghệ Thông tin 2 |
| Học phần | INT1405 – Hệ thống Phân tán (Nhóm 2) |
| Giảng viên hướng dẫn | Lê Hà Thanh |
| Họ và tên | Trần Ngọc Tiến |
| Mã sinh viên | N23DCCN062 |
| Lớp | D23CQCNPM01-N |
| Email trường | n23dccn062@student.ptithcm.edu.vn |

**[Bài làm câu hỏi cuối Lecture 07 (PDF)](Cau_hoi_lecture07.pdf)**

## 2. Mô tả bài tập

### Đề bài gốc

> Lecture 07, slide 37–38, *Practical Lab Specifications: Client-Centric Session Proxy*
>
> Architecture & Core Technical Task:
> Client proxy between client apps and 3 replicated stores (`S1`, `S2`, `S3`) tracking session vectors (`V_read`, `V_write`).
>
> Key Deliverables:
> - Proxy & replica simulator code.
> - Stale-replica recovery trace.
> - Design report.
>
> 1. Proxy theo dõi cặp vector phiên `V_read` và `V_write` của client.
> 2. Cài đặt cơ chế đảm bảo **Monotonic Reads** và **Read-Your-Writes** khi client chuyển đổi giữa các bản sao `S1`, `S2`, `S3`.
> 3. Mô phỏng độ trễ/lệch trạng thái giữa các bản sao và kiểm chứng proxy biết chặn yêu cầu để tải các bản ghi (*write sets*) còn thiếu khi bị chuyển sang bản sao lạc hậu.

### Diễn giải và mục tiêu

Trong hệ thống lưu trữ nhất quán cuối cùng (*Eventual Consistency*), một người dùng di động có thể ghi dữ liệu ở bản sao `S1` rồi ngay sau đó bị bộ cân bằng tải chuyển sang đọc ở bản sao `S2` chưa kịp đồng bộ. Bài thực hành xây dựng một Session Proxy nằm giữa ứng dụng và cụm 3 bản sao (`S1`, `S2`, `S3`), dùng hai vector `V_read`, `V_write` để phát hiện bản sao lạc hậu và đồng bộ bù ngay tại chỗ trước khi trả dữ liệu cho client.

## 3. Cơ sở lý thuyết

| Khái niệm | Vai trò trong bài |
|---|---|
| Session Vectors (`V_read`, `V_write`) | `V_read` ghi nhận phiên bản mới nhất client đã đọc; `V_write` ghi nhận các thao tác ghi mà client đã thực hiện trong phiên. |
| Read-Your-Writes (`S_clock >= V_write`) | Bảo đảm thao tác đọc sau luôn thấy kết quả của mọi thao tác ghi trước đó do chính client thực hiện (tránh lỗi đổi mật khẩu xong không đăng nhập được). |
| Monotonic Reads (`S_clock >= V_read`) | Bảo đảm khi chuyển sang bản sao khác, client không bao giờ đọc được dữ liệu cũ hơn phiên bản mình vừa xem trước đó (tránh lỗi email biến mất khi tải lại trang). |
| Writes-Follow-Reads (`S_clock >= V_read`) | Tùy chọn `enforce_wfr=True` bảo đảm thao tác ghi phản hồi luôn thực hiện trên bản sao đã có dữ liệu nguồn mà client đọc trước đó. |
| Write-Set Recovery (`_sync_server`) | Khi bản sao đích có `S_clock < required`, proxy chặn tạm lệnh đọc, tìm các `WriteOp` còn thiếu từ bản sao ngang hàng và áp dụng theo thứ tự nhân quả. |

## 4. Thiết kế kiến trúc hệ thống

### Sơ đồ kiến trúc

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

### Trình tự khôi phục bản sao lạc hậu khi đọc

```mermaid
sequenceDiagram
    participant C as Client
    participant P as Session Proxy
    participant S1 as Replica S1
    participant S2 as Replica S2
    C->>P: Write W1 (Profile Name = 'Alice')
    P->>S1: execute_write -> Clock (1,0,0)
    S1-->>P: Write ACK -> V_write = (1,0,0)
    C->>P: Read R1 (định tuyến tới S2)
    P->>S2: Kiểm tra S2 Clock (0,0,0) < V_write (1,0,0)
    P->>S1: Kéo Write Set W1 còn thiếu
    P->>S2: apply_write_op(W1) -> S2 Clock = (1,0,0)
    S2-->>P: Trả về 'Alice', cập nhật V_read = (1,0,0)
    P-->>C: Read-Your-Writes Guarantee Preserved
```

| Thành phần | Mã nguồn | Trách nhiệm |
|---|---|---|
| Phép toán vector | `session_proxy.py` (`vec_ge`, `vec_max`) | So sánh điều kiện từng thành phần (`S_clock >= required`) và gộp `max` cho `V_read`, `V_write`. |
| Thao tác ghi | `WriteOp` | Lưu `wid`, replica gốc `origin`, vector timestamp `vector`, `key`, `value`. |
| Máy chủ bản sao & cụm | `ReplicaServer`, `ReplicaCluster` | Quản lý đồng hồ vector 3 phần tử `clock`, `store`, `write_log` và lan truyền trễ `propagate(src, dst)`. |
| Proxy phiên làm việc | `SessionProxy` | Giữ `v_read`, `v_write`, thực thi `write()`, `read()` (có hoặc không có `enforce`) và `_sync_server()`. |

## 5. Thiết kế cơ chế kiểm tra và đồng bộ bù

Với hai vector `v_read` và `v_write` dài 3 phần tử ứng với `S1`, `S2`, `S3`:

1. **Khi `write(key, value, target)`:** Proxy kiểm tra lịch sử ghi của phiên ở đích trước khi ghi. Server đích tăng thành phần đồng hồ riêng của nó (`clock[idx] += 1`), lưu `WriteOp` vào `write_log` và trả `server_clock`. Proxy cập nhật `v_write = vec_max(v_write, server_clock)`.
2. **Khi `read(key, target, enforce=True)`:**
   - Proxy tính `required = vec_max(v_read, v_write)` và kiểm tra từng điều kiện `vec_ge(server.clock, v_write)` (Read-Your-Writes) và `vec_ge(server.clock, v_read)` (Monotonic Reads).
   - Nếu bản sao đích thỏa mãn, proxy đọc thẳng và cập nhật `v_read = vec_max(v_read, server_clock)`.
   - Nếu bản sao đích lạc hậu, proxy in cảnh báo `[PROXY] Validation Failed!`, tìm trên các peer mọi `WriteOp` thỏa `target.clock[op.origin] < op.vector[op.origin] <= required[op.origin]`, sắp xếp theo `(sum(op.vector), op.origin)` để giữ đúng thứ tự nhân quả rồi mới áp dụng lên server đích trước khi đọc.

## 6. Công nghệ sử dụng

- **Python 3.10+ (thư viện chuẩn):** `dataclasses`, `unittest`.
- **GitHub Actions:** Chạy demo và unittest với Python 3.12 trên Ubuntu qua `.github/workflows/macos.yml`.

## 7. Cấu trúc thư mục

```text
INT1405-Lab07/
├── session_proxy.py         # ReplicaCluster, ReplicaServer, SessionProxy và logic vector
├── demo.py                  # Chạy 10 kịch bản đổi replica, WFR và đồng bộ bù
├── test_lab07.py            # 11 kiểm thử logic vector, proxy và chuỗi đồng bộ
├── results/
│   ├── demo_trace.txt       # Nhật ký chạy demo.py
│   └── unit_tests.txt       # Nhật ký chạy 11 kiểm thử
├── screenshots/             # 6 ảnh chụp kết quả trong terminal
├── Cau_hoi_lecture07.pdf    # Bài làm câu hỏi cuối Lecture 07
├── .github/workflows/macos.yml
└── README.md
```

## 8. Hướng dẫn cài đặt

Cài đặt [Python 3.10 trở lên](https://www.python.org/downloads/). Chương trình chỉ dùng thư viện chuẩn, không cần cài thư viện bên ngoài.

```sh
git clone https://github.com/n23dccn062-ngoctien/INT1405-Lab07.git
cd INT1405-Lab07
```

## 9. Hướng dẫn chạy chương trình

| Mục đích | Windows | macOS và Linux |
|---|---|---|
| Chạy toàn bộ mô phỏng | `py demo.py` | `python3 demo.py` |
| Chạy kiểm thử | `py -m unittest -v` | `python3 -m unittest -v` |

## 10. Kết quả thực nghiệm

### Kịch bản 1 & 2. Thực thi Read-Your-Writes và Monotonic Reads

1. **Read-Your-Writes (`S1 -> S2`):** Client ghi `Profile Name = 'Alice'` vào `S1` khiến `V_write` lên `(1, 0, 0)`. Khi đọc chuyển sang `S2` đang có clock `(0, 0, 0)`, proxy báo `S2 Clock (0,0,0) does not cover Client V_write (1,0,0)`, kéo `W1` từ `S1` sang `S2` và trả về `'Alice'`.
2. **Monotonic Reads (`S1 -> S3`):** Một phiên khác ghi `W1` (đã lan sang `S3`) và `W2` (chỉ có trên `S1`). Client đọc `'5 emails (v2)'` từ `S1` nên `V_read = (2, 0, 0)`. Khi chuyển sang `S3` có clock `(1, 0, 0)`, proxy phát hiện `S3 Clock (1,0,0) does not cover Client V_read (2,0,0)`, tải bổ sung `W2` từ `S1` giúp `S3` đạt `(2, 0, 0)` và vẫn trả về `'5 emails (v2)'`.

![Trace Read-Your-Writes và Monotonic Reads](screenshots/01_session_proxy_trace.png)

### Kịch bản 3. So sánh khi tắt và bật Proxy

Khi tắt kiểm tra (`enforce=False`), client vừa cập nhật mật khẩu `'new-pass-2026'` ở `S1` xong đọc ở `S2` bị trả về `None`. Khi bật lại proxy trên `S3` cũng đang có clock `(0, 0, 0)`, proxy chặn lại, kéo `W1` từ `S1` và trả đúng `'new-pass-2026'`.

![So sánh khi tắt và bật Session Proxy](screenshots/02_proxy_comparison.png)

### Hai lần ghi cùng nhãn ở hai replica

Nhãn `W1` có thể lặp. Proxy nhận diện một lần ghi bằng cặp (replica gốc, số thứ tự tại gốc). Trước khi ghi ở S2, proxy đưa S2 lên ít nhất `V_write` của phiên. Khi đọc ở S3, nhật ký cho thấy S3 nhận cả `W1@S1#1` và `W1@S2#1`, đạt vector `[1, 1, 0]` và trả về `v2`.

Mỗi replica chỉ áp dụng bản ghi khi đã có đủ tiền nhiệm. Với hai ghi độc lập lên cùng khóa, các replica dùng cùng thứ tự `(tổng vector, mã replica gốc)` để chọn giá trị hiển thị. Tổng vector tăng theo quan hệ nhân quả, còn mã gốc phân xử trường hợp bằng tổng. Quy tắc này giúp các replica có cùng tập bản ghi trả cùng giá trị dù nhận theo thứ tự khác nhau.

![Hai lần ghi cùng nhãn ở hai replica](screenshots/04_repeated_labels.png)

Các ảnh chụp terminal hiển thị từng đoạn của [nhật ký demo](results/demo_trace.txt) và [nhật ký kiểm thử](results/unit_tests.txt).

### Chuỗi nhân quả nhiều bước, Writes-Follow-Reads và hội tụ ghi độc lập

- **Chuỗi nhân quả `S1 -> S2 -> S3`:** client ghi `W1` ở `S1`, `W2` ở `S2` rồi đọc trên `S3` rỗng; proxy kéo đủ `W1@S1#1, W2@S2#1`, trả về `'review'` và nâng `S3` lên `(1, 1, 0)`.
- **Writes-Follow-Reads (`enforce_wfr=True`):** `bob` đọc `W1` ở `S1` (`v_read=(1, 0, 0), v_write=(0, 0, 0)`) rồi ghi phản hồi `W2` trên `S2`; proxy đồng bộ `W1` sang `S2` trước khi ghi `W2` nên log `S2` giữ thứ tự `['W1', 'W2']`.
- **Hai ghi độc lập cùng khóa:** áp dụng `(W_A, W_B)` hay `(W_B, W_A)` đều hội tụ về `'b@ptit'` với clock `(1, 1, 0)`, phát lại `W_A` trả `applied=False`.

![Chuỗi nhân quả, Writes-Follow-Reads và hội tụ ghi](screenshots/05_causal_and_wfr.png)

### Monotonic Writes và các trường hợp lỗi phụ thuộc

- **Chặn bản ghi thiếu tiền nhiệm:** gọi `apply_write_op(W2)` trực tiếp trên `S3` rỗng bị từ chối với `Missing dependencies for W2: [1, 0, 0]`, clock giữ nguyên `(0, 0, 0)`.
- **Monotonic Writes qua `S1 -> S2 -> S3`:** ghi lần lượt `W1@S1`, `W2@S2`, `W3@S3` không qua đồng bộ nền rồi đọc lại trên `S1`; proxy kéo `W2, W3` về `S1` và trả `'3'` ở clock `(1, 1, 1)`.
- **Không còn peer giữ đủ write set:** giả lập xóa `write_log` của `S1`, khi client đọc trên `S2` proxy ném `RuntimeError` báo không tìm thấy dữ liệu bù trên các peer.

![Monotonic Writes và lỗi phụ thuộc](screenshots/06_monotonic_and_errors.png)

### Kết quả unittest

![Kết quả kiểm thử](screenshots/03_unit_tests.png)

## 11. Kiểm thử và xử lý ngoại lệ

Bộ [11 kiểm thử](test_lab07.py) đã chạy thành công ([log kiểm thử](results/unit_tests.txt) · [Workflow CI](.github/workflows/macos.yml)):

| Mã | Nội dung kiểm thử | Mong đợi | Trạng thái |
|---|---|---|---|
| TC01 | Kiểm tra `vec_ge` và `vec_max` | Trả đúng quan hệ `>=` và vector hợp nhất | Đạt |
| TC02 | Read-Your-Writes khi chuyển từ `S1` sang `S2` trống | Proxy đồng bộ `W1`, nâng `S2` lên `(1,0,0)` và trả `'Alice'` | Đạt |
| TC03 | Monotonic Reads khi chuyển từ `S1 (2,0,0)` sang `S3 (1,0,0)` | Proxy đồng bộ `W2`, không đọc thụt lùi về bản cũ | Đạt |
| TC04 | Tắt proxy (`enforce=False`) đọc ở `S2` lạc hậu | Trả về `None` và giữ clock `(0,0,0)` | Đạt |
| TC05 | Chuỗi nhân quả nhiều bước (`W1` ở `S1` -> `S2` -> `W2` ở `S2` -> đọc ở `S3` trống) | Proxy thu thập cả `W1, W2` theo thứ tự và trả `'step-2'` | Đạt |
| TC06 | Writes-Follow-Reads (`enforce_wfr=True`) trên `S2` trước khi ghi phản hồi | `S2` nhận đủ `W1` trước khi ghi `W2`, clock đạt `[1,1,0]` | Đạt |
| TC07 | Yêu cầu vector vượt trạng thái của tất cả peer hiện có | Ném `RuntimeError` báo thiếu write set | Đạt |
| TC08 | Hai lần ghi cùng nhãn, đổi replica trong một phiên | S3 lấy đủ bản ghi, trả giá trị mới | Đạt |
| TC09 | Hai phiên ghi độc lập cùng khóa, áp dụng theo hai thứ tự | Các replica hội tụ, phát lại không ghi thêm | Đạt |
| TC10 | Gửi bản ghi đến trước tiền nhiệm | Báo thiếu phụ thuộc, giữ nguyên trạng thái | Đạt |
| TC11 | Hai vector không so sánh được | Lấy phần còn thiếu và giữ lại cập nhật riêng của replica | Đạt |

*Giới hạn mô phỏng:* Các bản sao `S1`, `S2`, `S3` chạy trong cùng bộ nhớ tiến trình để làm rõ logic đối chiếu vector phiên và đồng bộ bù; trong triển khai phân tán thực tế, client gửi cặp vector kèm header RPC và các server tự trao đổi bản ghi qua mạng.

## 12. Kết luận

Nhờ duy trì cặp vector `V_read` và `V_write` ngay tại Session Proxy, hệ thống tách được vấn đề nhất quán của một phiên người dùng ra khỏi giao thức đồng bộ nền chậm trễ giữa các bản sao. Khi chuyển sang bản sao lạc hậu, proxy chỉ cần kéo đúng tập `WriteOp` còn thiếu từ các bản sao ngang hàng để khôi phục cả hai đảm bảo **Read-Your-Writes** và **Monotonic Reads**, giữ trải nghiệm liền mạch cho client mà không phải khóa đồng bộ toàn cụm ở mọi thao tác.
