# BÀI TẬP 05 (GIỮA KỲ) – TWO-PHASE COMMIT (2PC) SIMULATOR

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

- **[Báo cáo Thiết kế Kiến trúc 2 trang (PDF)](Design_Report_Lab05.pdf)**
- **[Bài làm câu hỏi cuối Lecture 05 (PDF)](Cau_hoi_lecture05.pdf)**

## 2. Mô tả bài tập

### Đề bài gốc

> Lecture 05, slide 53–54, *Practical Programming Lab: 2PC Simulator* (*Group 2 – Midterm Exam Labs*)
>
> Architecture & Core Technical Task:
> 1 Coordinator + 3 Participant socket servers with synchronous Write-Ahead Logging (WAL) and abort/reboot recovery.
>
> Key Deliverables:
> - Coordinator & participant source code.
> - WAL log files.
> - Failure injection trace.
> - Design report.
>
> 1. Cài đặt 1 máy chủ điều phối (`Coordinator`) và 3 máy chủ tham gia (`P1`, `P2`, `P3`) giao tiếp qua TCP socket.
> 2. Cài đặt ghi nhật ký trước đồng bộ (**Write-Ahead Logging – WAL**) xuống tệp `.wal` cục bộ trước khi gửi thông điệp qua mạng.
> 3. Tiêm lỗi Participant bỏ phiếu `VOTE_ABORT`, sự cố sập/khởi động lại (`crash/reboot`) và kiểm chứng khôi phục từ WAL cũng như hiện tượng *blocking* của 2PC.

### Diễn giải và mục tiêu

Bài tập giữa kỳ này xây dựng đầy đủ hai pha của giao thức cam kết nguyên tử **Two-Phase Commit (2PC)** trên 4 máy chủ TCP socket độc lập. Mọi chuyển đổi trạng thái ở cả Coordinator và 3 Participant đều phải ghi xuống tệp `.wal` bằng `flush()` + `os.fsync()` trước khi phát ra mạng, đảm bảo khi nút gặp sự cố rồi khởi động lại vẫn khôi phục đúng trạng thái mà không phá vỡ tính nguyên tử (Atomicity).

## 3. Cơ sở lý thuyết

| Khái niệm | Vai trò trong bài |
|---|---|
| Two-Phase Commit (2PC) | Pha 1 (Voting): `VOTE_REQUEST` / `VOTE_COMMIT` / `VOTE_ABORT`. Pha 2 (Decision): `GLOBAL_COMMIT` hoặc `GLOBAL_ABORT` / `ACK`. |
| Coordinator & Participant FSM | Coordinator đi qua `INIT -> WAIT -> COMMIT/ABORT`; Participant đi qua `INIT -> READY -> COMMIT/ABORT`. |
| Synchronous WAL (`flush` + `fsync`) | Ghi bền vững bản ghi JSONL (`lsn`, `ts`, `tx_id`, `record`, `state`, `payload`) xuống đĩa trước khi gửi mạng. |
| Recovery Decision Tree | `INIT` tự hủy; `READY` hỏi Coordinator/peer; `WAIT` của Coordinator mặc định hủy (`GLOBAL_ABORT`); `COMMIT/ABORT` phát lại quyết định. |
| Blocking Architecture | Nếu Coordinator và một Participant (ví dụ `P3`) cùng sập khi các nút còn lại đang ở `READY`, các nút sống bị treo chờ quyết định. |

## 4. Thiết kế kiến trúc hệ thống

### Sơ đồ kiến trúc 1 Coordinator + 3 Participant kèm WAL

```mermaid
flowchart TD
    C["Coordinator Server<br/>TCP :port_c"] --> CW["coordinator.wal (fsync)"]
    C -->|"VOTE_REQUEST / GLOBAL_*"| P1["Participant P1<br/>TCP :port_1"]
    C -->|"VOTE_REQUEST / GLOBAL_*"| P2["Participant P2<br/>TCP :port_2"]
    C -->|"VOTE_REQUEST / GLOBAL_*"| P3["Participant P3<br/>TCP :port_3"]
    P1 --> W1["P1.wal + P1_data.json"]
    P2 --> W2["P2.wal + P2_data.json"]
    P3 --> W3["P3.wal + P3_data.json"]
```

### Trình tự tiêm lỗi `VOTE_ABORT` (`Tx 101`)

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant P1 as P1
    participant P2 as P2
    participant P3 as P3
    C->>C: Log START_2PC (fsync)
    C->>P1: VOTE_REQUEST (Tx 101)
    C->>P2: VOTE_REQUEST (Tx 101)
    C->>P3: VOTE_REQUEST (Tx 101)
    P1-->>C: Log VOTE_COMMIT -> Reply VOTE_COMMIT
    P2-->>C: Log VOTE_COMMIT -> Reply VOTE_COMMIT
    P3-->>C: Lock Conflict! Log VOTE_ABORT -> Reply VOTE_ABORT
    C->>C: Log GLOBAL_ABORT (fsync)
    C->>P1: GLOBAL_ABORT
    C->>P2: GLOBAL_ABORT
    C->>P3: GLOBAL_ABORT
    P1-->>C: Rollback -> ACK
    P2-->>C: Rollback -> ACK
    P3-->>C: Rollback -> ACK
```

| Thành phần | Mã nguồn | Trách nhiệm |
|---|---|---|
| WAL đồng bộ & TCP RPC | `wal_and_rpc.py` (`WriteAheadLog`, `ThreadingRPCServer`, `send_rpc`, `QueueLogger`) | Đóng gói khung 4 byte + JSON, ghi `.wal` có `flush` + `fsync` và đồng bộ nhật ký console. |
| Máy chủ Participant | `twopc_participant.py` (`ParticipantState`, `ParticipantServer`) | FSM `INIT/READY/COMMIT/ABORT`, tiêm lỗi `VOTE_ABORT`, lưu dữ liệu nguyên tử qua tệp tạm `os.replace`, `reboot_and_recover()`. |
| Máy chủ Coordinator | `twopc_coordinator.py` (`CoordState`, `CoordinatorServer`) | FSM `INIT/WAIT/COMMIT/ABORT`, phục vụ `DECISION_QUERY`, tiêm lỗi sập ở `WAIT` và sau khi ghi quyết định, `reboot_and_recover()`. |
| Kịch bản & Kiểm thử | `demo.py`, `test_lab05.py` | Chạy 5 kịch bản (sinh file `.wal` thật vào `results/wal_logs/`) và 8 unit test tích hợp. |

## 5. Thiết kế WAL và phục hồi sau sự cố

Mỗi bản ghi trong `coordinator.wal`, `P1.wal`, `P2.wal`, `P3.wal` là một dòng JSON gồm: `lsn` (tăng đơn điệu), `ts`, `tx_id`, `record`, `state` và `payload`. Khi khởi động lại sau khi sập:

- **Participant** đọc `P{i}.wal`: giao dịch có `GLOBAL_COMMIT`/`GLOBAL_ABORT` được áp dụng idempotent vào `P{i}_data.json`; giao dịch kẹt ở `READY` (`VOTE_COMMIT`) sẽ gửi `DECISION_QUERY` tới Coordinator rồi tới `PEER_STATE_QUERY` ở các nút sống; nếu vẫn không rõ quyết định thì giữ trạng thái `BLOCKED`.
- **Coordinator** đọc `coordinator.wal`: giao dịch có `START_2PC` nhưng chưa có quyết định sẽ mặc định ghi `GLOBAL_ABORT` và phát tới mọi Participant; giao dịch đã có `GLOBAL_COMMIT` hoặc `GLOBAL_ABORT` sẽ được phát lại cho tới khi thu đủ `ACK` và ghi `TX_COMPLETE`.

Chi tiết phân tích **giới hạn Blocking của 2PC** và so sánh với **3PC / Raft / Paxos** được trình bày trong **[Design_Report_Lab05.pdf](Design_Report_Lab05.pdf)**.

## 6. Công nghệ sử dụng

- **Python 3.10+ (thư viện chuẩn):** `socket`, `socketserver`, `threading`, `queue`, `json`, `os` (`os.fsync`, `os.replace`), `enum`, `tempfile`, `unittest`.
- **GitHub Actions:** Kiểm thử tự động trên macOS qua `.github/workflows/macos.yml`.

## 7. Cấu trúc thư mục

```text
INT1405-Lab05/
├── wal_and_rpc.py               # WriteAheadLog (fsync), TCP framing và QueueLogger
├── twopc_coordinator.py         # Coordinator socket server, FSM và WAL recovery
├── twopc_participant.py         # Participant socket server, FSM và WAL recovery
├── demo.py                      # Chạy 5 kịch bản 2PC và xuất tệp .wal thật
├── test_lab05.py                # 8 kiểm thử tích hợp TCP socket & WAL
├── results/
│   ├── demo_trace.txt           # Nhật ký console đầy đủ của demo.py
│   ├── unit_tests.txt           # Nhật ký chạy 8 kiểm thử
│   └── wal_logs/                # coordinator.wal, P1.wal, P2.wal, P3.wal và *_data.json
├── screenshots/                 # 4 ảnh chụp màn hình nền đen chữ trắng
├── Design_Report_Lab05.pdf      # Báo cáo thiết kế kiến trúc 2 trang (A4, trắng đen)
├── Cau_hoi_lecture05.pdf        # Bài làm câu hỏi cuối Lecture 05
├── .github/workflows/macos.yml
└── README.md
```

## 8. Hướng dẫn cài đặt

Cài đặt [Python 3.10 trở lên](https://www.python.org/downloads/). Chương trình chạy hoàn toàn bằng thư viện chuẩn, không cần cài thư viện ngoài.

```sh
git clone https://github.com/n23dccn062-ngoctien/INT1405-Lab05.git
cd INT1405-Lab05
```

## 9. Hướng dẫn chạy chương trình

| Mục đích | Windows | macOS và Linux |
|---|---|---|
| Chạy toàn bộ 5 kịch bản & tạo file WAL | `py demo.py` | `python3 demo.py` |
| Chạy kiểm thử tự động | `py -m unittest -v` | `python3 -m unittest -v` |

Mỗi lần chạy `demo.py` sẽ làm mới thư mục `results/wal_logs/` với dữ liệu thực tế từ 4 máy chủ socket.

## 10. Kết quả thực nghiệm

### Kịch bản 1 & 2. Commit bình thường (`Tx 100`) và tiêm lỗi `VOTE_ABORT` (`Tx 101`)

Ở `Tx 100`, cả 3 nút đồng ý `VOTE_COMMIT` và hoàn tất `GLOBAL_COMMIT` với `account_A = 500`. Ở `Tx 101`, `P3` gặp `Lock Conflict!`, ghi và trả `VOTE_ABORT`; Coordinator ghi `GLOBAL_ABORT`, phát hủy toàn cụm và cả 3 nút rollback sạch sẽ.

![Trace commit bình thường và VOTE_ABORT](screenshots/01_commit_and_abort.png)

### Kịch bản 3 & 4. Phục hồi từ WAL cho Participant (`READY`) và Coordinator (`WAIT` / `COMMIT`)

- `Tx 102`: `P2` sập khi đang `READY` trước lúc nhận quyết định; sau khi reboot, `P2` đọc `P2.wal`, hỏi Coordinator và commit `order_102='PAID'`.
- `Tx 103`: Coordinator sập ở `WAIT` (chưa ghi quyết định) → khi reboot mặc định ghi và phát `GLOBAL_ABORT`.
- `Tx 104`: Coordinator sập ngay sau khi ghi `GLOBAL_COMMIT` → khi reboot phát lại `GLOBAL_COMMIT` cho đủ cả 3 nút.

![Trace phục hồi WAL cho Participant và Coordinator](screenshots/02_wal_recovery.png)

### Kịch bản 5. Lỗi Blocking của 2PC (`Tx 105`) và mẫu bản ghi `coordinator.wal`

Khi cả Coordinator lẫn `P3` cùng sập lúc `P1` và `P2` đang ở `READY`, `P1` khởi động lại không thể xác định quyết định từ Coordinator hay `P2` nên rơi vào trạng thái `BLOCKED`. Các tệp `.wal` được lưu thực tế trong [results/wal_logs/](results/wal_logs/): `coordinator.wal` (16 dòng), `P1.wal` (11 dòng), `P2.wal` (11 dòng), `P3.wal` (10 dòng).

![Trace Blocking và mẫu tệp coordinator.wal](screenshots/03_blocking_and_wal.png)

### Kết quả unittest

![Kết quả kiểm thử](screenshots/04_unit_tests.png)

## 11. Kiểm thử và xử lý ngoại lệ

Bộ [8 kiểm thử tích hợp](test_lab05.py) chạy đạt 100% trong `2.154s` ([log kiểm thử](results/unit_tests.txt) · [Workflow macOS](.github/workflows/macos.yml)):

| Mã | Nội dung kiểm thử | Mong đợi | Trạng thái |
|---|---|---|---|
| TC01 | Commit bình thường (`Tx 1`) | Cả 3 nút ghi `k='v1'`, WAL đúng `VOTE_COMMIT -> GLOBAL_COMMIT` | Đạt |
| TC02 | Kiểm chứng thứ tự WAL trước khi gửi mạng (`on_receive_hook`) | `START_2PC` và `GLOBAL_COMMIT` đã tồn tại trên đĩa khi `P1` nhận RPC | Đạt |
| TC03 | `P3` bỏ phiếu `VOTE_ABORT` (`Lock Conflict!`) | Coordinator phát `GLOBAL_ABORT`, không nút nào lưu `bad` | Đạt |
| TC04 | `P2` sập trước Pha 1 | Timeout được xử lý như `VOTE_ABORT` và rollback toàn cụm | Đạt |
| TC05 | `P2` sập ở trạng thái `READY` rồi reboot | Hỏi Coordinator qua `DECISION_QUERY` và commit đúng `ord='ok'` | Đạt |
| TC06 | Coordinator sập ở trạng thái `WAIT` | Reboot phát `GLOBAL_ABORT` cho toàn cụm | Đạt |
| TC07 | Coordinator sập sau khi ghi `GLOBAL_COMMIT` | Reboot phát lại `GLOBAL_COMMIT`, cả 3 nút lưu `c='yes'` | Đạt |
| TC08 | Coordinator và `P3` cùng sập khi `P1, P2` đang `READY` | `P1` reboot trả về trạng thái `BLOCKED` | Đạt |

## 12. Kết luận

Chương trình mô phỏng đầy đủ 1 Coordinator và 3 Participant của giao thức Two-Phase Commit qua TCP socket kèm Write-Ahead Logging đồng bộ (`flush` + `os.fsync`). Kết quả chạy thử và 8 kiểm thử tích hợp chứng minh rõ thứ tự ghi WAL trước khi gửi mạng, khả năng khôi phục nhất quán sau khi nút hoặc Coordinator gặp sự cố, đồng thời tái hiện trực quan giới hạn *blocking* của 2PC khi xảy ra sự cố đồng thời. Chi tiết phân tích và đối chiếu với 3PC/Raft/Paxos nằm trong [Design_Report_Lab05.pdf](Design_Report_Lab05.pdf).
