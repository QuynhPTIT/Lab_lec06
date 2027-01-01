# BÀI TẬP THỰC HÀNH CHƯƠNG 6: HỆ THỐNG SAO CHÉP VÀ ĐỒNG THUẬN QUORUM (CONSISTENCY & REPLICATION)

## 1. Thông tin chung

- **Trường / Đơn vị đào tạo:** Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh (PTIT HCM)
- **Môn học phần:** `INT1405` - Hệ thống Phân tán (*Distributed Systems*)
- **Giảng dạy / Nội dung:** Chương 6 (*Lecture 06: Consistency and Replication*)

### Thông tin sinh viên thực hiện
- **Họ và tên:** NGUYỄN NHỰT QUỲNH
- **Mã sinh viên:** `N23DCCN050`
- **Email:** [n23dccn050@student.ptithcm.edu.vn](mailto:n23dccn050@student.ptithcm.edu.vn)

---

## 2. Mô tả bài tập (Chương 6 - Consistency and Replication)

Bài tập thuộc phần **Programming Lab — Quorum-Based Replication & Epidemic Consistency** của **Chương 6: Tính nhất quán và Sao chép dữ liệu (*Lecture 06: Consistency and Replication*)**.

### 2.1. Mục tiêu & Nội dung yêu cầu
Xây dựng bộ mô phỏng hệ thống lưu trữ phân tán nhân bản trên $N$ máy chủ bản sao (*Replicas* $S_1 \dots S_N$) bằng ngôn ngữ **Python 3**, thực hiện kiểm chứng toán học và thực nghiệm cho **Giao thức bỏ phiếu Quorum của Gifford (*Gifford's Quorum Consensus*)**, kết hợp mở rộng giao thức dịch tễ **Anti-Entropy Gossip** và cơ chế xóa **Tombstone (*Death Certificates*)**:

1. **Kiểm chứng Bất đẳng thức Quorum của Gifford (*Gifford Quorum Inequality Validation*):**
   - Mỗi bản ghi trên replica được quản lý kèm số phiên bản `(version, value)`.
   - Khi khởi tạo cụm gồm $N$ nút với Read Quorum $N_R$ và Write Quorum $N_W$, hệ thống bắt buộc kiểm tra và thực thi 2 luật giao nhau (*Overlap Rules*):
     - **Luật 1 — Giao nhau Đọc - Ghi (*Read-Write Overlap*):**
       $$N_R + N_W > N$$
       Đảm bảo tập đọc bất kỳ và tập ghi bất kỳ luôn giao nhau ít nhất 1 nút chứa phiên bản mới nhất, loại bỏ hoàn toàn hiện tượng đọc dữ liệu cũ (*stale reads*).
     - **Luật 2 — Giao nhau Ghi - Ghi (*Write-Write Overlap*):**
       $$N_W > \frac{N}{2}$$
       Đảm bảo hai thao tác ghi bất kỳ luôn giao nhau ít nhất 1 nút, ngăn chặn xung đột ghi song song (*split-brain / write-write conflict*) và bảo toàn thứ tự tăng đơn điệu của số phiên bản.
   - Minh họa thực nghiệm trường hợp bỏ qua kiểm tra (`enforce=False`, ví dụ $N=5, N_R=2, N_W=2$) gây ra lỗi đọc dữ liệu cũ (*stale reads*).

2. **Kiểm thử Cấu hình Đọc/Ghi và Khả năng Chịu lỗi (*Read/Write Configuration & Crash-Tolerance Tests*):**
   - **Kịch bản Read-Heavy (Ưu tiên Đọc nhanh):** $N=5, N_R=1, N_W=5$. Thao tác đọc chỉ cần truy vấn 1 replica (độ trễ thấp nhất, chịu được tối đa $N - N_R = 4$ nút sập khi đọc), nhưng thao tác ghi phải cập nhật đồng bộ cả 5 replica (chịu lỗi ghi $N - N_W = 0$; chỉ cần 1 nút sập là ghi thất bại).
   - **Kịch bản Write-Heavy (Ưu tiên Ghi nhanh):**
     - Phân tích giới hạn của Luật 2: cấu hình ghi cực đoan $(N_R=5, N_W=1)$ tuy thỏa Luật 1 ($5+1 > 5$, thường dùng trong hệ thống *eventual consistency* kiểu Dynamo/Cassandra `W=ONE, R=ALL`) nhưng bị Luật 2 của Gifford từ chối vì $N_W = 1 \le 2.5$ dễ gây xung đột ghi đồng thời.
     - Cấu hình tối ưu ghi hợp lệ theo Gifford: $N=5, N_W = \lfloor N/2 \rfloor + 1 = 3, N_R = 3$, giảm chi phí ghi xuống mức đa số nhỏ nhất hợp lệ và đạt `0/200` lần đọc cũ.
   - **Kịch bản Chịu lỗi Sập máy chủ (*Crash-Tolerance*):** Trên cụm $N=5, N_R=3, N_W=3$, đánh sập lần lượt 2 máy chủ ($S_1, S_2$) — hệ thống vẫn đọc/ghi bình thường trên 3 nút còn sống (đạt ngưỡng chịu lỗi $N - N_W = 2$); khi sập thêm nút thứ 3 ($S_3$, chỉ còn $2 < 3$ nút sống), hệ thống chủ động từ chối thao tác an toàn với thông báo lỗi rõ ràng.

3. **Giao thức Gossip Anti-Entropy & Xóa dữ liệu bằng Tombstone:**
   - **Anti-Entropy Push-Pull Gossip:** Sau khi ghi vào một tập con $N_W$ nút trên cụm $N=10$, các nút trao đổi ngẫu nhiên theo từng vòng (*push-pull*) cho đến khi 100% replica hội tụ về cùng phiên bản mới nhất sau $O(\log N)$ vòng.
   - **Tombstone (*Death Certificate*):** Khi xóa khóa, hệ thống không xóa trắng bản ghi vật lý mà ghi một bản ghi đánh dấu xóa `(version_mới, None)` để lan truyền qua Gossip, ngăn chặn nghịch lý dữ liệu đã xóa bị "hồi sinh" (*erasure recreation paradox*) từ các replica cũ.

### 2.2. Phân tích sự đánh đổi trong cấu hình Quorum (Quorum Trade-offs)

| Cấu hình ($N=5$) | Tham số $(N_R, N_W)$ | Kiểm tra Luật Gifford | Độ trễ Đọc / Ghi | Khả năng chịu lỗi sập nút | Trường hợp áp dụng thực tế |
| :--- | :---: | :---: | :--- | :--- | :--- |
| **Read-Heavy** | $(1, 5)$ | Hợp lệ ($1+5>5;\ 5>2.5$) | Đọc **rất nhanh** (1 nút), Ghi **chậm** (5 nút) | Đọc chịu **4** lỗi; Ghi chịu **0** lỗi | Hệ thống đọc nhiều - hiếm khi ghi (danh mục cấu hình, DNS, CDN metadata). |
| **Read-Favored** | $(2, 4)$ | Hợp lệ ($2+4>5;\ 4>2.5$) | Đọc **nhanh** (2 nút), Ghi **khá chậm** (4 nút) | Đọc chịu **3** lỗi; Ghi chịu **1** lỗi | Ứng dụng web tỉ lệ đọc cao nhưng vẫn cần chịu được 1 máy chủ bảo trì khi ghi. |
| **Balanced / Write-Opt (Gifford)** | $(3, 3)$ | Hợp lệ ($3+3>5;\ 3>2.5$) | Cân bằng; $N_W=3$ là mức **ghi nhỏ nhất hợp lệ** | Đọc chịu **2** lỗi; Ghi chịu **2** lỗi | Cơ sở dữ liệu phân tán cần độ sẵn sàng cao & nhất quán mạnh (`QUORUM/QUORUM`). |
| **Write-One (Vi phạm Luật 2)** | $(5, 1)$ | **Sai Luật 2** ($1 \le 2.5$) | Ghi 1 nút cực nhanh, Đọc cả 5 nút | Nguy cơ xung đột *write-write split-brain* | Không hợp lệ trong Gifford thuần túy (chỉ dùng kèm Vector Clock/LWW trong Dynamo). |
| **Invalid Quorum** | $(2, 2)$ | **Sai cả Luật 1 & 2** | Đọc/Ghi nhanh nhưng **không giao nhau** | Không đảm bảo tính đúng đắn | **Không an toàn:** xảy ra *stale reads* và mất cập nhật ghi. |

### 2.3. Tiêu chí đánh giá (Grading Rubric)

| Tiêu chí đánh giá | Trọng số | Mô tả đạt yêu cầu trong bài làm |
| :--- | :---: | :--- |
| **Gifford Quorum Inequality Validation** | **45%** | Thực thi chính xác hai bất đẳng thức giao nhau $N_R + N_W > N$ và $N_W > N/2$; kiểm thử đầy đủ cả trường hợp vi phạm Luật 1, vi phạm Luật 2 và minh họa lỗi *stale read* khi tắt kiểm tra. |
| **Read/Write Configuration Tests** | **35%** | Minh họa rõ ràng các kịch bản *Read-Heavy* $(1,5)$, *Write-Heavy / Gifford Write-Optimized* $(5,1)$ vs $(3,3)$, và kiểm thử chịu lỗi sập nút (*Crash-Tolerance*: sập 2 nút vẫn chạy, sập 3 nút dừng an toàn), kèm mở rộng Gossip & Tombstone. |
| **Documentation & Trace Output** | **20%** | Vết log console tường minh theo từng giai đoạn và tài liệu phân tích ngắn gọn, đầy đủ sự đánh đổi (*trade-offs*) giữa hiệu năng đọc/ghi và khả năng chịu lỗi. |

---

## 3. Cấu trúc thư mục dự án

```text
Lab_lec06/
├── images/
│   └── run_result.png      # Ảnh chụp màn hình kết quả chạy thực tế chương trình
├── replication_lab.py      # Mã nguồn chính mô phỏng Gifford Quorum, Crash-Tolerance, Gossip & Tombstone
├── .gitignore              # Cấu hình bỏ qua các file cache tạm của Python / IDE
└── README.md               # Tài liệu mô tả bài tập, phân tích trade-offs và hướng dẫn thực thi
```

---

## 4. Hướng dẫn cài đặt và thực thi chương trình

### 4.1. Yêu cầu môi trường
- Đã cài đặt **Python 3.8+** (khuyến nghị Python 3.10 trở lên).
- Chương trình chỉ sử dụng thư viện chuẩn của Python (`random`), **không cần cài đặt thêm bất kỳ gói thư viện ngoài nào**.

Kiểm tra phiên bản Python:
```bash
python --version
```

### 4.2. Các bước cài đặt & chạy bài tập

**Bước 1:** Clone kho lưu trữ bài tập từ GitHub về máy:
```bash
git clone https://github.com/QuynhPTIT/Lab_lec06.git
```

**Bước 2:** Di chuyển vào thư mục dự án:
```bash
cd Lab_lec06
```

**Bước 3:** Thực thi chương trình mô phỏng:
```bash
python replication_lab.py
```

### 4.3. Giải thích kết quả đầu ra (Console Trace Output)
Khi chạy `python replication_lab.py`, chương trình tuần tự thực hiện và in vết kiểm thử qua 4 phần:
1. **`[1] KIỂM TRA BẤT ĐẲNG THỨC QUORUM GIFFORD`**: Từ chối chính xác cấu hình vi phạm Luật 1 `(NR=2, NW=3)` và Luật 2 `(NR=4, NW=2)`; đồng thời thống kê số lần đọc cũ (*stale reads*) khi ép chạy cấu hình không giao nhau `(NR=2, NW=2)`.
2. **`[2] KIỂM THỬ CẤU HÌNH ĐỌC/GHI & CHỊU LỖI SẬP NÚT`**:
   - `[READ-HEAVY]`: Kiểm chứng `NR=1, NW=5` đọc từ 1 nút duy nhất, vẫn đọc được khi `S5` sập nhưng từ chối ghi ngay khi thiếu 1 nút.
   - `[WRITE-HEAVY]`: Chỉ ra cấu hình cực đoan `(NR=5, NW=1)` bị Luật 2 chặn và kiểm chứng cấu hình tối ưu ghi hợp lệ `(NR=3, NW=3)` đạt `0/200` lần đọc cũ.
   - `[CRASH-TEST]`: Đánh sập `S1, S2` (hệ thống vẫn đọc/ghi thành công trên `S3, S4, S5`) và đánh sập thêm `S3` (hệ thống báo lỗi thiếu quorum an toàn).
3. **`[3] ANTI-ENTROPY GOSSIP & XÓA DỮ LIỆU VỚI TOMBSTONE`**: Đo số vòng hội tụ Gossip trên cụm 10 nút và xác nhận Tombstone `(version, None)` xóa sạch dữ liệu mà không bị hồi sinh.
4. **`[4] TÓM TẮT ĐÁNH ĐỔI QUORUM`**: Tổng kết nhanh ưu/nhược điểm của từng cấu hình ngay trên màn hình console.

---

## 5. Ảnh chụp màn hình kết quả chạy chương trình

Dưới đây là ảnh chụp màn hình kết quả thực thi thực tế chương trình `replication_lab.py`:

![Kết quả chạy chương trình Hệ thống Sao chép và Đồng thuận Quorum Chương 6](./images/run_result.png)
