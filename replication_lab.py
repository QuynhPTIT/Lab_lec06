"""
Bài tập Thực hành Chương 6 (Lecture 06: Consistency and Replication)
Đề tài: Hệ thống Sao chép Quorum của Gifford (Gifford's Quorum Consensus),
        Kiểm thử Cấu hình Đọc/Ghi - Chịu lỗi, Anti-Entropy Gossip & Tombstone.
Chạy: python replication_lab.py
"""
import random

random.seed(42)


class Replica:
    """Một nút bản sao lưu trữ dữ liệu dạng key -> (version, value).
    Nếu value is None và version > 0: bản ghi là Tombstone (đánh dấu đã xóa).
    """

    def __init__(self, name):
        self.name = name
        self.alive = True
        self.data = {}

    def get(self, key):
        return self.data.get(key, (0, None))

    def put(self, key, version, value):
        if version > self.get(key)[0]:          # chỉ cập nhật khi version mới hơn
            self.data[key] = (version, value)


class QuorumStore:
    """Hệ thống lưu trữ phân tán áp dụng thuật toán bỏ phiếu Quorum của Gifford."""

    def __init__(self, n, nr, nw, enforce=True):
        # Kiểm tra 2 bất đẳng thức giao nhau của Gifford (Gifford's Overlap Rules)
        if enforce:
            if nr + nw <= n:
                raise ValueError(
                    f"Vi phạm Luật 1 (Read-Write Overlap): NR+NW={nr + nw} <= N={n}"
                )
            if nw <= n / 2:
                raise ValueError(
                    f"Vi phạm Luật 2 (Write-Write Overlap): NW={nw} <= N/2={n / 2}"
                )
        self.n, self.nr, self.nw = n, nr, nw
        self.replicas = [Replica(f"S{i + 1}") for i in range(n)]

    def alive_nodes(self):
        return [r for r in self.replicas if r.alive]

    def _pick(self, k, op_name="OP"):
        alive = self.alive_nodes()
        if len(alive) < k:
            raise RuntimeError(
                f"[{op_name} FAILED] Không đủ replica sống: còn {len(alive)}/{self.n} < yêu cầu {k}"
            )
        return random.sample(alive, k)

    def write(self, key, value):
        quorum = self._pick(self.nw, "WRITE")
        version = max(r.get(key)[0] for r in quorum) + 1
        for r in quorum:
            r.put(key, version, value)
        nodes = ",".join(r.name for r in quorum)
        return version, nodes

    def read(self, key):
        quorum = self._pick(self.nr, "READ")
        best_r = max(quorum, key=lambda r: r.get(key)[0])
        version, value = best_r.get(key)
        nodes = ",".join(r.name for r in quorum)
        return value, version, nodes

    def delete(self, key):
        return self.write(key, None)            # ghi Tombstone (Death Certificate)


def gossip_round(replicas, key):
    """Một vòng Anti-Entropy Gossip chế độ Push-Pull giữa các replica đang sống."""
    alive = [r for r in replicas if r.alive]
    for p in alive:
        q = random.choice([x for x in alive if x is not p])
        newest = max(p.get(key), q.get(key), key=lambda t: t[0])
        p.put(key, *newest)
        q.put(key, *newest)


def converged(replicas, key):
    return len({r.get(key) for r in replicas if r.alive}) == 1


# ---------------------------------------------------------------- kịch bản kiểm thử
def test_gifford_inequalities():
    print("=== [1] KIỂM TRA BẤT ĐẲNG THỨC QUORUM GIFFORD (N = 5) ===")
    # 1a. Vi phạm Luật 1: NR + NW <= N
    try:
        QuorumStore(5, nr=2, nw=3)
    except ValueError as e:
        print(f"  [REJECT] Cấu hình (N=5, NR=2, NW=3) -> {e}")

    # 1b. Vi phạm Luật 2: NW <= N/2 (dù NR + NW = 6 > 5)
    try:
        QuorumStore(5, nr=4, nw=2)
    except ValueError as e:
        print(f"  [REJECT] Cấu hình (N=5, NR=4, NW=2) -> {e}")

    # 1c. Minh họa hậu quả nếu bỏ qua kiểm tra (NR=2, NW=2 -> đọc phải dữ liệu cũ)
    bad = QuorumStore(5, nr=2, nw=2, enforce=False)
    stale = 0
    for i in range(1, 201):
        bad.write("k", i)
        val, _, _ = bad.read("k")
        if val != i:
            stale += 1
    print(f"  [UNSAFE] Ép chạy cấu hình sai (NR=2, NW=2): phát hiện {stale}/200 lần đọc dữ liệu cũ (stale read)!")
    assert stale > 0


def test_rw_configurations_and_crash_tolerance():
    print("\n=== [2] KIỂM THỬ CẤU HÌNH ĐỌC/GHI & CHỊU LỖI SẬP NÚT (N = 5) ===")

    # 2a. Kịch bản Read-Heavy (Ưu tiên Đọc nhanh): NR=1, NW=5
    rh = QuorumStore(5, nr=1, nw=5)
    ver, w_nodes = rh.write("cfg", "v1_init")
    val, r_ver, r_nodes = rh.read("cfg")
    print(f"  [READ-HEAVY ] (NR=1, NW=5) | WRITE v{ver} -> [{w_nodes}] | READ -> '{val}' (v{r_ver}) từ [{r_nodes}]")
    rh.replicas[4].alive = False                # S5 sập: vẫn đọc được (cần 1), nhưng không ghi được (cần 5)
    val, _, r_nodes = rh.read("cfg")
    print(f"  [READ-HEAVY ] Khi S5 sập: READ vẫn thành công ('{val}' từ [{r_nodes}]), chịu tối đa N-NR = 4 nút sập khi đọc")
    try:
        rh.write("cfg", "v2_fail")
    except RuntimeError as e:
        print(f"  [READ-HEAVY ] Khi S5 sập: {e} (chịu lỗi ghi N-NW = 0)")

    # 2b. Kịch bản Write-Heavy (Ưu tiên Ghi nhanh):
    #     - Theo Gifford nghiêm ngặt (bắt buộc Luật 2: NW > N/2), mức ghi nhỏ nhất hợp lệ là NW = 3 (với NR = 3).
    #     - Cấu hình cực đoan (NR=5, NW=1 - kiểu Dynamo W=ONE, R=ALL) thỏa Luật 1 nhưng bị Luật 2 chặn để chống xung đột ghi.
    try:
        QuorumStore(5, nr=5, nw=1)
    except ValueError as e:
        print(f"  [WRITE-HEAVY] Cực đoan (NR=5, NW=1 - W=1,R=5): bị Gifford chặn -> {e}")

    wh = QuorumStore(5, nr=3, nw=3)             # Tối ưu ghi hợp lệ theo Gifford: NW_min = floor(5/2)+1 = 3
    stale = 0
    for i in range(1, 201):
        wh.write("x", i)
        if wh.read("x")[0] != i:
            stale += 1
    ver, w_nodes = wh.write("x", "v201_fast_write")
    val, r_ver, r_nodes = wh.read("x")
    print(f"  [WRITE-HEAVY] Hợp lệ tối ưu Gifford (NR=3, NW=3) | 200 lượt R/W: stale={stale}/200 | "
          f"WRITE v{ver}->[{w_nodes}], READ->'{val}' từ [{r_nodes}]")
    assert stale == 0

    # 2c. Kịch bản Crash-Tolerance (Chịu lỗi sập máy chủ trên cấu hình cân bằng NR=3, NW=3)
    wh.replicas[0].alive = False                # S1 sập
    wh.replicas[1].alive = False                # S2 sập -> còn 3 replica sống (S3, S4, S5)
    ver, w_nodes = wh.write("x", "alive_after_2_crashes")
    val, r_ver, r_nodes = wh.read("x")
    print(f"  [CRASH-TEST ] Sập 2 nút (S1,S2): WRITE v{ver}->[{w_nodes}] & READ->'{val}' (v{r_ver}) THÀNH CÔNG")

    wh.replicas[2].alive = False                # S3 sập thêm -> chỉ còn 2 replica sống < NW=3
    try:
        wh.write("x", "fail_on_3rd_crash")
    except RuntimeError as e:
        print(f"  [CRASH-TEST ] Sập 3 nút (S1,S2,S3): {e}")


def test_gossip_and_tombstone():
    print("\n=== [3] ANTI-ENTROPY GOSSIP & XÓA DỮ LIỆU VỚI TOMBSTONE (N = 10) ===")
    s = QuorumStore(10, nr=6, nw=6)
    ver, _ = s.write("doc", "distributed-systems")
    rounds = 0
    while not converged(s.replicas, "doc"):
        gossip_round(s.replicas, "doc")
        rounds += 1
    print(f"  [GOSSIP     ] Ghi v{ver} vào 6/10 nút -> Hội tụ toàn cụm 10/10 nút sau {rounds} vòng push-pull.")

    del_ver, _ = s.delete("doc")
    val_now, _, _ = s.read("doc")
    rounds = 0
    while not converged(s.replicas, "doc"):
        gossip_round(s.replicas, "doc")
        rounds += 1
    assert all(r.get("doc") == (del_ver, None) for r in s.replicas)
    print(f"  [TOMBSTONE  ] DELETE tạo Tombstone (v{del_ver}, None) | Đọc ngay sau xóa: {val_now} | "
          f"Lan truyền hết 10/10 nút sau {rounds} vòng (không hồi sinh dữ liệu).")


def print_tradeoff_summary():
    print("\n=== [4] TÓM TẮT ĐÁNH ĐỔI QUORUM (QUORUM TRADE-OFFS SUMMARY) ===")
    print("  * Read-Heavy  (NR=1, NW=N)           : Đọc rất nhanh (1 nút), chịu N-1 lỗi đọc | Ghi chậm (N nút), 0 chịu lỗi ghi.")
    print("  * Balanced/Write-Opt (NR=3, NW=3, N=5): Tối ưu chi phí ghi tới ngưỡng nhỏ nhất của Luật 2 (NW > N/2), chịu 2 nút sập.")
    print("  * Read-Favored (NR=2, NW=4, N=5)     : Đọc nhanh hơn đa số (2 nút, chịu 3 lỗi đọc) | Ghi 4 nút (chịu 1 lỗi ghi).")
    print("=== TẤT CẢ KIỂM TRA ĐỀU ĐẠT (ALL CHECKS PASSED) ===")


if __name__ == "__main__":
    test_gifford_inequalities()
    test_rw_configurations_and_crash_tolerance()
    test_gossip_and_tombstone()
    print_tradeoff_summary()
