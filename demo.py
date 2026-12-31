from session_proxy import ReplicaCluster, SessionProxy


def demo():
    print("1. Read-Your-Writes Enforcement (Client Switch S1 -> Stale S2)")
    cluster1 = ReplicaCluster()
    proxy1 = SessionProxy(cluster1)
    proxy1.write("Profile Name", "Alice", target=1, wid="W1")
    val1, _ = proxy1.read("Profile Name", target=2, label="R1", enforce=True)

    print("\n2. Monotonic Reads Enforcement (Email Inbox Switch S1 -> Stale S3)")
    cluster2 = ReplicaCluster()
    # Một phiên khác cập nhật hộp thư trên S1; S3 chỉ kịp nhận W1, chưa nhận W2.
    writer = SessionProxy(cluster2, log=lambda _: None)
    writer.write("inbox", "3 emails (v1)", target=1, wid="W1")
    cluster2.propagate(1, 3)
    writer.write("inbox", "5 emails (v2)", target=1, wid="W2")

    reader = SessionProxy(cluster2)
    reader.read("inbox", target=1, label="R1", enforce=True)
    # Chuyển sang S3 bị trễ -> Proxy chặn đọc cũ và đồng bộ W2 từ S1.
    val2, _ = reader.read("inbox", target=3, label="R2", enforce=True)

    print("\n3. Comparison: Without Proxy Enforcement vs. With Proxy Enforcement")
    cluster3 = ReplicaCluster()
    proxy_off = SessionProxy(cluster3)
    proxy_off.write("password", "new-pass-2026", target=1, wid="W1")
    stale_val, _ = proxy_off.read("password", target=2, label="R_no_proxy", enforce=False)
    print(f"Without proxy: S2 returned {stale_val!r} (Read-Your-Writes violated!)")

    # Reset client session state và thử lại có proxy bảo vệ trên S3 đang lạc hậu.
    proxy_on = SessionProxy(cluster3)
    proxy_on.v_write = list(proxy_off.v_write)
    fixed_val, _ = proxy_on.read("password", target=3, label="R_with_proxy", enforce=True)
    print(f"With proxy: S3 recovered and returned {fixed_val!r}")

    assert val1 == "Alice" and val2 == "5 emails (v2)" and stale_val is None and fixed_val == "new-pass-2026"

    print("\n4. Repeated write labels across replicas")
    cluster = ReplicaCluster()
    session = SessionProxy(cluster)
    session.write("draft", "v1", target=1)
    session.write("draft", "v2", target=2)
    value, clock = session.read("draft", target=3)
    print(f"After two writes labelled W1: S3 returns {value!r}, clock={clock}")
    assert (value, clock) == ("v2", [1, 1, 0])


if __name__ == "__main__":
    demo()
