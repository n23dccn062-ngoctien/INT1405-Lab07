from session_proxy import ReplicaCluster, ReplicaServer, SessionProxy, fmt_vec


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

    print("\n5. Multi-Hop Causal Chain (S1 -> S2 -> Blank S3)")
    c5 = ReplicaCluster()
    alice = SessionProxy(c5)
    alice.write("doc", "draft", target=1, wid="W1")
    c5.propagate(1, 2)
    alice.write("doc", "review", target=2, wid="W2")
    val5, clk5 = alice.read("doc", target=3, label="R1")
    print(f"S3 synced: value={val5!r}, clock={fmt_vec(clk5)}")
    assert (val5, clk5) == ("review", [1, 1, 0])

    print("\n6. Writes-Follow-Reads (Read on S1, Reply on S2)")
    c6 = ReplicaCluster()
    author = SessionProxy(c6)
    author.write("post", "Hello", target=1, wid="W1")
    bob = SessionProxy(c6)
    bob.read("post", target=1, label="R_POST")
    print(f"bob before W2: v_read={tuple(bob.v_read)}, v_write={tuple(bob.v_write)} (enforce_wfr=True)")
    bob.write("post", "Reply", target=2, wid="W2", enforce_wfr=True)
    s2 = c6.get_server(2)
    print(f"S2 log={[op.wid for op in s2.write_log]}, clock={fmt_vec(s2.clock)}")
    assert [op.wid for op in s2.write_log] == ["W1", "W2"]

    print("\n7. Concurrent Independent Writes Convergence")
    c7 = ReplicaCluster()
    _, _, op_s1 = c7.get_server(1).execute_write("email", "a@ptit", wid="W_A")
    _, _, op_s2 = c7.get_server(2).execute_write("email", "b@ptit", wid="W_B")
    rep_x, rep_y = ReplicaServer(3), ReplicaServer(3)
    rep_x.apply_write_op(op_s1)
    rep_x.apply_write_op(op_s2)
    rep_y.apply_write_op(op_s2)
    rep_y.apply_write_op(op_s1)
    dup_added = rep_x.apply_write_op(op_s1)
    print(f"Order (W_A, W_B): {rep_x.store['email']!r}, clock={fmt_vec(rep_x.clock)}")
    print(f"Order (W_B, W_A): {rep_y.store['email']!r}, clock={fmt_vec(rep_y.clock)} | replay applied={dup_added}")
    assert rep_x.store["email"] == rep_y.store["email"] and not dup_added

    print("\n8. Out-of-Order Write Dependency Guard")
    c8 = ReplicaCluster()
    c8.get_server(1).execute_write("k", "step1", wid="W1")
    c8.propagate(1, 2)
    _, _, w2 = c8.get_server(2).execute_write("k", "step2", wid="W2")
    s3_fresh = c8.get_server(3)
    try:
        s3_fresh.apply_write_op(w2)
    except ValueError as err:
        print(f"Rejected {w2.wid} {w2.vector}: {err} | S3 clock={fmt_vec(s3_fresh.clock)}")

    print("\n9. Monotonic Writes Across S1 -> S2 -> S3")
    c9 = ReplicaCluster()
    mw = SessionProxy(c9)
    mw.write("step", "1", target=1, wid="W1")
    mw.write("step", "2", target=2, wid="W2")
    mw.write("step", "3", target=3, wid="W3")
    val9, clk9 = mw.read("step", target=1, label="R_FINAL")
    print(f"Read back on S1: {val9!r}, clock={fmt_vec(clk9)}")
    assert (val9, clk9) == ("3", [1, 1, 1])

    print("\n10. Missing Write Sets Unavailable on Peers")
    c10 = ReplicaCluster()
    p10 = SessionProxy(c10)
    p10.write("secret", "v1", target=1, wid="W1")
    c10.get_server(1).write_log.clear()
    try:
        p10.read("secret", target=2, label="R_FAIL")
    except RuntimeError as err:
        print(f"Proxy error: {err}")


if __name__ == "__main__":
    demo()
