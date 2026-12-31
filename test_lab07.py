import unittest

from session_proxy import ReplicaCluster, SessionProxy, vec_ge, vec_max


class SessionVectorMathTest(unittest.TestCase):
    def test_vec_ge_and_max(self):
        self.assertTrue(vec_ge([5, 3], [4, 2]))
        self.assertTrue(vec_ge([4, 2], [4, 2]))
        self.assertFalse(vec_ge([4, 1], [4, 2]))
        self.assertFalse(vec_ge([0, 0, 0], [1, 0, 0]))
        self.assertEqual(vec_max([1, 0, 2], [0, 3, 1]), [1, 3, 2])


class SessionProxyTest(unittest.TestCase):
    def setUp(self):
        self.cluster = ReplicaCluster()
        self.logs = []
        self.proxy = SessionProxy(self.cluster, log=self.logs.append)

    def test_read_your_writes_recovery(self):
        self.proxy.write("Profile Name", "Alice", target=1, wid="W1")
        self.assertEqual(self.proxy.v_write, [1, 0, 0])
        val, clk = self.proxy.read("Profile Name", target=2, label="R1", enforce=True)
        self.assertEqual(val, "Alice")
        self.assertEqual(clk, [1, 0, 0])
        self.assertEqual(self.proxy.v_read, [1, 0, 0])
        self.assertEqual(self.cluster.get_server(2).clock, [1, 0, 0])
        self.assertTrue(any("Validation Failed! S2 Clock (0,0,0) does not cover Client V_write (1,0,0)" in l for l in self.logs))

    def test_monotonic_reads_across_replicas(self):
        writer = SessionProxy(self.cluster, log=lambda _: None)
        writer.write("inbox", "3 emails", target=1, wid="W1")
        self.cluster.propagate(1, 3)
        writer.write("inbox", "5 emails", target=1, wid="W2")

        val1, _ = self.proxy.read("inbox", target=1, label="R1", enforce=True)
        self.assertEqual(val1, "5 emails")
        self.assertEqual(self.proxy.v_read, [2, 0, 0])

        val2, clk2 = self.proxy.read("inbox", target=3, label="R2", enforce=True)
        self.assertEqual(val2, "5 emails")
        self.assertEqual(clk2, [2, 0, 0])
        self.assertTrue(any("Monotonic Reads Guarantee Preserved" in l for l in self.logs))

    def test_without_proxy_allows_stale_read(self):
        self.proxy.write("password", "secret-v2", target=1, wid="W1")
        val, clk = self.proxy.read("password", target=2, label="R_raw", enforce=False)
        self.assertIsNone(val)
        self.assertEqual(clk, [0, 0, 0])

    def test_multi_hop_causal_chain_sync(self):
        # W1 trên S1 -> đồng bộ sang S2 -> W2 trên S2 -> đọc từ S3 trống
        self.proxy.write("k", "step-1", target=1, wid="W1")
        self.cluster.propagate(1, 2)
        self.proxy.write("k", "step-2", target=2, wid="W2")
        self.assertEqual(self.proxy.v_write, [1, 1, 0])

        val, clk = self.proxy.read("k", target=3, label="R3", enforce=True)
        self.assertEqual(val, "step-2")
        self.assertEqual(clk, [1, 1, 0])

    def test_writes_follow_reads_enforcement(self):
        writer = SessionProxy(self.cluster, log=lambda _: None)
        writer.write("post", "Post 1", target=1, wid="W1")
        self.proxy.read("post", target=1, label="R1", enforce=True)
        self.proxy.write("reply", "Reply to Post 1", target=2, wid="W2", enforce_wfr=True)
        s2 = self.cluster.get_server(2)
        self.assertEqual(s2.store.get("post"), "Post 1")
        self.assertEqual(s2.store.get("reply"), "Reply to Post 1")
        self.assertEqual(s2.clock, [1, 1, 0])

    def test_missing_write_sets_raises_runtime_error(self):
        self.proxy.v_read = [1, 0, 0]
        with self.assertRaises(RuntimeError):
            self.proxy.read("k", target=2, label="R_fail", enforce=True)

    def test_reused_labels_and_session_writes_across_servers(self):
        self.proxy.write("k", "first", target=1)
        self.proxy.write("k", "second", target=2)
        self.proxy.write("other", "third", target=2)
        self.assertEqual(self.proxy.read("k", target=3), ("second", [1, 2, 0]))
        self.assertEqual(self.proxy.read("other", target=3)[0], "third")
        self.assertEqual(len(self.cluster.get_server(3).write_log), 3)

    def test_concurrent_writes_converge_in_either_order(self):
        s1, s2, s3 = self.cluster.servers.values()
        _, _, a = s1.execute_write("k", "A")
        _, _, b = s2.execute_write("k", "B")
        s1.apply_write_op(b)
        s2.apply_write_op(a)
        s3.apply_write_op(b)
        s3.apply_write_op(a)
        self.assertFalse(s3.apply_write_op(b))
        for server in (s1, s2, s3):
            self.assertEqual(server.execute_read("k"), ("B", [1, 1, 0]))

    def test_out_of_order_dependency_leaves_replica_unchanged(self):
        first = self.proxy.write("a", 1)
        second = self.proxy.write("b", 2, target=2)
        target = self.cluster.get_server(3)
        with self.assertRaisesRegex(ValueError, "dependencies"):
            target.apply_write_op(second)
        self.assertEqual(target.clock, [0, 0, 0])
        self.assertEqual(target.store, {})
        target.apply_write_op(first)
        target.apply_write_op(second)
        self.assertEqual(target.store, {"a": 1, "b": 2})

    def test_incomparable_clock_fetches_missing_origin(self):
        self.proxy.write("x", "mine", target=1)
        peer = SessionProxy(self.cluster, log=lambda _: None)
        peer.write("y", "theirs", target=2)
        self.assertEqual(self.proxy.read("x", target=2), ("mine", [1, 1, 0]))
        self.assertEqual(self.cluster.get_server(2).store["y"], "theirs")
