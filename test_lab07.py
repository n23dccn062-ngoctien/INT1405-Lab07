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
        self.assertTrue(any("Validation Failed! S2 Clock (0,0,0) < Client V_write (1,0,0)" in l for l in self.logs))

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
