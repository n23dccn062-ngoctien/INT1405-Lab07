"""Mô phỏng Client-Centric Session Proxy với các vector phiên (V_read, V_write) trên 3 replica S1, S2, S3."""
from dataclasses import dataclass


NUM_SERVERS = 3


def vec_ge(vec_a, vec_b):
    """Kiểm tra vec_a >= vec_b theo từng thành phần."""
    return len(vec_a) == len(vec_b) and all(a >= b for a, b in zip(vec_a, vec_b))


def vec_max(vec_a, vec_b):
    """Hợp nhất lấy max từng thành phần của hai vector."""
    return [max(a, b) for a, b in zip(vec_a, vec_b)]


def fmt_vec(vec):
    return "(" + ", ".join(str(x) for x in vec) + ")"


def fmt_vec_compact(vec):
    return "(" + ",".join(str(x) for x in vec) + ")"


@dataclass(frozen=True)
class WriteOp:
    """Một thao tác ghi kèm vector timestamp tại replica gốc."""

    wid: str
    origin: int
    vector: tuple[int, ...]
    key: str
    value: object


class ReplicaServer:
    """Máy chủ lưu trữ bản sao (S1, S2, S3) với đồng hồ vector và nhật ký ghi."""

    def __init__(self, server_id, num_servers=NUM_SERVERS):
        self.server_id = server_id  # 1-indexed: 1, 2, 3
        self.idx = server_id - 1
        self.name = f"S{server_id}"
        self.clock = [0] * num_servers
        self.store = {}
        self.key_order = {}
        self.write_log = []

    def execute_write(self, key, value, wid="W"):
        timestamp = self.clock.copy()
        timestamp[self.idx] += 1
        op = WriteOp(
            wid=wid,
            origin=self.idx,
            vector=tuple(timestamp),
            key=key,
            value=value,
        )
        self.apply_write_op(op)
        return value, list(self.clock), op

    def execute_read(self, key):
        return self.store.get(key), list(self.clock)

    def apply_write_op(self, op):
        """Áp dụng một WriteOp còn thiếu (idempotent) và hợp nhất đồng hồ vector."""
        if self.clock[op.origin] >= op.vector[op.origin]:
            return False
        dependencies = list(op.vector)
        dependencies[op.origin] -= 1
        if not vec_ge(self.clock, dependencies):
            raise ValueError(f"Missing dependencies for {op.wid}: {dependencies}")

        # Tổng vector tăng dọc chuỗi nhân quả. Mã replica gốc phân xử khi bằng nhau.
        order = (sum(op.vector), op.origin)
        if op.key not in self.key_order or order > self.key_order[op.key]:
            self.store[op.key] = op.value
            self.key_order[op.key] = order
        self.clock = vec_max(self.clock, op.vector)
        self.write_log.append(op)
        return True


class ReplicaCluster:
    """Cụm 3 máy chủ bản sao S1, S2, S3 hỗ trợ trễ lan truyền bất đồng bộ."""

    def __init__(self, num_servers=NUM_SERVERS):
        self.servers = {i: ReplicaServer(i, num_servers) for i in range(1, num_servers + 1)}

    def get_server(self, server_id):
        if server_id not in self.servers:
            raise ValueError(f"Unknown server S{server_id}")
        return self.servers[server_id]

    def propagate(self, src_id, dst_id):
        """Lan truyền các bản ghi còn thiếu từ replica nguồn sang replica đích."""
        src = self.get_server(src_id)
        dst = self.get_server(dst_id)
        applied = []
        for op in src.write_log:
            if dst.apply_write_op(op):
                applied.append(op)
        return applied


class SessionProxy:
    """Proxy phía client theo dõi V_read, V_write và đảm bảo Monotonic Reads & Read-Your-Writes."""

    def __init__(self, cluster, num_servers=NUM_SERVERS, log=print):
        self.cluster = cluster
        self.v_read = [0] * num_servers
        self.v_write = [0] * num_servers
        self.log = log

    def write(self, key, value, target=1, wid="W1", enforce_wfr=False):
        """Gửi yêu cầu ghi qua proxy và cập nhật V_write."""
        server = self.cluster.get_server(target)
        self.log(f"[CLIENT] Write {wid} ({key} = {value!r}) -> Sent to Server {server.name}")
        required = vec_max(self.v_write, self.v_read) if enforce_wfr else self.v_write
        if not vec_ge(server.clock, required):
            guarantee = "Writes-Follow-Reads" if enforce_wfr else "Monotonic Writes"
            self._sync_server(server, required, guarantee, label=wid)
        _, server_clock, op = server.execute_write(key, value, wid=wid)
        self.v_write = vec_max(self.v_write, server_clock)
        self.log(f"[{server.name}] Write ACK | Client V_write updated to {fmt_vec(self.v_write)}")
        return op

    def read(self, key, target=1, label="R1", enforce=True):
        """Đọc từ replica đích; tự động chặn và đồng bộ nếu replica bị lạc hậu."""
        server = self.cluster.get_server(target)
        self.log(
            f"[SYSTEM] Routing Client Read {label} to Server {server.name}... "
            f"{server.name} Clock = {fmt_vec(server.clock)}"
        )

        # Kiểm tra cả Read-Your-Writes (V_write) và Monotonic Reads (V_read).
        need_ryw = not vec_ge(server.clock, self.v_write)
        need_mr = not vec_ge(server.clock, self.v_read)
        required = vec_max(self.v_read, self.v_write)

        if (need_ryw or need_mr) and enforce:
            if need_ryw and need_mr:
                req_label = "Client V_write/V_read"
                req_vec = required
                guarantee = "Read-Your-Writes & Monotonic Reads"
            elif need_ryw:
                req_label = "Client V_write"
                req_vec = self.v_write
                guarantee = "Read-Your-Writes"
            else:
                req_label = "Client V_read"
                req_vec = self.v_read
                guarantee = "Monotonic Reads"

            self.log(
                f"[PROXY] Validation Failed! {server.name} Clock {fmt_vec_compact(server.clock)} "
                f"does not cover {req_label} {fmt_vec_compact(req_vec)}"
            )
            self._sync_server(server, required, guarantee, label=label)
            val, server_clock = server.execute_read(key)
            self.v_read = vec_max(self.v_read, server_clock)
            self.log(
                f"[{server.name}] State Updated to {fmt_vec(server_clock)} | "
                f"Read {label} Executed -> Returns {val!r}"
            )
            self.log(f"[CLIENT] {guarantee} Guarantee Preserved! Client V_read = {fmt_vec(self.v_read)}")
            return val, server_clock

        val, server_clock = server.execute_read(key)
        self.v_read = vec_max(self.v_read, server_clock)
        if not enforce and (need_ryw or need_mr):
            self.log(
                f"[{server.name}] Unchecked Stale Read {label} -> Returns {val!r} "
                f"(Clock {fmt_vec_compact(server_clock)} does not cover Required {fmt_vec_compact(required)})"
            )
        else:
            self.log(
                f"[{server.name}] Validation OK | Read {label} Executed -> Returns {val!r} "
                f"| Client V_read = {fmt_vec(self.v_read)}"
            )
        return val, server_clock

    def _sync_server(self, target_server, required_vec, guarantee, label="R"):
        """Thu thập các WriteOp còn thiếu từ các replica ngang hàng để đưa target_server >= required_vec."""
        missing_by_id = {}
        sources = []
        for sid, peer in self.cluster.servers.items():
            if sid == target_server.server_id:
                continue
            for op in peer.write_log:
                if target_server.clock[op.origin] < op.vector[op.origin] <= required_vec[op.origin]:
                    identity = (op.origin, op.vector[op.origin])
                    if identity not in missing_by_id:
                        missing_by_id[identity] = op
                        if peer.name not in sources:
                            sources.append(peer.name)

        if not missing_by_id:
            raise RuntimeError(
                f"Cannot satisfy {guarantee} for {label}: missing write sets unavailable on peers"
            )

        ordered_ops = sorted(missing_by_id.values(), key=lambda op: (sum(op.vector), op.origin))
        wids = ", ".join(f"{op.wid}@S{op.origin + 1}#{op.vector[op.origin]}" for op in ordered_ops)
        srcs = ", ".join(sources)
        self.log(f"[PROXY] Fetching missing Write Set {wids} from {srcs} -> Applying to {target_server.name}...")
        for op in ordered_ops:
            target_server.apply_write_op(op)

        if not vec_ge(target_server.clock, required_vec):
            raise RuntimeError(
                f"Sync incomplete: {target_server.name} clock {target_server.clock} does not cover {required_vec}"
            )
