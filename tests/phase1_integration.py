"""Run after compiling Java classes. Usage: python3 tests/phase1_integration.py /absolute/classes/path /absolute/dependency/path/*"""
import json
import os
import pathlib
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid

CLASSES = os.pathsep.join(str(pathlib.Path(arg).resolve()) for arg in sys.argv[1:])
# Override only when testing a separately configured build.
HTTP_PORT = int(os.environ.get("DFS_TEST_HTTP_PORT", "8080"))

# Never run against an existing cluster or another process occupying these ports.
for port in (HTTP_PORT, 9000, 9001, 9002, 9003, 9004, 9011, 9012, 9013):
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if probe.connect_ex(("127.0.0.1", port)) == 0:
            raise SystemExit(f"Test port {port} is already in use. Stop the existing service first.")
    with socket.socket() as probe:
        probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            probe.bind(("0.0.0.0", port))
        except OSError as e:
            raise SystemExit(f"Test port {port} is unavailable: {e}. Stop the existing service first.")

def request(path, data=None):
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{HTTP_PORT}" + path, data=data, timeout=40) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()

def status():
    return json.loads(request("/status")[1])

def upload(name, data):
    return request("/upload?filename=" + name, data)

def wait_for(predicate, description):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        try:
            if predicate():
                return
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(.1)
    raise AssertionError(description)

def recv_exact(connection, n):
    data = bytearray()
    while len(data) < n:
        part = connection.recv(n - len(data))
        if not part:
            raise EOFError()
        data.extend(part)
    return bytes(data)

def write_utf(value):
    data = value.encode("ascii")
    return struct.pack(">H", len(data)) + data

def read_utf(connection):
    size = struct.unpack(">H", recv_exact(connection, 2))[0]
    return recv_exact(connection, size).decode("ascii")

class FakeNode:
    """A test double which can fail after storing the first chunk."""
    def __init__(self, port, reject_after=None, lose_ack_after=None):
        self.port = port
        self.reject_after = reject_after
        self.lose_ack_after = lose_ack_after
        self.stores = 0
        self.chunks = {}
        self.server = socket.socket()
        self.server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.server.bind(("127.0.0.1", port))
        self.server.listen()
        self.heartbeat = socket.create_connection(("127.0.0.1", 9000))
        self.heartbeat.sendall(f"HEARTBEAT {port}\n".encode())
        self.stop = threading.Event()
        threading.Thread(target=self.run, daemon=True).start()
        threading.Thread(target=self.beat, daemon=True).start()

    def beat(self):
        while not self.stop.wait(4):
            try:
                self.heartbeat.sendall(f"HEARTBEAT {self.port}\n".encode())
            except OSError:
                return

    def run(self):
        while not self.stop.is_set():
            try:
                conn, _ = self.server.accept()
                with conn:
                    conn.settimeout(5)
                    cmd, chunk = read_utf(conn), read_utf(conn)
                    if cmd == "STORE":
                        n = struct.unpack(">i", recv_exact(conn, 4))[0]
                        data = recv_exact(conn, n)
                        self.stores += 1
                        if self.reject_after is not None and self.stores > self.reject_after:
                            conn.sendall(b"\x00")
                        else:
                            self.chunks[chunk] = data
                            if self.lose_ack_after is not None and self.stores > self.lose_ack_after:
                                continue  # stored the data but lost the acknowledgement
                            conn.sendall(b"\x01")
                    elif cmd == "DELETE":
                        self.chunks.pop(chunk, None)
                        conn.sendall(b"\x01")
                    elif cmd == "READ":
                        data = self.chunks.get(chunk)
                        conn.sendall(struct.pack(">i", len(data) if data is not None else -1))
                        if data is not None:
                            conn.sendall(data)
            except (OSError, EOFError):
                if self.stop.is_set():
                    return

    def close(self):
        self.stop.set()
        self.server.close()
        self.heartbeat.close()

def launch(main_class, *args, cwd, log):
    return subprocess.Popen(["java", "-cp", CLASSES, main_class, *map(str, args)],
                            cwd=cwd, stdout=log, stderr=log)

def terminate(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()

with tempfile.TemporaryDirectory() as tmp:
    processes = []
    fake_nodes = []
    with open(pathlib.Path(tmp) / "server.log", "w+") as log:
        try:
            master = launch("com.dfs.master.MasterNode", cwd=tmp, log=log)
            processes.append(master)
            wait_for(lambda: request("/status")[0] == 200, "Master did not start")
            assert upload("zero.bin", b"x")[0] == 503
            print("PASS: zero nodes rejected")
            for port in (9001, 9002, 9003):
                proc = launch("com.dfs.datanode.DataNode", port, cwd=tmp, log=log)
                processes.append(proc)
                wait_for(lambda: f"localhost:{port}" in status()["activeNodes"], "Node not registered")
                time.sleep(.25)
                if port == 9001:
                    assert upload("one.bin", b"x")[0] == 503
                    print("PASS: one node rejected")
                if port == 9002:
                    data = b"A" * 1048576 + b"B" * 42
                    assert upload("two.bin", data)[0] == 200
                    file = next(f for f in status()["files"] if f["filename"] == "two.bin")
                    assert all(len(set(c["nodes"])) == 2 for c in file["chunks"])
                    for index, chunk in enumerate(file["chunks"]):
                        expected = data[index * 1048576:(index + 1) * 1048576]
                        for node in chunk["nodes"]:
                            path = pathlib.Path(tmp) / "storage_sim" / ("node_" + node.split(":")[1]) / (chunk["id"] + ".chunk")
                            assert path.read_bytes() == expected
                    assert request("/download?filename=two.bin") == (200, data)
                    print("PASS: two replicas per chunk and byte-identical download")
            assert upload("three.bin", b"three")[0] == 200
            file = next(f for f in status()["files"] if f["filename"] == "three.bin")
            assert len(set(file["chunks"][0]["nodes"])) == 3
            for port in (9001, 9002, 9003):
                path = pathlib.Path(tmp) / "storage_sim" / f"node_{port}" / (file["chunks"][0]["id"] + ".chunk")
                assert path.read_bytes() == b"three"
            print("PASS: three replicas when three nodes are healthy")
            # A malformed STORE must not crash the listener or create a replica.
            bad_id = str(uuid.uuid4())
            with socket.create_connection(("127.0.0.1", 9001), timeout=5) as conn:
                conn.sendall(write_utf("STORE") + write_utf(bad_id) + struct.pack(">i", -1))
                assert recv_exact(conn, 1) == b"\x00"
            assert not (pathlib.Path(tmp) / "storage_sim" / "node_9001" / (bad_id + ".chunk")).exists()
            # An interrupted request must not create a partial chunk.
            with socket.create_connection(("127.0.0.1", 9001), timeout=5) as conn:
                conn.sendall(write_utf("STORE") + write_utf(bad_id) + struct.pack(">i", 10) + b"abc")
            with socket.create_connection(("127.0.0.1", 9001), timeout=5) as conn:
                conn.sendall(write_utf("READ") + write_utf(bad_id))
                assert struct.unpack(">i", recv_exact(conn, 4))[0] == -1
            # A directory at the target path is not a chunk and must not be deleted.
            bad_path = pathlib.Path(tmp) / "storage_sim" / "node_9001" / (bad_id + ".chunk")
            bad_path.mkdir()
            with socket.create_connection(("127.0.0.1", 9001), timeout=5) as conn:
                conn.sendall(write_utf("STORE") + write_utf(bad_id) + struct.pack(">i", 1) + b"x")
                assert recv_exact(conn, 1) == b"\x00"
            with socket.create_connection(("127.0.0.1", 9001), timeout=5) as conn:
                conn.sendall(write_utf("DELETE") + write_utf(bad_id))
                assert recv_exact(conn, 1) == b"\x00"
            assert bad_path.is_dir()
            bad_path.rmdir()
            assert not list(bad_path.parent.glob("*.tmp"))
            print("PASS: invalid and interrupted STORE, safe cleanup and listener survival")
            assert upload("empty.bin", b"")[0] == 200
            assert request("/download?filename=empty.bin") == (200, b"")
            print("PASS: empty file behavior preserved")
            # Make two storage paths fail. Heartbeats still come through.
            for port in (9002, 9003):
                path = pathlib.Path(tmp) / "storage_sim" / f"node_{port}"
                path.rename(path.with_name(path.name + "_backup"))
                path.write_text("not a directory")
            before = set((pathlib.Path(tmp) / "storage_sim" / "node_9001").glob("*.chunk"))
            assert upload("diskfailure.bin", b"failed")[0] == 503
            assert all(f["filename"] != "diskfailure.bin" for f in status()["files"])
            assert before == set((pathlib.Path(tmp) / "storage_sim" / "node_9001").glob("*.chunk"))
            print("PASS: real DataNode disk errors and rollback")
            # Existing same-name metadata and bytes must survive a failed replacement.
            original = next(f for f in status()["files"] if f["filename"] == "three.bin")
            assert upload("three.bin", b"replacement")[0] == 503
            assert next(f for f in status()["files"] if f["filename"] == "three.bin") == original
            assert request("/download?filename=three.bin") == (200, b"three")
            assert before == set((pathlib.Path(tmp) / "storage_sim" / "node_9001").glob("*.chunk"))
            print("PASS: failed same-name upload preserves previous metadata and data")
            # A healthy fourth node is tried when selected nodes reject writes.
            fourth = FakeNode(9004)
            fake_nodes.append(fourth)
            wait_for(lambda: len(status()["activeNodes"]) == 4, "Fourth node not registered")
            assert upload("retry.bin", b"retry")[0] == 200
            file = next(f for f in status()["files"] if f["filename"] == "retry.bin")
            assert set(file["chunks"][0]["nodes"]) == {"localhost:9001", "localhost:9004"}
            print("PASS: retry alternative nodes and accept two confirmed writes")
            # KILL and fallback READ are existing features, not redesigned by Phase 1.
            assert request("/kill?port=9001")[0] == 200
            wait_for(lambda: processes[1].poll() is not None, "KILL did not stop node")
            assert request("/download?filename=retry.bin") == (200, b"retry")
            print("PASS: existing KILL endpoint and surviving-replica download")
            # Fresh master and controlled test nodes for later-chunk rollback.
            for p in reversed(processes):
                terminate(p)
            processes.clear()
            for n in fake_nodes:
                n.close()
            fake_nodes.clear()
            master = launch("com.dfs.master.MasterNode", cwd=tmp, log=log)
            processes.append(master)
            wait_for(lambda: request("/status")[0] == 200, "Master did not restart")
            for port, mode in [(9011, {}), (9012, {"reject_after": 1}),
                               (9013, {"lose_ack_after": 1})]:
                fake_nodes.append(FakeNode(port, **mode))
            wait_for(lambda: len(status()["activeNodes"]) == 3, "Fake nodes failed to register")
            # Two healthy nodes and one lost ACK must commit only confirmed locations.
            fake_nodes[2].lose_ack_after = 0
            assert upload("lostack.bin", b"confirmed")[0] == 200
            file = next(f for f in status()["files"] if f["filename"] == "lostack.bin")
            assert set(file["chunks"][0]["nodes"]) == {"localhost:9011", "localhost:9012"}
            assert not fake_nodes[2].chunks
            assert request("/download?filename=lostack.bin") == (200, b"confirmed")
            print("PASS: lost ACK during successful upload excluded and cleaned up")
            for n in fake_nodes:
                n.stores = 0
            fake_nodes[2].lose_ack_after = 1
            prior = [dict(n.chunks) for n in fake_nodes]
            assert upload("laterfailure.bin", b"X" * 1048576 + b"Y")[0] == 503
            assert all(f["filename"] != "laterfailure.bin" for f in status()["files"])
            assert [n.chunks for n in fake_nodes] == prior
            print("PASS: later-chunk failure rolls back earlier chunks and lost-ACK copy")
        except Exception:
            log.flush()
            log.seek(0)
            print(log.read())
            raise
        finally:
            for n in fake_nodes:
                n.close()
            for proc in reversed(processes):
                terminate(proc)
