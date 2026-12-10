#!/usr/bin/env python3
"""Self-contained PGO training driver for ferricstore2 release builds.

Talks native FSNP v1 using only the Python standard library so CI runners need
no SDK checkout. Exercises standalone batched auto/named create->claim->complete
(triggering cold demotion), generic single-flow commands, and a short 3-node
replicated burst, then stops each node with SIGTERM so LLVM flushes .profraw.

Every flow it creates must be claimed and completed and every node must stop
with status 0, so a wire change or a failing node stops the release build
instead of training a thinner profile. Without a profraw directory it runs
the same work as a check of the optimized binary.

Usage: python3 scripts/pgo-train.py <binary> [<profraw-dir>]
"""

from __future__ import annotations

import os
import re
import shutil
import signal
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time

FLAG_CUSTOM = 0x02
OP_HELLO = 0x0001
OP_STARTUP = 0x000C
OP_COMMAND_EXEC = 0x0100
OP_FLOW_CREATE = 0x0201
OP_FLOW_GET = 0x0202
OP_FLOW_CLAIM_DUE = 0x0203
OP_FLOW_COMPLETE = 0x0204
OP_FLOW_CREATE_MANY = 0x020F
OP_FLOW_COMPLETE_MANY = 0x0210


def recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("unexpected EOF from server")
        buf.extend(chunk)
    return bytes(buf)


def send_frame(
    sock: socket.socket, opcode: int, body: bytes, req_id: int, flags: int = 0
) -> tuple[int, bytes]:
    hdr = struct.pack(">4sBBIHQI", b"FSNP", 0x01, flags, 0, opcode, req_id, len(body))
    sock.sendall(hdr + body)
    rhdr = recv_exact(sock, 24)
    magic, ver, rflags, _lane, _op, _rid, rlen = struct.unpack(">4sBBIHQI", rhdr)
    if magic != b"FSNP" or ver != 0x81:
        raise RuntimeError(f"bad FSNP reply header: {magic!r} {ver:#x}")
    rbody = recv_exact(sock, rlen) if rlen else b""
    status = struct.unpack(">H", rbody[:2])[0] if len(rbody) >= 2 else 0xFFFF
    return status, rbody[2:]


def enc_bin(b: bytes) -> bytes:
    return struct.pack(">I", len(b)) + b


def enc_val_bin(b: bytes) -> bytes:
    return b"\x04" + enc_bin(b)


def enc_val_bool(v: bool) -> bytes:
    return b"\x01" if v else b"\x02"


def enc_val_arr(items: list[bytes]) -> bytes:
    return b"\x05" + struct.pack(">I", len(items)) + b"".join(items)


def enc_val_map(pairs: list[tuple[bytes, bytes]]) -> bytes:
    out = bytearray(b"\x06" + struct.pack(">I", len(pairs)))
    for k, v in pairs:
        out.extend(enc_bin(k))
        out.extend(v)
    return bytes(out)


def handshake(sock: socket.socket) -> None:
    body = enc_val_map([
        (b"client_name", enc_val_bin(b"pgo-train")),
        (b"compact_flow_responses", enc_val_bool(True)),
        (
            b"compact_response_codecs",
            enc_val_arr([
                enc_val_bin(b"flow_claim_jobs_v1"),
                enc_val_bin(b"ok_list_v1"),
            ]),
        ),
    ])
    st, _ = send_frame(sock, OP_HELLO, body, 1)
    if st != 0:
        raise RuntimeError(f"HELLO failed: status={st}")
    st, _ = send_frame(sock, OP_STARTUP, body, 2)
    if st != 0:
        raise RuntimeError(f"STARTUP failed: status={st}")


def build_create_many_90(
    flow_type: bytes, state: bytes, ids: list[bytes], payload: bytes
) -> bytes:
    out = bytearray()
    out.append(0x90)
    out.extend(enc_bin(flow_type))
    out.extend(enc_bin(state))
    out.extend(struct.pack(">qqBBI", 0, 0, 2, 1, len(ids)))
    for fid in ids:
        out.extend(enc_bin(fid))
        out.extend(enc_bin(payload))
    return bytes(out)


def build_create_many_96(
    flow_type: bytes, state: bytes, part: bytes, ids: list[bytes], payload: bytes
) -> bytes:
    out = bytearray()
    out.append(0x96)
    out.extend(enc_bin(flow_type))
    out.extend(enc_bin(state))
    out.extend(enc_bin(part))
    out.extend(struct.pack(">qqBBI", 0, 0, 2, 1, len(ids)))
    for fid in ids:
        out.extend(enc_bin(fid))
        out.extend(enc_bin(payload))
    return bytes(out)


def build_claim_due(
    flow_type: bytes, worker: bytes, limit: int, part: bytes | None = None
) -> bytes:
    out = bytearray()
    out.append(0x91)
    out.extend(enc_bin(flow_type))
    out.extend(struct.pack(">I", 0xFFFFFFFF))  # state = None
    out.extend(enc_bin(worker))
    # lease_ms, limit, block_ms(-1=no), reclaim_expired(1), reclaim_ratio(0), priority(i64::MIN), shape(1=Jobs)
    out.extend(struct.pack(">qqqBqqB", 30_000, limit, -1, 1, 0, -(1 << 63), 1))
    if part is None:
        out.append(0)
    else:
        out.append(1)
        out.extend(enc_bin(part))
    return bytes(out)


def parse_compact_claims(body: bytes) -> list[tuple[bytes, bytes, bytes, int]]:
    # Format: tag(u8) count(u32) [id(bin) part(bin) token(bin) fence(i64)]...
    if len(body) < 5:
        return []
    count = struct.unpack(">I", body[1:5])[0]
    pos = 5
    jobs: list[tuple[bytes, bytes, bytes, int]] = []
    for _ in range(count):
        n = struct.unpack(">I", body[pos : pos + 4])[0]
        pos += 4
        fid = body[pos : pos + n]
        pos += n
        n = struct.unpack(">I", body[pos : pos + 4])[0]
        pos += 4
        part = body[pos : pos + n]
        pos += n
        n = struct.unpack(">I", body[pos : pos + 4])[0]
        pos += 4
        tok = body[pos : pos + n]
        pos += n
        fence = struct.unpack(">q", body[pos : pos + 8])[0]
        pos += 8
        jobs.append((fid, part, tok, fence))
    return jobs


def build_complete_many(jobs: list[tuple[bytes, bytes, bytes, int]]) -> bytes:
    out = bytearray()
    out.append(0x93)  # ok_on_success
    out.extend(struct.pack(">I", 0xFFFFFFFF))  # batch partition = None
    out.extend(struct.pack(">qBI", 0, 2, len(jobs)))  # now=0, independent=true
    for fid, part, tok, fence in jobs:
        out.extend(enc_bin(fid))
        out.extend(enc_bin(part))
        out.extend(enc_bin(tok))
        out.extend(struct.pack(">q", fence))
    return bytes(out)


def run_worker(
    port: int,
    tid: int,
    batches: int,
    batch_size: int,
    named: bool,
    errors: list[Exception],
) -> None:
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=30) as sock:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            handshake(sock)
            req = 10
            # Each worker has its own type, so its claims take only its own
            # Flows and every batch it creates is claimed and completed whole.
            ftype = f"pgo_named_{tid}".encode() if named else f"pgo_auto_{tid}".encode()
            part = f"tenant-{tid}".encode() if named else None
            worker = f"pgo-train-0123456789abcdef0123456789abcdef:worker:{tid:02d}".encode()
            payload = b'{"step":"process","amount":42,"kind":"pgo-train"}'
            for b in range(batches):
                ids = [f"f-{tid}-{b}-{i}".encode() for i in range(batch_size)]
                if part is not None:
                    cbody = build_create_many_96(ftype, b"queued", part, ids, payload)
                else:
                    cbody = build_create_many_90(ftype, b"queued", ids, payload)
                st, rbody = send_frame(sock, OP_FLOW_CREATE_MANY, cbody, req, FLAG_CUSTOM)
                req += 1
                if st != 0:
                    raise RuntimeError(f"CREATE_MANY failed: status={st} body={rbody!r}")
                done = 0
                while done < batch_size:
                    clbody = build_claim_due(ftype, worker, batch_size, part)
                    st, rbody = send_frame(
                        sock, OP_FLOW_CLAIM_DUE, clbody, req, FLAG_CUSTOM
                    )
                    req += 1
                    if st != 0:
                        raise RuntimeError(f"CLAIM_DUE failed: status={st}")
                    jobs = parse_compact_claims(rbody)
                    if not jobs:
                        break
                    cmbody = build_complete_many(jobs)
                    st, rbody = send_frame(
                        sock, OP_FLOW_COMPLETE_MANY, cmbody, req, FLAG_CUSTOM
                    )
                    req += 1
                    if st != 0:
                        raise RuntimeError(f"COMPLETE_MANY failed: status={st} body={rbody!r}")
                    done += len(jobs)
                if done != batch_size:
                    raise RuntimeError(
                        f"claimed and completed {done} of {batch_size} flows in batch {b}"
                    )
            # Exercise generic single-flow CREATE, GET, CLAIM, COMPLETE, and COMMAND_EXEC INFO
            s_type = f"pgo_single_{tid}".encode()
            for i in range(32):
                fid = f"single-{tid}-{i}".encode()
                st, rbody = send_frame(
                    sock,
                    OP_FLOW_CREATE,
                    enc_val_map([
                        (b"id", enc_val_bin(fid)),
                        (b"type", enc_val_bin(s_type)),
                        (b"state", enc_val_bin(b"queued")),
                        (b"payload", enc_val_bin(payload)),
                    ]),
                    req,
                )
                req += 1
                if st != 0:
                    raise RuntimeError(f"FLOW.CREATE failed: status={st} body={rbody!r}")
                st, rbody = send_frame(
                    sock,
                    OP_FLOW_GET,
                    enc_val_map([(b"id", enc_val_bin(fid))]),
                    req,
                )
                req += 1
                if st != 0:
                    raise RuntimeError(f"FLOW.GET failed: status={st} body={rbody!r}")
            clbody = build_claim_due(s_type, worker, 32, None)
            st, rbody = send_frame(sock, OP_FLOW_CLAIM_DUE, clbody, req, FLAG_CUSTOM)
            req += 1
            if st != 0:
                raise RuntimeError(f"single CLAIM_DUE failed: status={st} body={rbody!r}")
            for fid, _part, tok, fence in parse_compact_claims(rbody):
                st, rbody = send_frame(
                    sock,
                    OP_FLOW_COMPLETE,
                    enc_val_map([
                        (b"id", enc_val_bin(fid)),
                        (b"lease_token", enc_val_bin(tok)),
                        (b"fencing_token", b"\x03" + struct.pack(">q", fence)),
                        (b"result", enc_val_bin(b'{"ok":true}')),
                    ]),
                    req,
                )
                req += 1
                if st != 0:
                    raise RuntimeError(f"FLOW.COMPLETE failed: status={st} body={rbody!r}")
            cmd_body = enc_val_map([
                (b"command", enc_val_bin(b"FLOW.INFO")),
                (b"args", enc_val_arr([enc_val_bin(ftype)])),
            ])
            st, rbody = send_frame(sock, OP_COMMAND_EXEC, cmd_body, req)
            if st != 0:
                raise RuntimeError(f"FLOW.INFO failed: status={st} body={rbody!r}")
    except Exception as exc:  # noqa: BLE001
        errors.append(exc)


def start_node(
    binary: str, data_dir: str, extra_args: list[str], env: dict[str, str]
) -> tuple[subprocess.Popen[bytes], int, str]:
    log_path = os.path.join(data_dir, "node.log")
    log_file = open(log_path, "wb")
    proc = subprocess.Popen(
        [binary, "--data-dir", data_dir, *extra_args],
        stdout=log_file,
        stderr=log_file,
        env=env,
    )
    log_file.close()
    deadline = time.time() + 60.0
    pat = re.compile(r"READY port=(\d+)")
    while time.time() < deadline:
        if proc.poll() is not None:
            text = open(log_path, errors="replace").read()
            raise RuntimeError(f"node exited early ({proc.returncode}):\n{text}")
        text = open(log_path, errors="replace").read()
        m = pat.search(text)
        if m:
            return proc, int(m.group(1)), log_path
        time.sleep(0.05)
    proc.terminate()
    raise RuntimeError("node did not print READY within 60s")


def stop_node(proc: subprocess.Popen[bytes]) -> None:
    """Stops a node as its supervisor does; it must exit with status 0 (ADR-033)."""
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
            raise RuntimeError("node did not stop within 15 s of SIGTERM")
    if proc.returncode != 0:
        raise RuntimeError(f"node exited with status {proc.returncode}")


def stop_nodes(procs: list[subprocess.Popen[bytes]]) -> None:
    """Stops every node, then raises the first failure."""
    failures: list[RuntimeError] = []
    for proc in procs:
        try:
            stop_node(proc)
        except RuntimeError as exc:
            failures.append(exc)
    if failures:
        raise failures[0]


def free_ports(count: int) -> list[int]:
    socks = []
    ports = []
    try:
        for _ in range(count):
            s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            s.bind(("127.0.0.1", 0))
            ports.append(s.getsockname()[1])
            socks.append(s)
    finally:
        for s in socks:
            s.close()
    return ports


def train_standalone(binary: str, root: str, env: dict[str, str]) -> None:
    data = os.path.join(root, "standalone")
    os.makedirs(data, exist_ok=True)
    proc, port, _ = start_node(
        binary, data, ["--host", "127.0.0.1", "--port", "0", "--shards", "16"], env
    )
    try:
        errors: list[Exception] = []
        threads = [
            threading.Thread(
                target=run_worker,
                args=(port, tid, 80, 250, tid == 3, errors),
            )
            for tid in range(4)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errors:
            raise errors[0]
        # Brief pause so background cold demotion settles before clean SIGTERM.
        time.sleep(0.4)
    finally:
        stop_node(proc)


def find_leader(ports: list[int]) -> int:
    deadline = time.time() + 20.0
    while time.time() < deadline:
        for port in ports:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=2) as sock:
                    handshake(sock)
                    cbody = build_create_many_90(
                        b"pgo_probe", b"queued", [b"probe-1"], b"{}"
                    )
                    st, _ = send_frame(
                        sock, OP_FLOW_CREATE_MANY, cbody, 10, FLAG_CUSTOM
                    )
                    if st == 0:
                        return port
            except OSError:
                pass
        time.sleep(0.15)
    raise RuntimeError("no replica leader accepted writes")


def train_replicated(binary: str, root: str, env: dict[str, str]) -> None:
    ports = free_ports(6)
    native, peer = ports[:3], ports[3:]
    nodes = ",".join(f"127.0.0.1:{native[i]}:{peer[i]}" for i in range(3))
    procs: list[subprocess.Popen[bytes]] = []
    try:
        for i in range(3):
            data = os.path.join(root, f"replica-{i + 1}")
            os.makedirs(data, exist_ok=True)
            proc, _, _ = start_node(
                binary,
                data,
                [
                    "--host",
                    "127.0.0.1",
                    "--port",
                    str(native[i]),
                    "--peer-port",
                    str(peer[i]),
                    "--shards",
                    "16",
                    "--discovery",
                    "static",
                    "--cluster-nodes",
                    nodes,
                    "--node-id",
                    str(i + 1),
                ],
                env,
            )
            procs.append(proc)
        leader_port = find_leader(native)
        errors: list[Exception] = []
        threads = [
            threading.Thread(
                target=run_worker,
                args=(leader_port, 10 + tid, 20, 200, False, errors),
            )
            for tid in range(2)
        ]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        if errors:
            raise errors[0]
        time.sleep(0.4)
    finally:
        stop_nodes(procs)


def main() -> None:
    if len(sys.argv) not in (2, 3):
        sys.exit("Usage: pgo-train.py <binary> [<profraw-dir>]")
    binary = os.path.abspath(sys.argv[1])
    prof_dir = os.path.abspath(sys.argv[2]) if len(sys.argv) == 3 else None
    env = os.environ.copy()
    if prof_dir is not None:
        os.makedirs(prof_dir, exist_ok=True)
        env["LLVM_PROFILE_FILE"] = os.path.join(prof_dir, "pgo-%p-%m.profraw")
    root = tempfile.mkdtemp(prefix="fs2-pgo-")
    try:
        t0 = time.time()
        train_standalone(binary, root, env)
        train_replicated(binary, root, env)
        elapsed = time.time() - t0
    finally:
        shutil.rmtree(root, ignore_errors=True)
    if prof_dir is None:
        print(f"pgo-train check ok in {elapsed:.1f}s")
        return
    files = [
        f
        for f in os.listdir(prof_dir)
        if f.endswith(".profraw") and os.path.getsize(os.path.join(prof_dir, f)) > 0
    ]
    if not files:
        sys.exit(f"no non-empty .profraw files produced in {prof_dir}")
    print(f"pgo-train ok: {len(files)} profraw files in {elapsed:.1f}s")


if __name__ == "__main__":
    main()
