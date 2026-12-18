"""Med-Claw-inspired resilient long-link stream collector with state machine, backoff reconnect, heartbeat watchdog, and flaky mock server."""

from __future__ import annotations

import collections
import enum
import json
import random
import socket
import struct
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable

from .store import SQLiteStore, utc_now_iso

_HEADER_FMT = "!I"
_HEADER_SIZE = struct.calcsize(_HEADER_FMT)
_MAX_FRAME_BYTES = 1024 * 1024  # 1 MiB safety limit


class CollectorState(str, enum.Enum):
    IDLE = "idle"
    CONNECTING = "connecting"
    CONNECTED = "connected"
    RECONNECTING = "reconnecting"
    BACKING_OFF = "backing_off"
    STOPPED = "stopped"


@dataclass
class BackoffPolicy:
    base_delay_sec: float = 0.05
    factor: float = 2.0
    max_delay_sec: float = 2.0
    jitter_ratio: float = 0.1
    seed: int | None = None

    def delay_for(self, attempt: int) -> float:
        exp = self.base_delay_sec * (self.factor ** max(0, attempt - 1))
        capped = min(exp, self.max_delay_sec)
        if self.jitter_ratio <= 0:
            return capped
        rng = random.Random(self.seed + attempt) if self.seed is not None else random
        jitter = capped * self.jitter_ratio * rng.uniform(-1.0, 1.0)
        return max(0.005, capped + jitter)


def send_frame(sock: socket.socket, payload: dict[str, Any]) -> None:
    """Send a length-prefixed UTF-8 JSON frame."""
    encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    if len(encoded) > _MAX_FRAME_BYTES:
        raise ValueError(f"Frame exceeds {_MAX_FRAME_BYTES} bytes")
    sock.sendall(struct.pack(_HEADER_FMT, len(encoded)) + encoded)


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    chunks: list[bytes] = []
    remaining = n
    while remaining > 0:
        chunk = sock.recv(remaining)
        if not chunk:
            raise ConnectionError("peer_closed_connection")
        chunks.append(chunk)
        remaining -= len(chunk)
    return b"".join(chunks)


def recv_frame(sock: socket.socket) -> dict[str, Any]:
    """Receive one length-prefixed UTF-8 JSON frame."""
    header = _recv_exact(sock, _HEADER_SIZE)
    (length,) = struct.unpack(_HEADER_FMT, header)
    if length <= 0 or length > _MAX_FRAME_BYTES:
        raise ValueError(f"Invalid frame length: {length}")
    body = _recv_exact(sock, length)
    data = json.loads(body.decode("utf-8"))
    if not isinstance(data, dict):
        raise ValueError("Frame JSON must be an object")
    return data


class FrameBuffer:
    """Thread-safe bounded ring buffer tracking dropped frames under backpressure."""

    def __init__(self, maxlen: int = 200) -> None:
        self._buf: collections.deque[dict[str, Any]] = collections.deque(maxlen=max(1, maxlen))
        self._lock = threading.Lock()
        self.total_enqueued = 0
        self.dropped_count = 0

    def push(self, frame: dict[str, Any]) -> None:
        with self._lock:
            if len(self._buf) == self._buf.maxlen:
                self.dropped_count += 1
            self._buf.append(frame)
            self.total_enqueued += 1

    def pop_batch(self, max_items: int = 50) -> list[dict[str, Any]]:
        out: list[dict[str, Any]] = []
        with self._lock:
            for _ in range(min(max_items, len(self._buf))):
                out.append(self._buf.popleft())
        return out

    def recent(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._buf)
        return items[-max(1, limit) :]

    def __len__(self) -> int:
        with self._lock:
            return len(self._buf)


class StreamCollector:
    """Resilient TCP framed-JSON long-link collector with watchdog & exponential backoff."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        client_id: str = "medclaw-edge-01",
        heartbeat_interval_sec: float = 0.25,
        heartbeat_timeout_sec: float = 0.65,
        connect_timeout_sec: float = 1.0,
        backoff: BackoffPolicy | None = None,
        buffer_size: int = 256,
        on_frame: Callable[[dict[str, Any]], None] | None = None,
        store: SQLiteStore | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.client_id = client_id
        self.heartbeat_interval_sec = heartbeat_interval_sec
        self.heartbeat_timeout_sec = heartbeat_timeout_sec
        self.connect_timeout_sec = connect_timeout_sec
        self.backoff = backoff or BackoffPolicy()
        self.buffer = FrameBuffer(maxlen=buffer_size)
        self.on_frame = on_frame
        self.store = store

        self._lock = threading.RLock()
        self._stop_event = threading.Event()
        self._thread: threading.Thread | None = None
        self._active_sock: socket.socket | None = None

        self.state = CollectorState.IDLE
        self.state_history: list[dict[str, str]] = [
            {"state": CollectorState.IDLE.value, "at": utc_now_iso(), "reason": "init"}
        ]
        self.reconnect_count = 0
        self.connection_count = 0
        self.frames_received = 0
        self.heartbeats_sent = 0
        self.heartbeats_acked = 0
        self.heartbeats_missed = 0
        self.last_error: str | None = None
        self.last_frame_at: str | None = None
        self.connected_at: str | None = None

    def _set_state(self, new_state: CollectorState, reason: str = "") -> None:
        with self._lock:
            if self.state == new_state and not reason:
                return
            self.state = new_state
            self.state_history.append(
                {"state": new_state.value, "at": utc_now_iso(), "reason": reason}
            )
            if len(self.state_history) > 100:
                self.state_history = self.state_history[-100:]

    def metrics(self) -> dict[str, Any]:
        with self._lock:
            return {
                "client_id": self.client_id,
                "endpoint": f"{self.host}:{self.port}",
                "state": self.state.value,
                "connection_count": self.connection_count,
                "reconnect_count": self.reconnect_count,
                "frames_received": self.frames_received,
                "frames_dropped": self.buffer.dropped_count,
                "buffer_len": len(self.buffer),
                "heartbeats_sent": self.heartbeats_sent,
                "heartbeats_acked": self.heartbeats_acked,
                "heartbeats_missed": self.heartbeats_missed,
                "last_error": self.last_error,
                "connected_at": self.connected_at,
                "last_frame_at": self.last_frame_at,
                "state_history": list(self.state_history[-20:]),
                "recent_frames": self.buffer.recent(10),
            }

    def start(self) -> None:
        if self._thread and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._run_loop, name=f"collector-{self.client_id}", daemon=True
        )
        self._thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        self._stop_event.set()
        with self._lock:
            sock = self._active_sock
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        self._set_state(CollectorState.STOPPED, "stopped")
        self._persist_snapshot()

    def _persist_snapshot(self) -> None:
        if self.store is not None:
            try:
                self.store.record_collector_snapshot(self.metrics())
            except Exception:  # noqa: BLE001
                pass

    def _run_loop(self) -> None:
        attempt = 0
        while not self._stop_event.is_set():
            self._set_state(
                CollectorState.CONNECTING if attempt == 0 else CollectorState.RECONNECTING,
                f"attempt={attempt + 1}",
            )
            sock: socket.socket | None = None
            try:
                sock = socket.create_connection(
                    (self.host, self.port), timeout=self.connect_timeout_sec
                )
                sock.settimeout(0.1)
                with self._lock:
                    self._active_sock = sock
                    self.connection_count += 1
                    if self.connection_count > 1:
                        self.reconnect_count += 1
                    self.connected_at = utc_now_iso()
                send_frame(
                    sock,
                    {"type": "hello", "client_id": self.client_id, "ts": utc_now_iso()},
                )
                self._set_state(CollectorState.CONNECTED, f"conn#{self.connection_count}")
                attempt = 0
                self._persist_snapshot()

                last_ping_at = time.monotonic()
                last_pong_at = time.monotonic()
                awaiting_pong = False

                while not self._stop_event.is_set():
                    now = time.monotonic()
                    if awaiting_pong and (now - last_ping_at) > self.heartbeat_timeout_sec:
                        with self._lock:
                            self.heartbeats_missed += 1
                        raise TimeoutError("heartbeat_watchdog_timeout")

                    if (not awaiting_pong) and (now - last_ping_at) >= self.heartbeat_interval_sec:
                        send_frame(sock, {"type": "ping", "ts": time.time()})
                        with self._lock:
                            self.heartbeats_sent += 1
                        last_ping_at = now
                        awaiting_pong = True

                    try:
                        frame = recv_frame(sock)
                    except socket.timeout:
                        continue

                    ftype = frame.get("type", "data")
                    if ftype == "pong":
                        with self._lock:
                            self.heartbeats_acked += 1
                        last_pong_at = time.monotonic()
                        awaiting_pong = False
                        continue
                    if ftype == "hello_ack":
                        continue

                    # Any valid frame keeps link fresh, though pong clears explicit ping state.
                    _ = last_pong_at
                    self.buffer.push(frame)
                    with self._lock:
                        self.frames_received += 1
                        self.last_frame_at = utc_now_iso()
                    if self.on_frame is not None:
                        try:
                            self.on_frame(frame)
                        except Exception:  # noqa: BLE001
                            pass

            except Exception as exc:  # noqa: BLE001
                if self._stop_event.is_set():
                    break
                with self._lock:
                    self.last_error = f"{type(exc).__name__}: {exc}"
                attempt += 1
                self._set_state(CollectorState.BACKING_OFF, self.last_error)
                self._persist_snapshot()
                delay = self.backoff.delay_for(attempt)
                self._stop_event.wait(delay)
            finally:
                with self._lock:
                    self._active_sock = None
                if sock is not None:
                    try:
                        sock.close()
                    except OSError:
                        pass


class FlakyMockStreamServer:
    """Loopback TCP framed-JSON telemetry server with deterministic fault injection."""

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        *,
        drop_after_frames: dict[int, int] | None = None,
        stall_heartbeat_conns: set[int] | None = None,
        emit_interval_sec: float = 0.05,
        max_frames_per_conn: int = 50,
    ) -> None:
        self.host = host
        self._drop_after = dict(drop_after_frames or {})
        self._stall_hb = set(stall_heartbeat_conns or set())
        self.emit_interval_sec = emit_interval_sec
        self.max_frames_per_conn = max_frames_per_conn
        self._stop_event = threading.Event()
        self._server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._server_sock.bind((host, port))
        self._server_sock.listen(16)
        self._server_sock.settimeout(0.2)
        self.port: int = self._server_sock.getsockname()[1]
        self._thread: threading.Thread | None = None
        self._lock = threading.Lock()
        self.accepted_conns = 0
        self.frames_sent = 0
        self._client_threads: list[threading.Thread] = []

    def start(self) -> None:
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._accept_loop, name="flaky-mock-stream-server", daemon=True
        )
        self._thread.start()

    def stop(self, timeout: float = 2.0) -> None:
        self._stop_event.set()
        try:
            self._server_sock.close()
        except OSError:
            pass
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=timeout)
        for t in list(self._client_threads):
            if t.is_alive():
                t.join(timeout=0.5)

    def _accept_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                conn, _addr = self._server_sock.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            with self._lock:
                self.accepted_conns += 1
                conn_idx = self.accepted_conns
            t = threading.Thread(
                target=self._handle_client,
                args=(conn, conn_idx),
                daemon=True,
            )
            self._client_threads.append(t)
            t.start()

    def _handle_client(self, conn: socket.socket, conn_idx: int) -> None:
        conn.settimeout(0.05)
        sent_this_conn = 0
        next_emit = time.monotonic()
        stall_hb = conn_idx in self._stall_hb
        drop_limit = self._drop_after.get(conn_idx)
        try:
            while not self._stop_event.is_set():
                # Read incoming hello / ping frames
                try:
                    msg = recv_frame(conn)
                    mtype = msg.get("type")
                    if mtype == "hello":
                        send_frame(conn, {"type": "hello_ack", "conn_idx": conn_idx})
                    elif mtype == "ping" and not stall_hb:
                        send_frame(conn, {"type": "pong", "echo_ts": msg.get("ts")})
                except socket.timeout:
                    pass
                except (ConnectionError, OSError, ValueError):
                    break

                # Emit telemetry frames periodically
                now = time.monotonic()
                if now >= next_emit and sent_this_conn < self.max_frames_per_conn:
                    if drop_limit is not None and sent_this_conn >= drop_limit:
                        # Simulate abrupt TCP drop fault
                        break
                    sent_this_conn += 1
                    frame = {
                        "type": "telemetry",
                        "conn_idx": conn_idx,
                        "seq": sent_this_conn,
                        "device": "edge-gw-01",
                        "cpu_pct": round(32.0 + (sent_this_conn * 3.7) % 45, 1),
                        "latency_ms": round(18.0 + (sent_this_conn * 5.3) % 60, 1),
                        "ts": utc_now_iso(),
                    }
                    try:
                        send_frame(conn, frame)
                        with self._lock:
                            self.frames_sent += 1
                    except OSError:
                        break
                    next_emit = now + self.emit_interval_sec
        finally:
            try:
                conn.close()
            except OSError:
                pass
