import http.client
import threading
import time
from types import SimpleNamespace

import socket

import pytest

from adapters.health.server import HealthServer, bind_health_server, start_health_server


def _get(server: HealthServer, path: str) -> tuple[int, str]:
    conn = http.client.HTTPConnection("127.0.0.1", server.server_address[1], timeout=2)
    try:
        conn.request("GET", path)
        resp = conn.getresponse()
        return resp.status, resp.read().decode()
    finally:
        conn.close()


def _serving(server: HealthServer) -> HealthServer:
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def _alive_thread() -> threading.Thread:
    stop = threading.Event()
    thread = threading.Thread(target=stop.wait, daemon=True)
    thread.start()
    return thread


def _ended_thread() -> threading.Thread:
    thread = threading.Thread(target=lambda: None)
    thread.start()
    thread.join()
    return thread


def _watching(consumer, consumer_thread) -> HealthServer:
    server = HealthServer(0, max_staleness_seconds=60)
    server.watch(consumer, consumer_thread)
    return server


def test_health_and_ready_ok_when_consumer_is_fresh():
    consumer = SimpleNamespace(last_heartbeat=time.monotonic())
    server = _serving(_watching(consumer, _alive_thread()))
    try:
        for path in ("/health", "/ready"):
            status, body = _get(server, path)
            assert status == 200
            assert body == "OK"
    finally:
        server.shutdown()
        server.server_close()


def test_unhealthy_when_consumer_thread_is_not_alive():
    consumer = SimpleNamespace(last_heartbeat=time.monotonic())
    dead_thread = _ended_thread()
    server = _serving(_watching(consumer, dead_thread))
    try:
        status, body = _get(server, "/health")
        assert status == 503
        assert "not running" in body
    finally:
        server.shutdown()
        server.server_close()


def test_unhealthy_when_heartbeat_is_stale():
    """A thread that's technically alive but stuck (never returns from a
    call, never raises) must still fail the check once its last successful
    pass falls outside the staleness window — this is the actual backstop
    for 'the loop stopped making progress'."""
    consumer = SimpleNamespace(last_heartbeat=time.monotonic() - 120)
    server = _serving(_watching(consumer, _alive_thread()))
    try:
        status, body = _get(server, "/ready")
        assert status == 503
        assert "stale" in body
    finally:
        server.shutdown()
        server.server_close()


def test_fresh_heartbeat_within_window_is_healthy():
    consumer = SimpleNamespace(last_heartbeat=time.monotonic() - 5)
    server = _serving(_watching(consumer, _alive_thread()))
    try:
        status, _ = _get(server, "/ready")
        assert status == 200
    finally:
        server.shutdown()
        server.server_close()


def test_unknown_path_is_404():
    consumer = SimpleNamespace(last_heartbeat=time.monotonic())
    server = _serving(_watching(consumer, _alive_thread()))
    try:
        status, _ = _get(server, "/other")
        assert status == 404
    finally:
        server.shutdown()
        server.server_close()


def test_a_bound_server_reports_not_ready_until_it_watches_a_consumer():
    server = _serving(HealthServer(0, max_staleness_seconds=60))
    try:
        status, body = _get(server, "/health")
        assert status == 503
        assert "no consumer" in body
    finally:
        server.shutdown()
        server.server_close()


def test_bind_health_server_refuses_a_taken_port():
    taken = socket.socket()
    taken.bind(("0.0.0.0", 0))
    taken.listen()
    try:
        with pytest.raises(OSError):
            bind_health_server(taken.getsockname()[1])
    finally:
        taken.close()


def test_start_health_server_serves_on_the_port_bind_health_server_bound():
    server = bind_health_server(0)
    try:
        start_health_server(server, SimpleNamespace(last_heartbeat=time.monotonic()), _alive_thread())
        status, body = _get(server, "/health")
        assert status == 200
        assert body == "OK"
    finally:
        server.shutdown()
        server.server_close()
