"""端到端集成测试：真实 uvicorn 子进程跑两个实例 + 一个编排器。

每个用例都重启三个进程，保证计数器/代号/故障注入完全隔离，
同时也贴合“换实例 = 换全新进程（计数从 0 开始）”的真实语义。
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class Server:
    def __init__(self, name: str, app: str, port: int, env: dict | None = None):
        self.name = name
        self.app = app
        self.port = port
        self.env = env or {}
        self.proc: subprocess.Popen | None = None
        self.log_path = ROOT / f".pytest-{name}.log"

    def start(self) -> None:
        env = dict(os.environ)
        env.update(self.env)
        env["PYTHONPATH"] = str(ROOT) + os.pathsep + env.get("PYTHONPATH", "")
        log = open(self.log_path, "w")
        self.proc = subprocess.Popen(
            [sys.executable, "-m", "uvicorn", self.app,
             "--host", "127.0.0.1", "--port", str(self.port),
             "--log-level", "warning"],
            cwd=str(ROOT), env=env, stdout=log, stderr=subprocess.STDOUT,
        )

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def wait_ready(self, timeout: float = 15.0) -> None:
        deadline = time.time() + timeout
        last_err = None
        while time.time() < deadline:
            if self.proc and self.proc.poll() is not None:
                raise RuntimeError(f"{self.name} 提前退出，日志见 {self.log_path}")
            try:
                r = httpx.get(f"{self.url}/health", timeout=1.0)
                if r.status_code == 200:
                    return
                last_err = f"HTTP {r.status_code}"
            except Exception as exc:  # 进程还在起
                last_err = exc
            time.sleep(0.15)
        raise RuntimeError(f"{self.name} 未就绪: {last_err}")

    def stop(self) -> None:
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=8)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=5)


@pytest.fixture
def cluster():
    port_a, port_b, port_c = free_port(), free_port(), free_port()
    servers = [
        Server("inst-a", "app.instance:app", port_a,
               {"INSTANCE_NAME": "instance-a", "INSTANCE_GENERATION": "1"}),
        Server("inst-b", "app.instance:app", port_b,
               {"INSTANCE_NAME": "instance-b", "INSTANCE_GENERATION": "1"}),
        Server("coord", "app.coordinator:app", port_c,
               {"INSTANCE_BASE_URLS":
                f"http://127.0.0.1:{port_a},http://127.0.0.1:{port_b}",
                "SAMPLE_INTERVAL": "60"}),  # 用例手动采样，避免后台节拍干扰断言
    ]
    for s in servers:
        s.start()
    try:
        for s in servers:
            s.wait_ready()
        yield {"a": servers[0], "b": servers[1], "coord": servers[2],
               "coord_url": servers[2].url}
    finally:
        for s in reversed(servers):
            s.stop()


def cget(url: str, **kw):
    return httpx.get(url, timeout=10, **kw)


def cpost(url: str, json=None, **kw):
    return httpx.post(url, json=json or {}, timeout=20, **kw)


def site_total(coord_url: str) -> int:
    text = cget(f"{coord_url}/metrics").text
    for line in text.splitlines():
        if line.startswith("site_completed_requests_total"):
            return int(line.split()[1])
    raise AssertionError("metrics 中缺少 site_completed_requests_total")
