"""滚动替换编排器。

职责
====
1. 把两台独立实例组织成两个 slot，向演练页提供统一控制面；
2. 周期性（以及手动触发）对实例 ``/metrics`` 采样；
3. 执行滚动替换状态机：

   drain（停接新请求） → 等在途请求归零 → 最终采样
   → 成功：把旧实例计数折叠(carry)进全站总数 → reset 出新的零计数实例 → 恢复接单
   → 失败：保留旧实例、保持 draining，等待重试；另一 slot 全程不受影响；

4. 对外暴露 Prometheus 文本 ``/metrics``，其中
   ``site_completed_requests_total`` 在任何并发、迟到采样、替换失败重试下
   都不漏计、不重计、不倒退。

正确性机制（关键）
==================
* **每 slot 一把 asyncio.Lock**：同一 slot 的采样 / 替换 / 故障注入串行化，
  不同 slot 互不阻塞，所以一台在等待/重试时另一台照常接单和采样。
* **折叠按实例代号(generation)校验**：采样响应的代号与当前期望代号不一致时
  一律拒绝（迟到响应属于旧代号，天然被挡掉），绝不写入计数。
* **计数器只许前进**：同代号的新采样值若小于上次采样值，判定为倒退并拒绝。
* **重复采样幂等**：同代号重复采样只刷新“本次代号已采到的最新值”，
  已折叠进 carry 的部分不会被加第二次。
* **折叠与换新在同一临界区内完成**：carry += 旧值、清零、reset、
  记录新代号是一个不可分割的序列，外界观察不到中间态。
* **/metrics 快照不 await、不加锁阻塞**：在一次同步代码段内读取各 slot
  的 carry 与最近采样值求和，保证读到的是某个一致时刻的总数。
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import time
from collections import deque
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException
from fastapi.responses import PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel

# ---------------------------------------------------------------------------
# 数据模型
# ---------------------------------------------------------------------------


@dataclass
class Slot:
    slot_id: str
    name: str
    base_url: str
    # 编排器“当前期望”的实例代号；reset 换新实例后更新。
    expected_generation: int = 1
    # 已安全折叠进全站总数的历史实例计数（所有旧代号之和）。
    carried: int = 0
    # 当前代号实例最近一次成功采样到的完成数；重复采样只刷新它，不会重复折叠。
    last_value: int = 0
    last_generation: Optional[int] = None
    status: str = "serving"  # serving | draining
    last_sample_ok: Optional[bool] = None
    last_sample_error: Optional[str] = None
    last_sample_at: Optional[float] = None
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def snapshot(self) -> dict:
        """非 await 的一致快照（dataclass 字段读取在临界区外也是原子赋值）。"""
        return {
            "slot": self.slot_id,
            "name": self.name,
            "base_url": self.base_url,
            "status": self.status,
            "expected_generation": self.expected_generation,
            "carried": self.carried,
            "last_value": self.last_value,
            "last_generation": self.last_generation,
            "contribution": self.contribution(),
            "last_sample_ok": self.last_sample_ok,
            "last_sample_error": self.last_sample_error,
            "last_sample_at": self.last_sample_at,
        }

    def contribution(self) -> int:
        """当前该 slot 计入全站总数的部分。

        只有最近采样代号与期望代号一致时才计入当前实例的部分；
        代号不匹配（例如迟到的旧实例响应）时当前部分按 0 处理，
        历史部分 carried 不受影响，总数不会因为迟到采样而抖动。
        """
        if self.last_generation == self.expected_generation:
            return self.carried + self.last_value
        return self.carried


_METRIC_RE = re.compile(
    r'^instance_completed_requests_total\{[^}]*generation="(\d+)"\}\s+(\d+)\s*$',
    re.MULTILINE,
)
_INFLIGHT_RE = re.compile(
    r'^instance_in_flight_requests\{[^}]*\}\s+(\d+)\s*$', re.MULTILINE
)


class SampleRejected(Exception):
    """采样响应未通过折叠校验（代号过期 / 数值倒退 / 解析失败）。"""


# ---- 请求体模型（定义在模块顶层，便于 FastAPI 正确解析 body 参数） --------


class RequestsBody(BaseModel):
    count: int = 1
    mode: str = "round_robin"  # round_robin | random


class ReplaceBody(BaseModel):
    wait_timeout: float = 30.0  # 等在途请求的最长秒数


class SlowBody(BaseModel):
    delay: float = 0.0


class FailBody(BaseModel):
    enabled: bool = True


def fold_sample(slot: Slot, generation: int, value: int) -> None:
    """把一次采样结果按规则折叠进 slot 状态（纯内存、同步、可单测）。

    规则：

    * 代号与期望不符 -> 拒绝（迟到/串台响应）；
    * 同代号数值倒退 -> 拒绝；
    * 同代号重复/更新采样 -> 幂等刷新 last_value，已 carry 的部分不重复加；
    * carry 只在替换临界区里由 :func:`rollover_fold_and_reset` 修改。
    """
    if generation != slot.expected_generation:
        raise SampleRejected(
            f"generation 不匹配：响应代号={generation}，"
            f"期望代号={slot.expected_generation}，判定为迟到/过期采样，已拒绝"
        )
    if value < slot.last_value:
        raise SampleRejected(
            f"计数器倒退：新采样值 {value} < 已采样值 {slot.last_value}，已拒绝"
        )
    slot.last_value = value
    slot.last_generation = generation


# ---------------------------------------------------------------------------
# 应用工厂
# ---------------------------------------------------------------------------


def _configured_slots() -> list[Slot]:
    urls = os.environ.get(
        "INSTANCE_BASE_URLS",
        os.environ.get("SLOT_A_URL", "http://127.0.0.1:8101")
        + ","
        + os.environ.get("SLOT_B_URL", "http://127.0.0.1:8102"),
    )
    slots: list[Slot] = []
    for idx, url in enumerate(urls.split(",")):
        url = url.strip()
        if not url:
            continue
        sid = chr(ord("a") + idx)
        slots.append(Slot(slot_id=sid, name=f"instance-{sid}", base_url=url))
    if len(slots) < 2:
        raise RuntimeError("至少需要配置两个实例 URL")
    return slots


def create_app() -> FastAPI:
    slots = {s.slot_id: s for s in _configured_slots()}
    events: deque[dict] = deque(maxlen=200)
    poll_interval = float(os.environ.get("DRAIN_POLL_INTERVAL", "0.1"))
    sample_interval = float(os.environ.get("SAMPLE_INTERVAL", "2"))
    bg_tasks: list[asyncio.Task] = []

    def log(event: str, **fields) -> None:
        events.appendleft({"at": time.time(), "event": event, **fields})

    def get_slot(slot_id: str) -> Slot:
        if slot_id not in slots:
            raise HTTPException(status_code=404, detail=f"未知 slot: {slot_id}")
        return slots[slot_id]

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        # ---- 启动：httpx 客户端、代号对齐、后台周期采样 -------------------
        app.state.client = httpx.AsyncClient(timeout=3.0)

        async def bootstrap() -> None:
            for slot in slots.values():
                try:
                    r = await app.state.client.get(f"{slot.base_url}/state")
                    r.raise_for_status()
                    slot.expected_generation = r.json()["generation"]
                    log("bootstrap", slot=slot.slot_id,
                        generation=slot.expected_generation)
                except Exception as exc:  # 实例稍后才起来也没关系
                    log("bootstrap_failed", slot=slot.slot_id, error=str(exc))

        async def periodic_sampler() -> None:
            """后台采样：保证 Prometheus 抓 /metrics 时数据是新鲜的。

            采样逐 slot 加锁，与替换流程互斥；某 slot 锁住时其他 slot
            的采样照常进行。
            """
            while True:
                await asyncio.sleep(sample_interval)
                for slot in slots.values():
                    try:
                        async with slot.lock:
                            await _sample_locked(slot, reason="periodic")
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:  # 单 slot 故障不影响循环
                        log("periodic_sample_error", slot=slot.slot_id,
                            error=str(exc))

        bg_tasks.append(asyncio.create_task(bootstrap()))
        bg_tasks.append(asyncio.create_task(periodic_sampler()))
        try:
            yield
        finally:
            for task in bg_tasks:
                task.cancel()
            await asyncio.gather(*bg_tasks, return_exceptions=True)
            await app.state.client.aclose()

    app = FastAPI(title="rollover-demo coordinator", lifespan=lifespan)

    # ---- 与实例交互的底层原语（调用方负责持锁） ---------------------------
    async def _fetch_sample(slot: Slot) -> tuple[int, int]:
        r = await app.state.client.get(f"{slot.base_url}/metrics")
        r.raise_for_status()
        m = _METRIC_RE.search(r.text)
        if not m:
            raise SampleRejected("无法从实例 /metrics 解析计数器")
        return int(m.group(1)), int(m.group(2))

    async def _sample_locked(slot: Slot, reason: str = "manual") -> bool:
        """执行一次采样并折叠。成功返回 True，失败记录原因并返回 False。"""
        try:
            generation, value = await _fetch_sample(slot)
            fold_sample(slot, generation, value)
            slot.last_sample_ok = True
            slot.last_sample_error = None
            slot.last_sample_at = time.time()
            log("sample_ok", slot=slot.slot_id, reason=reason,
                generation=generation, value=value)
            return True
        except httpx.HTTPError as exc:
            slot.last_sample_ok = False
            slot.last_sample_error = f"采样请求失败: {exc!r}"
        except SampleRejected as exc:
            slot.last_sample_ok = False
            slot.last_sample_error = str(exc)
        slot.last_sample_at = time.time()
        log("sample_failed", slot=slot.slot_id, reason=reason,
            error=slot.last_sample_error)
        return False

    async def _instance_state(slot: Slot) -> dict:
        r = await app.state.client.get(f"{slot.base_url}/state")
        r.raise_for_status()
        return r.json()

    async def _post_control(slot: Slot, path: str, json_body=None) -> dict:
        r = await app.state.client.post(
            f"{slot.base_url}/control/{path}", json=json_body or {}
        )
        r.raise_for_status()
        return r.json()

    # ---- 查询面 ----------------------------------------------------------
    @app.get("/health")
    async def health():
        return {"ok": True, "slots": list(slots.keys())}

    @app.get("/api/state")
    async def api_state():
        total = sum(s.contribution() for s in slots.values())
        return {
            "site_total": total,
            "slots": [s.snapshot() for s in slots.values()],
            "events": list(events)[:50],
        }

    @app.get("/metrics")
    async def prometheus_metrics():
        # 同步快照、不 await：total 来自某一一致时刻的各 slot 贡献之和。
        slot_lines = []
        total = 0
        for slot in slots.values():
            snap = slot.snapshot()
            total += snap["contribution"]
            labels = f'slot="{slot.slot_id}",instance="{slot.name}"'
            slot_lines.append(
                f'# TYPE slot_carried_requests gauge\n'
                f'slot_carried_requests{{{labels}}} {snap["carried"]}\n'
                f'# TYPE slot_sampled_requests gauge\n'
                f'slot_sampled_requests{{{labels},generation='
                f'"{snap["last_generation"]}"}} {snap["last_value"]}\n'
                f'# TYPE slot_status gauge\n'
                f'slot_status{{{labels},status="{snap["status"]}"}} 1'
            )
        body = (
            "# HELP site_completed_requests_total 全站累计完成请求数"
            "（跨实例滚动替换累计，单调不减）\n"
            "# TYPE site_completed_requests_total counter\n"
            f"site_completed_requests_total {total}\n"
            + "\n".join(slot_lines)
            + "\n"
        )
        return PlainTextResponse(body)

    # ---- 业务流量 --------------------------------------------------------
    @app.post("/api/requests")
    async def send_requests(body: RequestsBody):
        """模拟 LB 转发业务请求；draining 的 slot 跳过。"""
        if body.count <= 0 or body.count > 500:
            raise HTTPException(status_code=400, detail="count 需在 1..500")
        serving = [s for s in slots.values() if s.status == "serving"]
        if not serving:
            raise HTTPException(status_code=503, detail="所有 slot 都在排空，无实例接单")

        rr = {"i": 0}

        async def one(n: int):
            if body.mode == "random":
                import random

                slot = random.choice(serving)
            else:
                slot = serving[rr["i"] % len(serving)]
                rr["i"] += 1
            try:
                r = await app.state.client.post(f"{slot.base_url}/work")
                return {"slot": slot.slot_id, "status": r.status_code,
                        "body": r.json() if r.status_code == 200 else r.text}
            except httpx.HTTPError as exc:
                return {"slot": slot.slot_id, "status": 0, "error": repr(exc)}

        results = await asyncio.gather(*(one(i) for i in range(body.count)))
        accepted = sum(1 for r in results if r["status"] == 200)
        rejected = body.count - accepted
        log("requests_sent", count=body.count, accepted=accepted,
            rejected=rejected)
        return {"sent": body.count, "accepted": accepted,
                "rejected": rejected, "results": results}

    # ---- 采样 ------------------------------------------------------------
    @app.post("/api/slots/{slot_id}/sample")
    async def manual_sample(slot_id: str):
        slot = get_slot(slot_id)
        async with slot.lock:
            ok = await _sample_locked(slot, reason="manual")
        if not ok:
            raise HTTPException(status_code=502,
                                detail=slot.last_sample_error)
        return slot.snapshot()

    # ---- 滚动替换状态机 --------------------------------------------------
    async def _rollover_locked(slot: Slot, timeout: float) -> dict:
        """调用方必须持有 slot.lock。返回阶段化结果。"""
        # 1) 停接新请求（幂等：重试时保持 draining）
        if slot.status == "serving":
            await _post_control(slot, "drain")
            slot.status = "draining"
            log("drain", slot=slot.slot_id)

        # 2) 等在途请求全部结束。等待期间本 slot 锁仍持有，
        #    但锁是 per-slot 的，另一 slot 的接单/采样不受影响。
        deadline = time.time() + timeout
        while True:
            st = await _instance_state(slot)
            if st["in_flight"] == 0:
                break
            if time.time() >= deadline:
                log("drain_wait_timeout", slot=slot.slot_id,
                    in_flight=st["in_flight"])
                return {"phase": "waiting_in_flight", "done": False,
                        "in_flight": st["in_flight"],
                        "detail": "在途请求尚未结束，可稍后重试本接口"}
            await asyncio.sleep(poll_interval)

        # 3) 最终采样。失败则原样保留 draining 的旧实例，等待重试。
        ok = await _sample_locked(slot, reason="final")
        if not ok:
            log("final_sample_failed_keep_old", slot=slot.slot_id,
                error=slot.last_sample_error)
            return {"phase": "final_sample_failed", "done": False,
                    "detail": slot.last_sample_error}

        # 4) 临界区内折叠 + 换新：外界永远观察不到“丢了一截”的中间态。
        folded = slot.last_value
        slot.carried += folded
        slot.last_value = 0
        slot.last_generation = None
        reset = await _post_control(slot, "reset")
        slot.expected_generation = reset["generation"]
        slot.status = "serving"
        log("rollover_complete", slot=slot.slot_id, folded=folded,
            new_generation=slot.expected_generation, carried=slot.carried)
        return {"phase": "complete", "done": True, "folded": folded,
                "new_generation": slot.expected_generation,
                "carried": slot.carried}

    @app.post("/api/slots/{slot_id}/replace")
    async def replace(slot_id: str, body: ReplaceBody):
        slot = get_slot(slot_id)
        async with slot.lock:
            result = await _rollover_locked(slot, body.wait_timeout)
        if not result["done"]:
            # 202：流程未完成，旧实例保留，前端可用 retry 继续。
            return PlainTextResponse(
                status_code=202,
                content=json.dumps(result, ensure_ascii=False),
                media_type="application/json",
            )
        return result

    @app.post("/api/slots/{slot_id}/retry")
    async def retry_replace(slot_id: str, body: ReplaceBody):
        """最终采样失败后的重试入口：实例仍在 draining，从等待/采样继续。"""
        slot = get_slot(slot_id)
        async with slot.lock:
            result = await _rollover_locked(slot, body.wait_timeout)
        return result

    # ---- 单步控制（演练用） ----------------------------------------------
    @app.post("/api/slots/{slot_id}/drain")
    async def drain_only(slot_id: str):
        slot = get_slot(slot_id)
        async with slot.lock:
            await _post_control(slot, "drain")
            slot.status = "draining"
            log("drain", slot=slot.slot_id)
        return slot.snapshot()

    @app.post("/api/slots/{slot_id}/resume")
    async def resume(slot_id: str):
        slot = get_slot(slot_id)
        async with slot.lock:
            await _post_control(slot, "resume")
            slot.status = "serving"
            log("resume", slot=slot.slot_id)
        return slot.snapshot()

    @app.post("/api/slots/{slot_id}/slow")
    async def slow(slot_id: str, body: SlowBody):
        slot = get_slot(slot_id)
        # 故障注入与替换互斥，避免演练动作互相穿插造成歧义。
        async with slot.lock:
            result = await _post_control(slot, "slow", {"delay": body.delay})
        log("slow_injected", slot=slot.slot_id, delay=body.delay)
        return result

    @app.post("/api/slots/{slot_id}/fail-sample")
    async def fail_sample(slot_id: str, body: FailBody):
        slot = get_slot(slot_id)
        async with slot.lock:
            result = await _post_control(
                slot, "fail-sample", {"enabled": body.enabled}
            )
        log("fail_sample_injected", slot=slot.slot_id, enabled=body.enabled)
        return result

    # ---- 迟到采样演练：拿一个“旧代号”的响应尝试折叠，应被拒绝 -------------
    @app.post("/api/slots/{slot_id}/debug/stale-sample")
    async def stale_sample(slot_id: str):
        slot = get_slot(slot_id)
        stale_generation = max(1, slot.expected_generation - 1)
        async with slot.lock:
            before = slot.snapshot()
            try:
                fold_sample(slot, stale_generation, slot.last_value + 999)
            except SampleRejected as exc:
                after = slot.snapshot()
                assert after == before, "拒绝迟到采样时状态不得改变"
                log("stale_sample_rejected", slot=slot.slot_id,
                    stale_generation=stale_generation)
                return {"rejected": True, "reason": str(exc)}
            raise HTTPException(500, "迟到采样竟被接受，防护失效")

    # ---- 静态页面 --------------------------------------------------------
    static_dir = os.path.join(os.path.dirname(__file__), "static")
    app.mount("/ui", StaticFiles(directory=static_dir, html=True), name="ui")

    @app.get("/")
    async def root():
        from fastapi.responses import RedirectResponse

        return RedirectResponse("/ui/index.html")

    return app


app = create_app()
