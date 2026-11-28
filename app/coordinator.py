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
* **折叠与换新分离成两个可重试阶段**：最终采样一成功就先把旧值折叠进
  carried，并记下 ``Rollover(phase="awaiting_confirmation")``；换新（reset）
  的网络结果未知时停留在这一阶段。重试只做“确认”，**绝不重新采样/折叠**
  旧实例，所以旧计数只计一次；待确认期间该 slot 不采样、不接单，另一 slot
  照常接单与采样。
* **换新请求本身幂等**：reset 带 compare-and-swap 的 ``expected_generation``，
  实例若已经是“旧代号+1”就只回报成功、不再自增代号。因此同一次换新无论
  反复还是并发重试，代号只 +1。
* **折叠与换新在同一临界区内完成**（对锁而言）：carry += 旧值、清零、
  记录目标代号是一段不可分割的同步序列，外界观察不到中间态。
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
class Rollover:
    """一次换新的持久化意图。

    关键点是：**最终采样成功、计数已折叠之后**，换新本身的网络结果可能
    未知（reset 请求没送达 / 已生效但应答丢失）。此时不能丢掉“旧计数已经
    折叠过”这一事实，否则重试会再次采样并重复累加；也不能在实例已经换新后
    再 reset 一次，否则代号会多加。Rollover 记录跨重试保存这些信息。
    """

    old_generation: int
    rollover_id: int = 1
    # draining          ：已开始，尚未完成最终采样（重试可继续等待/采样）
    # awaiting_confirmation：最终采样已折叠，但新实例代号尚未确认
    phase: str = "draining"
    final_value: Optional[int] = None
    target_generation: Optional[int] = None

    @property
    def pending_confirmation(self) -> bool:
        return self.phase == "awaiting_confirmation"

    def snapshot(self) -> dict:
        return {
            "rollover_id": self.rollover_id,
            "phase": self.phase,
            "old_generation": self.old_generation,
            "target_generation": self.target_generation,
            "final_value": self.final_value,
            "final_sampled": self.final_value is not None,
            "pending_confirmation": self.pending_confirmation,
        }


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
    # 进行中的换新意图（None 表示没有进行中的换新）。
    rollover: Optional[Rollover] = None
    # 最近一次成功完成的换新结果；供“同一次换新的重复/并发重试”幂等返回。
    last_rollover_result: Optional[dict] = None
    # 自增的换新序号，便于日志/页面区分“同一次换新”。
    rollover_seq: int = 0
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
            "rollover": self.rollover.snapshot() if self.rollover else None,
            "last_rollover_result": self.last_rollover_result,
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


class FailResetBody(BaseModel):
    # 让下一次（以及之后直到关闭）的 reset 行为变成：
    #   "error"  -> 实例不执行换新，直接返回 500（请求已送达、结果已知失败）
    #   "lost"   -> 实例照常换新，但编排器收不到应答（模拟应答丢失，结果未知）
    mode: str = "off"  # off | error | lost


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
                            # 待确认阶段旧计数已折叠，采样会重复计入，跳过。
                            if _pending_confirmation(slot):
                                continue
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

    def _pending_confirmation(slot: Slot) -> bool:
        return slot.rollover is not None and slot.rollover.pending_confirmation

    async def _sample_locked(slot: Slot, reason: str = "manual") -> bool:
        """执行一次采样并折叠。成功返回 True，失败记录原因并返回 False。

        换新处于“待确认”阶段时禁止采样：旧实例的最终值**已经折叠进 carried**，
        此时再去采旧实例（它可能还是旧代号、旧数值）会把同一个值重新写进
        last_value，导致全站总数重复计算。此时只等重试确认换新。
        """
        if _pending_confirmation(slot):
            slot.last_sample_ok = False
            slot.last_sample_error = "换新待确认：旧计数已折叠，暂不采样以免重复"
            log("sample_skipped_pending_confirmation", slot=slot.slot_id,
                reason=reason)
            return False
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
    #
    # 状态/阶段：
    #
    #   serving ──replace──▶ draining ──最终采样成功(折叠)──▶ awaiting_confirmation
    #                            │                                   │
    #                    最终采样失败(未折叠)                   reset 结果未知
    #                            │                                   │
    #                       仍 draining，可重试 ─────────────────────┘
    #                                                                │
    #                                            reset 确认成功 ─────┴──▶ serving
    #
    # 要害：**折叠只发生在 draining→awaiting_confirmation 那一次**。
    # 一旦进入 awaiting_confirmation，旧计数已经计入 carried，之后无论重试
    # 多少次都只做“确认换新”，绝不重新采样旧实例，也就绝不会重复累加。
    # 若实例其实已经换新（reset 生效但应答丢失），确认阶段通过 compare-and-swap
    # 的 reset 拿到“已经生效”的回答，代号不会再 +1。

    def _finished_result(slot: Slot, rollover: Rollover) -> dict:
        return {
            "phase": "complete",
            "done": True,
            "folded": rollover.final_value or 0,
            "new_generation": slot.expected_generation,
            "carried": slot.carried,
            "rollover_id": rollover.rollover_id,
        }

    async def _begin_rollover(slot: Slot) -> Rollover:
        """幂等地开始/复用一次换新意图（调用方持锁）。

        * 已有进行中的意图（无论 draining 还是 awaiting_confirmation）直接复用，
          这样“同一次换新”的重复/并发重试天然共享同一个 rollover_id；
        * 否则新建意图并 drain 实例。
        """
        if slot.rollover is not None:
            return slot.rollover
        slot.rollover_seq += 1
        rollover = Rollover(
            old_generation=slot.expected_generation,
            rollover_id=slot.rollover_seq,
        )
        slot.rollover = rollover
        slot.last_rollover_result = None
        if slot.status != "draining":
            try:
                await _post_control(slot, "drain")
            except Exception:
                # drain 没成功：撤销意图，避免实例仍在接单却被当成“已在排空”。
                slot.rollover = None
                raise
            slot.status = "draining"
            log("drain", slot=slot.slot_id, rollover_id=rollover.rollover_id)
        return rollover

    async def _confirm_new_generation(slot: Slot, rollover: Rollover) -> dict:
        """折叠之后的换新确认阶段（调用方持锁）。

        只做：让实例 reset 到 target_generation（幂等 CAS）→ 更新本地代号。
        无论被重试多少次，都不会再次采样/折叠旧实例。
        """
        target = rollover.old_generation + 1
        try:
            reset = await _post_control(
                slot, "reset", {"expected_generation": rollover.old_generation}
            )
        except httpx.HTTPError as exc:
            # 换新结果待确认：把折叠事实留在 slot.rollover 上，等下一次重试。
            # 判定“结果未知”还是“已知失败”，仅用于页面提示；两者都**不再**
            # 重新采样/折叠旧实例，重试只做 CAS 确认。
            status = getattr(getattr(exc, "response", None), "status_code", None)
            # 5xx（非 504）说明换新请求已送达但明确失败；超时/连接错误/504
            # 表示结果未知（可能未送达，也可能已生效但应答丢失）。
            outcome = "failed" if status and status != 504 else "unknown"
            slot.last_sample_error = f"换新待确认: {exc!r}"
            log("rollover_awaiting_confirmation", slot=slot.slot_id,
                rollover_id=rollover.rollover_id, target_generation=target,
                outcome=outcome, error=repr(exc))
            return {
                "phase": "awaiting_confirmation",
                "done": False,
                "outcome": outcome,
                "rollover_id": rollover.rollover_id,
                "target_generation": target,
                "folded": rollover.final_value or 0,
                "carried": slot.carried,
                "detail": "换新请求结果未知（可能未送达，也可能已生效但应答丢失）；"
                          "计数已折叠且不会重复，可重试确认"
                          if outcome == "unknown" else
                          "换新请求明确失败；计数已折叠且不会重复，可重试换新",
            }

        reported = int(reset.get("generation", target))
        already = bool(reset.get("already_applied"))
        # 以实例回报的代号为准；CAS reset 保证它只会是 old 或 old+1。
        slot.expected_generation = reported
        slot.last_value = 0
        slot.last_generation = None
        slot.status = "serving"
        slot.last_sample_ok = True
        slot.last_sample_error = None
        slot.rollover = None
        result = _finished_result(slot, rollover)
        slot.last_rollover_result = result
        log("rollover_complete", slot=slot.slot_id,
            rollover_id=rollover.rollover_id, folded=rollover.final_value or 0,
            new_generation=slot.expected_generation, carried=slot.carried,
            already_applied=already)
        return result

    async def _rollover_locked(slot: Slot, timeout: float,
                               force_new: bool = False) -> dict:
        """调用方必须持有 slot.lock。返回阶段化结果；可安全地反复调用。

        ``force_new=True``（/replace）：没有进行中的换新时开一次新的；
        否则复用进行中的那次（并发的重复点击不会另起一次换新）。

        ``force_new=False``（/retry）：始终续做/幂等返回，**绝不**新开换新。
        因此同一次换新无论反复还是并发重试，实例代号只会 +1。
        """
        # 0) 没有进行中的换新：
        #    - retry：若上一次换新已完成，幂等返回上次结果；从未开始过换新
        #      则**不**新开一次（retry 只续做已有换新，避免误触发换新）；
        #    - replace：开一次新换新（清掉旧结果）。
        if slot.rollover is None:
            if not force_new:
                if slot.last_rollover_result is not None:
                    return slot.last_rollover_result
                return {"phase": "nothing_to_retry", "done": False,
                        "detail": "没有进行中的换新：retry 只续做已有换新；"
                                  "如需开始换新请调用 replace"}
            slot.last_rollover_result = None

        rollover = await _begin_rollover(slot)

        # A) 折叠阶段只在 draining 且尚未折叠时执行一次。
        if rollover.phase == "draining":
            # 1) 停接新请求（_begin_rollover 已处理，幂等）。
            # 2) 等在途请求全部结束。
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

            # 4) 折叠 + 记录待确认意图：这是一段同步临界区，外界观察不到
            #    “已折叠但代号还是旧的”之外的中间态。折叠只此一次。
            rollover.final_value = slot.last_value
            slot.carried += slot.last_value
            slot.last_value = 0
            slot.last_generation = None
            rollover.phase = "awaiting_confirmation"
            rollover.target_generation = rollover.old_generation + 1
            log("final_sample_folded", slot=slot.slot_id,
                rollover_id=rollover.rollover_id, folded=rollover.final_value,
                target_generation=rollover.target_generation,
                carried=slot.carried)

        # B) 确认阶段：折叠已发生，只负责把实例换新并确认代号（可反复重试）。
        return await _confirm_new_generation(slot, rollover)

    @app.post("/api/slots/{slot_id}/replace")
    async def replace(slot_id: str, body: ReplaceBody):
        slot = get_slot(slot_id)
        async with slot.lock:
            result = await _rollover_locked(
                slot, body.wait_timeout, force_new=True)
        if not result.get("done"):
            # 202：流程未完成，可继续用 retry；待确认阶段旧计数已折叠不会重复。
            return PlainTextResponse(
                status_code=202,
                content=json.dumps(result, ensure_ascii=False),
                media_type="application/json",
            )
        return result

    @app.post("/api/slots/{slot_id}/retry")
    async def retry_replace(slot_id: str, body: ReplaceBody):
        """换新重试入口，幂等：

        * 最终采样失败（尚未折叠）-> 续做等待 + 最终采样；
        * 换新结果待确认（已折叠）-> 只做确认，不重新采样、不重复折叠；
        * 换新已完成 -> 直接返回上次结果，不另起一次换新（代号不会再 +1）。
        """
        slot = get_slot(slot_id)
        async with slot.lock:
            result = await _rollover_locked(
                slot, body.wait_timeout, force_new=False)
        if not result.get("done"):
            return PlainTextResponse(
                status_code=202,
                content=json.dumps(result, ensure_ascii=False),
                media_type="application/json",
            )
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
            if _pending_confirmation(slot):
                # 待确认时旧计数已折叠；若这里把实例恢复接单，新请求会记到
                # 旧代号计数器上，而该计数器不会再被采样，造成漏计。
                raise HTTPException(
                    status_code=409,
                    detail="换新待确认：计数已折叠，请先重试确认换新再恢复接单",
                )
            await _post_control(slot, "resume")
            slot.status = "serving"
            # 手工恢复接单即放弃这次未折叠的换新意图，避免之后 retry 误折叠。
            slot.rollover = None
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

    @app.post("/api/slots/{slot_id}/fail-reset")
    async def fail_reset(slot_id: str, body: FailResetBody):
        """演练换新故障：error=请求失败（未换新）；lost=已换新但应答丢失。"""
        slot = get_slot(slot_id)
        async with slot.lock:
            result = await _post_control(
                slot, "fail-reset", {"mode": body.mode}
            )
        log("fail_reset_injected", slot=slot.slot_id, mode=body.mode)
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
