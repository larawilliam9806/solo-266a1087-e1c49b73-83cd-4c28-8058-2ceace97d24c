"""单个“服务实例”的 FastAPI 应用。

设计要点
========
每个实例在内存中维护：

* ``completed_requests``：本实例自启动（或上次 reset）以来**累计完成**的请求数，
  单调递增；
* ``in_flight``：当前在途请求数；
* ``generation``：实例代号。真实环境里换实例 = 起一个新容器，计数器自然从 0 开始；
  本演练用 ``POST /control/reset`` 模拟“换了一台全新实例”——计数归零、代号 +1。

实例自己只负责把状态如实暴露出来；**累计到全站总数、去重、防倒退全部由
coordinator 负责**，实例不做全局聚合。

慢响应 / 采样失败通过控制接口注入，用于演练：

* ``POST /control/slow``：让接下来的 work 请求先 sleep 再完成；
* ``POST /control/fail-sample``：让接下来的 ``GET /metrics`` 返回 500。
"""

from __future__ import annotations

import asyncio
import itertools
import os
import time
from typing import Optional

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel


class SlowBody(BaseModel):
    delay: float = 0.0


class FailSampleBody(BaseModel):
    enabled: bool = True


def create_app(instance_name: Optional[str] = None) -> FastAPI:
    """构造一个实例应用。

    ``instance_name`` 默认读环境变量 ``INSTANCE_NAME``，再退化为 ``instance``。
    """

    name = instance_name or os.environ.get("INSTANCE_NAME", "instance")
    app = FastAPI(title=f"rollover-demo instance: {name}")

    # ---- 实例内部状态 ----------------------------------------------------
    # 注意：FastAPI/asyncio 单进程内协程不会在 await 点以外被打断，
    # 对下面这些普通变量的“非 await 临界区”本身就是原子的；
    # in_flight 的先加后减跨越 await，靠先加计数保证 drain 期间不会漏看在途请求。
    state = {
        "name": name,
        "generation": int(os.environ.get("INSTANCE_GENERATION", "1")),
        "completed_requests": 0,
        "in_flight": 0,
        "draining": False,
        "slow_delay": 0.0,
        "fail_sampling": False,
        "started_at": time.time(),
    }
    req_seq = itertools.count(1)

    # ---- 业务流量 --------------------------------------------------------
    @app.post("/work")
    async def work():
        """处理一个请求。

        draining 状态下直接 503 拒绝新请求（LB 会把流量切到另一台）。
        进入处理先把 ``in_flight`` +1（在任何 await 之前），
        这样编排器一旦观察到 draining + in_flight==0，就不可能再有
        “漏网”的在途请求。
        """
        if state["draining"]:
            raise HTTPException(status_code=503, detail="instance is draining")

        state["in_flight"] += 1
        req_id = next(req_seq)
        try:
            delay = state["slow_delay"]
            if delay > 0:
                await asyncio.sleep(delay)
            # 只有真正处理完的请求才计数。503 拒接的不计。
            state["completed_requests"] += 1
            return {
                "instance": state["name"],
                "generation": state["generation"],
                "request_id": req_id,
                "completed_requests": state["completed_requests"],
            }
        finally:
            state["in_flight"] -= 1

    # ---- 采样接口（Prometheus 风格文本） ---------------------------------
    @app.get("/metrics")
    async def metrics():
        # 模拟采样链路故障：编排器会收到 500，按“最终采样失败”走重试流程。
        if state["fail_sampling"]:
            raise HTTPException(status_code=500, detail="injected sample failure")
        lines = [
            "# HELP instance_completed_requests_total 本实例累计完成请求数。",
            "# TYPE instance_completed_requests_total counter",
            f'instance_completed_requests_total{{instance="{state["name"]}",'
            f'generation="{state["generation"]}"}} {state["completed_requests"]}',
            "# TYPE instance_in_flight_requests gauge",
            f'instance_in_flight_requests{{instance="{state["name"]}"}} '
            f"{state['in_flight']}",
            f'instance_draining{{instance="{state["name"]}"}} '
            f"{1 if state['draining'] else 0}",
        ]
        # 纯文本由 coordinator 解析，Prometheus 抓 coordinator 的 /metrics 即可。
        from fastapi.responses import PlainTextResponse

        return PlainTextResponse("\n".join(lines) + "\n")

    # ---- 实例控制面（供 coordinator / 演练页调用） ------------------------
    @app.get("/state")
    async def get_state():
        return dict(state)

    @app.post("/control/drain")
    async def drain():
        """停止接收新请求；已在途的请求继续跑完。"""
        state["draining"] = True
        return {"ok": True, "draining": True}

    @app.post("/control/resume")
    async def resume():
        """取消排空（最终采样失败、保留旧实例重试时用）。"""
        state["draining"] = False
        return {"ok": True, "draining": False}

    @app.post("/control/reset")
    async def reset():
        """模拟“换上一台全新实例”：计数从 0 开始，代号 +1。

        编排器只会在最终采样成功、把旧计数纳入全站总数之后调用本接口。
        """
        if state["in_flight"] != 0:
            # 双保险：编排器侧已保证不会在有在途请求时换实例。
            raise HTTPException(status_code=409, detail="in-flight requests remain")
        state["generation"] += 1
        state["completed_requests"] = 0
        state["draining"] = False
        state["slow_delay"] = 0.0
        state["fail_sampling"] = False
        state["started_at"] = time.time()
        return {"ok": True, "generation": state["generation"]}

    @app.post("/control/slow")
    async def set_slow(body: SlowBody):
        state["slow_delay"] = max(0.0, float(body.delay))
        return {"ok": True, "slow_delay": state["slow_delay"]}

    @app.post("/control/fail-sample")
    async def set_fail_sample(body: FailSampleBody):
        state["fail_sampling"] = bool(body.enabled)
        return {"ok": True, "fail_sampling": state["fail_sampling"]}

    @app.get("/health")
    async def health():
        return {"ok": True, "name": state["name"], "generation": state["generation"]}

    return app


# uvicorn app.instance:app --port 8101 时使用的默认应用
app = create_app()
