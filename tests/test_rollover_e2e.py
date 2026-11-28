"""滚动替换完整链路的端到端正确性测试。"""

import threading
import time

import httpx
import pytest

from tests.conftest import cget, cpost, site_total


def test_basic_traffic_sampling_and_site_total(cluster):
    coord = cluster["coord_url"]
    # 两台各发 5 个请求（轮询）
    r = cpost(f"{coord}/api/requests", {"count": 10, "mode": "round_robin"})
    assert r.json()["accepted"] == 10

    # 分别采样
    for sid in ("a", "b"):
        cpost(f"{coord}/api/slots/{sid}/sample")

    state = cget(f"{coord}/api/state").json()
    assert state["site_total"] == 10
    assert site_total(coord) == 10
    per_slot = {s["slot"]: s["last_value"] for s in state["slots"]}
    assert per_slot == {"a": 5, "b": 5}


def test_rollover_folds_old_counter_and_new_instance_starts_zero(cluster):
    coord = cluster["coord_url"]
    cpost(f"{coord}/api/requests", {"count": 8})
    for sid in ("a", "b"):
        cpost(f"{coord}/api/slots/{sid}/sample")
    assert site_total(coord) == 8

    r = cpost(f"{coord}/api/slots/a/replace", {"wait_timeout": 15})
    body = r.json()
    assert r.status_code == 200 and body["done"] is True
    # 旧实例（轮询分到 4 个）的计数被完整折叠
    assert body["folded"] == 4
    assert body["new_generation"] == 2

    state = cget(f"{coord}/api/state").json()
    slot_a = next(s for s in state["slots"] if s["slot"] == "a")
    assert slot_a["status"] == "serving"
    assert slot_a["carried"] == 4
    assert slot_a["last_value"] == 0
    assert slot_a["last_generation"] is None
    assert slot_a["expected_generation"] == 2
    # 新实例本身确实从零计数
    inst_a_metrics = cget(f"{cluster['a'].url}/metrics").text
    assert 'generation="2"' in inst_a_metrics
    assert "instance_completed_requests_total" in inst_a_metrics
    assert " 0\n" in inst_a_metrics

    # 全站总数不因为替换而倒退或重计
    assert site_total(coord) == 8

    # 新流量进入后，采样叠加在 carry 之上
    cpost(f"{coord}/api/requests", {"count": 6})
    cpost(f"{coord}/api/slots/a/sample")
    cpost(f"{coord}/api/slots/b/sample")
    total = site_total(coord)
    assert total == 14
    # 再来一轮替换 a：折叠的是新代号自己的增量，历史 carry 仍然保留
    r = cpost(f"{coord}/api/slots/a/replace", {"wait_timeout": 15})
    assert r.json()["done"] is True
    state = cget(f"{coord}/api/state").json()
    slot_a = next(s for s in state["slots"] if s["slot"] == "a")
    assert slot_a["carried"] == 4 + r.json()["folded"]
    assert site_total(coord) == total  # 替换动作本身不改变总数


def test_draining_rejects_new_work_but_in_flight_completes(cluster):
    coord = cluster["coord_url"]
    # 让 a 慢下来并制造在途请求
    cpost(f"{coord}/api/slots/a/slow", {"delay": 2.0})

    errors = []

    def fire():
        try:
            cpost(f"{coord}/api/requests", {"count": 1, "mode": "random"})
        except Exception as exc:  # 503 也算预期
            errors.append(exc)

    t = threading.Thread(target=fire)
    t.start()
    time.sleep(0.4)  # 等请求落到实例上（可能落在 a 或 b）

    cpost(f"{coord}/api/slots/a/drain")
    # draining 后直接打实例的 work 必须 503
    with pytest.raises(httpx.HTTPStatusError) as ei:
        r = cpost(f"{cluster['a'].url}/work")
        r.raise_for_status()
    assert ei.value.response.status_code == 503
    t.join(timeout=5)

    # 替换会等在途请求（含慢请求）结束后再最终采样，不丢计数
    r = cpost(f"{coord}/api/slots/a/replace", {"wait_timeout": 15})
    assert r.json()["done"] is True
    inst_state = cget(f"{cluster['a'].url}/state").json()
    assert inst_state["in_flight"] == 0
    assert inst_state["generation"] == 2
    assert inst_state["completed_requests"] == 0


def test_final_sample_failure_keeps_old_instance_and_retry_succeeds(cluster):
    coord = cluster["coord_url"]
    cpost(f"{coord}/api/requests", {"count": 10})
    for sid in ("a", "b"):
        cpost(f"{coord}/api/slots/{sid}/sample")
    assert site_total(coord) == 10

    # 开启 a 的采样失败，然后走替换
    cpost(f"{coord}/api/slots/a/fail-sample", {"enabled": True})
    r = cpost(f"{coord}/api/slots/a/replace", {"wait_timeout": 10})
    assert r.status_code == 202
    body = r.json()
    assert body["done"] is False
    assert body["phase"] == "final_sample_failed"

    state = cget(f"{coord}/api/state").json()
    slot_a = next(s for s in state["slots"] if s["slot"] == "a")
    # 旧实例保留：仍 draining、代号未变、计数未丢
    assert slot_a["status"] == "draining"
    assert slot_a["expected_generation"] == 1
    assert cget(f"{cluster['a'].url}/state").json()["draining"] is True
    # 全站总数没有倒退
    assert site_total(coord) == 10

    # 等待/重试期间，另一台 b 照常接单和采样
    r = cpost(f"{coord}/api/requests", {"count": 6, "mode": "round_robin"})
    # a 在 draining，LB 只把流量给 b，全部接受
    assert r.json()["accepted"] == 6
    cpost(f"{coord}/api/slots/b/sample")
    assert site_total(coord) == 16

    # 修复采样后重试：从 draining 状态继续并完成替换
    cpost(f"{coord}/api/slots/a/fail-sample", {"enabled": False})
    r = cpost(f"{coord}/api/slots/a/retry", {"wait_timeout": 10})
    assert r.status_code == 200
    body = r.json()
    assert body["done"] is True
    assert body["new_generation"] == 2

    state = cget(f"{coord}/api/state").json()
    slot_a = next(s for s in state["slots"] if s["slot"] == "a")
    assert slot_a["status"] == "serving"
    assert slot_a["carried"] == 5  # 轮询下 a 第一批分到 5 个
    # 历史 10 + b 新增 6；a 的折叠不改变全站总数
    assert site_total(coord) == 16


def test_concurrent_sampling_never_double_counts(cluster):
    coord = cluster["coord_url"]
    cpost(f"{coord}/api/requests", {"count": 20})

    # 同时对同一 slot 发起大量采样请求
    results = []
    threads = [
        threading.Thread(target=lambda: results.append(
            cpost(f"{coord}/api/slots/a/sample")))
        for _ in range(12)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
    assert len(results) == 12
    assert all(r.status_code == 200 for r in results)

    state = cget(f"{coord}/api/state").json()
    slot_a = next(s for s in state["slots"] if s["slot"] == "a")
    assert slot_a["last_value"] == 10  # 轮询 20 个，a 拿 10
    # b 也采样后，全站 20；a 的 12 次并发采样绝不可能被重复累计
    cpost(f"{coord}/api/slots/b/sample")
    state = cget(f"{coord}/api/state").json()
    assert state["site_total"] == 20
    assert site_total(coord) == 20


def test_stale_sample_is_rejected_over_http(cluster):
    coord = cluster["coord_url"]
    cpost(f"{coord}/api/requests", {"count": 4})
    cpost(f"{coord}/api/slots/a/sample")
    before = site_total(coord)

    # 先完成一次真替换，让期望代号变成 2
    r = cpost(f"{coord}/api/slots/a/replace", {"wait_timeout": 10})
    assert r.json()["done"] is True
    # 注入一个代号 1 的“迟到响应”，必须被拒绝
    r = cpost(f"{coord}/api/slots/a/debug/stale-sample")
    assert r.status_code == 200 and r.json()["rejected"] is True
    state = cget(f"{coord}/api/state").json()
    slot_a = next(s for s in state["slots"] if s["slot"] == "a")
    assert slot_a["last_generation"] is None  # 迟到数据没有写进账本
    assert site_total(coord) == before


def test_rollover_on_one_slot_does_not_block_traffic_on_the_other(cluster):
    """a 进入 drain/慢响应等待期间，b 必须照常接单和采样（per-slot 锁隔离）。"""
    coord = cluster["coord_url"]
    # 先给两台各打一些底量
    cpost(f"{coord}/api/requests", {"count": 10})
    cpost(f"{coord}/api/slots/a/sample")
    cpost(f"{coord}/api/slots/b/sample")
    base_total = site_total(coord)
    assert base_total == 10

    # a 的请求变慢，制造在途请求，使替换流程进入等待阶段
    cpost(f"{coord}/api/slots/a/slow", {"delay": 2.5})
    accepted_by_a = []

    def hit_a():
        # 直接打 a 实例，确保慢请求落在 a 上
        r = httpx.post(f"{cluster['a'].url}/work", timeout=10)
        accepted_by_a.append(r.status_code)

    worker = threading.Thread(target=hit_a)
    worker.start()
    time.sleep(0.5)  # 确认在途

    rollover_result = {}

    def do_rollover():
        rollover_result["r"] = cpost(
            f"{coord}/api/slots/a/replace", {"wait_timeout": 20})

    roll = threading.Thread(target=do_rollover)
    roll.start()
    time.sleep(0.8)  # 等编排器进入 draining + 等在途阶段

    # 替换进行中：b 仍能连续接单（draining 的 a 被 LB 跳过，流量全给 b）
    mid = cpost(f"{coord}/api/requests", {"count": 8, "mode": "round_robin"})
    assert mid.json()["accepted"] == 8
    cpost(f"{coord}/api/slots/b/sample")

    worker.join(timeout=10)
    roll.join(timeout=25)
    assert accepted_by_a == [200]
    assert rollover_result["r"].json()["done"] is True

    # a 的在途慢请求完成后才最终采样，计数被完整折叠，无丢失
    state = cget(f"{coord}/api/state").json()
    slot_a = next(s for s in state["slots"] if s["slot"] == "a")
    slot_b = next(s for s in state["slots"] if s["slot"] == "b")
    # 底量 a=5，加上 1 个慢请求
    assert slot_a["carried"] == 6
    # b：底量 5 + 替换期间新增 8
    assert slot_b["last_value"] == 13
    # 全站：a 折叠 6（含慢请求，未丢）+ b 13；替换动作本身不改变总数
    assert site_total(coord) == 19


def test_metrics_text_is_prometheus_compatible(cluster):
    coord = cluster["coord_url"]
    cpost(f"{coord}/api/requests", {"count": 2})
    cpost(f"{coord}/api/slots/a/sample")
    text = cget(f"{coord}/metrics").text
    assert "# TYPE site_completed_requests_total counter" in text
    assert "# HELP site_completed_requests_total" in text
    # 每行 metric 都可被简单解析为 name{labels} value
    for line in text.splitlines():
        if line.startswith("#") or not line:
            continue
        parts = line.split()
        assert parts[-1].lstrip("-").isdigit(), line
