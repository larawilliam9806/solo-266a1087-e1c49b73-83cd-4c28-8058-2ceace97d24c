# 滚动替换下的全站累计请求计数演练

滚动更换服务实例时，Prometheus 仍需读到**全站累计完成的请求数**：不漏计、
不重计、总数不倒退。本项目用 FastAPI 实现一个可交互演练环境：两个本地
HTTP 实例 + 一个编排器 + （可选）Prometheus，支持 docker compose 启动。

## 场景与规则

每台实例只维护自己的 `instance_completed_requests_total`（counter，从 0 开始）。
编排器逐台执行滚动替换：

1. **drain**：待换实例停止接收新请求（新请求返回 503，LB 只转发给另一台）；
2. **等在途**：轮询实例的在途请求数，归零后才继续，慢响应会被如实等完；
3. **最终采样**：对旧实例做最后一次 `/metrics` 采样；
4. **折叠**：把旧实例的最终计数累加进该槽位的 `carried`（只此一次）；
5. **换新确认**：让实例 reset 成计数为 0、代号 +1 的“新实例”并恢复接单；
6. 最终采样**失败**时不折叠、不换新：旧实例保持 draining 被保留，可重试；
   等待与重试期间另一台实例照常接单和采样。
7. 换新请求**失败或应答丢失**时进入**待确认**：折叠已发生、新代号未确认；
   页面显示“待确认”并允许重试。确认前该槽位不采样、不接新请求（新请求继续
   发给另一台，另一台仍可手动采样）；重试只做确认，不重新采样、不重复折叠。

## 换新重试的正确性（本项目的核心修复点）

折叠与换新被拆成两个可重试阶段：

```
draining ──最终采样成功(折叠一次)──▶ awaiting_confirmation ──CAS reset 确认──▶ serving
    │                                        │
 采样失败，可重试                     换新失败/应答丢失，可重试确认
```

| 风险 | 机制 |
| --- | --- |
| 重试把旧实例计数再算一遍 | 折叠只发生在 `draining → awaiting_confirmation` 的那一次；进入待确认后重试**只确认、不再采样/折叠** |
| 待确认期间周期采样把旧值写回 | 待确认阶段 `_sample_locked` 直接跳过；手动采样返回 502，账本不变 |
| reset 已生效但应答丢失，重试又 reset 一次导致代号 +2 | reset 带 compare-and-swap 的 `expected_generation`：实例若已是“旧代号+1”只回报成功、不再自增 |
| 同一次换新反复/并发重试 | 进行中的换新意图（`rollover_id`）跨重试保留，per-slot 锁串行化；重试永远续做同一轮，代号只 +1 |
| 待确认期间手动 resume 造成漏计 | 待确认时 `resume` 返回 409；只能重试确认换新 |
| 全站总数重复或倒退 | 折叠后 `carried` 立即生效，`last_value` 清零；`/metrics` 同步快照求和，旧实例最终采样值全程只计一次 |

全站总数恒等式（`/metrics` 中 `site_completed_requests_total`）：

```
site_completed_requests_total
  = Σ_slot ( slot.carried + 当前代号的 last_value )
```

新实例的完成数在原累计值（`carried`）上继续相加；该值在所有测试与故障注入下
单调不减。

## 启动方式

### docker compose（推荐演练方式）

```bash
docker compose up --build
```

- 演练页：<http://localhost:8000/>
- 编排器指标（Prometheus 抓取入口）：<http://localhost:8000/metrics>
- Prometheus：<http://localhost:9090/>（抓取 `coordinator:8000`）
- 实例 A/B 指标：容器内 8101 / 8102 端口的 `/metrics`

> 真实环境中“换新实例”是重建容器（计数器天然归零）；本演练在同一进程内
> 用 `POST /control/reset` 模拟等价语义：代号 +1、计数归零。

### 本地进程（无需 Docker）

```bash
pip install -r requirements.txt
./run_local.sh
```

## 演练页能做什么

- 批量发请求（轮询 / 随机），draining 实例自动跳过；
- 对任意实例**立即采样**，查看 carried / last_value / contribution 账本；
- 单步操作：drain、resume、retry；
- 一键整台替换（drain → 等在途 → 最终采样 → 折叠 → 换新确认）；
- 故障注入（页面上可选择模拟哪一种）：
  - 慢响应（让替换进入在途等待）；
  - 采样失败（让最终采样失败、保留旧实例重试）；
  - 换新应答丢失（reset 已生效但编排器收不到应答 → 待确认，可重试确认）；
  - 换新失败（reset 请求明确失败、实例未换新 → 待确认，可重试换新）；
  - 迟到采样（验证被代号校验拒绝）；
- 待确认状态在页面上以醒目提示展示：已折叠多少、目标代号、重试确认按钮；
  确认前该槽位不采样、不接新请求，另一台照常接单与手动采样；
- 实时事件日志与全站总数展示。

## HTTP 接口摘要

编排器（端口 8000）：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/metrics` | Prometheus 文本，含 `site_completed_requests_total` |
| GET | `/api/state` | 两槽位账本与事件日志 |
| POST | `/api/requests` | 模拟 LB 发业务请求 `{count, mode}` |
| POST | `/api/slots/{a|b}/sample` | 手动采样 |
| POST | `/api/slots/{a|b}/replace` | 整台替换；未完成返回 202（`final_sample_failed` / `waiting_in_flight` / `awaiting_confirmation`），可重试 |
| POST | `/api/slots/{a|b}/retry` | 换新重试：续做等待/采样或**只确认**待确认的换新，幂等；已完成则原样返回 |
| POST | `/api/slots/{a|b}/drain` / `/resume` | 单步排空 / 恢复（待确认时 resume 返回 409） |
| POST | `/api/slots/{a|b}/slow` | 注入慢响应 `{delay}` |
| POST | `/api/slots/{a|b}/fail-sample` | 开/关节点采样失败 `{enabled}` |
| POST | `/api/slots/{a|b}/fail-reset` | 模拟换新故障 `{mode: lost|error|off}`：lost=已换新但应答丢失，error=换新明确失败 |
| POST | `/api/slots/{a|b}/debug/stale-sample` | 注入旧代号迟到采样，验证拒绝逻辑 |

实例（8101/8102）：`POST /work`、`GET /metrics`、`GET /state`、
`POST /control/{drain,resume,reset,slow,fail-sample,fail-reset}`、`GET /health`。
其中 `POST /control/reset` 可带 `{expected_generation}` 做 CAS：实例已是
“旧代号+1”时只回报成功、不再自增代号，从而让换新重试幂等。

## 测试

```bash
python3 -m pytest tests/ -q
```

- `tests/test_fold_logic.py`：折叠规则纯逻辑单测（幂等、代号拒绝、倒退拒绝、
  替换账本单调性）；
- `tests/test_rollover_e2e.py`：真实 uvicorn 三进程端到端测试，覆盖
  基础采样计数、完整替换折叠、慢响应排空、采样失败保留与重试、
  换新应答丢失/明确失败的待确认与重试（旧值只计一次、代号只 +1）、
  同一次换新的并发重试幂等、并发采样不重计、迟到采样拒绝、
  替换期间另一槽位流量不中断、Prometheus 文本格式。
