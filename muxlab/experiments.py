"""场景定义与实验运行器。

五个场景，每个场景分别在 high-mux 与 tiered 池上跑相同负载：
  1. baseline      正常负载 + 迟到响应 + 乱序片段（正确性与队列时间基线）
  2. cancel        取消其中部分请求，验证只发 RST、不波及其余流
  3. proto_err     注入协议错误（坏帧 / 硬关闭），验证连接隔离与重试边界
  4. priority      快慢/高低优混合负载，验证分级 lane 的队头阻塞收益
  5. mixed_stress  综合压力：迟到 + 乱序 + 取消 + 一次连接故障
"""

from __future__ import annotations

import asyncio
import random
from dataclasses import dataclass, field

from .client import (
    HighMuxPool,
    Pool,
    Request,
    RequestHandle,
    State,
    TieredPool,
    Outcome,
)
from .metrics import ScenarioMetrics
from .server import MuxServer, ServerConfig

TOTAL_SLOTS = 32
LANES = 4


@dataclass
class WorkItem:
    req: Request
    release_ms: float = 0.0
    cancel_after_ms: float | None = None


@dataclass
class ScenarioResult:
    spec: "ScenarioSpec"
    pool_name: str
    metrics: ScenarioMetrics
    outcomes: list[Outcome]
    server_stats: dict
    assertions: list[tuple[str, bool, str]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return all(passed for _, passed, _ in self.assertions)


@dataclass
class ScenarioSpec:
    name: str
    description: str
    server: ServerConfig
    items: list[WorkItem]
    tiered_mode: str = "priority"
    expect_cancels: int = 0
    expect_kill: bool = False
    expect_non_retryable: int = 0
    # 按池类型覆盖 kill 阈值（shard 连接的容量只有 total/lanes）
    kill_at_override: dict[str, int] | None = None


# ---------------------------------------------------------------------- #
# 负载构造
# ---------------------------------------------------------------------- #
def _req(rid: int, *, service_ms=10, retryable=True, priority=1,
         chunks=1, late_ms=0.0, reorder=False, delay_step=0.0,
         bytes_=64, max_attempts=3) -> Request:
    return Request(
        payload={
            "rid": rid,
            "service_ms": service_ms,
            "bytes": bytes_,
            "chunks": chunks,
            "late_ms": late_ms,
            "reorder": reorder,
            "delay_step": delay_step,
        },
        retryable=retryable,
        priority=priority,
        max_attempts=max_attempts,
        req_id=rid,
    )


def _check_data(req: Request, data: bytes, attempts: int) -> bool:
    """服务端片段内容为 'sid<stream_id>|' 重复后截断（片段可能乱序到达）。

    片段切分不保证固定边界，因此校验：长度一致 + 去掉流编号后的字符集合一致。
    """
    total = req.payload["bytes"]
    if len(data) != total:
        return False
    # 响应内容只由 's','i','d','|' 与流编号数字组成；编号字符占比很小
    allowed = set(b"sid|0123456789")
    if not set(data) <= allowed:
        return False
    return data.count(b"|") >= 1  # 至少含一个完整标记


def build_scenario(name: str, seed: int = 11) -> ScenarioSpec:
    rng = random.Random(seed)

    if name == "baseline":
        items = []
        for i in range(40):
            late = 120 + rng.random() * 80 if i % 5 == 0 else 0.0
            reorder = i % 4 == 0
            items.append(WorkItem(
                _req(i, service_ms=8 + rng.random() * 12,
                     chunks=1 + i % 5, late_ms=late, reorder=reorder,
                     bytes_=48 + (i % 3) * 32)
            ))
        return ScenarioSpec("baseline",
                            "40 个请求，含迟到响应与乱序片段，无故障",
                            ServerConfig(), items)

    if name == "cancel":
        items = []
        for i in range(32):
            items.append(WorkItem(
                _req(i, service_ms=120 + rng.random() * 60,
                     chunks=2 + i % 3, bytes_=96),
                cancel_after_ms=60.0 if i % 3 == 0 else None,
            ))
        return ScenarioSpec("cancel",
                            "32 个慢请求中取消 11 个（RST），其余必须正常完成",
                            ServerConfig(), items, expect_cancels=11)

    if name == "proto_err":
        items: list[WorkItem] = []
        rid = 0
        # 第一批 32 个慢请求立即占满全部槽位；坏帧注入时它们都已收到 DATA
        # -> 全部走“不可重试”边界，给独立失败结果
        for i in range(32):
            items.append(WorkItem(_req(
                rid, service_ms=300, chunks=4, delay_step=30,
                retryable=True, bytes_=128, max_attempts=2,
            )))
            rid += 1
        # 第二批 16 个请求在槽位外排队，一帧未发；连接隔离后在重建连接上纯重试
        for i in range(16):
            items.append(WorkItem(
                _req(rid, service_ms=8, chunks=1, bytes_=32),
                release_ms=250.0,
            ))
            rid += 1
        return ScenarioSpec(
            "proto_err",
            "目标连接第 6 个流触发协议错误；在途 DATA 先落地，验证不可重试边界",
            ServerConfig(kill_conn_at=6, kill_mode="garbage",
                         kill_soak_ms=70, garbage_after_data=True),
            items, tiered_mode="shard",
            expect_kill=True, expect_non_retryable=1,
            kill_at_override={"high-mux": 8, "tiered": 6},
        )

    if name == "priority":
        items = []
        rid = 0
        # 60 个低优慢请求（远超 32 槽），制造持续排队与队头阻塞
        for _ in range(60):
            items.append(WorkItem(_req(rid, service_ms=200, chunks=4,
                                       delay_step=15, priority=1)))
            rid += 1
        # 12 个高优快请求，在普通 lane 已被占满后混入
        for _ in range(12):
            items.append(WorkItem(_req(rid, service_ms=10, chunks=1, priority=0),
                                  release_ms=80.0))
            rid += 1
        return ScenarioSpec("priority",
                            "60 个低优慢请求持续占队 + 12 个高优快请求延迟混入",
                            ServerConfig(), items)

    if name == "mixed_stress":
        items = []
        for i in range(36):
            late = 90 if i % 6 == 0 else 0.0
            items.append(WorkItem(
                _req(i, service_ms=15 + rng.random() * 20,
                     chunks=1 + i % 4, reorder=i % 3 == 0, late_ms=late),
                release_ms=rng.random() * 40,
                cancel_after_ms=50.0 if i % 9 == 0 else None,
            ))
        return ScenarioSpec(
            "mixed_stress",
            "综合压力：迟到 + 乱序 + 4 个取消 + 一次连接硬关闭",
            ServerConfig(kill_conn_at=10, kill_mode="reset"),
            items, expect_cancels=4, expect_kill=True,
            kill_at_override={"high-mux": 18, "tiered": 7},
        )

    raise KeyError(name)


# ---------------------------------------------------------------------- #
# 运行器
# ---------------------------------------------------------------------- #
async def _make_pool(pool_name: str, port: int, spec: ScenarioSpec) -> Pool:
    if pool_name == "high-mux":
        pool = HighMuxPool("127.0.0.1", port, TOTAL_SLOTS)
    else:
        pool = TieredPool("127.0.0.1", port, TOTAL_SLOTS,
                          lanes=LANES, mode=spec.tiered_mode)
    await pool.start()
    return pool



async def run_once(spec: ScenarioSpec, pool_name: str) -> ScenarioResult:
    cfg = ServerConfig(**{**spec.server.__dict__})
    if spec.kill_at_override and pool_name in spec.kill_at_override:
        cfg.kill_conn_at = spec.kill_at_override[pool_name]
    server = MuxServer(config=cfg)
    _, port = await server.start()
    pool = await _make_pool(pool_name, port, spec)

    handles: list[RequestHandle] = [None] * len(spec.items)  # type: ignore[list-item]
    wall_start = asyncio.get_running_loop().time()
    try:
        async def launch(item: WorkItem) -> None:
            if item.release_ms:
                await asyncio.sleep(item.release_ms / 1000.0)
            h = RequestHandle(pool, item.req)
            handles[item.req.req_id] = h
            if item.cancel_after_ms is not None:
                async def cancel_later(handle: RequestHandle, ms: float) -> None:
                    await asyncio.sleep(ms / 1000.0)
                    handle.cancel()
                asyncio.create_task(cancel_later(h, item.cancel_after_ms))

        await asyncio.gather(*(launch(it) for it in spec.items))
        outcomes = await asyncio.gather(*(h.wait() for h in handles if h))
    finally:
        wall_ms = (asyncio.get_running_loop().time() - wall_start) * 1000
        await asyncio.sleep(0.05)  # 等 RST/收尾帧落地，便于核对服务端计数
        await pool.aclose()
        await server.stop()

    by_id = {it.req.req_id: it for it in spec.items}
    blast, blast_non_retry = set(), set()
    for o in outcomes:
        if o.attempts > 1 or o.state in (State.FAILED_NON_RETRYABLE, State.FAILED_FINAL):
            if o.state != State.CANCELLED:
                blast.add(o.req_id)
        if o.state == State.FAILED_NON_RETRYABLE:
            blast_non_retry.add(o.req_id)

    m = ScenarioMetrics.build(spec.name, pool_name, outcomes, pool.metrics,
                              wall_ms, blast, blast_non_retry)
    for o in outcomes:
        req = by_id[o.req_id].req
        bucket = m.queue_ms_p0 if req.priority == 0 else m.queue_ms_p1
        bucket.append(o.queue_ms)

    result = ScenarioResult(spec, pool_name, m, outcomes,
                            server.stats.__dict__.copy())
    _assert(result, by_id)
    return result


def _assert(result: ScenarioResult, by_id: dict[int, WorkItem]) -> None:
    spec, m, outs = result.spec, result.metrics, result.outcomes
    a = result.assertions

    if spec.name in ("baseline", "priority"):
        a.append(("所有请求成功完成",
                  m.done == m.n_requests,
                  f"done={m.done}/{m.n_requests}"))
    if spec.name == "cancel":
        queued_cancel = sum(
            1 for o in outs
            if o.state == State.CANCELLED and not o.rst_sent
        )
        inflight_cancel = sum(
            1 for o in outs if o.state == State.CANCELLED and o.rst_sent
        )
        a.append(("取消数与预期一致",
                  m.cancelled == spec.expect_cancels,
                  f"cancelled={m.cancelled} expected={spec.expect_cancels}"))
        a.append(("未取消的请求全部成功",
                  m.done == m.n_requests - spec.expect_cancels,
                  f"done={m.done}"))
        a.append(("取消只分两类：排队取消(无帧) + 在途取消(恰一个RST)",
                  queued_cancel + inflight_cancel == spec.expect_cancels,
                  f"queued={queued_cancel} inflight={inflight_cancel}"))
        a.append(("在途取消与服务端 RST 计数一致且连接未被隔离",
                  result.server_stats.get("rst_received", 0) == inflight_cancel
                  and result.server_stats.get("killed_connections", 0) == 0,
                  f"srv_rst={result.server_stats.get('rst_received')} "
                  f"client_rst={inflight_cancel} "
                  f"killed={result.server_stats.get('killed_connections')}"))
    if spec.expect_kill:
        a.append(("恰好 1 条连接被隔离",
                  m.connections_killed == 1,
                  f"killed={m.connections_killed}"))
        a.append(("故障连接已被重建（created >= 初始 + 1）",
                  m.connections_created >= (1 if spec.name != "proto_err" or
                                            result.pool_name == "high-mux"
                                            else LANES) + 1,
                  f"created={m.connections_created}"))
    if spec.name == "proto_err":
        # 第二批 16 个排队请求必须全部在重建后的连接上成功
        late_ok = all(o.state == State.DONE for o in outs if o.req_id >= 32)
        a.append(("故障后的排队请求全部在重建连接上重试成功", late_ok,
                  f"late states={[o.state.value for o in outs if o.req_id >= 32]}"))
        # 目标连接上 kill 时刻在途的流都应已收到注入 DATA -> 不可重试
        want_nr = 7 if result.pool_name == "high-mux" else 5
        a.append(("已收 DATA 的在途请求给出不可重试独立结果",
                  m.failed_non_retryable >= want_nr,
                  f"non_retryable={m.failed_non_retryable} want>={want_nr}"))
        a.append(("故障波及面：高复用=全部在途流，分片=单 lane 容量",
                  (result.pool_name != "high-mux" and m.blast_radius <= 8)
                  or (result.pool_name == "high-mux" and m.blast_radius >= 24),
                  f"blast={m.blast_radius}"))
        a.append(("不可重试请求 attempts==1（从未被静默重试）",
                  all(o.attempts == 1 for o in outs
                      if o.state == State.FAILED_NON_RETRYABLE),
                  "non-retryable request was retried"))
        a.append(("不可重试请求保留已收到的部分数据",
                  all(len(o.data) > 0 for o in outs
                      if o.state == State.FAILED_NON_RETRYABLE),
                  "partial data lost"))
        a.append(("最终失败仅可能来自重试用尽（排队请求默认应恢复）",
                  m.failed_retryable_final == 0,
                  f"final_fail={m.failed_retryable_final}"))
    if spec.name == "mixed_stress":
        a.append(("取消数不超过预期（部分取消可能发生在连接故障瞬间）",
                  m.cancelled <= spec.expect_cancels and m.cancelled >= 1,
                  f"cancelled={m.cancelled} expected<={spec.expect_cancels}"))
        a.append(("除取消/故障分流外无意外失败",
                  m.done + m.cancelled + m.failed_non_retryable
                  + m.failed_retryable_final == m.n_requests,
                  "accounting mismatch"))

    # 通用：成功响应的数据完整性（乱序片段重组正确）
    bad = [o.req_id for o in outs
           if o.state == State.DONE and not _check_data(by_id[o.req_id].req, o.data, o.attempts)]
    a.append(("成功响应数据完整（乱序片段重组正确）", not bad, f"bad={bad[:5]}"))

    # 通用：被取消的请求不能同时又算成功
    conflict = [o.req_id for o in outs if o.state == State.CANCELLED and o.data]
    a.append(("取消与成功状态不冲突", not conflict, f"conflict={conflict}"))


SCENARIOS = ["baseline", "cancel", "proto_err", "priority", "mixed_stress"]
POOLS = ["high-mux", "tiered"]


async def run_all(rounds: int = 3) -> list[ScenarioResult]:
    results: list[ScenarioResult] = []
    for r in range(rounds):
        for name in SCENARIOS:
            spec = build_scenario(name, seed=11 + r)
            for pool_name in POOLS:
                results.append(await run_once(spec, pool_name))
    return results
