"""实验指标聚合。"""

from __future__ import annotations

import statistics
from dataclasses import dataclass, field

from .client import Outcome, State


def _pct(values: list[float], q: float) -> float:
    if not values:
        return 0.0
    values = sorted(values)
    idx = min(len(values) - 1, max(0, round(q * (len(values) - 1))))
    return values[idx]


@dataclass
class ScenarioMetrics:
    scenario: str
    pool: str
    n_requests: int = 0
    done: int = 0
    cancelled: int = 0
    failed_retryable_final: int = 0
    failed_non_retryable: int = 0
    retried: int = 0
    retried_reqs: int = 0
    rst_sent: int = 0
    connections_created: int = 0
    connections_killed: int = 0
    blast_radius: int = 0                 # 受连接故障波及的在途请求数
    blast_non_retryable: int = 0          # 其中已收数据、不可重试的
    wall_ms: float = 0.0
    queue_ms: list[float] = field(default_factory=list)
    total_ms: list[float] = field(default_factory=list)
    # 按优先级拆分的排队时间（分级池的核心对比项）
    queue_ms_p0: list[float] = field(default_factory=list)
    queue_ms_p1: list[float] = field(default_factory=list)

    @classmethod
    def build(cls, scenario: str, pool: str, outcomes: list[Outcome],
              pool_metrics, wall_ms: float, blast: set[int],
              blast_non_retry: set[int]) -> "ScenarioMetrics":
        m = cls(scenario=scenario, pool=pool)
        m.n_requests = len(outcomes)
        m.wall_ms = wall_ms
        m.connections_created = pool_metrics.connections_created
        m.connections_killed = pool_metrics.connections_killed
        m.blast_radius = len(blast)
        m.blast_non_retryable = len(blast_non_retry)
        m.retried = pool_metrics.retries
        m.retried_reqs = sum(1 for o in outcomes if o.attempts > 1)
        for o in outcomes:
            m.total_ms.append(o.total_ms)
            m.queue_ms.append(o.queue_ms)
            if o.state == State.DONE:
                m.done += 1
            elif o.state == State.CANCELLED:
                m.cancelled += 1
            elif o.state == State.FAILED_NON_RETRYABLE:
                m.failed_non_retryable += 1
            elif o.state == State.FAILED_FINAL:
                m.failed_retryable_final += 1
            if o.rst_sent:
                m.rst_sent += 1
        return m

    def row(self) -> dict:
        q = self.queue_ms
        return {
            "scenario": self.scenario,
            "pool": self.pool,
            "requests": self.n_requests,
            "done": self.done,
            "cancelled": self.cancelled,
            "non_retryable_fail": self.failed_non_retryable,
            "final_fail": self.failed_retryable_final,
            "retried_reqs": self.retried_reqs,
            "retry_attempts": self.retried,
            "rst_sent": self.rst_sent,
            "conns_created": self.connections_created,
            "conns_killed": self.connections_killed,
            "blast_radius": self.blast_radius,
            "blast_non_retryable": self.blast_non_retryable,
            "queue_avg_ms": round(statistics.fmean(q), 2) if q else 0.0,
            "queue_p50_ms": round(_pct(q, 0.50), 2),
            "queue_p95_ms": round(_pct(q, 0.95), 2),
            "queue_max_ms": round(max(q, default=0.0), 2),
            "total_p95_ms": round(_pct(self.total_ms, 0.95), 2),
            "wall_ms": round(self.wall_ms, 2),
            "p0_queue_avg": round(statistics.fmean(self.queue_ms_p0), 2)
            if self.queue_ms_p0 else None,
            "p1_queue_avg": round(statistics.fmean(self.queue_ms_p1), 2)
            if self.queue_ms_p1 else None,
        }
