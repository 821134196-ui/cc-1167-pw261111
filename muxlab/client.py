"""多路复用客户端。

核心抽象：
- Request / Outcome: 请求与最终结果（含重试边界状态）
- RequestHandle:     可单独取消的句柄（取消只发 RST，不牵连同连接其他流）
- Stream:            一条连接上的独立编号流
- MuxConnection:     单条 TCP 连接上复用 N 条流；读循环统一分发，写循环统一串行发送
- Pool（两种实现）:
    HighMuxPool   — 1 条连接承载全部并发（高复用）
    TieredPool    — 多条连接分级（priority=按优先级分 lane；shard=等宽分片）

取消语义：取消单个请求只发 RST，同连接其他流不受影响。
连接级故障：隔离整条连接；未开始/未收到数据且可重试的请求重试；
已收到数据（不适合重试）的请求以单独的 non_retryable 结果失败，绝不静默重发。
"""

from __future__ import annotations

import asyncio
import collections
import contextlib
import itertools
import json
import time
from dataclasses import dataclass, field
from enum import Enum

from . import protocol as P


class State(str, Enum):
    QUEUED = "queued"
    RUNNING = "running"
    DATA_RECEIVED = "data"      # 已收到响应数据 —— 此后不再重试
    DONE = "done"
    CANCELLED = "cancelled"     # 调用方取消（RST）
    FAILED_RETRYABLE = "retryable"
    FAILED_NON_RETRYABLE = "non_retryable"
    FAILED_FINAL = "failed"     # 重试用尽 / 不可重试


class CallerCancelled(Exception):
    """请求在排队等槽期间被调用方取消，一帧都没有发出。"""


@dataclass
class Request:
    payload: dict
    retryable: bool = True
    priority: int = 1           # 0 = 高优（tiered 池的快速 lane）
    timeout: float | None = None
    max_attempts: int = 3
    req_id: int = 0


@dataclass
class Outcome:
    req_id: int
    state: State
    data: bytes = b""
    attempts: int = 0
    error: str = ""
    rst_sent: bool = False
    queue_ms: float = 0.0       # 首次尝试：入池 -> 首帧发出
    retry_wait_ms: float = 0.0  # 各次退避等待之和
    total_ms: float = 0.0


class Stream:
    def __init__(self, stream_id: int, req: Request, attempt: int, enqueue_ts: float):
        self.stream_id = stream_id
        self.req = req
        self.attempt = attempt
        self.state = State.QUEUED
        self.fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self.parts: list[bytes] = []
        self.enqueue_ts = enqueue_ts
        self.first_send_ts = 0.0
        self.rst_sent = False

    def finish(self, state: State, error: str = "") -> None:
        if not self.fut.done():
            self.state = state
            self.fut.set_result((state, b"".join(self.parts), error))


class MuxConnection:
    """单条 TCP 连接，复用最多 max_streams 条并发流。"""

    def __init__(self, host: str, port: int, max_streams: int,
                 label: str = "c", lane: int = -1):
        self.host, self.port = host, port
        self.max_streams = max_streams
        self.label = label
        self.lane = lane
        self._sid_counter = itertools.count(1, 2)  # 奇数 sid
        self._streams: dict[int, Stream] = {}
        # 优先级槽位调度：高优（priority=0）等待者总是先于普通等待者获槽
        self._free_slots = max_streams
        self._p0_waiters: collections.deque[asyncio.Future] = collections.deque()
        self._p1_waiters: collections.deque[asyncio.Future] = collections.deque()
        self._write_q: asyncio.Queue = asyncio.Queue()
        self._reader = self._writer = None
        self._reader_task = self._writer_task = None
        self.dead = False
        self.death_reason = ""
        self.dead_event = asyncio.Event()
        self.created_ts = time.perf_counter()

    # ---------------- 生命周期 ---------------- #
    async def connect(self) -> None:
        self._reader, self._writer = await asyncio.open_connection(self.host, self.port)
        self._reader_task = asyncio.create_task(self._reader_loop(), name=f"{self.label}-reader")
        self._writer_task = asyncio.create_task(self._writer_loop(), name=f"{self.label}-writer")

    async def _writer_loop(self) -> None:
        try:
            while True:
                frame = await self._write_q.get()
                if frame is None:
                    return
                # 非阻塞写：连接死亡由读循环负责检测，drain 在对端停读时会挂死写循环
                if self._writer.is_closing():
                    self._kill("writer closing")
                    return
                self._writer.write(frame)
        except (ConnectionResetError, BrokenPipeError, RuntimeError):
            self._kill("writer error")

    async def _reader_loop(self) -> None:
        try:
            while not self.dead:
                ftype, sid, payload = await P.read_frame(self._reader)
                if ftype == P.T_GOAWAY:
                    self._kill("goaway", graceful=True)
                    return
                stream = self._streams.get(sid)
                if stream is None:
                    # 未知流：协议错误，隔离整条连接
                    raise P.ProtocolError(f"frame for unknown stream {sid}")
                if ftype == P.T_DATA:
                    stream.state = State.DATA_RECEIVED
                    stream.parts.append(payload)
                elif ftype == P.T_END:
                    info = json.loads(payload) if payload else {}
                    if info.get("status") == "ok":
                        stream.finish(State.DONE)
                    else:
                        stream.finish(State.FAILED_NON_RETRYABLE, info.get("error", "end-error"))
                elif ftype == P.T_RST:
                    stream.finish(State.FAILED_RETRYABLE, "server reset")
        except asyncio.IncompleteReadError:
            self._kill("connection closed (EOF)")
        except P.ProtocolError as e:
            self._kill(f"protocol error: {e}")
        except (ConnectionResetError, BrokenPipeError):
            self._kill("connection reset")
        except Exception as e:  # noqa: BLE001 — 读循环不能静默吞掉
            self._kill(f"reader error: {e!r}")

    def _kill(self, reason: str, graceful: bool = False) -> None:
        """连接级故障：标记死亡并给所有在途流各自一个独立结果。"""
        if self.dead:
            return
        self.dead = True
        self.death_reason = reason
        self.dead_event.set()  # 唤醒在 semaphore 上排队、永远等不到槽位的请求
        for stream in list(self._streams.values()):
            if stream.state == State.DATA_RECEIVED:
                # 已接收部分响应后连接断开：不适合重试，给单独结果
                stream.finish(State.FAILED_NON_RETRYABLE, f"partial response + {reason}")
            else:
                stream.finish(State.FAILED_RETRYABLE, reason)
        if self._writer_task:
            self._writer_task.cancel()
        with contextlib.suppress(Exception):
            if self._writer:
                self._writer.close()

    async def aclose(self) -> None:
        self._kill("client closed")
        if self._writer:
            with contextlib.suppress(Exception):
                await self._writer.wait_closed()

    @property
    def active_count(self) -> int:
        return len(self._streams)

    # ---------------- 流的收发 ---------------- #
    async def open_stream(self, req: Request, attempt: int,
                          enqueue_ts: float, cancel_event: asyncio.Event | None) -> Stream:
        """获取流槽并发出 REQUEST。连接死亡/排队期间被取消时抛对应异常。"""
        if self.dead:
            raise ConnectionError(self.death_reason or "dead connection")
        # 优先级排队等槽：高优等待者先获槽；连接死亡/调用取消立即唤醒
        loop = asyncio.get_running_loop()
        slot_fut: asyncio.Future = loop.create_future()
        waiters = self._p0_waiters if req.priority == 0 else self._p1_waiters
        waiters.append(slot_fut)
        dead_waiter = asyncio.ensure_future(self.dead_event.wait())
        cancel_waiter = None
        if cancel_event is not None:
            cancel_waiter = asyncio.ensure_future(cancel_event.wait())
        pending = {slot_fut, dead_waiter}
        if cancel_waiter is not None:
            pending.add(cancel_waiter)
        try:
            self._dispatch_slot()
            done, _ = await asyncio.wait(
                pending, return_when=asyncio.FIRST_COMPLETED
            )
            # 连接死亡优先于获槽：拿到槽的瞬间连接已死也必须走重试，
            # 否则会向死连接写帧并永久占用槽位
            if dead_waiter.done():
                raise ConnectionError(self.death_reason or "dead connection")
            if slot_fut.done():
                pass  # 获得槽位
            else:
                raise CallerCancelled()
        except BaseException:
            if not slot_fut.done():
                with contextlib.suppress(ValueError):
                    waiters.remove(slot_fut)
            elif slot_fut.exception() is None and slot_fut.result() is None:
                self._release_slot()
            for f in (dead_waiter, cancel_waiter):
                if f is not None and not f.done():
                    f.cancel()
            raise
        finally:
            if not dead_waiter.done():
                dead_waiter.cancel()
            if cancel_waiter is not None and not cancel_waiter.done():
                cancel_waiter.cancel()
        sid = -1
        try:
            if self.dead:
                raise ConnectionError(self.death_reason or "dead connection")
            if cancel_event is not None and cancel_event.is_set():
                raise CallerCancelled()
            sid = next(self._sid_counter)
            stream = Stream(sid, req, attempt, enqueue_ts)
            self._streams[sid] = stream
            frame = P.encode_json(P.T_REQUEST, sid, req.payload)
            await self._write_q.put(frame)
            stream.first_send_ts = time.perf_counter()
            stream.state = State.RUNNING
            return stream
        except Exception:
            if sid >= 0:
                self._streams.pop(sid, None)
            self._release_slot()
            raise

    def _dispatch_slot(self) -> None:
        """有空槽时按先高优后普通的顺序唤醒等待者。"""
        while self._free_slots > 0 and (self._p0_waiters or self._p1_waiters):
            # 高优队列优先；排空后再从普通队列取
            queue = self._p0_waiters if self._p0_waiters else self._p1_waiters
            fut = queue.popleft()
            if fut.done():
                continue  # 等待者已因取消/死亡离场，槽位留给下一个
            fut.set_result(None)
            self._free_slots -= 1

    def _release_slot(self) -> None:
        self._free_slots += 1
        self._dispatch_slot()

    def _release(self, stream: Stream) -> None:
        self._streams.pop(stream.stream_id, None)
        self._release_slot()

    async def send_rst(self, stream: Stream) -> None:
        stream.rst_sent = True
        if not self.dead:
            with contextlib.suppress(Exception):
                await self._write_q.put(P.encode_frame(P.T_RST, stream.stream_id))
        stream.finish(State.CANCELLED, "cancelled by caller")

    async def run_stream(self, stream: Stream,
                         cancel_event: asyncio.Event | None) -> tuple[State, bytes, str]:
        """等待流结束，处理超时与调用方取消，任何路径下都释放槽位。"""
        waiters: dict[asyncio.Future, str] = {
            asyncio.ensure_future(stream.fut): "future"
        }
        timeout_task = None
        if stream.req.timeout:
            timeout_task = asyncio.create_task(asyncio.sleep(stream.req.timeout))
            waiters[timeout_task] = "timeout"
        cancel_waiter = None
        if cancel_event is not None:
            cancel_waiter = asyncio.ensure_future(cancel_event.wait())
            waiters[cancel_waiter] = "cancel"
        try:
            done, _ = await asyncio.wait(set(waiters), return_when=asyncio.FIRST_COMPLETED)
            labels = {waiters[f] for f in done}
            if "cancel" in labels or "timeout" in labels:
                await self.send_rst(stream)
            for f in waiters:
                if not f.done():
                    f.cancel()
            # RST 已 set_result；连接故障则 fut 早已被 _kill 结算
            return await stream.fut
        finally:
            self._release(stream)


# ---------------------------------------------------------------------- #
# 句柄与连接池
# ---------------------------------------------------------------------- #
class RequestHandle:
    def __init__(self, pool: "Pool", req: Request):
        self.req = req
        self.cancel_event = asyncio.Event()
        self._task = asyncio.create_task(
            pool.execute(req, self.cancel_event), name=f"req-{req.req_id}"
        )

    def cancel(self) -> None:
        self.cancel_event.set()

    async def wait(self) -> Outcome:
        return await self._task


@dataclass
class PoolMetrics:
    connections_created: int = 0
    connections_killed: int = 0
    retries: int = 0


class Pool:
    name = "base"

    def __init__(self, host: str, port: int, total_slots: int):
        self.host, self.port = host, port
        self.total_slots = total_slots
        self.metrics = PoolMetrics()
        self._build_lock = asyncio.Lock()

    async def aclose(self) -> None:  # 子类覆盖
        pass

    async def _open(self, max_streams: int, label: str, lane: int = -1) -> MuxConnection:
        conn = MuxConnection(self.host, self.port, max_streams, label, lane)
        await conn.connect()
        self.metrics.connections_created += 1
        return conn

    async def _pick(self, req: Request) -> MuxConnection:
        raise NotImplementedError

    def _schedule_rebuild(self, conn: MuxConnection) -> None:
        """幂等触发重建；并发失败者共享同一个重建任务，避免惊群。"""
        raise NotImplementedError

    # ---------------- 请求执行（含重试边界） ---------------- #
    async def execute(self, req: Request,
                      cancel_event: asyncio.Event | None = None) -> Outcome:
        enqueue_ts = time.perf_counter()
        out = Outcome(req_id=req.req_id, state=State.QUEUED)
        attempt = 0
        last_error = ""
        while attempt < req.max_attempts:
            if cancel_event is not None and cancel_event.is_set():
                out.state = State.CANCELLED
                out.error = "cancelled while queued"
                break
            attempt += 1
            out.attempts = attempt
            backoff = self._backoff_ms(attempt)
            conn: MuxConnection | None = None
            try:
                conn = await self._pick(req)
                stream = await conn.open_stream(req, attempt, enqueue_ts, cancel_event)
            except CallerCancelled:
                out.state = State.CANCELLED
                out.error = "cancelled while queued"
                break
            except ConnectionError as e:
                last_error = str(e)
                if conn is not None:
                    self._schedule_rebuild(conn)
                if not req.retryable or attempt >= req.max_attempts:
                    out.state = State.FAILED_FINAL
                    out.error = last_error
                    break
                out.retry_wait_ms += await self._sleep_backoff(backoff, cancel_event)
                continue

            if attempt == 1:
                out.queue_ms = (stream.first_send_ts - enqueue_ts) * 1000
            try:
                state, data, error = await conn.run_stream(stream, cancel_event)
            except asyncio.CancelledError:
                raise
            self._schedule_rebuild(conn)

            if state == State.DONE:
                out.state, out.data = State.DONE, data
                break
            if state == State.CANCELLED:
                out.state, out.error, out.rst_sent = State.CANCELLED, error, stream.rst_sent
                break
            if state == State.FAILED_NON_RETRYABLE:
                # 已接收不适合重试 / 业务错误：单独结果，绝不重发
                out.state, out.data, out.error = State.FAILED_NON_RETRYABLE, data, error
                break

            # FAILED_RETRYABLE：连接级故障且本流未收到任何数据
            last_error = error
            self.metrics.retries += 1
            if not req.retryable or attempt >= req.max_attempts:
                out.state, out.error = State.FAILED_FINAL, error
                break
            out.retry_wait_ms += await self._sleep_backoff(backoff, cancel_event)
        else:
            out.state, out.error = State.FAILED_FINAL, last_error

        out.total_ms = (time.perf_counter() - enqueue_ts) * 1000
        return out

    @staticmethod
    def _backoff_ms(attempt: int) -> float:
        return min(50.0, 5.0 * 2 ** (attempt - 1))

    @staticmethod
    async def _sleep_backoff(ms: float, cancel_event: asyncio.Event | None) -> float:
        """可被取消打断的退避睡眠，返回实际睡了多久。"""
        if ms <= 0:
            return 0.0
        if cancel_event is None:
            await asyncio.sleep(ms / 1000.0)
            return ms
        try:
            await asyncio.wait_for(cancel_event.wait(), timeout=ms / 1000.0)
            return 0.0
        except asyncio.TimeoutError:
            return ms


class HighMuxPool(Pool):
    """方案 A：一条高复用连接承载全部并发槽。"""

    name = "high-mux"

    def __init__(self, host, port, total_slots: int):
        super().__init__(host, port, total_slots)
        self._conn: MuxConnection | None = None
        self._rebuild_task: asyncio.Task | None = None

    async def start(self) -> None:
        self._conn = await self._open(self.total_slots, "high")

    async def aclose(self) -> None:
        if self._conn:
            await self._conn.aclose()

    def _schedule_rebuild(self, conn: MuxConnection) -> None:
        if not conn.dead:
            return
        if self._rebuild_task is None:
            self._rebuild_task = asyncio.create_task(self._rebuild())

    async def _rebuild(self) -> None:
        try:
            async with self._build_lock:
                if self._conn is not None and not self._conn.dead:
                    return
                old = self._conn
                for attempt in range(3):
                    try:
                        self._conn = await self._open(
                            self.total_slots, "high-rebuilt")
                        break
                    except (ConnectionError, OSError):
                        if attempt == 2:
                            raise
                        await asyncio.sleep(0.02 * (attempt + 1))
                if old is not None:
                    self.metrics.connections_killed += 1
        except Exception:
            pass  # 服务端关停期间的重建失败：下一个请求会兜底建连
        finally:
            self._rebuild_task = None

    async def _pick(self, req: Request) -> MuxConnection:
        if self._conn is not None and not self._conn.dead:
            return self._conn
        if self._rebuild_task is None:
            if self._conn is not None:
                self._schedule_rebuild(self._conn)
            else:
                self._rebuild_task = asyncio.create_task(self._rebuild())
        assert self._rebuild_task is not None
        await self._rebuild_task
        return self._conn  # type: ignore[return-value]


class TieredPool(Pool):
    """方案 B：分级连接池。

    - priority 模式：按请求优先级分 lane，高优走独立窄连接，不被低优慢请求堵队头。
    - shard 模式：等宽分片，用于故障隔离实验（与 high-mux 同总槽位、无优先级差异）。
    总槽位两种模式下都等于 total_slots，保证容量公平。
    """

    name = "tiered"

    def __init__(self, host, port, total_slots: int, lanes: int = 4,
                 mode: str = "priority", tier_widths: tuple[int, ...] | None = None):
        super().__init__(host, port, total_slots)
        assert lanes >= 2
        self.mode = mode
        self.lanes = lanes
        if mode == "priority" and tier_widths:
            self.widths = tuple(tier_widths)
        elif mode == "priority":
            # 高优 lane 窄而专属（4 槽），普通流量在其余 lane 分片；总槽位守恒
            fast = min(4, max(1, total_slots // 8))
            rest = total_slots - fast
            w = max(1, rest // (lanes - 1))
            widths = [fast] + [w] * (lanes - 2)
            widths.append(total_slots - sum(widths))
            self.widths = tuple(widths)
        else:
            base = total_slots // lanes
            widths = [base] * (lanes - 1)
            widths.append(total_slots - sum(widths))
            self.widths = tuple(widths)
        self._lane_conns: list[MuxConnection | None] = [None] * lanes
        self._rebuild_tasks: dict[int, asyncio.Task] = {}
        self._rr = itertools.cycle(range(lanes))

    async def start(self) -> None:
        for i, w in enumerate(self.widths):
            self._lane_conns[i] = await self._open(w, f"tier{i}", lane=i)

    async def aclose(self) -> None:
        for c in self._lane_conns:
            if c:
                await c.aclose()

    def _lane_for(self, req: Request) -> int:
        if self.mode == "priority":
            return 0 if req.priority == 0 else 1 + (req.req_id % (self.lanes - 1))
        return next(self._rr)

    def _schedule_rebuild(self, conn: MuxConnection) -> None:
        if not conn.dead or conn.lane < 0:
            return
        lane = conn.lane
        if lane not in self._rebuild_tasks:
            self._rebuild_tasks[lane] = asyncio.create_task(self._rebuild(lane))

    async def _rebuild(self, lane: int) -> None:
        try:
            async with self._build_lock:
                cur = self._lane_conns[lane]
                if cur is not None and not cur.dead:
                    return
                for attempt in range(3):
                    try:
                        self._lane_conns[lane] = await self._open(
                            self.widths[lane], f"tier{lane}-rebuilt", lane=lane
                        )
                        break
                    except (ConnectionError, OSError):
                        if attempt == 2:
                            raise
                        await asyncio.sleep(0.02 * (attempt + 1))
                if cur is not None:
                    self.metrics.connections_killed += 1
        except Exception:
            pass  # 服务端关停期间的重建失败：下一个请求会兜底建连
        finally:
            self._rebuild_tasks.pop(lane, None)

    async def _pick(self, req: Request) -> MuxConnection:
        lane = self._lane_for(req)
        conn = self._lane_conns[lane]
        if conn is not None and not conn.dead:
            return conn
        task = self._rebuild_tasks.get(lane)
        if task is None:
            if conn is not None:
                self._schedule_rebuild(conn)
            else:
                self._rebuild_tasks[lane] = asyncio.create_task(self._rebuild(lane))
            task = self._rebuild_tasks[lane]
        await task
        alive = self._lane_conns[lane]
        assert alive is not None and not alive.dead
        return alive
