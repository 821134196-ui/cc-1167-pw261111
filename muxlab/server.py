"""可注入故障的本地多路复用后端。

注入能力（全部由请求 JSON 或 ServerConfig 驱动，便于复现）：
- late_ms:     响应整体迟到，先挂住再返回
- chunks:      响应拆成多个 DATA 片段
- reorder:     片段乱序发出（客户端按 stream_id 重组，乱序发生在线路上）
- delay_step:  相邻片段之间插入停顿，制造队头阻塞
- kill_conn_at: 第 N 个到达该连接的请求触发连接销毁（reset 硬关闭 / garbage 坏帧）
- RST:         客户端取消的请求，服务端中止其处理，同连接其他流不受影响

服务端也按 stream_id 跟踪流，因此迟到/乱序响应天然可以交错在同一连接上。
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import random
from dataclasses import dataclass, field

from . import protocol as P


@dataclass
class ServerConfig:
    # 目标连接上，本连接累计创建到第 N 个流时触发连接销毁；0 表示不注入。
    # 计数是“每条连接各自”的流序号，与连接池的分片方式无关。
    kill_conn_at: int = 0
    # reset = 直接关闭 TCP（客户端读到 EOF/RST）；garbage = 写入无法解析的字节
    kill_mode: str = "reset"
    # garbage 模式下写完坏帧后保留 socket 的毫秒数，
    # 让在途 DATA 先到达客户端（模拟“已接收部分响应后才发现协议错误”）
    kill_soak_ms: float = 60.0
    # garbage_after_data：先放在途 DATA 落地、延迟 kill_soak_ms 再写坏帧，
    # 用于构造“已接收部分响应、不适合重试”的请求
    garbage_after_data: bool = False
    # 只销毁第一个承载流量的连接（模拟单条脏连接），False 则每条连接都会被注入
    kill_first_conn_only: bool = True


@dataclass
class ServerStats:
    connections: int = 0
    requests: int = 0
    rst_received: int = 0
    killed_connections: int = 0
    garbage_bytes_sent: int = 0
    active_streams_max: int = 0
    _active: int = 0
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def enter_stream(self) -> None:
        async with self._lock:
            self._active += 1
            self.active_streams_max = max(self.active_streams_max, self._active)

    async def leave_stream(self) -> None:
        async with self._lock:
            self._active -= 1


class MuxServer:
    def __init__(self, config: ServerConfig | None = None, seed: int = 7):
        self.config = config or ServerConfig()
        self.stats = ServerStats()
        self._server = None
        self._rng = random.Random(seed)
        self._target_selected = False  # 惰性指定：第一个承载流量的连接即目标

    async def start(self) -> tuple[str, int]:
        self._server = await asyncio.start_server(self._handle, "127.0.0.1", 0)
        addr = self._server.sockets[0].getsockname()
        return addr[0], addr[1]

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    # ------------------------------------------------------------------ #
    async def _handle(self, reader, writer):
        self.stats.connections += 1
        write_lock = asyncio.Lock()
        streams: dict[int, asyncio.Task] = {}
        killed = {"done": False}
        is_target = False
        conn_stream_seq = 0

        async def send(ftype: int, sid: int, payload: bytes = b"") -> None:
            # 本地实验负载、帧都很小：只 write 不 drain。
            # drain 在对端停止读取（如已发现协议错误）时会背压挂起整个事件循环，
            # 真实网关也通常用发送队列+非阻塞写，由流控窗口而不是 drain 限速。
            async with write_lock:
                if writer.is_closing():
                    raise ConnectionResetError("connection closing")
                writer.write(P.encode_frame(ftype, sid, payload))

        async def send_json(ftype: int, sid: int, obj: dict) -> None:
            await send(ftype, sid, json.dumps(obj, separators=(",", ":")).encode())

        kill_task: asyncio.Task | None = None

        def kill_connection(reason: str) -> None:
            """协议错误路径：销毁整条连接，存活流随之失败。"""
            nonlocal kill_task
            if killed["done"]:
                return
            killed["done"] = True
            self.stats.killed_connections += 1
            if self.config.kill_mode == "garbage":
                async def soak_then_close() -> None:
                    # 确定性构造“DATA 已接收、END 未到达”的不可重试窗口：
                    # 1) 等一小段时间让流任务自然发出首批片段；
                    # 2) 给每个仍在途的流确定地补一帧注入 DATA —— 不能只依赖流任务，
                    #    killed 置位后它们可能自行 return，导致部分流一帧未收；
                    # 3) 再等 kill_soak_ms 让更多自然片段到达，最后写坏帧。
                    # 坏帧 23 字节只 write 不 drain：对端读到坏帧即停读，
                    # drain 会因 TCP 接收窗口关闭而永久阻塞事件循环。
                    if self.config.garbage_after_data:
                        await asyncio.sleep(self.config.kill_soak_ms / 1000.0)
                        for sid_alive in list(streams.keys()):
                            with contextlib.suppress(Exception):
                                await send(P.T_DATA, sid_alive,
                                           b"injected-partial")
                        await asyncio.sleep(0.02)
                    if not writer.is_closing():
                        writer.write(b"\xff\xff\xff  not-a-frame")
                        self.stats.garbage_bytes_sent += 23
                    await asyncio.sleep(0.02)
                    for t in streams.values():
                        t.cancel()
                    writer.close()

                kill_task = asyncio.create_task(soak_then_close())
            else:
                for t in streams.values():
                    t.cancel()
                writer.close()

        try:
            while True:
                ftype, sid, payload = await P.read_frame(reader)

                if ftype == P.T_RST:
                    self.stats.rst_received += 1
                    task = streams.pop(sid, None)
                    if task is not None:
                        task.cancel()
                    continue

                if ftype != P.T_REQUEST:
                    # 服务端不接受 DATA/END/GOAWAY，视作协议错误
                    raise P.ProtocolError(f"server got frame type {ftype}")

                self.stats.requests += 1
                # 惰性确定目标连接；kill 序号按“每条连接各自”的流计数
                if self.config.kill_conn_at and not self._target_selected:
                    self._target_selected = True
                    is_target = True
                if not self.config.kill_first_conn_only:
                    is_target = True
                conn_stream_seq += 1
                if self.config.kill_conn_at and is_target and \
                        conn_stream_seq == self.config.kill_conn_at:
                    kill_connection(
                        f"injected at local stream #{conn_stream_seq}"
                    )
                    # 不能立即 return：soak 还要等在途 DATA 落地后写坏帧。
                    # 继续排空客户端帧（RST 正常处理；新请求直接拒绝），
                    # 直到 kill_task 完成再走 finally 收尾。
                    continue

                if killed["done"]:
                    # 连接已进入隔离流程：只排空帧，不再创建新流
                    continue
                req = json.loads(payload)
                task = asyncio.create_task(
                    self._stream_worker(req, sid, send, send_json, killed)
                )
                streams[sid] = task
                task.add_done_callback(lambda t, s=sid: streams.pop(s, None))
                await self.stats.enter_stream()
        except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
            pass
        except P.ProtocolError:
            # 客户端发来坏帧：按约定隔离整条连接
            if not killed["done"]:
                self.stats.killed_connections += 1
                killed["done"] = True
                writer.close()
        except Exception:
            if not killed["done"]:
                writer.close()
        finally:
            # garbage 注入路径必须等 soak 任务把坏帧写出，否则 writer 提前关闭、
            # 客户端只会看到干净 EOF，无法触发协议错误隔离
            if kill_task is not None:
                with contextlib.suppress(Exception):
                    await kill_task
            for t in list(streams.values()):
                t.cancel()
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass

    # ------------------------------------------------------------------ #
    async def _stream_worker(self, req: dict, sid: int, send, send_json, killed):
        chunks = int(req.get("chunks", 1))
        chunks = max(1, min(chunks, 32))
        total = int(req.get("bytes", 64))
        total = max(1, min(total, P.MAX_PAYLOAD // 2))
        service_ms = float(req.get("service_ms", 10))
        late_ms = float(req.get("late_ms", 0))
        delay_step_ms = float(req.get("delay_step", 0))
        reorder = bool(req.get("reorder", False))
        # 服务端把每个片段做成可识别内容，客户端可校验完整性
        base = (f"sid{sid}|".encode() * ((total // 5) + 1))[:total]
        piece = max(1, len(base) // chunks)
        parts = [base[i : i + piece] for i in range(0, len(base), piece)]
        try:
            if late_ms:
                await asyncio.sleep(late_ms / 1000.0)
            else:
                await asyncio.sleep(service_ms / 1000.0)

            order = list(range(len(parts)))
            if reorder and len(order) > 1:
                self._rng.shuffle(order)
            for idx in order:
                if killed["done"]:
                    return
                await send(P.T_DATA, sid, parts[idx])
                if delay_step_ms:
                    await asyncio.sleep(delay_step_ms / 1000.0)
            await send_json(P.T_END, sid, {"status": "ok", "chunks": len(parts)})
        except asyncio.CancelledError:
            # 客户端 RST 或连接被销毁：安静退出，不写任何帧
            raise
        except (ConnectionResetError, BrokenPipeError):
            return
        finally:
            await self.stats.leave_stream()
