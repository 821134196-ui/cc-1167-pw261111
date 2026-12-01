"""长度前缀分帧协议（TCP 之上的极简多路复用协议）。

帧布局（大端）：
    1 字节  frame type
    4 字节  stream_id（同一连接内唯一，响应按此编号匹配请求）
    4 字节  payload length
    N 字节  payload

帧类型：
    REQUEST = 1  客户端 -> 服务端，payload 为 JSON 请求元数据
    DATA    = 2  服务端 -> 客户端，响应数据片段
    END     = 3  服务端 -> 客户端，流正常结束，payload 为 JSON 状态
    RST     = 4  双向，取消/重置流（不影响同连接其他流）
    GOAWAY  = 5  服务端 -> 客户端，连接优雅下线
未知帧类型、超长 payload、未知 stream_id 均视为协议错误。
"""

from __future__ import annotations

import json
import struct

HEADER = struct.Struct("!BII")
HEADER_SIZE = HEADER.size
MAX_PAYLOAD = 1 << 20  # 1 MiB

T_REQUEST = 1
T_DATA = 2
T_END = 3
T_RST = 4
T_GOAWAY = 5
KNOWN_TYPES = frozenset({T_REQUEST, T_DATA, T_END, T_RST, T_GOAWAY})


class ProtocolError(Exception):
    """线上字节违反协议（坏帧、未知类型、未知流等），必须隔离整条连接。"""


def encode_frame(ftype: int, stream_id: int, payload: bytes = b"") -> bytes:
    if len(payload) > MAX_PAYLOAD:
        raise ProtocolError(f"payload too large: {len(payload)} > {MAX_PAYLOAD}")
    return HEADER.pack(ftype, stream_id, len(payload)) + payload


def encode_json(ftype: int, stream_id: int, obj: dict) -> bytes:
    return encode_frame(ftype, stream_id, json.dumps(obj, separators=(",", ":")).encode())


async def read_frame(reader) -> tuple[int, int, bytes]:
    """从 asyncio StreamReader 读取一帧。

    干净 EOF 抛 asyncio.IncompleteReadError；坏帧抛 ProtocolError。
    """
    import asyncio

    try:
        raw = await reader.readexactly(HEADER_SIZE)
    except asyncio.IncompleteReadError:
        raise
    ftype, stream_id, length = HEADER.unpack(raw)
    if ftype not in KNOWN_TYPES:
        raise ProtocolError(f"unknown frame type={ftype} stream={stream_id}")
    if length > MAX_PAYLOAD:
        raise ProtocolError(f"frame too long: {length} stream={stream_id}")
    if length:
        try:
            payload = await reader.readexactly(length)
        except asyncio.IncompleteReadError as e:
            raise ProtocolError(f"truncated frame stream={stream_id}") from e
    else:
        payload = b""
    return ftype, stream_id, payload
