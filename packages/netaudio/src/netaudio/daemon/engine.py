from __future__ import annotations

import asyncio
import atexit
import ctypes
import itertools
import json
import logging
import os
import subprocess
import sys
import threading
from collections.abc import AsyncIterator
from pathlib import Path

logger = logging.getLogger("netaudio")

MESSAGE_CAPACITY = 1024
REPLY_HEAD = 0
REPLY_BODY = 1
REPLY_FINISHED = 2
REPLY_FAILED = 3
STATUS_OK = 0

_RECEIVER = ctypes.CFUNCTYPE(
    None,
    ctypes.c_void_p,
    ctypes.c_int,
    ctypes.c_uint16,
    ctypes.POINTER(ctypes.c_uint8),
    ctypes.c_size_t,
)

_exchanges: dict[int, Exchange] = {}
_exchanges_lock = threading.Lock()
_identifiers = itertools.count(1)
_library: ctypes.CDLL | None = None
_running = False
_start_lock = threading.Lock()


class EngineFailure(RuntimeError):
    pass


class Exchange:
    def __init__(self) -> None:
        self.context = next(_identifiers)
        self.loop = asyncio.get_running_loop()
        self.replies: asyncio.Queue[tuple[int, int, bytes]] = asyncio.Queue()
        self.request = 0

    async def head(self) -> tuple[int, dict[str, str]]:
        reply, status, data = await self.replies.get()
        if reply != REPLY_HEAD:
            raise EngineFailure(data.decode(errors="replace") or "the engine did not answer")
        headers: dict[str, str] = {}
        for line in data.decode("iso-8859-1").splitlines():
            name, separator, value = line.partition(":")
            if separator:
                headers[name.strip().lower()] = value.strip()
        return status, headers

    async def chunks(self) -> AsyncIterator[bytes]:
        while True:
            reply, _, data = await self.replies.get()
            if reply == REPLY_BODY:
                yield data
            elif reply == REPLY_FINISHED:
                return
            else:
                raise EngineFailure(data.decode(errors="replace") or "the engine stopped answering")

    async def body(self) -> bytes:
        return b"".join([chunk async for chunk in self.chunks()])

    def cancel(self) -> None:
        if _library is not None and self.request:
            _library.netaudio_engine_cancel(self.request)


@_RECEIVER
def _receive(context, reply, status, data, length) -> None:
    payload = ctypes.string_at(data, length) if length else b""
    with _exchanges_lock:
        exchange = _exchanges.get(context) if reply in (REPLY_HEAD, REPLY_BODY) else _exchanges.pop(context, None)
    if exchange is None:
        return
    try:
        exchange.loop.call_soon_threadsafe(exchange.replies.put_nowait, (reply, status, payload))
    except RuntimeError as exception:
        logger.debug(f"Engine reply arrived after its command ended: {exception}")


def executable() -> Path:
    name = "netaudio-daemon.exe" if sys.platform == "win32" else "netaudio-daemon"
    return Path(__file__).resolve().parents[1] / "bin" / name


def library_path() -> Path:
    if sys.platform == "darwin":
        name = "libnetaudio_engine.dylib"
    elif sys.platform == "win32":
        name = "netaudio_engine.dll"
    else:
        name = "libnetaudio_engine.so"
    return Path(__file__).resolve().parents[1] / "bin" / name


def describe_transport() -> dict:
    path = executable()
    if not path.is_file():
        raise EngineFailure("the native engine is missing; rebuild or reinstall NetAudio")

    completed = subprocess.run([str(path), "--describe-transport"], capture_output=True, text=True)
    if completed.returncode != 0:
        raise EngineFailure(completed.stderr.strip().removeprefix("Error: "))

    return json.loads(completed.stdout)


def log_level() -> str:
    level = logging.getLevelName(logging.getLogger().getEffectiveLevel()).lower()
    return {"warning": "warn", "critical": "error", "notset": "trace"}.get(level, level)


def running() -> bool:
    return _running


def _load() -> ctypes.CDLL:
    path = library_path()
    if not path.is_file():
        raise EngineFailure("the native engine is missing; rebuild or reinstall NetAudio")
    library = ctypes.CDLL(str(path))
    library.netaudio_engine_start_configured.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_size_t,
    ]
    library.netaudio_engine_start_configured.restype = ctypes.c_int
    library.netaudio_engine_stop.argtypes = []
    library.netaudio_engine_stop.restype = None
    library.netaudio_engine_request.argtypes = [
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_size_t,
        ctypes.c_void_p,
        _RECEIVER,
    ]
    library.netaudio_engine_request.restype = ctypes.c_uint64
    library.netaudio_engine_cancel.argtypes = [ctypes.c_uint64]
    library.netaudio_engine_cancel.restype = None
    return library


def _argument(value: str | None) -> bytes | None:
    return value.encode() if value else None


def start() -> None:
    global _library, _running

    with _start_lock:
        if _running:
            return

        from netaudio.common.app_config import settings

        library = _library or _load()
        os.environ.setdefault("RUST_LOG", log_level())
        message = ctypes.create_string_buffer(MESSAGE_CAPACITY)
        status = library.netaudio_engine_start_configured(
            _argument(os.environ.get("NETAUDIO_CONFIG")),
            _argument(os.environ.get("NETAUDIO_PROFILE")),
            _argument(settings.interface),
            message,
            len(message),
        )
        if status != STATUS_OK:
            raise EngineFailure(message.value.decode(errors="replace") or "the native engine did not start")

        _library = library
        _running = True
        atexit.register(stop)


def stop() -> None:
    global _running

    with _start_lock:
        if not _running or _library is None:
            return
        _running = False
        _library.netaudio_engine_stop()


def open_exchange(method: str, target: str, headers: dict[str, str], body: bytes) -> Exchange:
    if not _running or _library is None:
        raise EngineFailure("the native engine is not running")

    exchange = Exchange()
    with _exchanges_lock:
        _exchanges[exchange.context] = exchange
    exchange.request = _library.netaudio_engine_request(
        method.encode(),
        target.encode(),
        "".join(f"{name}: {value}\n" for name, value in sorted(headers.items())).encode(),
        body,
        len(body),
        exchange.context,
        _receive,
    )
    if not exchange.request:
        with _exchanges_lock:
            _exchanges.pop(exchange.context, None)
        raise EngineFailure("the native engine is not running")
    return exchange
