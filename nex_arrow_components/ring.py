from __future__ import annotations

import ctypes
import os
from pathlib import Path
import subprocess
import uuid

SLOT_SIZE = 16_777_216


def _setup_signatures(lib: ctypes.CDLL) -> ctypes.CDLL:
    lib.na_create.argtypes = [ctypes.c_char_p, ctypes.c_uint32]
    lib.na_create.restype = ctypes.c_void_p
    lib.na_open.argtypes = [ctypes.c_char_p]
    lib.na_open.restype = ctypes.c_void_p
    lib.na_close.argtypes = [ctypes.c_void_p]
    lib.na_close.restype = None
    lib.na_unlink.argtypes = [ctypes.c_char_p]
    lib.na_unlink.restype = ctypes.c_int
    lib.na_reserve.argtypes = [ctypes.c_void_p, ctypes.POINTER(ctypes.c_uint64), ctypes.POINTER(ctypes.c_void_p)]
    lib.na_reserve.restype = ctypes.c_int
    lib.na_commit.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_uint32]
    lib.na_commit.restype = ctypes.c_int
    lib.na_acquire.argtypes = [
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.c_uint64),
        ctypes.POINTER(ctypes.c_void_p),
        ctypes.POINTER(ctypes.c_uint32),
    ]
    lib.na_acquire.restype = ctypes.c_int
    lib.na_release.argtypes = [ctypes.c_void_p, ctypes.c_uint64]
    lib.na_release.restype = ctypes.c_int
    lib.na_publish.argtypes = [ctypes.c_void_p, ctypes.c_void_p, ctypes.c_uint32]
    lib.na_publish.restype = ctypes.c_int
    lib.na_capacity.argtypes = [ctypes.c_void_p]
    lib.na_capacity.restype = ctypes.c_uint32
    lib.na_slot_size.argtypes = [ctypes.c_void_p]
    lib.na_slot_size.restype = ctypes.c_uint32
    return lib


def _compile_so(c_source: Path, output_so: Path) -> None:
    output_so.parent.mkdir(parents=True, exist_ok=True)
    cc_bin = os.environ.get("CC", "cc")
    cmd = [
        cc_bin,
        "-std=c11",
        "-D_POSIX_C_SOURCE=200809L",
        "-O3",
        "-fPIC",
        "-shared",
        f"-I{c_source.parent}",
        str(c_source),
        "-o",
        str(output_so),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(f"Failed to compile nex_arrow C11 core: {res.stderr}")


def _is_stale(target_so: Path, sources: list[Path]) -> bool:
    if not target_so.is_file():
        return True
    target_mtime = target_so.stat().st_mtime
    for s in sources:
        if s.is_file() and s.stat().st_mtime > target_mtime:
            return True
    return False


def _library() -> ctypes.CDLL:
    path = os.environ.get("NEX_ARROW_LIB")
    if path and Path(path).is_file():
        return _setup_signatures(ctypes.CDLL(str(Path(path).resolve())))

    comp_dir = Path(__file__).resolve().parent
    in_tree = comp_dir / "libnex_arrow.so"
    c_source = comp_dir / "ring.c"
    h_header = comp_dir / "ring.h"
    sources = [c_source, h_header]

    if in_tree.is_file() and not _is_stale(in_tree, sources):
        try:
            return _setup_signatures(ctypes.CDLL(str(in_tree)))
        except OSError:
            pass

    try:
        _compile_so(c_source, in_tree)
        return _setup_signatures(ctypes.CDLL(str(in_tree)))
    except (OSError, RuntimeError):
        pass

    cache_dir = Path.home() / ".cache" / "nex_arrow"
    cached_so = cache_dir / "libnex_arrow.so"
    if _is_stale(cached_so, sources):
        _compile_so(c_source, cached_so)

    return _setup_signatures(ctypes.CDLL(str(cached_so)))


class WriteLease:
    def __init__(self, ring: "Ring", token: int, address: int):
        self._ring = ring
        self.token = token
        self.address = address
        self._done = False
        self.buffer = memoryview((ctypes.c_ubyte * SLOT_SIZE).from_address(address)).cast("B")

    def commit(self, length: int) -> None:
        if self._done or length < 0 or length > SLOT_SIZE:
            raise ValueError("invalid or already completed write lease")
        if self._ring._lib.na_commit(self._ring._handle, self.token, length) != 1:
            raise RuntimeError("native ring commit failed")
        self._done = True

    def abort(self) -> None:
        if not self._done:
            self.commit(0)

    def __enter__(self) -> "WriteLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if not self._done:
            self.abort()


class ReadLease:
    def __init__(self, ring: "Ring", token: int, address: int, length: int):
        self._ring = ring
        self.token = token
        self.address = address
        self.length = length
        self._released = False
        self.buffer = memoryview((ctypes.c_ubyte * length).from_address(address)).cast("B")

    def release(self) -> None:
        if self._released:
            raise RuntimeError("read lease already released")
        if self._ring._lib.na_release(self._ring._handle, self.token) != 1:
            raise RuntimeError("native ring release failed")
        self._released = True

    def __enter__(self) -> "ReadLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if not self._released:
            self.release()


class Ring:
    def __init__(self, handle: int, name: str, owner: bool):
        self._lib = _library()
        self._handle = ctypes.c_void_p(handle)
        self.name = name
        self.owner = owner
        self.capacity = int(self._lib.na_capacity(self._handle))
        self.slot_size = int(self._lib.na_slot_size(self._handle))
        if self.capacity < 2 or self.slot_size != SLOT_SIZE:
            self.close()
            raise RuntimeError(
                f"invalid shared ring layout: expected slot size {SLOT_SIZE}, got {self.slot_size}"
            )

    @classmethod
    def create(cls, name: str | None = None, capacity: int = 8) -> "Ring":
        lib = _library()
        shm_name = name or "/nex_arrow_" + str(os.getpid()) + "_" + uuid.uuid4().hex
        handle = lib.na_create(shm_name.encode(), capacity)
        if not handle:
            raise OSError("unable to create POSIX shared-memory ring")
        return cls(handle, shm_name, True)

    @classmethod
    def open(cls, name: str) -> "Ring":
        lib = _library()
        handle = lib.na_open(name.encode())
        if not handle:
            raise OSError("unable to open POSIX shared-memory ring")
        return cls(handle, name, False)

    def reserve(self) -> WriteLease | None:
        token = ctypes.c_uint64()
        address = ctypes.c_void_p()
        status = self._lib.na_reserve(self._handle, ctypes.byref(token), ctypes.byref(address))
        if status == 0:
            return None
        if status != 1:
            raise RuntimeError("native reserve failed")
        return WriteLease(self, token.value, address.value)

    def publish(self, payload: bytes | bytearray | memoryview) -> bool:
        view = memoryview(payload).cast("B")
        if len(view) > SLOT_SIZE:
            raise ValueError(f"payload exceeds fixed {SLOT_SIZE} bytes slot")
        source = (ctypes.c_ubyte * len(view)).from_buffer_copy(view)
        status = self._lib.na_publish(self._handle, source, len(view))
        if status < 0:
            raise RuntimeError("native publish failed")
        return status == 1

    def acquire(self) -> ReadLease | None:
        token = ctypes.c_uint64()
        address = ctypes.c_void_p()
        length = ctypes.c_uint32()
        status = self._lib.na_acquire(
            self._handle, ctypes.byref(token), ctypes.byref(address), ctypes.byref(length)
        )
        if status == 0:
            return None
        if status != 1:
            raise RuntimeError("native acquire failed")
        if length.value > SLOT_SIZE:
            self._lib.na_release(self._handle, token.value)
            raise RuntimeError("corrupt ring cell length")
        return ReadLease(self, token.value, address.value, length.value)

    def close(self) -> None:
        if getattr(self, "_handle", None):
            self._lib.na_close(self._handle)
            self._handle = None

    @staticmethod
    def unlink(name: str) -> None:
        if _library().na_unlink(name.encode()) != 0:
            raise OSError("unable to unlink shared-memory ring")

    def __enter__(self) -> "Ring":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()