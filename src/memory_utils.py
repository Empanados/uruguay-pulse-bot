import ctypes
import gc
import sys
import threading
from typing import Any, Optional

_LIBC: Optional[Any] = None
_LIBC_INITIALIZED = False
_LIBC_LOCK = threading.Lock()


def _get_linux_libc() -> Optional[Any]:
    global _LIBC, _LIBC_INITIALIZED
    if _LIBC_INITIALIZED:
        return _LIBC
    with _LIBC_LOCK:
        if _LIBC_INITIALIZED:
            return _LIBC
        libc_found: Optional[Any] = None
        if sys.platform == "linux":
            try:
                libc = ctypes.CDLL("libc.so.6")
                if hasattr(libc, "malloc_trim"):
                    libc.malloc_trim.argtypes = [ctypes.c_size_t]
                    libc.malloc_trim.restype = ctypes.c_int
                    libc_found = libc
            except Exception:
                libc_found = None
        _LIBC = libc_found
        _LIBC_INITIALIZED = True
        return _LIBC


def release_unused_memory() -> None:
    """Запускает сборку мусора Python и на Linux возвращает свободные страницы heap в ОС."""
    gc.collect()
    libc = _get_linux_libc()
    if libc is not None:
        try:
            libc.malloc_trim(0)
        except Exception:
            pass
