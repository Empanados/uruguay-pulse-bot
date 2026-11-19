import ctypes
import gc
import sys
from typing import Any, Optional

_LIBC: Optional[Any] = None
_LIBC_INITIALIZED = False


def _get_linux_libc() -> Optional[Any]:
    global _LIBC, _LIBC_INITIALIZED
    if _LIBC_INITIALIZED:
        return _LIBC
    _LIBC_INITIALIZED = True
    if sys.platform != "linux":
        return None
    try:
        libc = ctypes.CDLL("libc.so.6")
        if hasattr(libc, "malloc_trim"):
            libc.malloc_trim.argtypes = [ctypes.c_size_t]
            libc.malloc_trim.restype = ctypes.c_int
            _LIBC = libc
    except Exception:
        _LIBC = None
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
