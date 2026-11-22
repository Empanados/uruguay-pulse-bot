import json
import os
from pathlib import Path
import tempfile
from typing import Any, Dict


def atomic_write_text(path: Path, text: str, mode: int = 0o600) -> None:
    """Атомарно записывает UTF-8 текст во временный файл и заменяет целевой файл."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(path.parent),
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    tmp_path = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        try:
            os.chmod(tmp_path, mode)
        except OSError:
            pass
        os.replace(tmp_path, path)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise


def atomic_write_json(
    path: Path,
    payload: Dict[str, Any],
    mode: int = 0o600,
    *,
    compact: bool = False,
) -> None:
    """Атомарно сериализует словарь в JSON."""
    if compact:
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    else:
        raw = json.dumps(payload, ensure_ascii=False, indent=2)
    atomic_write_text(path, raw, mode=mode)
