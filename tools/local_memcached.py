"""Locate Memcached for the owned local cluster."""
from pathlib import Path
import shutil

ROOT = Path(__file__).resolve().parents[1]
BUNDLED = ROOT / "runtime/dependencies/memcached/usr/bin/memcached"


def binary():
    found = BUNDLED if BUNDLED.is_file() else shutil.which("memcached")
    if not found:
        raise RuntimeError("Install Memcached before starting the local cluster")
    return Path(found).resolve()
