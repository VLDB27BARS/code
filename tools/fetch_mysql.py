#!/usr/bin/env python3
"""Fetch pinned local-test dependencies into runtime/ (Linux x86_64 Ubuntu)."""
import hashlib
from pathlib import Path
import platform
import subprocess
import sys
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
DEST = ROOT / "runtime/dependencies"
PACKAGES = [
    ("mysql-8.4.7.tar.xz",
     "https://downloads.mysql.com/archives/get/p/23/file/mysql-8.4.7-linux-glibc2.28-x86_64-minimal.tar.xz",
     "543ec7d310c4f0786344d243663e5db9e985b03e741ee935370ab08b3274f05a"),
    ("libaio1.deb",
     "https://archive.ubuntu.com/ubuntu/pool/main/liba/libaio/libaio1_0.3.112-13build1_amd64.deb",
     "2dcfe0b49d7cccfbf1bd6a3f627cf44bea9f51fb32f7e0e552a0df75698e0d27"),
]


def main():
    if platform.system() != "Linux" or platform.machine() != "x86_64":
        raise RuntimeError("This helper targets Linux x86_64; configure your own MySQL 8.4 prefix")
    DEST.mkdir(parents=True, exist_ok=True)
    for name, url, expected in PACKAGES:
        path = DEST / name
        if not path.exists():
            partial = path.with_suffix(path.suffix + ".download")
            print("Downloading " + name, flush=True)
            request = urllib.request.Request(url, headers={"User-Agent":"HRKV-local-tests/1"})
            with urllib.request.urlopen(request, timeout=60) as response, partial.open("wb") as f:
                while True:
                    block = response.read(1024*1024)
                    if not block: break
                    f.write(block)
            if digest(partial) != expected:
                raise RuntimeError("Download checksum mismatch: " + name)
            partial.replace(path)
        if digest(path) != expected:
            raise RuntimeError("Cached archive checksum mismatch: " + name)
    mysql = DEST / "mysql-8.4.7-linux-glibc2.28-x86_64-minimal"
    if not (mysql / "bin/mysqld").is_file():
        subprocess.run(["tar","-xf",str(DEST/"mysql-8.4.7.tar.xz"),"-C",str(DEST)],check=True)
    if not (DEST / "libaio/usr/lib/x86_64-linux-gnu/libaio.so.1").is_file():
        subprocess.run(["dpkg-deb","-x",str(DEST/"libaio1.deb"),str(DEST/"libaio")],check=True)
    print("Verified MySQL 8.4.7 and libaio; prefix: " + str(mysql))


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for block in iter(lambda:f.read(1024*1024),b""): h.update(block)
    return h.hexdigest()


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, subprocess.CalledProcessError) as e:
        print(str(e),file=sys.stderr)
        sys.exit(1)
