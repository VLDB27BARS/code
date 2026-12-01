#!/usr/bin/env python3
"""Workspace-owned MySQL 8.4 instance; persistent data, no global service changes."""
import argparse
import json
import os
from pathlib import Path
import secrets
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[1]
BASE = ROOT / "runtime/local-mysql"
MYSQL = ROOT / "runtime/dependencies/mysql-8.4.7-linux-glibc2.28-x86_64-minimal"


def environment():
    env = os.environ.copy()
    paths = [MYSQL / "lib", ROOT / "runtime/dependencies/libaio/usr/lib/x86_64-linux-gnu"]
    env["LD_LIBRARY_PATH"] = ":".join(map(str, paths)) + ":" + env.get("LD_LIBRARY_PATH", "")
    return env


def client(sql, database=False, app=False, xml=False):
    args = [str(MYSQL / "bin/mysql"), "--no-defaults", "--protocol=SOCKET",
            f"--socket={BASE / 'mysql.sock'}", "--batch", "--skip-column-names"]
    env = environment()
    if app:
        cred = json.loads((BASE / "credentials.json").read_text())
        args.append(f"--user={cred['username']}")
        env["MYSQL_PWD"] = cred["password"]
    else:
        args.append("--user=root")
        if (BASE / "credentials.json").is_file():
            admin = json.loads((BASE / "credentials.json").read_text()).get("admin_password")
            if admin:
                env["MYSQL_PWD"] = admin
    if database:
        args.append("hrkv")
    if xml:
        args.append("--xml")
    return subprocess.run(args, input=sql, text=True, capture_output=True, env=env)


def private_json(path, value):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(value, f, indent=2)
        f.write("\n")


def start():
    if not (BASE / "owned-by-HRKV").is_file():
        raise RuntimeError("Run init first; refusing an unowned directory")
    if client("SELECT 1").returncode == 0:
        return
    log = open(BASE / "launch.log", "a")
    result = subprocess.run([str(MYSQL / "bin/mysqld"), "--no-defaults", "--daemonize",
        f"--basedir={MYSQL}", f"--datadir={BASE / 'data'}",
        f"--socket={BASE / 'mysql.sock'}", f"--pid-file={BASE / 'mysql.pid'}",
        f"--log-error={BASE / 'mysql.log'}", "--bind-address=127.0.0.1", "--port=13306",
        "--mysqlx=OFF", "--innodb-flush-log-at-trx-commit=1", "--sync-binlog=1",
        "--transaction-isolation=READ-COMMITTED", "--skip-name-resolve"],
        stdout=log, stderr=log, env=environment(), timeout=45)
    log.close()
    if result.returncode:
        raise RuntimeError("MySQL launch failed; inspect runtime/local-mysql/launch.log")
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        if client("SELECT 1").returncode == 0:
            return
        time.sleep(0.2)
    raise RuntimeError("MySQL did not start; inspect runtime/local-mysql/mysql.log")


def init():
    if BASE.exists():
        raise RuntimeError("Instance directory already exists; use start (never overwritten)")
    BASE.mkdir(parents=True, mode=0o700)
    (BASE / "owned-by-HRKV").write_text("local MySQL 8.4 instance\n")
    result = subprocess.run([str(MYSQL / "bin/mysqld"), "--no-defaults",
        "--initialize-insecure", f"--basedir={MYSQL}", f"--datadir={BASE / 'data'}"],
        capture_output=True, text=True, env=environment())
    (BASE / "initialize.log").write_text(result.stderr)
    if result.returncode:
        raise RuntimeError("Initialization failed; inspect initialize.log")
    bootstrap()


def bootstrap():
    if (BASE / "credentials.json").exists():
        raise RuntimeError("Credentials already exist; use start")
    start()
    cred = {"username": "hrkv_kv_app", "password": secrets.token_hex(24)}
    # Only generated hex is interpolated. Object SQL always uses prepared binds.
    result = client("CREATE DATABASE hrkv CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;\n"
        f"CREATE USER 'hrkv_kv_app'@'127.0.0.1' IDENTIFIED BY '{cred['password']}';\n"
        f"CREATE USER 'hrkv_kv_app'@'localhost' IDENTIFIED BY '{cred['password']}';\n"
        "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, REFERENCES ON hrkv.* TO 'hrkv_kv_app'@'127.0.0.1';\n"
        "GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, ALTER, REFERENCES ON hrkv.* TO 'hrkv_kv_app'@'localhost';\n")
    if result.returncode:
        raise RuntimeError("Database/user bootstrap failed; no credentials printed")
    private_json(BASE / "credentials.json", cred)
    config = json.loads((ROOT / "configs/local.json").read_text())
    config["mysql"]["port"] = 13306
    private_json(BASE / "config.json", config)
    secure_root()


def secure_root():
    cred = json.loads((BASE / "credentials.json").read_text())
    if cred.get("admin_password"):
        return
    password = secrets.token_hex(24)
    cred["admin_password"] = password
    backup = BASE / "credentials.pending.json"
    private_json(backup, cred)
    result = client(f"ALTER USER 'root'@'localhost' IDENTIFIED BY '{password}'")
    if result.returncode:
        raise RuntimeError("Root credential setup failed; inspect the private pending credential file")
    backup.replace(BASE / "credentials.json")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["init", "bootstrap", "secure-root", "start", "stop", "status", "run"])
    parser.add_argument("args", nargs=argparse.REMAINDER)
    args = parser.parse_args()
    if args.command == "init":
        init()
    elif args.command == "bootstrap":
        bootstrap()
    elif args.command == "secure-root":
        secure_root()
    elif args.command == "start":
        start()
    elif args.command == "stop":
        if not (BASE / "owned-by-HRKV").is_file():
            raise RuntimeError("Refusing an unowned instance")
        result = client("SHUTDOWN")
        if result.returncode:
            raise RuntimeError("Shutdown failed; instance may already be stopped")
        deadline = time.monotonic() + 30
        while (BASE / "mysql.pid").exists() and time.monotonic() < deadline:
            time.sleep(0.2)
        if (BASE / "mysql.pid").exists():
            raise RuntimeError("Shutdown still pending")
    elif args.command == "status":
        if client("SELECT 1").returncode:
            print(json.dumps({"running": False}))
            return
    elif args.command == "run":
        command = args.args[1:] if args.args[:1] == ["--"] else args.args
        if not command:
            parser.error("run requires a command after --")
        cred = json.loads((BASE / "credentials.json").read_text())
        env = environment()
        env["HRKV_MYSQL_USER"] = cred["username"]
        env["HRKV_MYSQL_PASSWORD"] = cred["password"]
        sys.exit(subprocess.call(command, env=env))
    print(json.dumps({"command": args.command, "instance": str(BASE), "port": 13306,
                      "persistent_data": str(BASE / "data")}))


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, OSError, ValueError) as e:
        print(str(e), file=sys.stderr)
        sys.exit(1)
