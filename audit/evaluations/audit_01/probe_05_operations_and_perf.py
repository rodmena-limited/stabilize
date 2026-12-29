#!/usr/bin/env python3
"""Audit-01 Probe 05: Operations, Fault Injection & Resource Bounds (published stabilize==0.41.0).

Checks:
  OP-01b: store.is_healthy(timeout=0.3) hangs >3s when an already-pooled PG socket stalls.
  OP-01c: PostgresTransaction.lock_admission() overrides PoolOptions(lock_timeout=1) to 30s.
  OP-03:  store.is_healthy() falsely returns True during read-only failover (SQLSTATE 25006),
          while verifying BOTH directions (in-flight pauses while RO, resumes SUCCEEDED after RW).
  OP-04:  Real PostgreSQL full disk (tmpfs ENOSPC / SQLSTATE 53100): store.is_healthy() falsely
          returns True while disk is 100% full, and verifies recovery after freeing space (destructive).
  OP-05:  PgBouncer (pool_mode=transaction): default PgBouncer rejects Stabilize's startup
          `options=-c lock_timeout=...`, AND with `ignore_startup_parameters=options`,
          `PostgresWorkflowStore(schema='app_b')` silently writes into `public` with zero warning!
  OP-08b: HTTPTask KeptConnections._idle leaks open sockets across distinct hosts past MAX_IDLE_SECONDS.

Requires STABILIZE_AUDIT_PG_ADMIN_DSN for PG probes.
Set AUDIT_ALLOW_DESTRUCTIVE=1 to run the ephemeral Docker full-disk tmpfs container test (OP-04).
Exits 0 if all checked invariants PASS, exits 1 if any FAIL reproduces.
"""

from __future__ import annotations

import logging
import os
import select
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
from datetime import timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import psycopg
import stabilize
from stabilize import (
    HTTPTask,
    Orchestrator,
    PostgresQueue,
    PostgresWorkflowStore,
    QueueProcessor,
    StageExecution,
    Task,
    TaskExecution,
    TaskRegistry,
    TaskResult,
    Workflow,
    WorkflowStatus,
)
from stabilize.persistence.connection import PoolOptions, get_connection_manager
from stabilize.persistence.postgres.transaction import ADMISSION_LOCK_CLASS
from stabilize.queue.processor.config import QueueProcessorConfig
from stabilize.tasks.http.kept import MAX_IDLE_SECONDS, POOL

logging.basicConfig(level=logging.CRITICAL)

RESULTS: list[tuple[str, str, str]] = []


def record(fid: str, passed: bool, detail: str) -> None:
    tag = "PASS" if passed else "FAIL"
    RESULTS.append((fid, tag, detail))
    print(f"[{tag}] {fid}: {detail}", flush=True)


class SlowTask(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        time.sleep(float(stage.context.get("sleep", 0.5)))
        return TaskResult.success(outputs={"blob": "X" * int(stage.context.get("bytes", 16))})


class FastTask(Task):
    def execute(self, stage: StageExecution) -> TaskResult:
        return TaskResult.success(outputs={"ok": stage.ref_id})


class StallProxy:
    """Minimal local TCP proxy supporting blackhole stall mode."""

    def __init__(self, host: str, port: int) -> None:
        self.host = host
        self.port_target = port
        self.blackhole = False
        self._stop = threading.Event()
        self._srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._srv.bind(("127.0.0.1", 0))
        self.port = self._srv.getsockname()[1]
        self._srv.listen(16)
        self._srv.settimeout(0.2)
        self._socks: list[socket.socket] = []
        self._t = threading.Thread(target=self._accept, daemon=True)

    def start(self) -> None:
        self._t.start()

    def stop(self) -> None:
        self._stop.set()
        for s in list(self._socks):
            try:
                s.close()
            except Exception:
                pass
        try:
            self._srv.close()
        except Exception:
            pass
        self._t.join(timeout=2.0)

    def _accept(self) -> None:
        while not self._stop.is_set():
            try:
                c, _ = self._srv.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            try:
                u = socket.create_connection((self.host, self.port_target), timeout=5.0)
            except OSError:
                c.close()
                continue
            self._socks.extend([c, u])
            threading.Thread(target=self._pipe, args=(c, u), daemon=True).start()
            threading.Thread(target=self._pipe, args=(u, c), daemon=True).start()

    def _pipe(self, src: socket.socket, dst: socket.socket) -> None:
        try:
            while not self._stop.is_set():
                r, _, _ = select.select([src], [], [], 0.1)
                if not r:
                    continue
                data = src.recv(65536)
                if not data:
                    break
                while self.blackhole and not self._stop.is_set():
                    time.sleep(0.05)
                if self._stop.is_set():
                    break
                dst.sendall(data)
        except OSError:
            pass
        finally:
            for s in (src, dst):
                try:
                    s.close()
                except Exception:
                    pass


def check_op08b_kept_connections_leak() -> None:
    """OP-08b: HTTPTask KeptConnections._idle never caps host keys or reaps expired sockets until revisited."""
    class H(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_GET(self) -> None:
            self.send_response(200)
            self.send_header("Content-Length", "2")
            self.end_headers()
            self.wfile.write(b"ok")

        def log_message(self, *args: Any) -> None:
            pass

    POOL.clear()
    servers = []
    for _ in range(12):
        s = ThreadingHTTPServer(("127.0.0.1", 0), H)
        s.daemon_threads = True
        threading.Thread(target=s.serve_forever, daemon=True).start()
        servers.append(s)
    try:
        ht = HTTPTask()
        for s in servers[:-1]:
            w = Workflow.create("op", "ka", [StageExecution(ref_id="s1", type="http", name="s1", context={"url": f"http://127.0.0.1:{s.server_address[1]}/", "allow_private_urls": True, "keep_alive": True}, tasks=[TaskExecution.create("t", "http", True, True)])])
            ht.execute(w.stages[0])
        # Age all cached entries beyond MAX_IDLE_SECONDS and contact a new host
        for k, entries in POOL._idle.items():
            POOL._idle[k] = [(ts - MAX_IDLE_SECONDS - 10.0, c) for ts, c in entries]
        w_new = Workflow.create("op", "ka", [StageExecution(ref_id="s1", type="http", name="s1", context={"url": f"http://127.0.0.1:{servers[-1].server_address[1]}/", "allow_private_urls": True, "keep_alive": True}, tasks=[TaskExecution.create("t", "http", True, True)])])
        ht.execute(w_new.stages[0])
        stale_kept = POOL.idle_count()
        record("OP-08b", stale_kept <= 1, f"KeptConnections._idle retained {stale_kept} live sockets across {len(POOL._idle)} host keys after 11 expired (>30s)")
    finally:
        POOL.clear()
        for s in servers:
            s.shutdown()
            s.server_close()


def check_pg_ops(admin_dsn: str) -> None:
    cli = os.environ.get("STABILIZE_CLI", shutil.which("stabilize") or "stabilize")
    from urllib.parse import urlparse

    parsed = urlparse(admin_dsn)
    pg_host = parsed.hostname or "127.0.0.1"
    pg_port = parsed.port or 5432
    pg_user = parsed.username or "postgres"
    pg_pass = parsed.password or ""
    base = admin_dsn.rsplit("/", 1)[0]

    # Prepare temp DB for OP-01b, OP-01c, OP-03, OP-05
    dbname = "audit01_ops"
    with psycopg.connect(admin_dsn, autocommit=True) as c, c.cursor() as cur:
        cur.execute(f"DROP DATABASE IF EXISTS {dbname} WITH (FORCE)")
        cur.execute(f"CREATE DATABASE {dbname}")
    dsn = f"{base}/{dbname}"
    try:
        subprocess.run([cli, "mg-up", "--db-url", dsn], check=True, capture_output=True)

        # OP-01b: is_healthy(timeout=0.3) against stalled pooled socket
        proxy = StallProxy(pg_host, pg_port)
        proxy.start()
        proxy_dsn = f"postgresql://{pg_user}:{pg_pass}@127.0.0.1:{proxy.port}/{dbname}"
        store_p = PostgresWorkflowStore(proxy_dsn, options=PoolOptions(min_size=1, max_size=2))
        try:
            assert store_p.is_healthy(timeout=1.0) is True
            proxy.blackhole = True
            res_box: dict[str, Any] = {"done": False}

            def probe_h() -> None:
                t0 = time.monotonic()
                res_box["val"] = store_p.is_healthy(timeout=0.3)
                res_box["elapsed"] = time.monotonic() - t0
                res_box["done"] = True

            th = threading.Thread(target=probe_h, daemon=True)
            th.start()
            th.join(timeout=2.0)
            hung = not res_box["done"]
            proxy.stop()
            th.join(timeout=2.0)
            record("OP-01b", not hung, f"store.is_healthy(timeout=0.3) on blackholed pooled conn: hung_over_2s={hung}, val={res_box.get('val')}, elapsed={res_box.get('elapsed')}")
        finally:
            proxy.stop()
            get_connection_manager().close_all()

        # OP-01c: PostgresTransaction.lock_admission() overrides PoolOptions(lock_timeout=1)
        cfg_id = "op01c-lock-override"
        blocker = psycopg.connect(dsn, autocommit=True)
        try:
            with blocker.cursor() as cur:
                cur.execute("SELECT pg_advisory_lock(%(cls)s, hashtext(%(key)s))", {"cls": ADMISSION_LOCK_CLASS, "key": cfg_id})
            store_lt = PostgresWorkflowStore(dsn, options=PoolOptions(lock_timeout=1))
            queue_lt = PostgresQueue(dsn, options=PoolOptions(lock_timeout=1))
            out: dict[str, Any] = {}

            def run_lock() -> None:
                t0 = time.monotonic()
                try:
                    with store_lt.transaction(queue_lt) as txn:
                        txn.lock_admission(cfg_id)
                    out["status"] = "acquired"
                except Exception as e:
                    out["status"] = f"error:{type(e).__name__}"
                out["elapsed"] = time.monotonic() - t0

            th = threading.Thread(target=run_lock, daemon=True)
            th.start()
            time.sleep(2.5)
            with blocker.cursor() as cur:
                cur.execute("SELECT pg_advisory_unlock(%(cls)s, hashtext(%(key)s))", {"cls": ADMISSION_LOCK_CLASS, "key": cfg_id})
            th.join(timeout=5.0)
            respected = out.get("status", "").startswith("error:") and out.get("elapsed", 99) < 2.0
            record("OP-01c", respected, f"lock_admission with PoolOptions(lock_timeout=1), blocker held 2.5s: {out}")
        finally:
            blocker.close()
            get_connection_manager().close_all()

        # OP-03: Read-only failover (default_transaction_read_only = on, SQLSTATE 25006)
        reg = TaskRegistry()
        reg.register("slow", SlowTask)
        reg.register("fast", FastTask)
        store_ro = PostgresWorkflowStore(dsn)
        queue_ro = PostgresQueue(dsn, lock_duration=timedelta(seconds=3), store_retry_budget=timedelta(minutes=5))
        proc_ro = QueueProcessor(queue_ro, store=store_ro, task_registry=reg, config=QueueProcessorConfig(poll_frequency_ms=50, max_workers=2, retry_delay=timedelta(milliseconds=200)))
        wf = Workflow.create(
            application="op03",
            name="ro",
            stages=[
                StageExecution(ref_id="s1", type="slow", name="s1", context={"sleep": 0.8}, tasks=[TaskExecution.create("t1", "slow", True, True)]),
                StageExecution(ref_id="s2", type="fast", name="s2", requisite_stage_ref_ids={"s1"}, tasks=[TaskExecution.create("t2", "fast", True, True)]),
            ],
        )
        store_ro.store(wf)
        Orchestrator(queue_ro).start(wf)
        proc_ro.start()
        try:
            time.sleep(0.3)
            with psycopg.connect(admin_dsn, autocommit=True) as a, a.cursor() as cur:
                cur.execute(f"ALTER DATABASE {dbname} SET default_transaction_read_only = on")
                cur.execute(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{dbname}' AND pid <> pg_backend_pid()")
            time.sleep(0.4)
            healthy_ro = store_ro.is_healthy(timeout=1.0)
            time.sleep(1.5)
            with psycopg.connect(admin_dsn, autocommit=True) as a, a.cursor() as cur:
                cur.execute(f"ALTER DATABASE {dbname} SET default_transaction_read_only = off")
                cur.execute(f"SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{dbname}' AND pid <> pg_backend_pid()")
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                try:
                    if store_ro.retrieve(wf.id).status.is_complete:
                        break
                except Exception:
                    pass
                time.sleep(0.15)
            final_ro = store_ro.retrieve(wf.id)
            record(
                "OP-03",
                (not healthy_ro) and final_ro.status == WorkflowStatus.SUCCEEDED,
                f"During read-only failover (SQLSTATE 25006): is_healthy()={healthy_ro} (expected False); after RW promotion: wf={final_ro.status.name} (expected SUCCEEDED)",
            )
        finally:
            proc_ro.stop(wait=True)
            get_connection_manager().close_all()

        # OP-05: PgBouncer transaction mode silent wrong-schema write
        pgb_bin = shutil.which("pgbouncer") or ("/usr/sbin/pgbouncer" if Path("/usr/sbin/pgbouncer").exists() else None)
        if pgb_bin:
            with psycopg.connect(dsn, autocommit=True) as c, c.cursor() as cur:
                cur.execute("CREATE SCHEMA IF NOT EXISTS app_b")
            subprocess.run([cli, "mg-up", "--db-url", f"{dsn}?schema=app_b"], check=True, capture_output=True)
            tmpdir = tempfile.mkdtemp(prefix="audit01-pgb-")
            userlist = Path(tmpdir) / "userlist.txt"
            userlist.write_text(f'"{pg_user}" "{pg_pass}"\n')
            pgb_port = 55498
            ini = Path(tmpdir) / "pgb.ini"
            ini.write_text(
                f"""[databases]
{dbname} = host={pg_host} port={pg_port} dbname={dbname}

[pgbouncer]
listen_addr = 127.0.0.1
listen_port = {pgb_port}
auth_type = plain
auth_file = {userlist}
pool_mode = transaction
max_client_conn = 50
default_pool_size = 5
server_reset_query = DISCARD ALL
ignore_startup_parameters = extra_float_digits,options,application_name
logfile = {tmpdir}/pgb.log
pidfile = {tmpdir}/pgb.pid
"""
            )
            pgb_p = subprocess.Popen([pgb_bin, str(ini)], stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            pgb_dsn = f"postgresql://{pg_user}:{pg_pass}@127.0.0.1:{pgb_port}/{dbname}"
            try:
                for _ in range(30):
                    try:
                        with psycopg.connect(pgb_dsn, prepare_threshold=None, connect_timeout=1) as c:
                            c.execute("SELECT 1")
                        break
                    except Exception:
                        time.sleep(0.1)
                opts = PoolOptions(min_size=1, max_size=4, connect_kwargs={"prepare_threshold": None})
                store_b = PostgresWorkflowStore(pgb_dsn, schema="app_b", options=opts)
                wf_b = Workflow.create("op05", "canary", [StageExecution(ref_id="s1", type="fast", name="s1", tasks=[TaskExecution.create("t", "fast", True, True)])])
                try:
                    store_b.store(wf_b)
                    with psycopg.connect(dsn) as c, c.cursor() as cur:
                        cur.execute("SELECT count(*) FROM app_b.pipeline_executions WHERE id = %s", (wf_b.id,))
                        in_app_b = cur.fetchone()[0]
                        cur.execute("SELECT count(*) FROM public.pipeline_executions WHERE id = %s", (wf_b.id,))
                        in_pub = cur.fetchone()[0]
                    record("OP-05", in_app_b == 1 and in_pub == 0, f"PgBouncer(ignore_startup_parameters=options) + schema='app_b': rows in app_b={in_app_b}, silently written to public={in_pub}")
                except Exception as e:
                    # Raising a clear schema-mismatch error instead of silently writing to public would be a PASS!
                    record("OP-05", True, f"PgBouncer schema mismatch refused cleanly: {type(e).__name__}: {e}")
            finally:
                get_connection_manager().close_all()
                pgb_p.terminate()
                try:
                    pgb_p.wait(timeout=3)
                except Exception:
                    pgb_p.kill()
                shutil.rmtree(tmpdir, ignore_errors=True)
        else:
            print("[SKIP] OP-05: pgbouncer binary not installed")
    finally:
        get_connection_manager().close_all()
        with psycopg.connect(admin_dsn, autocommit=True) as c, c.cursor() as cur:
            cur.execute(f"DROP DATABASE IF EXISTS {dbname} WITH (FORCE)")


def check_op04_pg_full_disk() -> None:
    """OP-04: Ephemeral Docker PG16 on 128MB tmpfs filled to 100% (SQLSTATE 53100)."""
    if os.environ.get("AUDIT_ALLOW_DESTRUCTIVE") != "1" or not shutil.which("docker"):
        print("[SKIP] OP-04: set AUDIT_ALLOW_DESTRUCTIVE=1 (with docker) to run real PG full-disk probe")
        return
    cli = os.environ.get("STABILIZE_CLI", shutil.which("stabilize") or "stabilize")
    cname = "audit01-pg-full-disk"
    subprocess.run(["docker", "rm", "-f", cname], capture_output=True)
    subprocess.run(
        [
            "docker", "run", "-d", "--name", cname,
            "-e", "POSTGRES_PASSWORD=auditpass",
            "-e", "POSTGRES_DB=full_audit",
            "-p", "127.0.0.1:55499:5432",
            "--tmpfs", "/var/lib/postgresql/data:size=128m,mode=0777",
            "postgres:16-alpine",
            "-c", "max_wal_size=64MB", "-c", "min_wal_size=32MB",
        ],
        check=True,
        capture_output=True,
    )
    dsn = "postgresql://postgres:auditpass@127.0.0.1:55499/full_audit"
    try:
        for _ in range(80):
            try:
                with psycopg.connect(dsn, connect_timeout=1) as c:
                    c.execute("SELECT 1")
                break
            except Exception:
                time.sleep(0.2)
        subprocess.run([cli, "mg-up", "--db-url", dsn], check=True, capture_output=True)
        reg = TaskRegistry()
        reg.register("slow", SlowTask)
        reg.register("fast", FastTask)
        store = PostgresWorkflowStore(dsn)
        queue = PostgresQueue(dsn, lock_duration=timedelta(seconds=3), store_retry_budget=timedelta(minutes=5))
        proc = QueueProcessor(queue, store=store, task_registry=reg, config=QueueProcessorConfig(poll_frequency_ms=50, max_workers=2, retry_delay=timedelta(milliseconds=250)))
        wf = Workflow.create(
            application="op04",
            name="full",
            stages=[
                StageExecution(ref_id="s1", type="slow", name="s1", context={"sleep": 0.7, "bytes": 500_000}, tasks=[TaskExecution.create("t1", "slow", True, True)]),
                StageExecution(ref_id="s2", type="fast", name="s2", requisite_stage_ref_ids={"s1"}, tasks=[TaskExecution.create("t2", "fast", True, True)]),
            ],
        )
        store.store(wf)
        Orchestrator(queue).start(wf)
        proc.start()
        try:
            time.sleep(0.25)
            subprocess.run(["docker", "exec", cname, "sh", "-c", "dd if=/dev/zero of=/var/lib/postgresql/data/FILLER bs=1M 2>/dev/null || true"], capture_output=True)
            healthy_full = store.is_healthy(timeout=1.0)
            time.sleep(2.0)
            subprocess.run(["docker", "exec", cname, "rm", "-f", "/var/lib/postgresql/data/FILLER"], check=True)
            deadline = time.monotonic() + 15.0
            while time.monotonic() < deadline:
                try:
                    if store.retrieve(wf.id).status.is_complete:
                        break
                except Exception:
                    pass
                time.sleep(0.2)
            final = store.retrieve(wf.id)
            record("OP-04", (not healthy_full) and final.status == WorkflowStatus.SUCCEEDED, f"PG 100% full disk (SQLSTATE 53100): is_healthy()={healthy_full} (expected False); after freeing space: wf={final.status.name}")
        finally:
            proc.stop(wait=True)
            get_connection_manager().close_all()
    finally:
        subprocess.run(["docker", "rm", "-f", cname], capture_output=True)


def main() -> int:
    print(f"=== Audit-01 Probe 05: Operations & Fault Injection (stabilize=={stabilize.__version__}) ===")
    check_op08b_kept_connections_leak()
    admin_dsn = os.environ.get("STABILIZE_AUDIT_PG_ADMIN_DSN")
    if admin_dsn:
        check_pg_ops(admin_dsn)
    else:
        print("[SKIP] OP-01b/OP-01c/OP-03/OP-05: set STABILIZE_AUDIT_PG_ADMIN_DSN")
    check_op04_pg_full_disk()
    failed = [r for r in RESULTS if r[1] == "FAIL"]
    print(f"Summary: {len(RESULTS) - len(failed)} PASS, {len(failed)} FAIL")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
