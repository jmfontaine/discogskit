"""A private native PostgreSQL 18 server per experiment, a fresh database and login per case.

Only the loader's socket and connection details go into a tool sandbox. Control commands run with a clean
libpq environment: even a developer's PGHOSTADDR or PGSERVICE must not redirect them to another server.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import signal
import subprocess
import tempfile
import threading
import time
from collections.abc import Callable, Generator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import partial
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import psutil

from ...ci import BenchmarkError
from .. import metrics, validation
from . import prepare

_PORT = 5432  # Just the suffix of the socket name. No IP listener.
_ADMIN = "controller"
_NAME = validation.DATABASE_NAME
_TIMEOUT = 15


class StorageLimit(BenchmarkError):
    """The cluster exceeded its storage budget, not a failure of the tool being measured."""


@dataclass(frozen=True)
class Database:
    """The connection a tool gets. No credentials for the control role."""

    password: str = field(repr=False)
    psql: Path
    socket: Path
    user: str

    @property
    def dsn(self) -> str:
        query = urlencode({"host": str(self.socket.parent), "port": _PORT})
        return f"postgresql://{self.user}@/{_NAME}?{query}"

    def _execute(
        self,
        home: Path,
        statement: str,
        *,
        export: bool = False,
        timeout: int = _TIMEOUT,
    ) -> str:
        command = [
            str(self.psql),
            "-XAtw",
            "-v",
            "ON_ERROR_STOP=1",
            "-d",
            self.dsn,
            "-c",
            statement,
        ]
        if export:
            # Inspection rows are not logs. Bound the output file and consume it privately.
            command = [
                "/bin/bash",
                "-c",
                'ulimit -f 65536 && exec "$@"',
                "inspect",
                *command,
                "-o",
                "rows.jsonl",
            ]
        return prepare.execute(
            command,
            cwd=home,
            env={
                "HOME": str(home),
                "LC_ALL": "C",
                "PATH": os.defpath,
                "PGPASSWORD": self.password,
            },
            timeout=timeout,
        )

    def query(self, statement: str, *, timeout: int = _TIMEOUT) -> str:
        """Run a harness query on a fresh loader connection, never inheriting libpq settings."""
        with tempfile.TemporaryDirectory(dir=self.socket.parent) as home:
            return self._execute(Path(home), statement, timeout=timeout)

    def rows(
        self, *, release_ids: tuple[int, ...] | None = None, timeout: int = _TIMEOUT
    ) -> dict[str, list[dict[str, Any]]]:
        """Read a small qualification database or a bounded sample of a release load."""
        names = self.query(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'public' ORDER BY tablename"
        ).splitlines()
        if (
            not names
            or len(names) > 128
            or not all(re.fullmatch("[a-z][a-z0-9_]*", name) for name in names)
        ):
            raise ValueError("Unexpected public table inventory")
        tables: dict[str, list[dict[str, Any]]] = {name: [] for name in names}
        selects = []
        ids = None
        if release_ids is not None:
            if not release_ids or not all(type(i) is int for i in release_ids):
                raise ValueError("Expected integer release IDs")
            ids = ",".join(map(str, release_ids))
        for name in names:
            statement = f'''SELECT json_build_array('{name}', row_to_json(t)) FROM public."{name}" AS t'''
            if ids is not None:
                key = "id" if name == "releases" else "release_id"
                statement += f" WHERE t.{key} IN ({ids})"
            selects.append(statement)
        with tempfile.TemporaryDirectory(dir=self.socket.parent) as home:
            self._execute(
                Path(home), " UNION ALL ".join(selects), export=True, timeout=timeout
            )
            with Path(home, "rows.jsonl").open(encoding="utf-8") as stream:
                for line in stream:
                    table, row = json.loads(line)
                    tables[table].append(row)
        return tables


class Cluster:
    def __init__(
        self, binaries: Path, root: Path, sockets: Path, password: str
    ) -> None:
        self._binaries = binaries
        self._env = {
            "HOME": str(root),
            "LC_ALL": "C",
            "PATH": os.defpath,
            "TMPDIR": str(root),
        }
        self._password = password
        self._root = root
        self._sockets = sockets
        self._server: subprocess.Popen[bytes]
        self._monitor_error: BenchmarkError | None = None
        self._sample: dict[str, Any] | None = None
        self._secrets = [password]
        self.cleanup_errors: list[Exception] = []
        self.inventory: dict[str, Any] = {}

    @contextmanager
    def database(self) -> Generator[Database, None, None]:
        """Use cases serially. A saved connection from a previous case must no longer work."""
        if self.cleanup_errors:
            raise BenchmarkError("Cannot reuse a cluster after failed cleanup")
        with self._check_monitor():
            db = Database(
                password=secrets.token_hex(32),
                psql=self._binaries / "psql",
                socket=self._sockets / f".s.PGSQL.{_PORT}",
                user=f"loader_{secrets.token_hex(12)}",
            )
            self._secrets.append(db.password)
            self._sql(
                "postgres",
                f"CREATE ROLE {db.user} LOGIN PASSWORD :'password'",
                loader_password=db.password,
            )
            with self.cleanup(partial(self._drop, f"DROP ROLE {db.user}")):
                self._sql("postgres", f"CREATE DATABASE {_NAME} TEMPLATE template0")
                with self.cleanup(
                    partial(self._drop, f"DROP DATABASE {_NAME} WITH (FORCE)")
                ):
                    self._sql(_NAME, f"GRANT CREATE ON SCHEMA public TO {db.user}")
                    yield db

    @contextmanager
    def _check_monitor(self) -> Generator[None, None, None]:
        """Report a server shutdown at the affected case, even if the client only returned a status."""
        if self._monitor_error:
            raise self._monitor_error
        try:
            yield
        finally:
            if self._monitor_error:
                raise self._monitor_error

    @contextmanager
    def cleanup(
        self, action: Callable[[], None], *, resource: str = "PostgreSQL"
    ) -> Generator[None, None, None]:
        """Keep an in-flight failure primary and retain all cleanup errors for the report."""
        primary = None
        try:
            yield
        except BaseException as exc:
            primary = exc
            raise
        finally:
            try:
                action()
            except (
                BenchmarkError,
                OSError,
                RuntimeError,
                subprocess.SubprocessError,
            ) as error:
                self.cleanup_errors.append(error)
                if primary is None:
                    raise
                primary.add_note(f"{resource} cleanup failed: {error}")

    @contextmanager
    def measure(self, observations: dict[str, Any]) -> Generator[None, None, None]:
        """Sample server RSS only during the native workflow, excluding inspection."""
        observations["postgres_peak_rss_bytes"] = None
        self._sample = observations
        started = time.monotonic()
        try:
            yield
        finally:
            observations["wall_seconds"] = time.monotonic() - started
            self._sample = None

    def _sample_memory(self) -> None:
        sample = self._sample
        if sample is None:
            return
        try:
            root = psutil.Process(self._server.pid)
            rss = root.memory_info().rss
            for child in root.children(recursive=True):
                try:
                    rss += child.memory_info().rss
                except psutil.NoSuchProcess:
                    continue
        except psutil.Error:
            return
        if sample is self._sample:
            sample["postgres_peak_rss_bytes"] = max(
                sample["postgres_peak_rss_bytes"] or 0, rss
            )

    def _drop(self, statement: str) -> None:
        if self._monitor_error is None and self._server.poll() is None:
            self._sql("postgres", statement)

    def _initialize(self) -> None:
        for name in ("postgres", "psql"):
            executable = self._binaries / name
            version = prepare.execute(
                [str(executable), "--version"],
                cwd=self._root,
                env=self._env,
                timeout=_TIMEOUT,
            )
            if not re.match(rf"{name} \(PostgreSQL\) 18\.\d+\b", version):
                raise BenchmarkError(f"Expected PostgreSQL 18, got {version}")
            self.inventory[name] = {
                "sha256": prepare.sha256(executable),
                "version": version,
            }
        password = self._root / "password"
        password.write_text(self._password + "\n")
        data = self._root / "data"
        prepare.execute(
            [
                str(self._binaries / "initdb"),
                "-D",
                str(data),
                "-U",
                _ADMIN,
                "-A",
                "scram-sha-256",
                f"--pwfile={password}",
                "--encoding=UTF8",
                "--locale=C",
            ],
            cwd=self._root,
            env=self._env,
            timeout=_TIMEOUT,
        )
        password.unlink()
        (data / "pg_hba.conf").write_text(
            f"local postgres {_ADMIN} scram-sha-256\nlocal {_NAME} all scram-sha-256\n"
        )

    def _monitor_done(self, monitor: Future[None]) -> None:
        """A failed measurement is as fatal as an observed overflow. Stop before any cleanup SQL."""
        error = monitor.exception()
        if error is None:
            return
        if isinstance(error, StorageLimit):
            self._monitor_error = error
        else:
            self._monitor_error = BenchmarkError(
                f"PostgreSQL storage monitor failed: {error}"
            )
            self._monitor_error.__cause__ = error
        self._server.send_signal(signal.SIGQUIT)

    def _ready(self, server: subprocess.Popen[bytes]) -> None:
        deadline = time.monotonic() + _TIMEOUT
        while server.poll() is None and time.monotonic() < deadline:
            ready = subprocess.run(
                [
                    str(self._binaries / "pg_isready"),
                    "-q",
                    "-h",
                    str(self._sockets),
                    "-p",
                    str(_PORT),
                    "-d",
                    "postgres",
                    "-U",
                    _ADMIN,
                    "-t",
                    "1",
                ],
                check=False,
                cwd=self._root,
                env=self._env,
                stdin=subprocess.DEVNULL,
                timeout=2,
            )
            if ready.returncode == 0:
                break
            time.sleep(0.05)
        else:
            raise BenchmarkError("Private PostgreSQL server did not start")
        settings = ",".join(f"'{name}'" for name in validation._PG_SETTINGS)
        values = json.loads(
            self._sql(
                "postgres",
                "SELECT jsonb_object_agg(name, current_setting(name)) || "
                "(SELECT jsonb_build_object('lc_collate', datcollate, 'lc_ctype', datctype) "
                "FROM pg_database WHERE datname = 'template0') "
                f"FROM pg_settings WHERE name IN ({settings}, 'listen_addresses', 'unix_socket_directories')",
            )
        )
        if values.pop("listen_addresses") or values.pop(
            "unix_socket_directories"
        ) != str(self._sockets):
            raise BenchmarkError(
                "PostgreSQL did not bind exclusively to the private socket"
            )
        self.inventory["settings"] = values

    def _sql(
        self, database: str, statement: str, *, loader_password: str | None = None
    ) -> str:
        env = self._env | {"PGPASSWORD": self._password}
        args = ["-c", statement]
        if loader_password is not None:
            # psql expands :'password' in files, not in -c. Neither the arguments nor the file contains the secret.
            script = self._root / "login.sql"
            script.write_text(f"\\getenv password LOADER_PASSWORD\n{statement};\n")
            env["LOADER_PASSWORD"] = loader_password
            args = ["-f", str(script)]
        return prepare.execute(
            [
                str(self._binaries / "psql"),
                "-XAtw",
                "-v",
                "ON_ERROR_STOP=1",
                "-h",
                str(self._sockets),
                "-p",
                str(_PORT),
                "-U",
                _ADMIN,
                "-d",
                database,
                *args,
            ],
            cwd=self._root,
            env=env,
            timeout=_TIMEOUT,
        )

    def _stop(self, output: metrics._Output) -> None:
        server = self._server
        exited = server.poll() is not None
        try:
            server.send_signal(
                signal.SIGINT
            )  # Fast shutdown, even with active clients.
            server.wait(timeout=_TIMEOUT)
        except subprocess.TimeoutExpired:
            server.send_signal(signal.SIGQUIT)
            try:
                server.wait(timeout=_TIMEOUT)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait()
            raise
        finally:
            output.stop()
        if self._monitor_error is None and (exited or server.returncode):
            log = self._root / "server.log"
            output.write(log, self._secrets)
            raise BenchmarkError(
                f"Private PostgreSQL server failed: {log.read_text()[-2000:]}"
            )


def _check_storage(root: Path, limit: int) -> None:
    if metrics._allocated_bytes(root) > limit:
        raise StorageLimit("PostgreSQL cluster exceeded storage limit")


@contextmanager
def cluster(
    parent: Path, *, binaries: Path, max_cluster_mib: int
) -> Generator[Cluster, None, None]:
    """Own the foreground server, including on interruption. Never use an existing service or data directory."""
    if max_cluster_mib <= 0:
        raise BenchmarkError("A positive cluster limit is required")
    binaries = binaries.resolve(strict=True)
    # A pytest or study output path can already exceed the OS limit for a Unix socket name.
    with (
        metrics._exit_on_termination(),
        tempfile.TemporaryDirectory(dir=parent, prefix="pg-") as private,
        tempfile.TemporaryDirectory(dir="/tmp", prefix="dk-") as short,
    ):
        root = Path(private).resolve()
        sockets = Path(short).resolve()
        instance = Cluster(binaries, root, sockets, secrets.token_hex(32))
        instance._initialize()
        limit = max_cluster_mib * 1024**2
        _check_storage(root, limit)
        output = metrics._Output()
        with subprocess.Popen(
            [
                str(binaries / "postgres"),
                "-D",
                str(root / "data"),
                "-h",
                "",
                "-k",
                str(sockets),
                "-p",
                str(_PORT),
            ],
            cwd=root,
            env=instance._env,
            start_new_session=True,
            stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
        ) as server:
            instance._server = server
            stop = threading.Event()

            def watch() -> None:
                while not stop.wait(0.2):
                    _check_storage(root, limit)
                    instance._sample_memory()

            # Join the worker and its callback before checking for failures outside a case.
            with (
                instance._check_monitor(),
                instance.cleanup(partial(instance._stop, output)),
                ThreadPoolExecutor(max_workers=1) as pool,
            ):
                assert server.stdout
                output.start(server.stdout.fileno())
                try:
                    pool.submit(watch).add_done_callback(instance._monitor_done)
                    instance._ready(server)
                    yield instance
                finally:
                    stop.set()
            _check_storage(root, limit)
