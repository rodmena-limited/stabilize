"""A pool finds a PostgreSQL server that has come back within seconds, however long the server was away."""

from __future__ import annotations

import threading
import time
from typing import Any

import pytest

from stabilize.persistence.connection import get_connection_manager
from stabilize.persistence.pool_options import PoolOptions
from tests.stalling_proxy import StallingProxy, stalling

psycopg = pytest.importorskip("psycopg")
from psycopg_pool import PoolTimeout  # noqa: E402


def _borrow(pool: Any, timeout: float) -> bool:
    try:
        with pool.connection(timeout=timeout) as connection:
            return connection.execute("SELECT 1 AS one").fetchone()["one"] == 1
    except (PoolTimeout, psycopg.OperationalError):
        return False


def _away(proxy: StallingProxy, pool: Any, seconds: float) -> None:
    proxy.leave()
    ends = time.monotonic() + seconds
    while time.monotonic() < ends:
        assert not _borrow(pool, 0.2)
        time.sleep(0.1)
    proxy.arrive()


def _seconds_until_borrowed(pool: Any, limit: float) -> float:
    began = time.monotonic()
    while time.monotonic() - began < limit:
        if _borrow(pool, 0.2):
            return time.monotonic() - began
    return limit


def test_pool_is_back_soon_after_an_outage(postgres_url: str) -> None:
    manager = get_connection_manager()
    with stalling(postgres_url) as (proxy, url):
        pool = manager.get_postgres_pool(url, options=PoolOptions(min_size=1, max_size=2))
        try:
            assert _borrow(pool, 10)
            _away(proxy, pool, 8.6)
            seconds = _seconds_until_borrowed(pool, 12)
            assert seconds < 3.5, f"the pool had no connection for {seconds:.1f} s after the server had come back"
        finally:
            manager.release_postgres_pool(pool)


def test_waiting_borrow_is_served_after_the_attempts_were_given_up(postgres_url: str) -> None:
    manager = get_connection_manager()
    with stalling(postgres_url) as (proxy, url):
        pool = manager.get_postgres_pool(url, options=PoolOptions(min_size=1, max_size=1))
        pool.reconnect_timeout = 1.0
        try:
            assert _borrow(pool, 10)
            proxy.leave()
            assert not _borrow(pool, 0.2)
            back = threading.Timer(2.5, proxy.arrive)
            back.start()
            try:
                assert _borrow(pool, 8), "a waiting borrow was not served after the server had come back"
            finally:
                back.join()
            proxy.leave()
            assert not _borrow(pool, 0.2)
        finally:
            manager.release_postgres_pool(pool)
        proxy.arrive()
        before = proxy.connections
        time.sleep(2.5)
        assert proxy.connections == before, "a closed pool still connects"


@pytest.mark.parametrize("min_size", [0, 1])
def test_pool_with_its_minimum_stops_its_attempts_until_somebody_waits(postgres_url: str, min_size: int) -> None:
    manager = get_connection_manager()
    options = PoolOptions(min_size=min_size, max_size=2, reconnect_timeout=0.5)
    with stalling(postgres_url) as (proxy, url):
        pool = manager.get_postgres_pool(url, options=options)
        try:
            pool.wait(10)
            proxy.turns_away = True
            known = proxy.connections
            held = [pool.getconn(timeout=10) for _ in range(min_size)]
            assert not _borrow(pool, 0.2)
            assert proxy.connections > known
            time.sleep(1.5)
            before = proxy.connections
            time.sleep(2.5)
            assert proxy.connections == before, "a pool with its minimum and without a caller still connects"
            back = threading.Timer(1.5, setattr, (proxy, "turns_away", False))
            back.start()
            try:
                assert _borrow(pool, 8), "a waiting borrow was not served after the server had come back"
            finally:
                back.join()
            for connection in held:
                pool.putconn(connection)
        finally:
            manager.release_postgres_pool(pool)


@pytest.mark.parametrize("value", [0, -1, True, "10", None, float("inf"), float("nan")])
def test_reconnect_timeout_must_be_a_positive_number_of_seconds(value: Any) -> None:
    with pytest.raises(ValueError, match="reconnect_timeout"):
        PoolOptions(reconnect_timeout=value)


def test_reconnect_timeout_reaches_the_pool_and_tells_pools_apart(postgres_url: str) -> None:
    manager = get_connection_manager()
    pools = [
        manager.get_postgres_pool(postgres_url, options=PoolOptions(min_size=1, max_size=1, reconnect_timeout=seconds))
        for seconds in (4.0, 25.0)
    ]
    try:
        assert [pool.reconnect_timeout for pool in pools] == [4.0, 25.0]
        assert (
            manager.get_postgres_pool(postgres_url, options=PoolOptions(min_size=1, max_size=1, reconnect_timeout=4))
            is pools[0]
        )
        manager.release_postgres_pool(pools[0])
    finally:
        for pool in pools:
            manager.release_postgres_pool(pool)
