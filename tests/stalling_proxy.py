"""A TCP proxy that can stop passing data on or go away, and a server that refuses connections as PostgreSQL would."""

from __future__ import annotations

import selectors
import socket
import struct
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from urllib.parse import urlsplit, urlunsplit


class StallingProxy:
    """Passes bytes between its clients and one server, except while ``stalled``.

    ``connections`` counts each client that connects, also while ``turns_away`` closes new ones at once.
    """

    def __init__(self, host: str, port: int) -> None:
        self._target = (host, port)
        self._moves = threading.Event()
        self._moves.set()
        self._sockets: list[socket.socket] = []
        self.port = 0
        self.connections = 0
        self.turns_away = False
        self.arrive()

    def stall(self) -> None:
        self._moves.clear()

    def resume(self) -> None:
        self._moves.set()

    def arrive(self) -> None:
        self._stop = threading.Event()
        self._listener = socket.create_server(("127.0.0.1", self.port))
        self._listener.settimeout(0.1)
        self.port = self._listener.getsockname()[1]
        self._thread = threading.Thread(target=self._accept, daemon=True)
        self._thread.start()

    def leave(self) -> None:
        self.close()
        self._sockets.clear()

    def close(self) -> None:
        self._stop.set()
        self._moves.set()
        self._listener.close()
        for one in self._sockets:
            one.close()
        self._thread.join(timeout=5)

    def _accept(self) -> None:
        while not self._stop.is_set():
            try:
                client, _ = self._listener.accept()
            except TimeoutError:
                continue
            except OSError:
                return
            self.connections += 1
            if self.turns_away:
                client.close()
                continue
            server = socket.create_connection(self._target, timeout=5)
            self._sockets += [client, server]
            for source, sink in ((client, server), (server, client)):
                threading.Thread(target=self._pass_on, args=(source, sink), daemon=True).start()

    def _pass_on(self, source: socket.socket, sink: socket.socket) -> None:
        try:
            with selectors.DefaultSelector() as selector:
                selector.register(source, selectors.EVENT_READ)
                while not self._stop.is_set():
                    if not selector.select(0.1):
                        continue
                    data = source.recv(65536)
                    self._moves.wait()
                    if not data:
                        break
                    sink.sendall(data)
        except (OSError, ValueError):
            pass
        finally:
            source.close()
            sink.close()


@contextmanager
def stalling(url: str) -> Iterator[tuple[StallingProxy, str]]:
    """A proxy in front of the server of *url*, and the URL that leads through it."""
    parts = urlsplit(url)
    proxy = StallingProxy(parts.hostname or "127.0.0.1", parts.port or 5432)
    login, at, _ = parts.netloc.rpartition("@")
    try:
        yield proxy, urlunsplit(parts._replace(netloc=f"{login}{at}127.0.0.1:{proxy.port}"))
    finally:
        proxy.close()


@contextmanager
def refusing(message: str) -> Iterator[int]:
    """The port of a server that answers each startup packet with a FATAL error that says *message*."""
    listener = socket.create_server(("127.0.0.1", 0))
    fields = b"SFATAL\0VFATAL\0C08P01\0M" + message.encode() + b"\0\0"
    answer = b"E" + struct.pack("!I", len(fields) + 4) + fields

    def serve() -> None:
        while True:
            try:
                client, _ = listener.accept()
            except OSError:
                return
            with client:
                while (size := client.recv(4)) and len(size) == 4:
                    packet = client.recv(struct.unpack("!I", size)[0] - 4)
                    if packet[:2] == b"\x04\xd2":
                        client.sendall(b"N")
                        continue
                    client.sendall(answer)
                    break

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield listener.getsockname()[1]
    finally:
        listener.shutdown(socket.SHUT_RDWR)
        listener.close()
        thread.join(timeout=5)
