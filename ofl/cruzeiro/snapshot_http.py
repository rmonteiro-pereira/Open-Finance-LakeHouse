"""Bounded, non-redirecting HTTP reads for public snapshot objects."""

import io
from http import HTTPStatus
from http.client import HTTPConnection, HTTPException, HTTPSConnection
from socket import socket
from threading import Event
from time import monotonic
from urllib.parse import urlsplit

from .snapshot_contract import SnapshotError, snapshot_read_url

METADATA_BYTES = 2 * 1024**2
FILE_BYTES = 32 * 1024**2
BODY_SECONDS = 30.0
READ_SECONDS = 1.0


class _DeadlineStream(io.RawIOBase):
    def __init__(self, transport: socket, deadline: float, cancelled: Event):
        super().__init__()
        self.transport = transport
        self._file = transport.makefile("rb", buffering=0)
        self.deadline = deadline
        self.cancelled = cancelled

    def readable(self) -> bool:
        return True

    def readinto(self, buffer) -> int:
        remaining = self.deadline - monotonic()
        if self.cancelled.is_set() or remaining <= 0:
            raise SnapshotError("HTTP body deadline exceeded or read cancelled")
        self.transport.settimeout(min(READ_SECONDS, remaining))
        return self._file.readinto(buffer)

    def close(self) -> None:
        self._file.close()
        super().close()


class DeadlineSocket:
    """Enforce a total deadline below HTTP response parsing."""

    def __init__(self, transport: socket, deadline: float, cancelled: Event):
        self.transport = transport
        self.deadline = deadline
        self.cancelled = cancelled

    def sendall(self, payload: bytes) -> None:
        self.transport.sendall(payload)

    def close(self) -> None:
        self.transport.close()

    def makefile(self, mode: str):
        if mode != "rb":
            raise ValueError("HTTP transport only supports binary reads")
        # The deadline belongs below HTTP parsing: headers and chunk-size lines can
        # trickle forever without yielding a decoded body byte to the caller.
        return io.BufferedReader(_DeadlineStream(self.transport, self.deadline, self.cancelled))


class SnapshotHTTP:
    """Read literal object keys from a validated HTTP root."""

    def __init__(self, root: str):
        self.root = snapshot_read_url(root)
        self.cancelled = Event()

    def read(self, path: str, maximum: int) -> bytes:
        """Bound every socket read, including HTTP headers and chunk framing."""
        if self.cancelled.is_set():
            raise SnapshotError("snapshot refresh stopped")
        parsed = urlsplit(self.root)
        connection_type = HTTPSConnection if parsed.scheme == "https" else HTTPConnection
        connection = connection_type(parsed.hostname, parsed.port, timeout=3.0)
        deadline = monotonic() + BODY_SECONDS
        try:
            connection.connect()
            connection.sock = DeadlineSocket(connection.sock, deadline, self.cancelled)
            connection.request("GET", parsed.path + path, headers={"Accept-Encoding": "identity"})
            with connection.getresponse() as response:
                if response.status != HTTPStatus.OK:
                    raise SnapshotError(f"snapshot object {path}: HTTP {response.status}")
                if response.getheader("Content-Encoding", "identity") != "identity":
                    raise SnapshotError(f"snapshot object {path}: encoded bodies are unsupported")
                declared = response.getheader("Content-Length")
                if declared is not None and (int(declared) < 0 or int(declared) > maximum):
                    raise SnapshotError(f"snapshot object {path}: size limit exceeded")
                payload = self._body(response, path, maximum)
                if declared is not None and len(payload) != int(declared):
                    raise SnapshotError(f"snapshot object {path}: incomplete HTTP body")
                return payload
        except SnapshotError:
            raise
        except (HTTPException, OSError, ValueError) as exc:
            raise SnapshotError(f"snapshot object {path}: HTTP read refused") from exc
        finally:
            connection.close()

    @staticmethod
    def _body(response, path: str, maximum: int) -> bytes:
        payload = bytearray()
        while True:
            chunk = response.read1(min(65536, maximum + 1 - len(payload)))
            if len(payload) + len(chunk) > maximum:
                raise SnapshotError(f"snapshot object {path}: size limit exceeded")
            if not chunk:
                return bytes(payload)
            payload.extend(chunk)
