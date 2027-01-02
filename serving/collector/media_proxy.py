"""Destination-checked HTTP transport for untrusted live media and its redirects."""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from contextlib import asynccontextmanager, suppress
from dataclasses import dataclass
from urllib.parse import SplitResult, urlsplit

_NETWORK_TIMEOUT = 30


class UpstreamTransportError(OSError):
    """The upstream response did not complete successfully."""


@dataclass
class ProxyTransportState:
    """Retain upstream failures independently of FFmpeg's subprocess result."""

    error: str | None = None
    suppress_errors: bool = False

    def record_error(self, error: BaseException) -> None:
        """Preserve the first upstream error, excluding downstream disconnects."""
        if self.suppress_errors:
            return
        if isinstance(error, BaseExceptionGroup):
            for nested in error.exceptions:
                self.record_error(nested)
        elif isinstance(error, UpstreamTransportError) and self.error is None:
            self.error = str(error)


def _public_address(value: str, *, allow_loopback: bool) -> bool:
    address = ipaddress.ip_address(value)
    if isinstance(address, ipaddress.IPv6Address):
        if address.ipv4_mapped is not None:
            address = address.ipv4_mapped
        elif address.sixtofour or address.teredo or address in ipaddress.IPv6Network("64:ff9b::/96"):
            return False
    if allow_loopback and address.is_loopback:
        return True
    if isinstance(address, ipaddress.IPv6Address) and address.is_site_local:
        return False
    return address.is_global and not address.is_multicast and not address.is_reserved


def validate_live_url(value: str, *, allow_loopback: bool = False) -> SplitResult:
    """Accept HTTP(S) URLs only; hostnames are resolved and checked again at connection time."""
    if not isinstance(value, str) or any(character.isspace() or ord(character) < 32 for character in value):
        raise ValueError("Invalid live media URL.")
    if "\\" in value:
        raise ValueError("Invalid live media URL.")
    url = urlsplit(value)
    host = url.hostname
    if url.scheme not in {"http", "https"} or not host or url.username is not None or url.fragment:
        raise ValueError("Live media requires an HTTP(S) URL without credentials or fragments.")
    if url.port == 0 or "%" in host:
        raise ValueError("Invalid live media destination.")
    if host.rstrip(".").lower().endswith((".localhost", ".local", ".internal")) or host.rstrip(".") == "localhost":
        if not allow_loopback or not host.rstrip(".").endswith("localhost"):
            raise ValueError("Local live media destinations are not allowed.")
    try:
        ipaddress.ip_address(host)
    except ValueError:
        if all(character in "0123456789." for character in host) or host.startswith("0x"):
            raise ValueError("Non-canonical live media address.") from None
    else:
        if not _public_address(host, allow_loopback=allow_loopback):
            raise ValueError("Non-public live media destinations are not allowed.")
    return url


async def resolve_live_addresses(url: SplitResult, *, allow_loopback: bool):
    """Resolve once and reject a host if any of its addresses violate policy."""
    port = url.port or (443 if url.scheme == "https" else 80)
    loop = asyncio.get_running_loop()
    addresses = await loop.getaddrinfo(url.hostname, port, type=socket.SOCK_STREAM, proto=socket.IPPROTO_TCP)
    if not addresses or any(not _public_address(record[4][0], allow_loopback=allow_loopback) for record in addresses):
        raise ValueError("Non-public DNS record in live media destination.")
    return addresses


async def _open_checked(url: SplitResult, *, allow_loopback: bool):
    loop = asyncio.get_running_loop()
    addresses = await resolve_live_addresses(url, allow_loopback=allow_loopback)
    for family, kind, protocol, _, destination in addresses:
        sock = socket.socket(family, kind, protocol)
        sock.setblocking(False)
        try:
            await loop.sock_connect(sock, destination)
            return await asyncio.open_connection(sock=sock)
        except OSError:
            sock.close()
        except BaseException:
            sock.close()
            raise
    raise OSError("Live media destination could not be reached.")


async def _read_upstream(reader: asyncio.StreamReader, size: int = 65_536) -> bytes:
    try:
        return await asyncio.wait_for(reader.read(size), _NETWORK_TIMEOUT)
    except OSError as exc:
        raise UpstreamTransportError(f"Upstream read failed ({type(exc).__name__}).") from exc


async def _read_upstream_until(reader: asyncio.StreamReader, separator: bytes) -> bytes:
    try:
        return await asyncio.wait_for(reader.readuntil(separator), _NETWORK_TIMEOUT)
    except (OSError, EOFError, asyncio.LimitOverrunError) as exc:
        raise UpstreamTransportError(f"Incomplete upstream HTTP framing ({type(exc).__name__}).") from exc


async def _copy_exact(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, remaining: int) -> None:
    while remaining:
        data = await _read_upstream(reader, min(65_536, remaining))
        if not data:
            raise UpstreamTransportError(f"Premature upstream EOF with {remaining} body bytes missing.")
        writer.write(data)
        await asyncio.wait_for(writer.drain(), _NETWORK_TIMEOUT)
        remaining -= len(data)


async def _relay_chunked(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    while True:
        line = await _read_upstream_until(reader, b"\r\n")
        token = line[:-2].partition(b";")[0]
        if not token or any(character not in b"0123456789abcdefABCDEF" for character in token):
            raise UpstreamTransportError("Invalid upstream HTTP chunk size.")
        size = int(token, 16)
        writer.write(line)
        if size == 0:
            trailer_bytes = 0
            while True:
                trailer = await _read_upstream_until(reader, b"\r\n")
                trailer_bytes += len(trailer)
                if trailer_bytes > 65_536 or (trailer != b"\r\n" and b":" not in trailer):
                    raise UpstreamTransportError("Invalid upstream HTTP trailers.")
                writer.write(trailer)
                await asyncio.wait_for(writer.drain(), _NETWORK_TIMEOUT)
                if trailer == b"\r\n":
                    return
        await _copy_exact(reader, writer, size)
        ending = await _read_upstream_until(reader, b"\r\n")
        if ending != b"\r\n":
            raise UpstreamTransportError("Invalid upstream HTTP chunk terminator.")
        writer.write(ending)


async def _relay(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, upstream: bool = False) -> None:
    while data := await (_read_upstream(reader) if upstream else reader.read(65_536)):
        writer.write(data)
        await asyncio.wait_for(writer.drain(), _NETWORK_TIMEOUT)
    if writer.can_write_eof():
        writer.write_eof()


async def _relay_response(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, method: str) -> None:
    for _ in range(8):
        response = await _read_upstream_until(reader, b"\r\n\r\n")
        try:
            status_line, *headers = response[:-4].split(b"\r\n")
            version, status, *_ = status_line.split(b" ")
            if version not in {b"HTTP/1.0", b"HTTP/1.1"} or not status.isdigit():
                raise ValueError("Invalid response status")
            status_code = int(status)
            if not 100 <= status_code <= 599:
                raise ValueError("Invalid response status")
            lengths: set[int] = set()
            encodings: list[bytes] = []
            for header in headers:
                name, separator, value = header.partition(b":")
                if not separator or not name or any(character <= 32 or character >= 127 for character in name):
                    raise ValueError("Invalid response header")
                if name.lower() == b"content-length":
                    if not value.strip().isdigit():
                        raise ValueError("Invalid content length")
                    lengths.add(int(value))
                elif name.lower() == b"transfer-encoding":
                    encodings.extend(token.strip().lower() for token in value.split(b","))
            if len(lengths) > 1 or (encodings and (encodings != [b"chunked"] or lengths)):
                raise ValueError("Ambiguous response framing")
        except ValueError as exc:
            raise UpstreamTransportError("Invalid upstream HTTP response.") from exc
        writer.write(response)
        await asyncio.wait_for(writer.drain(), _NETWORK_TIMEOUT)
        if 100 <= status_code < 200:
            if status_code == 101:
                raise UpstreamTransportError("Upstream HTTP protocol upgrades are unsupported.")
            continue
        if method == "HEAD" or status_code in {204, 304}:
            return
        if encodings:
            await _relay_chunked(reader, writer)
        elif lengths:
            await _copy_exact(reader, writer, lengths.pop())
        else:
            await _relay(reader, writer, upstream=True)
        return
    raise UpstreamTransportError("Too many upstream interim HTTP responses.")


async def _forward(
    reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, allow_loopback: bool,
    state: ProxyTransportState,
) -> None:
    upstream = None
    response_started = False
    try:
        request = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), _NETWORK_TIMEOUT)
        line, *headers = request.split(b"\r\n")
        method, target, version = line.decode("ascii").split(" ")
        if method not in {"GET", "HEAD", "CONNECT"} or version not in {"HTTP/1.0", "HTTP/1.1"}:
            raise ValueError("Unsupported live proxy request.")
        url = validate_live_url(f"https://{target}" if method == "CONNECT" else target, allow_loopback=allow_loopback)
        if method == "CONNECT" and (url.path or url.query or not url.port):
            raise ValueError("Invalid tunnel destination.")
        if method != "CONNECT" and url.scheme != "http":
            raise ValueError("HTTPS traffic must use a tunnel.")
        try:
            upstream_reader, upstream = await asyncio.wait_for(
                _open_checked(url, allow_loopback=allow_loopback), _NETWORK_TIMEOUT,
            )
        except (OSError, ValueError) as exc:
            raise UpstreamTransportError(f"Upstream connection failed ({type(exc).__name__}).") from exc
        if method == "CONNECT":
            writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            await writer.drain()
            response_started = True
            c2u = asyncio.create_task(_relay(reader, upstream, upstream=False))
            u2c = asyncio.create_task(_relay(upstream_reader, writer, upstream=True))
            try:
                await u2c
            finally:
                if not c2u.done():
                    c2u.cancel()
                await asyncio.gather(c2u, return_exceptions=True)
        else:
            path = url.path or "/"
            if url.query:
                path += f"?{url.query}"
            forwarded = [f"{method} {path} HTTP/1.0".encode("ascii"), f"Host: {url.netloc}".encode("ascii")]
            allowed = {b"range", b"user-agent", b"accept", b"referer", b"icy-metadata"}
            forwarded.extend(header for header in headers if header.partition(b":")[0].lower() in allowed)
            try:
                upstream.write(b"\r\n".join([*forwarded, b"Connection: close", b"", b""]))
                await upstream.drain()
            except OSError as exc:
                raise UpstreamTransportError(f"Upstream request failed ({type(exc).__name__}).") from exc
            response_started = True
            await _relay_response(upstream_reader, writer, method)
    except (OSError, ValueError, EOFError, asyncio.LimitOverrunError, ExceptionGroup) as exc:
        state.record_error(exc)
        if not response_started:
            writer.write(b"HTTP/1.0 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
        elif state.error is not None:
            writer.transport.abort()
    finally:
        if upstream is not None:
            upstream.close()
            with suppress(OSError):
                await upstream.wait_closed()
        writer.close()
        with suppress(OSError):
            await writer.wait_closed()


@asynccontextmanager
async def live_media_proxy(*, allow_loopback: bool = False, state: ProxyTransportState | None = None):
    """Proxy each FFmpeg HTTP request, validating and pinning DNS for every connection."""
    connections: set[asyncio.Task[None]] = set()
    state = state if state is not None else ProxyTransportState()

    def connect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.create_task(_forward(reader, writer, allow_loopback=allow_loopback, state=state))
        connections.add(task)
        task.add_done_callback(connections.discard)

    async with await asyncio.start_server(connect, host="127.0.0.1", port=0, limit=16_384) as server:
        try:
            yield f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        finally:
            server.close()
            for task in connections:
                task.cancel()
            await asyncio.gather(*connections, return_exceptions=True)
