"""Destination-checked HTTP transport for untrusted live media and its redirects."""

from __future__ import annotations

import asyncio
import ipaddress
import socket
from contextlib import asynccontextmanager, suppress
from urllib.parse import SplitResult, urlsplit

_NETWORK_TIMEOUT = 30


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


async def _relay(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    while data := await asyncio.wait_for(reader.read(65_536), _NETWORK_TIMEOUT):
        writer.write(data)
        await asyncio.wait_for(writer.drain(), _NETWORK_TIMEOUT)
    if writer.can_write_eof():
        writer.write_eof()


async def _forward(reader: asyncio.StreamReader, writer: asyncio.StreamWriter, *, allow_loopback: bool) -> None:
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
        upstream_reader, upstream = await asyncio.wait_for(
            _open_checked(url, allow_loopback=allow_loopback), _NETWORK_TIMEOUT,
        )
        if method == "CONNECT":
            writer.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
            await writer.drain()
            response_started = True
            async with asyncio.TaskGroup() as relay:
                relay.create_task(_relay(reader, upstream))
                relay.create_task(_relay(upstream_reader, writer))
        else:
            path = url.path or "/"
            if url.query:
                path += f"?{url.query}"
            forwarded = [f"{method} {path} HTTP/1.0".encode("ascii"), f"Host: {url.netloc}".encode("ascii")]
            allowed = {b"range", b"user-agent", b"accept", b"referer", b"icy-metadata"}
            forwarded.extend(header for header in headers if header.partition(b":")[0].lower() in allowed)
            upstream.write(b"\r\n".join([*forwarded, b"Connection: close", b"", b""]))
            await upstream.drain()
            response_started = True
            await _relay(upstream_reader, writer)
    except (OSError, ValueError, EOFError, asyncio.LimitOverrunError, ExceptionGroup):
        if not response_started:
            writer.write(b"HTTP/1.0 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
    finally:
        if upstream is not None:
            upstream.close()
            with suppress(OSError):
                await upstream.wait_closed()
        writer.close()
        with suppress(OSError):
            await writer.wait_closed()


@asynccontextmanager
async def live_media_proxy(*, allow_loopback: bool = False):
    """Proxy each FFmpeg HTTP request, validating and pinning DNS for every connection."""
    connections: set[asyncio.Task[None]] = set()

    def connect(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.create_task(_forward(reader, writer, allow_loopback=allow_loopback))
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
