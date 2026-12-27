"""A duplex HTTP/2 transport using asyncio and hyper-h2."""

from __future__ import annotations

import asyncio
import errno
import json
import os
import ssl
from collections.abc import AsyncIterable, AsyncIterator
from dataclasses import dataclass, field
from urllib.parse import unquote, urlsplit

from h2.config import H2Configuration
from h2.connection import H2Connection
from h2.errors import ErrorCodes
from h2.events import (
    ConnectionTerminated,
    DataReceived,
    RemoteSettingsChanged,
    ResponseReceived,
    StreamEnded,
    StreamReset,
    TrailersReceived,
    WindowUpdated,
)
from h2.exceptions import NoSuchStreamError
from h2.settings import SettingCodes

from .config import Http2Config, default_http2_config, validate_http2_config
from .http import Request, Response


class TransportError(ConnectionError):
    def __init__(self, message: str, *, unprocessed: bool = False):
        self.unprocessed = unprocessed
        super().__init__(message)


@dataclass
class Stream:
    headers: asyncio.Future[tuple[int, dict[str, str]]]
    # The receive window bounds data buffered until the consumer acknowledges it.
    chunks: asyncio.Queue[tuple[bytes, int] | BaseException | None] = field(
        default_factory=asyncio.Queue
    )
    writer: asyncio.Task[None] | None = None
    ended: bool = False
    unacknowledged: int = 0


class Session:
    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        scheme: str,
        authority: str,
        config: Http2Config,
    ) -> None:
        self.reader = reader
        self.writer = writer
        self.scheme = scheme
        self.authority = authority
        self.connection = H2Connection(
            H2Configuration(client_side=True, header_encoding="utf-8")
        )
        self.streams: dict[int, Stream] = {}
        self.writers: set[asyncio.Task[None]] = set()
        self.changed = asyncio.Event()
        self.closed = False
        self.retired = False
        # Configure the windows, keeping the connection window much larger than the
        # stream window, so that a single stalled stream cannot consume the whole
        # connection window.
        self.connection.initiate_connection()
        settings: dict[int, int] = {
            SettingCodes.INITIAL_WINDOW_SIZE: config["stream_window_size"]
        }
        max_concurrent_streams = config.get("max_concurrent_streams")
        if max_concurrent_streams is not None:
            settings[SettingCodes.MAX_CONCURRENT_STREAMS] = max_concurrent_streams
        self.connection.update_settings(settings)
        increment = config["connection_window_size"] - 65535
        if increment > 0:
            self.connection.increment_flow_control_window(increment)
        self._flush()
        self.reader_task = asyncio.create_task(self._read())

    @classmethod
    async def connect(
        cls,
        url: str,
        config: Http2Config | None = None,
        *,
        connect_timeout: float | None = None,
    ) -> Session:
        if config is None:
            config = default_http2_config()
        validate_http2_config(config)
        if url.startswith("http+unix://"):
            path = resolve_unix_socket_path(unquote(url.removeprefix("http+unix://")))
            async with asyncio.timeout(connect_timeout):
                reader, writer = await asyncio.open_unix_connection(path)
            return cls(reader, writer, "http", "localhost", config)
        uri = urlsplit(url)
        if uri.scheme not in ("http", "https") or uri.hostname is None:
            raise ValueError("invalid HTTP/2 URL")
        context = None
        if uri.scheme == "https":
            context = ssl.create_default_context()
            context.set_alpn_protocols(["h2"])
        async with asyncio.timeout(connect_timeout):
            reader, writer = await asyncio.open_connection(
                uri.hostname,
                uri.port or (443 if context else 80),
                ssl=context,
            )
        if (
            context
            and writer.get_extra_info("ssl_object").selected_alpn_protocol() != "h2"
        ):
            writer.close()
            await writer.wait_closed()
            raise ValueError("failed to negotiate the HTTP/2 protocol")
        return cls(reader, writer, uri.scheme, uri.netloc, config)

    async def send(self, request: Request) -> Response:
        while True:
            if self.closed or self.retired:
                raise TransportError("the HTTP/2 session is closed", unprocessed=True)
            self.changed.clear()
            if (
                self.connection.open_outbound_streams
                < self.connection.remote_settings.max_concurrent_streams
            ):
                break
            await self.changed.wait()
        stream_id = self.connection.get_next_available_stream_id()
        stream = Stream(asyncio.get_running_loop().create_future())
        self.streams[stream_id] = stream
        headers = [
            (":method", request.method),
            (":scheme", self.scheme),
            (":authority", self.authority),
            (":path", str(request.uri)),
        ]
        for key, value in request.headers.items():
            if isinstance(value, list):
                headers.extend((key.lower(), item) for item in value)
            else:
                headers.append((key.lower(), str(value)))
        try:
            self.connection.send_headers(
                stream_id, headers, end_stream=request.body is None
            )
            self._flush()
            if request.body is not None:
                stream.writer = asyncio.create_task(
                    self._write_body(stream_id, stream, request.body)
                )
                self.writers.add(stream.writer)
                stream.writer.add_done_callback(self.writers.discard)
            # Read response headers while the request body is still being produced.
            status, headers = await stream.headers
            return Response(
                status,
                headers,
                self._body(stream_id, stream),
                close=lambda: self._release(stream_id, stream),
            )
        except BaseException:
            self._release(stream_id, stream)
            raise

    async def _write_body(
        self, stream_id: int, stream: Stream, body: AsyncIterable[bytes]
    ) -> None:
        try:
            chunks = body.__aiter__()
            try:
                async for chunk in chunks:
                    offset = 0
                    while offset < len(chunk):
                        self.changed.clear()
                        if self.closed:
                            raise TransportError("the HTTP/2 session is closed")
                        length = min(
                            self.connection.local_flow_control_window(stream_id),
                            self.connection.max_outbound_frame_size,
                        )
                        if length <= 0:
                            await self.changed.wait()
                            continue
                        data = chunk[offset : offset + length]
                        self.connection.send_data(stream_id, data)
                        offset += len(data)
                        self._flush()
                        await self.writer.drain()
                        await asyncio.sleep(0)
            finally:
                close = getattr(chunks, "aclose", None)
                if close is not None:
                    await close()
            self.connection.end_stream(stream_id)
            self._flush()
            self.changed.set()
        except asyncio.CancelledError as error:
            if self.streams.get(stream_id) is stream and not self.closed:
                self._fail_stream(stream, error)
                self._release(stream_id, stream)
            raise
        except Exception as error:
            self._fail_stream(stream, error)
            self._release(stream_id, stream)

    async def _body(self, stream_id: int, stream: Stream) -> AsyncIterator[bytes]:
        try:
            while True:
                chunk = await stream.chunks.get()
                if isinstance(chunk, BaseException):
                    raise chunk
                if chunk is None:
                    return
                data, length = chunk
                try:
                    yield data
                finally:
                    if not self.closed and self.streams.get(stream_id) is stream:
                        stream.unacknowledged -= length
                        self.connection.acknowledge_received_data(length, stream_id)
                        self._flush()
        finally:
            self._release(stream_id, stream)

    async def _read(self) -> None:
        try:
            while data := await self.reader.read(65536):
                for event in self.connection.receive_data(data):
                    if isinstance(event, ConnectionTerminated):
                        # Mark the requests that the server did not process.
                        message = f"the HTTP/2 session terminated: {event.error_code}"
                        for stream_id, stream in list(self.streams.items()):
                            if stream_id > (event.last_stream_id or 0):
                                error = TransportError(message, unprocessed=True)
                                self._fail_stream(stream, error)
                        raise TransportError(message)
                    if isinstance(event, (RemoteSettingsChanged, WindowUpdated)):
                        self.changed.set()
                    stream_id = getattr(event, "stream_id", None)
                    stream = self.streams.get(stream_id)
                    if stream is None:
                        continue
                    if isinstance(event, ResponseReceived):
                        headers = {
                            key.decode()
                            if isinstance(key, bytes)
                            else key: value.decode()
                            if isinstance(value, bytes)
                            else value
                            for key, value in event.headers
                        }
                        if not stream.headers.done():
                            stream.headers.set_result(
                                (int(headers.pop(":status")), headers)
                            )
                    elif isinstance(event, DataReceived):
                        stream.unacknowledged += event.flow_controlled_length
                        stream.chunks.put_nowait(
                            (event.data, event.flow_controlled_length)
                        )
                    elif isinstance(event, TrailersReceived):
                        headers = dict(event.headers)
                        if headers.get("x-tg-event") == "error":
                            from .error import Error

                            try:
                                data = headers.get("x-tg-data")
                                if data is None:
                                    raise ValueError("missing data")
                                error = Error.from_data(json.loads(data))
                            except Exception as error_:
                                error = error_
                            self._fail_stream(stream, error)
                    elif isinstance(event, StreamEnded):
                        stream.ended = True
                        stream.chunks.put_nowait(None)
                        self.changed.set()
                    elif isinstance(event, StreamReset):
                        self._fail_stream(
                            stream,
                            TransportError(
                                f"the HTTP/2 stream reset: {event.error_code}",
                                unprocessed=event.error_code
                                == ErrorCodes.REFUSED_STREAM,
                            ),
                        )
                        self._release(event.stream_id, stream)
                self._flush()
                await self.writer.drain()
            raise TransportError("the HTTP/2 connection closed")
        except asyncio.CancelledError:
            raise
        except Exception as error:
            self.closed = True
            self.changed.set()
            for stream in list(self.streams.values()):
                if not stream.ended:
                    self._fail_stream(stream, error)
            for stream in self.streams.values():
                if stream.writer and not stream.writer.cancelling():
                    stream.writer.cancel()
            self.writer.close()

    def _flush(self) -> None:
        data = self.connection.data_to_send()
        if data:
            self.writer.write(data)

    @staticmethod
    def _fail_stream(stream: Stream, error: BaseException) -> None:
        if not stream.headers.done():
            stream.headers.set_exception(error)
        stream.chunks.put_nowait(error)

    def _release(self, stream_id: int, stream: Stream) -> None:
        if self.streams.pop(stream_id, None) is None:
            return
        if (
            stream.writer
            and stream.writer is not asyncio.current_task()
            and not stream.writer.done()
            and not stream.writer.cancelling()
        ):
            stream.writer.cancel()
        if not self.closed:
            try:
                self.connection.reset_stream(stream_id)
            except NoSuchStreamError:
                # A closed or unopened stream does not need a reset.
                pass
            # Reclaim queued and yielded data exactly once.
            if stream.unacknowledged:
                self.connection.acknowledge_received_data(
                    stream.unacknowledged, stream_id
                )
                stream.unacknowledged = 0
            self._flush()
        stream.chunks.put_nowait(None)
        self.changed.set()
        if self.retired and not self.streams:
            self.writer.close()

    def retire(self) -> None:
        self.retired = True
        self.changed.set()
        if not self.streams:
            self.writer.close()

    async def close(self) -> None:
        self.closed = True
        self.changed.set()
        tasks = [self.reader_task, *self.writers]
        for stream in self.streams.values():
            if not stream.ended:
                self._fail_stream(
                    stream, TransportError("the HTTP/2 session is closed")
                )
        for task in tasks:
            if not task.cancelling():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.streams.clear()
        self.writer.close()
        await self.writer.wait_closed()


def resolve_unix_socket_path(path: str) -> str:
    """Follow the symlink that a server creates for a socket path too long to bind."""
    try:
        return os.readlink(path)
    except OSError as error:
        if error.errno == errno.EINVAL:
            return path
        raise
