"""An application-side client; no retry logic or database code in rules."""

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from threading import Lock
from types import TracebackType
from typing import Self
from uuid import UUID

from blind_fate import BusyError, ClosedError, Gap, InvalidError, Result, Sample
from blind_fate.runtime import (
    Codec,
    DeadlineError,
    FormatError,
    Limits,
    Plugin,
    Runtime,
    StaleWriterError,
    StorageError,
    WorkerLostError,
)

from ._requests import Request, RequestStore, identify
from ._schema import check_dsn

_MAX_ATTEMPTS = 3
_DEFAULT_LIMITS = Limits()


def _note_cleanup_error(error: BaseException, cleanup: BaseException) -> None:
    error.add_note(f"Resource cleanup failed ({type(cleanup).__name__}). Retry close().")


class Client[S, V, E]:
    """Submit one request at a time; use separate clients for concurrent producers."""

    def __init__(self, plugin: Plugin[S, V, E], path: Path, *, dsn: str, limits: Limits = _DEFAULT_LIMITS):
        check_dsn(dsn)
        if type(plugin) is not Plugin:
            raise InvalidError("invalid_runtime")
        self._plugin = plugin
        self._path = path
        self._dsn = dsn
        self._limits = limits
        self._codec = Codec(plugin.records)
        self._lock = Lock()
        self._closed = False
        self._store: RequestStore
        self._runtime: Runtime[S, V, E] | None = None
        self._writer()

    def _factory(self, path: Path, identity: bytes) -> RequestStore:
        self._store = RequestStore(path, identity, dsn=self._dsn)
        return self._store

    def _writer(self) -> Runtime[S, V, E]:
        if self._runtime is not None and self._runtime.stats().closed:
            self._disconnect()
        if self._runtime is None:
            self._runtime = Runtime(
                self._plugin, self._path, store_factory=self._factory, limits=self._limits
            )
        return self._runtime

    def _disconnect(self, failure: BaseException | None = None) -> bool:
        if self._runtime is None:
            return True
        try:
            self._runtime.close()
        except BaseException as cleanup:
            # Keep the runtime for an explicit close() retry. Never replace it while still owned.
            self._closed = True
            if failure is None:
                raise
            _note_cleanup_error(failure, cleanup)
            return False
        self._runtime = None
        return True

    @contextmanager
    def _exclusive(self) -> Iterator[None]:
        if not self._lock.acquire(blocking=False):
            raise BusyError("runtime_busy")
        try:
            yield
        finally:
            self._lock.release()

    def __enter__(self) -> Self:
        if self._closed:
            raise ClosedError("runtime_closed")
        return self

    def __exit__(
        self, kind: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        try:
            self.close()
        except BaseException as cleanup:
            if exc is None:
                raise
            _note_cleanup_error(exc, cleanup)

    def close(self) -> None:
        with self._exclusive():
            self._closed = True
            self._disconnect()

    def accept(self, item: Sample | Gap, *, request_id: UUID) -> Result[S, V, E]:
        return self.accept_many((item,), request_id=request_id)[0]

    def accept_many(
        self, items: tuple[Sample | Gap, ...], *, request_id: UUID
    ) -> tuple[Result[S, V, E], ...]:
        """A stable request_id is scoped to this stream and the entire ordered batch."""
        with self._exclusive():
            if self._closed:
                raise ClosedError("runtime_closed")
            request = identify(self._codec, request_id, items)
            try:
                return self._submit(request, items)
            except FormatError as failure:
                # Bad history or receipt: stop this client, don't try more writes.
                self._closed = True
                self._disconnect(failure)
                raise

    def _submit(self, request: Request, items: tuple[Sample | Gap, ...]) -> tuple[Result[S, V, E], ...]:
        remaining = _MAX_ATTEMPTS
        while True:
            writer = self._writer()
            try:
                saved = self._lookup(writer, request, len(items))
                if saved is not None:
                    return saved
                return self._write(writer, request, items)
            except StorageError as failure:
                if not self._disconnect(failure):
                    raise
                if isinstance(failure, StaleWriterError) and remaining > 1:
                    remaining -= 1
                    continue
                # The last competing writer may itself have submitted our request.
                saved = self._reconcile(request, len(items), failure)
                if saved is None:
                    raise
                return saved

    def _reconcile(
        self, request: Request, size: int, failure: StorageError
    ) -> tuple[Result[S, V, E], ...] | None:
        """An unknown outcome or exhausted budget allows one fresh lookup, never another write."""
        try:
            return self._lookup(self._writer(), request, size)
        except (StorageError, WorkerLostError) as lookup_error:
            self._disconnect(failure)
            raise failure from lookup_error

    def _write(
        self, writer: Runtime[S, V, E], request: Request, items: tuple[Sample | Gap, ...]
    ) -> tuple[Result[S, V, E], ...]:
        self._store.pending = request
        try:
            return writer.accept_many(items)
        except WorkerLostError as failure:
            # A peer may have advanced between the initial miss and rule execution.
            # Any newly committed receipt is beyond our offset: lookup raises a
            # conflict in that case. An unchanged head preserves the original error.
            if not isinstance(failure, DeadlineError) and not writer.stats().closed:
                self._store.lookup(request, len(items), writer.snapshot().offset)
            raise
        finally:
            self._store.pending = None

    def _lookup(
        self, writer: Runtime[S, V, E], request: Request, size: int
    ) -> tuple[Result[S, V, E], ...] | None:
        receipt = self._store.lookup(request, size, writer.snapshot().offset)
        if receipt is None:
            return None
        last, checksum = receipt
        rows = writer.history(after=last - size, limit=size)
        if len(rows) != size or request.checksum(tuple(map(self._codec.encode, rows))) != checksum:
            raise FormatError("wrong_page")
        return rows
