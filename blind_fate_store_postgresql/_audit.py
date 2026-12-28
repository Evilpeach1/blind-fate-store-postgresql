"""The log chain covers every result. A revision only authorizes skipping rule replay."""

from dataclasses import dataclass
from hashlib import sha256
from uuid import UUID

from blind_fate.runtime import FormatError

_NO_REQUEST = bytes(16)


def encode_revision(revision: str) -> bytes:
    if type(revision) is not str or not 1 <= len(revision) <= 256:
        raise FormatError("invalid_replay_revision")
    try:
        return revision.encode("utf-8")
    except UnicodeEncodeError:
        raise FormatError("invalid_replay_revision") from None


def extend(previous: bytes, body: bytes, key: UUID | None) -> bytes:
    step = sha256(previous)
    step.update(_NO_REQUEST if key is None else key.bytes)
    step.update(body)
    return step.digest()


def _seal(offset: int, snapshot: bytes, revision: bytes | None, digest: bytes) -> bytes:
    result = sha256(sha256(revision or b"").digest())
    result.update(offset.to_bytes(8, "big"))
    result.update(digest)
    result.update(snapshot)
    return result.digest()


@dataclass(frozen=True, slots=True)
class Tip:
    """A single snapshot of the database head, independent of the reader's rules."""

    offset: int
    snapshot: bytes | None
    revision: bytes | None
    digest: bytes
    seal: bytes | None

    @classmethod
    def empty(cls, identity: bytes) -> "Tip":
        return cls(0, None, None, sha256(identity).digest(), None)

    def verify(self) -> None:
        if self.snapshot is not None and self.seal != _seal(
            self.offset, self.snapshot, self.revision, self.digest
        ):
            raise FormatError("verified_history_changed")

    def append(
        self, results: tuple[bytes, ...], snapshot: bytes, revision: bytes | None, key: UUID | None
    ) -> tuple["Tip", list[bytes]]:
        digest = self.digest
        chain = []
        for body in results:
            digest = extend(digest, body, key)
            chain.append(digest)
            key = None  # Only the first row has a link to the batch receipt.
        offset = self.offset + len(results)
        seal = _seal(offset, snapshot, revision, digest)
        return Tip(offset, snapshot, revision, digest, seal), chain
