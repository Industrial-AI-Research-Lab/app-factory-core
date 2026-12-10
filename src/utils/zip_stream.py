"""A ZIP written piece by piece as its files are read, so neither a file nor the archive is
held whole: ``zipfile`` would write the central directory in one call at the end, holding
all of it at once, where this sends it in pieces of at most 64 KiB."""

import struct
import zlib
from datetime import datetime, timezone
from typing import AsyncIterable, AsyncIterator, Iterator, List, NamedTuple, Optional

# Not zipfile's 2 GiB: macOS Archive Utility cannot extract an entry whose sizes come after
# its data and are ZIP64 in the central directory, so sizes stay 32-bit while they fit.
ZIP64_LIMIT = 0xFFFFFFFE
_COUNT_LIMIT = 0xFFFF
_PIECE_BYTES = 64 * 1024

_LOCAL = struct.Struct("<4s2B4HL2L2H")
_DESCRIPTOR = struct.Struct("<4sLLL")
_DESCRIPTOR64 = struct.Struct("<4sLQQ")
_CENTRAL = struct.Struct("<4s4B4HL2L5H2L")
_END64 = struct.Struct("<4sQ2H2L4Q")
_LOCATOR64 = struct.Struct("<4sLQL")
_END = struct.Struct("<4s4H2LH")

_UTF8_NAME_AND_TRAILING_SIZES = 0x0800 | 0x0008
_VERSION = 20
_VERSION64 = 45
_UNIX = 3
_REGULAR_FILE_0644 = 0o100644 << 16
_MARK32 = 0xFFFFFFFF


class ZipEntryTooLarge(Exception):
    pass


class _Entry(NamedTuple):
    name: bytes
    offset: int
    crc: int
    size: int
    dos_time: int
    dos_date: int
    unix_time: int
    zip64: bool


class ZipStream:
    def __init__(self, *, zip64_limit: int = ZIP64_LIMIT, count_limit: int = _COUNT_LIMIT):
        self._zip64_limit = zip64_limit
        self._count_limit = count_limit
        self._entries: List[_Entry] = []
        self._offset = 0

    async def file(
        self,
        name: str,
        chunks: AsyncIterable[bytes],
        *,
        size: Optional[int] = None,
        modified: Optional[datetime] = None,
    ) -> AsyncIterator[bytes]:
        """The entry's header, then each chunk as it arrives, then its checksum and size.
        A size that is not known in advance gets ZIP64 fields, since it may need them."""
        encoded = name.encode("utf-8")
        zip64 = size is None or size > self._zip64_limit
        dos_time, dos_date, unix_time = _stamp(modified)
        offset = self._offset
        extra = (struct.pack("<HHQQ", 1, 16, 0, 0) if zip64 else b"") + _unix_extra(unix_time)
        yield self._sent(
            _LOCAL.pack(
                b"PK\x03\x04", _VERSION64 if zip64 else _VERSION, 0, _UTF8_NAME_AND_TRAILING_SIZES, 0,
                dos_time, dos_date, 0, 0, 0, len(encoded), len(extra),
            )
            + encoded
            + extra
        )
        crc = 0
        length = 0
        async for chunk in chunks:
            if not chunk:
                continue
            length += len(chunk)
            if not zip64 and length > self._zip64_limit:
                raise ZipEntryTooLarge(f"{name} grew past {self._zip64_limit} bytes after it was opened smaller")
            crc = zlib.crc32(chunk, crc)
            yield self._sent(chunk)
        descriptor = _DESCRIPTOR64 if zip64 else _DESCRIPTOR
        yield self._sent(descriptor.pack(b"PK\x07\x08", crc, length, length))
        self._entries.append(_Entry(encoded, offset, crc, length, dos_time, dos_date, unix_time, zip64))

    def end(self) -> Iterator[bytes]:
        """The central directory and the end records. Call it only after every entry ended:
        an archive cut short must stay without them, so that no reader takes it as whole."""
        directory_offset = self._offset
        piece = bytearray()
        for entry in self._entries:
            record = self._central_record(entry)
            if piece and len(piece) + len(record) > _PIECE_BYTES:
                yield self._sent(bytes(piece))
                piece = bytearray()
            piece += record
        directory_size = self._offset + len(piece) - directory_offset
        count = len(self._entries)
        ending = bytearray()
        if count > self._count_limit or max(directory_offset, directory_size) > self._zip64_limit:
            end64_offset = self._offset + len(piece)
            ending += _END64.pack(
                b"PK\x06\x06", 44, _VERSION64, _VERSION64, 0, 0, count, count, directory_size, directory_offset
            )
            ending += _LOCATOR64.pack(b"PK\x06\x07", 0, end64_offset, 1)
        ending += _END.pack(
            b"PK\x05\x06", 0, 0, min(count, 0xFFFF), min(count, 0xFFFF),
            min(directory_size, _MARK32), min(directory_offset, _MARK32), 0,
        )
        if piece and len(piece) + len(ending) > _PIECE_BYTES:
            yield self._sent(bytes(piece))
            piece = bytearray()
        yield self._sent(bytes(piece + ending))

    def _central_record(self, entry: _Entry) -> bytes:
        large = entry.size > self._zip64_limit
        far = entry.offset > self._zip64_limit
        fields = ([entry.size, entry.size] if large else []) + ([entry.offset] if far else [])
        extra = (struct.pack(f"<HH{len(fields)}Q", 1, 8 * len(fields), *fields) if fields else b"")
        extra += _unix_extra(entry.unix_time)
        version = _VERSION64 if fields or entry.zip64 else _VERSION
        size = _MARK32 if large else entry.size
        return (
            _CENTRAL.pack(
                b"PK\x01\x02", version, _UNIX, version, 0, _UTF8_NAME_AND_TRAILING_SIZES, 0,
                entry.dos_time, entry.dos_date, entry.crc, size, size, len(entry.name), len(extra), 0, 0, 0,
                _REGULAR_FILE_0644, _MARK32 if far else entry.offset,
            )
            + entry.name
            + extra
        )

    def _sent(self, piece: bytes) -> bytes:
        self._offset += len(piece)
        return piece


def _stamp(modified: Optional[datetime]):
    """DOS time and date, which hold 1980 to 2107 in steps of two seconds, and Unix seconds,
    all in UTC; a time without a zone is taken as UTC."""
    moment = modified or datetime.now(timezone.utc)
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    moment = moment.astimezone(timezone.utc)
    unix_time = max(-(1 << 31), min(int(moment.timestamp()), (1 << 31) - 1))
    if moment.year < 1980:
        dos = (1980, 1, 1, 0, 0, 0)
    elif moment.year > 2107:
        dos = (2107, 12, 31, 23, 59, 58)
    else:
        dos = (moment.year, moment.month, moment.day, moment.hour, moment.minute, moment.second)
    year, month, day, hour, minute, second = dos
    return hour << 11 | minute << 5 | second // 2, (year - 1980) << 9 | month << 5 | day, unix_time


def _unix_extra(unix_time: int) -> bytes:
    # The extended timestamp field: unzip and bsdtar restore the exact time from it, where the
    # DOS time alone reads as local time.
    return struct.pack("<HHBi", 0x5455, 5, 1, unix_time)
