from __future__ import annotations

import hashlib

from .ring import Ring, SLOT_SIZE


def schema_fingerprint(schema) -> str:
    return hashlib.sha256(schema.serialize().to_pybytes()).hexdigest()


class ArrowBatchLease:
    def __init__(self, lease, batch, reader):
        self._lease = lease
        self.batch = batch
        self._reader = reader

    def release(self) -> None:
        self._lease.release()

    def __enter__(self) -> "ArrowBatchLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if not self._lease._released:
            self.release()


def publish_record_batch(ring: Ring, batch) -> bool:
    import pyarrow as pa
    import pyarrow.ipc as ipc

    lease = ring.reserve()
    if lease is None:
        return False
    try:
        target = pa.py_buffer(lease.buffer)
        sink = pa.FixedSizeBufferWriter(target)
        writer = ipc.new_stream(sink, batch.schema)
        writer.write_batch(batch)
        writer.close()
        length = sink.tell()
        if length > SLOT_SIZE:
            lease.abort()
            raise ValueError("serialized Arrow stream exceeds the fixed slot bound")
        lease.commit(length)
        return True
    except BaseException:
        if not lease._done:
            lease.abort()
        raise


def acquire_record_batch(ring: Ring) -> ArrowBatchLease | None:
    import pyarrow as pa
    import pyarrow.ipc as ipc

    while True:
        lease = ring.acquire()
        if lease is None:
            return None
        if lease.length == 0:
            lease.release()
            continue
        buffer = pa.py_buffer(lease.buffer)
        reader = ipc.open_stream(buffer)
        batch = reader.read_next_batch()
        return ArrowBatchLease(lease, batch, reader)