#!/usr/bin/env python3
"""
nex_arrow.py - Master Orchestrator Shell & CLI Entrypoint (<= 150 LOC).
Zero-Copy Shared-Memory PyArrow IPC & Pyroaring Filter Fabric for Multi-Agent Swarms.
"""
from __future__ import annotations

import argparse
import sys
from typing import List

import pyarrow as pa
import nex_arrow_components as _comp
from nex_init.router import install_parent_proxy

__version__ = "0.2.0"

Ring = _comp.Ring
ReadLease = _comp.ReadLease
WriteLease = _comp.WriteLease
SLOT_SIZE = _comp.SLOT_SIZE
ArrowBatchLease = _comp.ArrowBatchLease
acquire_record_batch = _comp.acquire_record_batch
publish_record_batch = _comp.publish_record_batch
schema_fingerprint = _comp.schema_fingerprint
arrow_boolean_mask = _comp.arrow_boolean_mask
intersection_union = _comp.intersection_union
query_arrow = _comp.query_arrow


class SharedMemoryArrow:
    """High-level Pythonic wrapper for lane-sharded zero-copy Arrow IPC."""
    def __init__(self, lane_name: str = "telemetry", capacity: int = 8, create: bool = True):
        self.name = f"/nex_arrow_{lane_name}"
        self._create = create
        if create:
            try:
                Ring.unlink(self.name)
            except OSError:
                pass
            self.ring = Ring.create(self.name, capacity=capacity)
        else:
            self.ring = Ring.open(self.name)

    def publish(self, batch: pa.RecordBatch) -> bool:
        return publish_record_batch(self.ring, batch)

    def acquire(self) -> ArrowBatchLease | None:
        return acquire_record_batch(self.ring)

    def close(self) -> None:
        self.ring.close()

    def unlink(self) -> None:
        self.ring.close()
        try:
            Ring.unlink(self.name)
        except OSError:
            pass

    def __enter__(self) -> "SharedMemoryArrow":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if self._create:
            self.unlink()
        else:
            self.close()


def run_cli(argv: List[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="nex-arrow",
        description="Zero-Copy Shared-Memory PyArrow IPC & Pyroaring Filter Fabric.",
    )
    parser.add_argument("--lane", "-l", default="telemetry", help="Target shared memory lane.")
    parser.add_argument("--clean", action="store_true", help="Unlink target lane shared memory.")
    parser.add_argument("--version", "-v", action="version", version=f"%(prog)s {__version__}")
    args = parser.parse_args(argv)

    if args.clean:
        try:
            Ring.unlink(f"/nex_arrow_{args.lane}")
            sys.stdout.write(f"[✓] Unlinked shared memory lane: {args.lane}\n")
        except OSError:
            sys.stdout.write(f"[ℹ] Shared memory lane '{args.lane}' already clean.\n")
        return 0

    sys.stdout.write(f"nex-arrow v{__version__} | Active lane: {args.lane} | Slot size: {SLOT_SIZE} bytes\n")
    return 0


def main() -> None:
    sys.exit(run_cli(sys.argv[1:]))


__getattr__, __dir__, __all__ = install_parent_proxy(globals(), __file__, __name__)

if __name__ == "__main__":
    main()