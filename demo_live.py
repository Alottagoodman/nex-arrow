import multiprocessing as mp
import os
import sys
import time
import uuid

import pyarrow as pa
from nex_arrow import (
    SharedMemoryArrow,
    arrow_boolean_mask,
    intersection_union,
    query_arrow,
    schema_fingerprint,
)

# Unique lane per execution to avoid collision
LANE_NAME = f"hft_{uuid.uuid4().hex[:8]}"
NUM_RECORDS = 50_000


def producer_worker(lane_name: str, ready_event, done_event):
    """Producer Process (PID A)."""
    print(f"[PRODUCER (PID {os.getpid()})] Initializing shared memory lane: /nex_arrow_{lane_name}...")
    bus = SharedMemoryArrow(lane_name, capacity=8, create=True)

    print(f"[PRODUCER (PID {os.getpid()})] Generating {NUM_RECORDS:,} structured market records...")
    ids = pa.array(list(range(NUM_RECORDS)), type=pa.int64())
    symbols = pa.array(["AAPL", "NVDA", "MSFT", "GOOG", "AMZN"] * (NUM_RECORDS // 5))
    prices = pa.array([150.25 + (i * 0.01) for i in range(NUM_RECORDS)], type=pa.float64())
    volumes = pa.array([100 * (i % 10 + 1) for i in range(NUM_RECORDS)], type=pa.int32())

    batch = pa.RecordBatch.from_arrays([ids, symbols, prices, volumes], names=["id", "symbol", "price", "volume"])
    payload_mib = batch.nbytes / (1024 * 1024)
    print(f"[PRODUCER (PID {os.getpid()})] Batch payload size: {payload_mib:.2f} MiB (Slot Limit: 16.00 MiB)")
    print(f"[PRODUCER (PID {os.getpid()})] Schema Fingerprint: {schema_fingerprint(batch.schema)[:16]}...")

    # Measure publish latency
    t0 = time.perf_counter_ns()
    success = bus.publish(batch)
    t1 = time.perf_counter_ns()
    publish_micros = (t1 - t0) / 1_000.0

    if not success:
        raise RuntimeError("Failed to publish RecordBatch to shared memory lane")

    print(f"[PRODUCER (PID {os.getpid()})] ✓ Published {NUM_RECORDS:,} records in {publish_micros:.2f} µs!")

    # Signal consumer that batch is committed in shared memory
    ready_event.set()

    # Wait until consumer finishes reading before closing
    done_event.wait(timeout=10.0)
    bus.unlink()
    print(f"[PRODUCER (PID {os.getpid()})] ✓ Unlinked shared memory lane. Complete.")


def consumer_worker(lane_name: str, ready_event, done_event):
    """Consumer Process (PID B)."""
    # Wait for producer to commit batch to shared memory
    if not ready_event.wait(timeout=5.0):
        raise TimeoutError("Consumer timed out waiting for producer ready event")

    print(f"\n[CONSUMER (PID {os.getpid()})] Attaching to existing lane: /nex_arrow_{lane_name}...")
    bus = SharedMemoryArrow(lane_name, capacity=8, create=False)

    # Measure acquire latency
    t0 = time.perf_counter_ns()
    lease = bus.acquire()
    t1 = time.perf_counter_ns()
    acquire_micros = (t1 - t0) / 1_000.0

    if lease is None:
        print("[CONSUMER] Error: Failed to acquire lease!")
        done_event.set()
        sys.exit(1)

    batch = lease.batch
    print(f"[CONSUMER (PID {os.getpid()})] ✓ Acquired zero-copy Arrow batch in {acquire_micros:.2f} µs!")
    print(f"[CONSUMER (PID {os.getpid()})] Physical RAM pointer address: {hex(lease._lease.address)}")
    print(f"[CONSUMER (PID {os.getpid()})] Verified Rows: {batch.num_rows:,} | Columns: {batch.schema.names}")

    # Display sample data head
    print("\n--- SAMPLE ACQUIRED TABULAR DATA (FIRST 5 ROWS) ---")
    try:
        sample_df = batch.slice(0, 5).to_pandas().to_string(index=False)
        print(sample_df)
    except Exception:
        print(batch.slice(0, 5).to_pydict())

    # Execute In-Situ DuckDB 2.0 SQL query directly over the shared memory buffer
    try:
        print("\n[VECTORIZED SQL] Executing DuckDB 2.0 query on shared memory table...")
        sql = (
            "SELECT symbol, round(avg(price), 2) as vwap, sum(volume) as total_vol "
            "FROM live_orders GROUP BY symbol ORDER BY vwap DESC"
        )
        t_sql0 = time.perf_counter_ns()
        query_result = query_arrow(sql, {"live_orders": batch})
        t_sql1 = time.perf_counter_ns()
        sql_ms = (t_sql1 - t_sql0) / 1_000_000.0

        print(f"[VECTORIZED SQL] Aggregation completed in {sql_ms:.2f} ms:")
        try:
            print(query_result.to_pandas().to_string(index=False))
        except Exception:
            print(query_result.to_pydict())
    except Exception as e:
        print(f"[WARN] DuckDB query skipped: {e}")

    # Test SIMD Roaring Bitmaps & Bit-packed Arrow boolean masking
    print("\n[SIMD BITMAPS] Testing sub-microsecond set intersection and Arrow mask...")
    list_a = [i for i in range(0, 10_000, 2)]  # Evens
    list_b = [i for i in range(0, 10_000, 3)]  # Multiples of 3

    t_bm0 = time.perf_counter_ns()
    intersect, union = intersection_union(list_a, list_b)
    t_bm1 = time.perf_counter_ns()
    bm_micros = (t_bm1 - t_bm0) / 1_000.0

    print(f"[SIMD BITMAPS] Intersected {len(list_a):,} and {len(list_b):,} IDs in {bm_micros:.2f} µs (Common: {len(intersect):,})")

    # Apply bit-packed mask directly to the Arrow batch
    mask = arrow_boolean_mask(intersect, length=batch.num_rows)
    filtered_batch = batch.filter(mask)
    print(f"[SIMD BITMAPS] Filtered Arrow table from {batch.num_rows:,} -> {filtered_batch.num_rows:,} rows via bit-packed buffer!")

    # Release the slot back to the ring
    lease.release()
    print(f"[CONSUMER (PID {os.getpid()})] ✓ Released lease. Slot recycled.")
    bus.close()
    done_event.set()


if __name__ == "__main__":
    ctx = mp.get_context("spawn")
    ready_evt = ctx.Event()
    done_evt = ctx.Event()

    p_producer = ctx.Process(target=producer_worker, args=(LANE_NAME, ready_evt, done_evt))
    p_consumer = ctx.Process(target=consumer_worker, args=(LANE_NAME, ready_evt, done_evt))

    p_producer.start()
    p_consumer.start()

    p_producer.join(timeout=15.0)
    p_consumer.join(timeout=15.0)

    if p_producer.is_alive():
        p_producer.terminate()
        p_producer.join()
    if p_consumer.is_alive():
        p_consumer.terminate()
        p_consumer.join()

    # Propagate failure if either process died
    if p_producer.exitcode != 0:
        sys.exit(p_producer.exitcode or 1)
    if p_consumer.exitcode != 0:
        sys.exit(p_consumer.exitcode or 1)
