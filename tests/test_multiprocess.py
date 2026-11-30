import hashlib
import multiprocessing as mp
import os
import struct
import time
import unittest
import uuid

from nex_arrow_components.ring import Ring

RECORDS_PER_LANE = 25_000
SCHEMA_HASH = hashlib.sha256(b"seq:u64;producer:u64;price:f64").hexdigest()


def _producer(name, producer_id):
    ring = Ring.open(name)
    try:
        for sequence in range(RECORDS_PER_LANE):
            record = struct.pack("<QQd", sequence, producer_id, float(sequence))
            while not ring.publish(record):
                time.sleep(0)
    finally:
        ring.close()


def _consumer(name, lane, result_queue):
    ring = Ring.open(name)
    count = 0
    total = 0
    previous = -1
    deadline = time.monotonic() + 60.0
    try:
        while count < RECORDS_PER_LANE:
            lease = ring.acquire()
            if lease is None:
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        "consumer timed out before receiving its lane records"
                    )
                time.sleep(0)
                continue
            try:
                if lease.length != 24:
                    raise AssertionError("unexpected telemetry record length")
                sequence, producer, price = struct.unpack("<QQd", lease.buffer)
                if (
                    producer != lane
                    or sequence != previous + 1
                    or price != float(sequence)
                ):
                    raise AssertionError("record content or lane sequence mismatch")
                previous = sequence
                total += sequence
                count += 1
            finally:
                lease.release()
        result_queue.put((lane, count, previous, total, SCHEMA_HASH))
    finally:
        ring.close()


class MultiprocessTests(unittest.TestCase):
    def test_four_producers_four_consumers_one_hundred_thousand_records(self):
        context = mp.get_context("spawn")
        names = ["/nex_arrow_test_" + uuid.uuid4().hex + "_" + str(i) for i in range(4)]
        rings = [Ring.create(name, capacity=8) for name in names]
        result_queue = context.Queue()
        producers = [
            context.Process(target=_producer, args=(names[i], i)) for i in range(4)
        ]
        consumers = [
            context.Process(target=_consumer, args=(names[i], i, result_queue))
            for i in range(4)
        ]
        children = producers + consumers
        try:
            for process in children:
                process.start()
            for process in children:
                process.join(70.0)
            for process in children:
                if process.is_alive():
                    process.terminate()
                    process.join()
                    self.fail("child process timed out")
                self.assertEqual(process.exitcode, 0)
            results = [result_queue.get(timeout=5.0) for _ in range(4)]
            results.sort()
            expected_sum = (RECORDS_PER_LANE - 1) * RECORDS_PER_LANE // 2
            self.assertEqual(len(results), 4)
            for lane, count, last, total, fingerprint in results:
                self.assertEqual(lane, results[lane][0])
                self.assertEqual(count, RECORDS_PER_LANE)
                self.assertEqual(last, RECORDS_PER_LANE - 1)
                self.assertEqual(total, expected_sum)
                self.assertEqual(fingerprint, SCHEMA_HASH)
        finally:
            for process in children:
                if process.is_alive():
                    process.terminate()
                    process.join()
            for ring in rings:
                name = ring.name
                ring.close()
                Ring.unlink(name)
            result_queue.close()
            result_queue.join_thread()


if __name__ == "__main__":
    unittest.main()
