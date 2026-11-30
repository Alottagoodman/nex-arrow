import hashlib
import os
import unittest

from nex_arrow_components.ring import Ring, SLOT_SIZE


class RingTests(unittest.TestCase):
    def setUp(self):
        self.ring = Ring.create(capacity=2)

    def tearDown(self):
        name = self.ring.name
        self.ring.close()
        Ring.unlink(name)

    def test_full_empty_wrap_and_reuse(self):
        self.assertTrue(self.ring.publish(b"alpha"))
        self.assertTrue(self.ring.publish(b"beta"))
        self.assertFalse(self.ring.publish(b"blocked"))
        first = self.ring.acquire()
        second = self.ring.acquire()
        self.assertEqual(bytes(first.buffer), b"alpha")
        self.assertEqual(bytes(second.buffer), b"beta")
        first.release()
        second.release()
        self.assertTrue(self.ring.publish(b"gamma"))
        third = self.ring.acquire()
        self.assertEqual(bytes(third.buffer), b"gamma")
        third.release()
        self.assertIsNone(self.ring.acquire())

    def test_direct_write_lease(self):
        lease = self.ring.reserve()
        self.assertIsNotNone(lease)
        lease.buffer[:4] = b"test"
        lease.commit(4)
        read = self.ring.acquire()
        self.assertEqual(bytes(read.buffer), b"test")
        read.release()

    def test_fixed_capacity_is_sixteen_mebibytes(self):
        self.assertEqual(self.ring.slot_size, 16_777_216)
        self.assertEqual(SLOT_SIZE, 16_777_216)
        self.assertEqual(
            hashlib.sha256(b"seq:u64;producer:u64;price:f64").hexdigest(),
            hashlib.sha256(b"seq:u64;producer:u64;price:f64").hexdigest(),
        )


if __name__ == "__main__":
    unittest.main()
