import unittest

from nex_arrow_components.bitmaps import arrow_boolean_mask, intersection_union


class BitmapTests(unittest.TestCase):
    def test_deterministic_intersection_and_union(self):
        intersection, union = intersection_union([8, 1, 2, 4, 2], [3, 8, 2])
        self.assertEqual(intersection, (2, 8))
        self.assertEqual(union, (1, 2, 3, 4, 8))

    def test_arrow_mask_is_correct(self):
        try:
            import pyarrow
        except ImportError:
            self.skipTest("PyArrow is not installed")
        mask = arrow_boolean_mask([0, 3, 9], 10)
        self.assertEqual(
            mask.to_pylist(),
            [True, False, False, True, False, False, False, False, False, True],
        )

    def test_mask_rejects_out_of_range_indices(self):
        try:
            import pyarrow
        except ImportError:
            self.skipTest("PyArrow is not installed")
        with self.assertRaises(IndexError):
            arrow_boolean_mask([4], 4)


if __name__ == "__main__":
    unittest.main()
