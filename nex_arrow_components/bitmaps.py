from __future__ import annotations

try:
    from pyroaring import BitMap as _Roaring
except ImportError:
    _Roaring = None


def intersection_union(left, right):
    if _Roaring is not None:
        a = _Roaring(left)
        b = _Roaring(right)
        return tuple(a & b), tuple(a | b)
    a = sorted(set(left))
    b = sorted(set(right))
    i = 0
    j = 0
    intersection = []
    union = []
    while i < len(a) and j < len(b):
        if a[i] == b[j]:
            union.append(a[i])
            intersection.append(a[i])
            i += 1
            j += 1
        elif a[i] < b[j]:
            union.append(a[i])
            i += 1
        else:
            union.append(b[j])
            j += 1
    union.extend(a[i:])
    union.extend(b[j:])
    return tuple(intersection), tuple(union)


def arrow_boolean_mask(selected, length: int):
    if length < 0:
        raise ValueError("length must be nonnegative")
    import pyarrow as pa

    packed = bytearray((length + 7) // 8)
    for index in selected:
        if index < 0 or index >= length:
            raise IndexError("selected index outside mask domain")
        packed[index >> 3] |= 1 << (index & 7)
    values = pa.py_buffer(packed)
    return pa.Array.from_buffers(pa.bool_(), length, [None, values])
