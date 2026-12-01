"""Offline verifier only: bitwise GF8, generic hierarchical and frozen baseline matrices.

The production encoder/decoder never imports this module or receives its truth.
"""

import hashlib
import struct
from functools import lru_cache
from coding_layout import coordinates, profile_id

PARAMETERS = dict(k1=4, m1=2, k2=2, m2=1, chunk_bytes=5120)
ROW_GENERATOR = [[1, 0, 0, 0], [0, 1, 0, 0], [0, 0, 1, 0],
                 [0, 0, 0, 1], [1, 1, 1, 1], [1, 70, 143, 200]]
COLUMN_GENERATOR = [[1, 0], [0, 1], [1, 1]]
SOURCE_HASHES = [
    "d62ecc384ea9c0f03193fb78d6265f6e96928673aef0d59de12ca515370f6350",
    "a4491182ac4618ba8ece9ae7e19ebc57a4602ea34d1b457370699a6e5e64e1ff",
]


def multiply(a, b):
    result = 0
    while b:
        if b & 1:
            result ^= a
        a <<= 1
        if a & 256:
            a ^= 0x11D
        b >>= 1
    return result


def gf_inverse(value):
    if not value: raise ValueError('Singular GF generator')
    return next(x for x in range(1,256) if multiply(x,value)==1)


@lru_cache(maxsize=128)
def generator(k,m):
    # Independent normalized extended Vandermonde construction; no native
    # codec/profile output is used as reference truth.
    if any(type(v) is not int or not 1<=v<=255 for v in (k,m)) or k+m>256:
        raise ValueError('Invalid GF(256) generator dimensions')
    rows=k+m
    a=[[1]+[0]*(k-1)]
    for r in range(1,rows-1):
        row=[]; value=1
        for _ in range(k): row.append(value); value=multiply(value,r)
        a.append(row)
    a.append([0]*(k-1)+[1])
    for i in range(1,k):
        pivot=next(r for r in range(i,rows) if a[r][i])
        a[i],a[pivot]=a[pivot],a[i]
        factor=gf_inverse(a[i][i])
        for row in a: row[i]=multiply(row[i],factor)
        for c in range(k):
            value=a[i][c]
            if c!=i and value:
                for row in a: row[c]^=multiply(row[i],value)
    for c in range(k):
        factor=gf_inverse(a[k][c])
        for r in range(k,rows): a[r][c]=multiply(a[r][c],factor)
    for r in range(k+1,rows):
        factor=gf_inverse(a[r][0]); a[r]=[multiply(value,factor) for value in a[r]]
    return tuple(tuple(row) for row in a)


@lru_cache(maxsize=256)
def multiplication_table(coefficient):
    return bytes(multiply(coefficient, x) for x in range(256))


def weighted_sum(coefficients, inputs):
    if not inputs or len(coefficients) != len(inputs):
        raise ValueError("reference needs matching, nonempty inputs")
    length = len(inputs[0])
    result = 0
    for coefficient, value in zip(coefficients, inputs):
        if len(value) != length:
            raise ValueError("reference input lengths differ")
        transformed = value.translate(multiplication_table(coefficient))
        # Integer XOR applies the same bitwise operation to all translated bytes.
        result ^= int.from_bytes(transformed, "little")
    return result.to_bytes(length, "little")


def encode(data, parameters=PARAMETERS):
    k1, k2 = parameters["k1"], parameters["k2"]
    if len(data) != k1 * k2 or not data[0] or len({len(value) for value in data}) != 1:
        raise ValueError("Reference expects k1*k2 equal, nonempty data blocks")
    values = {}
    for r in range(k2):
        for c, coefficients in enumerate(generator(k1, parameters["m1"])):
            values[r, c] = weighted_sum(coefficients, data[r*k1:(r+1)*k1])
    for r, c in coordinates(parameters):
        if r >= k2:
            values[r, c] = weighted_sum(generator(k2, parameters["m2"])[r], [data[i*k1+c] if c < k1 else values[i, c] for i in range(k2)])
    return [values[coordinate] for coordinate in coordinates(parameters)]


def data_fixture(length=5120, label="p2.2-binary-fixture-v1"):
    return [hashlib.shake_256(f"{label}:{i}".encode()).digest(length) for i in range(8)]


def profile_digest(parameters=PARAMETERS):
    name = profile_id(parameters).encode()
    raw = b"hrkv1:coding-profile\0" + struct.pack(">I", len(name)) + name
    raw += struct.pack(">6IQ", 8, 0x11D, parameters["k1"], parameters["m1"],
                       parameters["k2"], parameters["m2"], parameters["chunk_bytes"])
    raw += b"".join(bytes.fromhex(x) for x in SOURCE_HASHES)
    for matrix in (generator(parameters["k1"], parameters["m1"]), generator(parameters["k2"], parameters["m2"])):
        flat = bytes(x for row in matrix for x in row)
        raw += struct.pack(">I", len(flat)) + flat
    return hashlib.sha256(raw).hexdigest()


def inverse(matrix):
    size = len(matrix)
    augmented = [list(row) + [int(i == j) for j in range(size)]
                 for i, row in enumerate(matrix)]
    for c in range(size):
        pivot = next((r for r in range(c, size) if augmented[r][c]), None)
        if pivot is None:
            raise ValueError("singular reference matrix")
        augmented[c], augmented[pivot] = augmented[pivot], augmented[c]
        inverse_value = next(x for x in range(1, 256) if multiply(augmented[c][c], x) == 1)
        augmented[c] = [multiply(x, inverse_value) for x in augmented[c]]
        for r in range(size):
            if r == c:
                continue
            factor = augmented[r][c]
            augmented[r] = [x ^ multiply(factor, y) for x, y in zip(augmented[r], augmented[c])]
    return [row[size:] for row in augmented]


def decode_coefficients(axis, target, helpers, parameters=PARAMETERS):
    if axis not in ('ROW','COLUMN'): raise ValueError('Unknown reference repair axis')
    k,m = (parameters['k1'],parameters['m1']) if axis=='ROW' else (parameters['k2'],parameters['m2'])
    if len(helpers)!=k: raise ValueError('Reference helper count differs from hierarchical parameters')
    matrix = generator(k,m)
    position = "column" if axis == "ROW" else "row"
    inverted = inverse([matrix[x[position]] for x in helpers])
    target_row = matrix[target[position]]
    return [weighted_sum(target_row, [bytes([row[j]]) for row in inverted])[0]
            for j in range(len(target_row))]


def slice_from_items(items, offset, length):
    """Test fixture of a logical chunk with different object boundaries."""
    result = bytearray(length)
    position = 0
    copied = 0
    touched = 0
    for item in items:
        begin, end = max(offset, position), min(offset + length, position + len(item))
        if begin < end:
            result[begin-offset:end-offset] = item[begin-position:end-position]
            copied += end-begin
            touched += 1
        position += len(item)
    if copied != length:
        raise ValueError("helper fixture does not cover requested interval")
    return bytes(result), touched
