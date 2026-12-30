"""Wire primitives for the two-lane window test fixtures."""

def uint(n):
    assert n >= 0
    buf = bytearray()
    while n >= 128:
        buf.append(128 | (n & 127))
        n >>= 7
    return bytes(buf) + bytes([n])


def field(tag, data):
    return bytes([8 * tag + 2]) + uint(len(data)) + data


def header():
    def dim(name):
        return field(4, field(1, name) + b"\x10\x00\x18\x01")

    def lane(name):
        return field(6, field(1, name) + b"\x10\x00")

    return field(1, b"\x08\x01" + field(2, b"shown") + b"\x18\x00"
                 + dim(b"channel") + dim(b"kind") + field(5, b"slot")
                 + lane(b"impressions") + lane(b"clicks"))


HEADER = header()
