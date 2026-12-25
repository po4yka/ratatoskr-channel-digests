"""Writes a synthetic worker session for the smoke test: session.enc and session.key, mode 0600.

The format is the one that src/session.rs reads: a 24-byte nonce, then XChaCha20-Poly1305 ciphertext.
The session decodes, holds no authorization, and its only data centre is a closed loopback port, so a
worker with it can never reach Telegram. The key is random and used once. Standard library only.

usage: synthetic-session.py DIRECTORY
"""

import json
import os
import struct
import sys

AAD = b"ratatoskr-channel-digests-session-v1"
MASK = 0xFFFFFFFF


def rounds(state):
    def quarter(a, b, c, d):
        for left, right, target, shift in ((a, b, d, 16), (c, d, b, 12), (a, b, d, 8), (c, d, b, 7)):
            state[left] = (state[left] + state[right]) & MASK
            mixed = state[target] ^ state[left]
            state[target] = ((mixed << shift) & MASK) | (mixed >> (32 - shift))

    for _ in range(10):
        for column in range(4):
            quarter(column, column + 4, column + 8, column + 12)
        for column in range(4):
            quarter(column, 4 + (column + 1) % 4, 8 + (column + 2) % 4, 12 + (column + 3) % 4)
    return state


def initial(key, tail):
    return list(struct.unpack("<16I", b"expand 32-byte k" + key + tail))


def hchacha20(key, nonce):
    state = rounds(initial(key, nonce))
    return struct.pack("<8I", *state[:4], *state[12:])


def block(key, counter, nonce):
    start = initial(key, struct.pack("<I", counter) + nonce)
    mixed = rounds(list(start))
    return struct.pack("<16I", *((a + b) & MASK for a, b in zip(start, mixed)))


def poly1305(key, message):
    r = int.from_bytes(key[:16], "little") & 0x0FFFFFFC0FFFFFFC0FFFFFFC0FFFFFFF
    total = 0
    for index in range(0, len(message), 16):
        chunk = message[index : index + 16] + b"\x01"
        total = (total + int.from_bytes(chunk, "little")) * r % ((1 << 130) - 5)
    return ((total + int.from_bytes(key[16:32], "little")) % (1 << 128)).to_bytes(16, "little")


def padded(data):
    return data + bytes(-len(data) % 16)


def seal(key, nonce, plaintext):
    subkey = hchacha20(key, nonce[:16])
    inner = bytes(4) + nonce[16:]
    stream = b"".join(block(subkey, 1 + i, inner) for i in range(len(plaintext) // 64 + 1))
    ciphertext = bytes(a ^ b for a, b in zip(plaintext, stream))
    lengths = struct.pack("<QQ", len(AAD), len(ciphertext))
    tag = poly1305(block(subkey, 0, inner), padded(AAD) + padded(ciphertext) + lengths)
    return ciphertext + tag


def main():
    closed = {"id": 2, "ipv4": "127.0.0.1:9", "ipv6": "[::1]:9", "auth_key": None}
    session = {"home_dc": 2, "dc_options": [closed], "peer_infos": []}
    key, nonce = os.urandom(32), os.urandom(24)
    sealed = nonce + seal(key, nonce, json.dumps(session).encode())
    for name, data in (("session.key", key), ("session.enc", sealed)):
        path = os.path.join(sys.argv[1], name)
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as file:
            file.write(data)


main()
