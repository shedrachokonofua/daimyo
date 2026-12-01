#!/usr/bin/env python3
"""Extract bin/* entries from a Nix NAR stream on stdin into DEST."""

import os
import struct
import sys


def read_exact(stream, count: int) -> bytes:
    buf = stream.read(count)
    if len(buf) != count:
        raise EOFError(f"unexpected EOF reading {count} bytes (got {len(buf)})")
    return buf


def read_str(stream) -> bytes:
    (length,) = struct.unpack("<Q", read_exact(stream, 8))
    data = read_exact(stream, length)
    pad = (8 - (length % 8)) % 8
    if pad:
        read_exact(stream, pad)
    return data


def expect(stream, expected: bytes) -> None:
    got = read_str(stream)
    if got != expected:
        raise ValueError(f"NAR parse error: expected {expected!r}, got {got!r}")


def safe_join(root: str, rel: str) -> str:
    parts = [p for p in rel.split("/") if p]
    if any(p in (".", "..") for p in parts):
        raise ValueError(f"unsafe NAR path: {rel!r}")
    return os.path.join(root, *parts)


def parse_node(stream, dest: str, prefix: str = "") -> None:
    expect(stream, b"(")
    expect(stream, b"type")
    kind = read_str(stream)
    if kind == b"directory":
        while True:
            tok = read_str(stream)
            if tok == b")":
                return
            if tok != b"entry":
                raise ValueError(f"unexpected directory token {tok!r}")
            expect(stream, b"(")
            expect(stream, b"name")
            name = read_str(stream).decode("utf-8")
            if "/" in name or name in ("", ".", ".."):
                raise ValueError(f"invalid NAR entry name {name!r}")
            expect(stream, b"node")
            child = f"{prefix}/{name}" if prefix else name
            parse_node(stream, dest, child)
            expect(stream, b")")
    elif kind == b"regular":
        executable = False
        tok = read_str(stream)
        if tok == b"executable":
            expect(stream, b"")
            executable = True
            tok = read_str(stream)
        if tok != b"contents":
            raise ValueError(f"unexpected regular file token {tok!r}")
        contents = read_str(stream)
        expect(stream, b")")
        if prefix.startswith("bin/"):
            target = safe_join(dest, prefix)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            with open(target, "wb") as out:
                out.write(contents)
            os.chmod(target, 0o755 if executable else 0o644)
    elif kind == b"symlink":
        expect(stream, b"target")
        link_target = read_str(stream).decode("utf-8")
        expect(stream, b")")
        if prefix.startswith("bin/"):
            if os.path.isabs(link_target) or ".." in link_target.split("/"):
                raise ValueError(f"unsafe symlink target in bin/: {link_target!r}")
            target = safe_join(dest, prefix)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            if os.path.lexists(target):
                os.unlink(target)
            os.symlink(link_target, target)
    else:
        raise ValueError(f"unknown NAR node type {kind!r}")


def main() -> None:
    if len(sys.argv) != 2:
        sys.exit(f"usage: {sys.argv[0]} DEST")
    dest = sys.argv[1]
    stream = sys.stdin.buffer
    expect(stream, b"nix-archive-1")
    parse_node(stream, dest)


if __name__ == "__main__":
    main()
