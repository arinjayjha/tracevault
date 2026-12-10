"""Object storage helpers over fsspec (local FS in Lite mode, S3 in Full mode).

Writes are atomic for readers: on local disk we write `<name>.tmp` then rename; on S3 an
object only becomes visible once its upload completes. Readers must ignore `*.tmp`.
"""

from __future__ import annotations

import gzip
import json
import os
from collections.abc import Iterable, Iterator
from typing import Any

import fsspec
from fsspec.implementations.local import LocalFileSystem

TMP_SUFFIX = ".tmp"


def filesystem(url: str) -> tuple[fsspec.AbstractFileSystem, str]:
    fs, path = fsspec.core.url_to_fs(url)
    return fs, path


def write_jsonl_gz(url: str, records: Iterable[dict[str, Any]]) -> int:
    fs, path = filesystem(url)
    payload = "".join(json.dumps(r, separators=(",", ":"), default=str) + "\n" for r in records)
    data = gzip.compress(payload.encode("utf-8"))
    parent = path.rsplit("/", 1)[0]
    fs.makedirs(parent, exist_ok=True)
    if isinstance(fs, LocalFileSystem):
        tmp = path + TMP_SUFFIX
        with open(tmp, "wb") as fh:
            fh.write(data)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    else:
        fs.pipe_file(path, data)
    return len(data)


def read_jsonl_gz(fs: fsspec.AbstractFileSystem, path: str) -> Iterator[dict[str, Any]]:
    with fs.open(path, "rb") as fh:
        for line in gzip.decompress(fh.read()).splitlines():
            if line.strip():
                yield json.loads(line)


def list_complete_files(fs: fsspec.AbstractFileSystem, root: str) -> list[str]:
    """All finished `.jsonl.gz` files below root, oldest name first (names start with UUIDv7)."""
    if not fs.exists(root):
        return []
    found = [p for p in fs.find(root) if p.endswith(".jsonl.gz") and not p.endswith(TMP_SUFFIX)]
    return sorted(found, key=lambda p: p.rsplit("/", 1)[-1])


def move(fs: fsspec.AbstractFileSystem, src: str, dst: str) -> None:
    fs.makedirs(dst.rsplit("/", 1)[0], exist_ok=True)
    fs.mv(src, dst)
