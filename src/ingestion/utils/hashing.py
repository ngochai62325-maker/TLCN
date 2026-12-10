"""Hàm tính SHA-256 cho file, byte và thư mục."""

import glob
import hashlib
import os


def compute_file_checksum(file_path: str, algorithm: str = "sha256", chunk_size: int = 65536) -> str:
    hasher = hashlib.new(algorithm)
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(chunk_size), b""):
            hasher.update(chunk)
    return hasher.hexdigest()


def compute_bytes_checksum(data: bytes, algorithm: str = "sha256") -> str:
    hasher = hashlib.new(algorithm)
    hasher.update(data)
    return hasher.hexdigest()


def compute_directory_checksum(dir_path: str, pattern: str = "*", algorithm: str = "sha256") -> str:
    hasher = hashlib.new(algorithm)
    for f in sorted(glob.glob(os.path.join(dir_path, pattern))):
        if os.path.isfile(f):
            hasher.update(os.path.relpath(f, dir_path).encode("utf-8"))
            with open(f, "rb") as fh:
                for chunk in iter(lambda: fh.read(65536), b""):
                    hasher.update(chunk)
    return hasher.hexdigest()
