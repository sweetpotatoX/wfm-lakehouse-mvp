"""Storage helpers for WFM Lakehouse."""

from __future__ import annotations

import os
import posixpath
from pathlib import Path

from pyarrow import fs as pafs


def get_fs(root: str) -> tuple[pafs.FileSystem, str]:
    """Return a PyArrow FileSystem and normalized base path for a local or S3 root."""
    if root.startswith("s3://"):
        bucket_and_prefix = root[len("s3://") :].strip("/")
        endpoint_url = os.environ.get("AWS_ENDPOINT_URL", "").strip()
        access_key = os.environ.get("AWS_ACCESS_KEY_ID")
        secret_key = os.environ.get("AWS_SECRET_ACCESS_KEY")

        kwargs: dict[str, object] = {}
        if access_key:
            kwargs["access_key"] = access_key
        if secret_key:
            kwargs["secret_key"] = secret_key

        if endpoint_url:
            if endpoint_url.startswith("https://"):
                scheme = "https"
                endpoint_override = endpoint_url[len("https://") :].rstrip("/")
            elif endpoint_url.startswith("http://"):
                scheme = "http"
                endpoint_override = endpoint_url[len("http://") :].rstrip("/")
            else:
                scheme = "http"
                endpoint_override = endpoint_url.rstrip("/")
            kwargs["endpoint_override"] = endpoint_override
            kwargs["scheme"] = scheme

        return pafs.S3FileSystem(**kwargs), bucket_and_prefix

    resolved_path = str(Path(root).expanduser().resolve())
    return pafs.LocalFileSystem(), resolved_path


def join_fs_path(fs: pafs.FileSystem, base_path: str, *parts: str) -> str:
    """Join relative path segments onto a base path for the given PyArrow FileSystem."""
    clean_parts = [part.strip("/") for part in parts if part]
    if isinstance(fs, pafs.LocalFileSystem):
        return str(Path(base_path, *clean_parts))
    return posixpath.join(base_path.rstrip("/"), *clean_parts)


def ensure_parent_dir(fs: pafs.FileSystem, file_path: str) -> None:
    """Create parent directories on local filesystems before writing a file."""
    if isinstance(fs, pafs.LocalFileSystem):
        parent = str(Path(file_path).parent)
        fs.create_dir(parent, recursive=True)
