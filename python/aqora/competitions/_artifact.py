"""The values an evaluator notebook receives and raises: `Artifact` and `Rejected`.

Standard library only: this runs inside every evaluation.
"""

from __future__ import annotations

import mimetypes
import os
import shutil
import tempfile
import threading
import urllib.parse
import urllib.request
from pathlib import Path
from typing import IO, Optional, Union

__all__ = ["Artifact", "Rejected"]


class Rejected(Exception):
    """Raise from `verify` (or `profile`) to reject a submission.

    The message is the reason shown to the contestant, e.g.
    `raise Rejected("The circuit uses more than 20 qubits")`.
    """

    def __init__(self, reason: str = "") -> None:
        super().__init__(reason)
        self.reason = reason

    def __str__(self) -> str:
        return self.reason


_DOWNLOAD_TIMEOUT = 300.0
_CHUNK_SIZE = 1024 * 1024


def _suffix_for(name: str, content_type: Optional[str]) -> str:
    suffix = Path(name).suffix
    if suffix:
        return suffix
    if content_type:
        guessed = mimetypes.guess_extension(content_type.split(";", 1)[0].strip())
        if guessed:
            return guessed
    return ""


def _safe_stem(name: str) -> str:
    stem = Path(name).stem or "artifact"
    return "".join(c if c.isalnum() or c in "-_." else "_" for c in stem)


class Artifact:
    """A file a contestant submitted for one of the competition's artifacts.

    In an evaluation the file lives behind a short-lived URL; locally it can
    wrap any file (`Artifact.from_path`), so the notebook's functions can be
    tried on sample submissions.
    """

    name: str
    content_type: str
    size: Optional[int]

    def __init__(
        self,
        name: str,
        *,
        url: Optional[str] = None,
        path: Optional[Union[str, os.PathLike]] = None,
        content_type: Optional[str] = None,
        size: Optional[int] = None,
    ) -> None:
        if (url is None) == (path is None):
            raise ValueError("An artifact needs exactly one of `url` or `path`")
        self.name = name
        self._url = url
        self._path: Optional[Path] = Path(path) if path is not None else None
        if content_type is None:
            content_type = mimetypes.guess_type(name)[0] or "application/octet-stream"
        self.content_type = content_type
        if size is None and self._path is not None:
            try:
                size = self._path.stat().st_size
            except OSError:
                size = None
        self.size = size
        self._lock = threading.Lock()
        self._tempdir: Optional[tempfile.TemporaryDirectory] = None

    @classmethod
    def from_path(
        cls,
        path: Union[str, os.PathLike],
        name: Optional[str] = None,
        content_type: Optional[str] = None,
    ) -> "Artifact":
        """An artifact of a local file, e.g. to try `verify` on a sample."""
        path = Path(path)
        return cls(name or path.name, path=path, content_type=content_type)

    @classmethod
    def from_url(
        cls,
        name: str,
        url: str,
        content_type: Optional[str] = None,
        size: Optional[int] = None,
    ) -> "Artifact":
        """An artifact downloaded from `url` (http, https or file)."""
        return cls(name, url=url, content_type=content_type, size=size)

    @property
    def url(self) -> Optional[str]:
        return self._url

    def open(self) -> IO[bytes]:
        """The file's content as a binary file object; close it when done."""
        with self._lock:
            local = self._path
        if local is not None:
            return open(local, "rb")
        assert self._url is not None
        return urllib.request.urlopen(self._url, timeout=_DOWNLOAD_TIMEOUT)

    def read_bytes(self) -> bytes:
        with self.open() as file:
            return file.read()

    def read_text(self, encoding: str = "utf-8") -> str:
        return self.read_bytes().decode(encoding)

    @property
    def path(self) -> Path:
        """A local path to the file, downloaded (once) on first access."""
        with self._lock:
            if self._path is None:
                self._path = self._download()
            return self._path

    def _download(self) -> Path:
        assert self._url is not None
        self._tempdir = tempfile.TemporaryDirectory(prefix="aqora-artifact-")
        target = Path(self._tempdir.name) / (
            _safe_stem(self.name) + _suffix_for(self.name, self.content_type)
        )
        with urllib.request.urlopen(self._url, timeout=_DOWNLOAD_TIMEOUT) as source:
            with open(target, "wb") as sink:
                shutil.copyfileobj(source, sink, _CHUNK_SIZE)
        return target

    def __repr__(self) -> str:
        where = str(self._path) if self._url is None else urllib.parse.urlsplit(self._url).path
        return (
            f"Artifact(name={self.name!r}, content_type={self.content_type!r}, "
            f"size={self.size!r}, source={where!r})"
        )
