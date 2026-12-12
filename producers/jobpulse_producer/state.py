"""Remembers the content hash of each job already sent, so a poll only emits
new or changed postings instead of re-sending every job every time."""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path


class SeenStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self._hashes: dict[str, str] = {}
        if self.path.exists():
            self._hashes = json.loads(self.path.read_text())

    def is_changed(self, key: str, content_hash: str) -> bool:
        return self._hashes.get(key) != content_hash

    def mark(self, key: str, content_hash: str) -> None:
        self._hashes[key] = content_hash

    def __len__(self) -> int:
        return len(self._hashes)

    def save(self) -> None:
        """Write atomically so a crash mid-write never corrupts the state file."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".seen-", suffix=".json")
        with os.fdopen(fd, "w") as fh:
            json.dump(self._hashes, fh)
        os.replace(tmp, self.path)
