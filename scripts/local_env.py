"""Load the repository ``.env`` file without overriding exported variables.

The scripts under ``scripts/`` are often run directly (``make`` targets, CI or
a shell) outside Docker Compose, where ``.env`` is not injected automatically.
"""

from __future__ import annotations

import os
from pathlib import Path


def load_env_file(path: Path) -> None:
    if not path.is_file():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())
