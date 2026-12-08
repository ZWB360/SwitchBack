"""Replace or delete small files, retrying briefly while Windows refuses the change.

On Windows a file can be replaced or deleted only when every open handle to it allows
deletion (``FILE_SHARE_DELETE``), and Python's ``open()`` does not ask for that, so any
reader that has the file open makes ``os.replace`` and ``os.unlink`` raise
``PermissionError`` until it closes the file. Callers get a short, bounded retry instead of
an immediate failure.
"""

from __future__ import annotations

import contextlib
import os
import time
import uuid
from collections.abc import Callable
from pathlib import Path

# Read when a call starts (not bound as default arguments), so tests can patch them.
RETRY_SECONDS = 5.0
FIRST_DELAY_SECONDS = 0.05
MAX_DELAY_SECONDS = 1.0


def _retry_while_locked(
    action: Callable[[], None],
    *,
    retry_seconds: float | None,
    sleep: Callable[[float], None],
    clock: Callable[[], float],
) -> None:
    """Run ``action``, retrying a ``PermissionError`` with doubling delays within the budget.

    With the default budget the delays are 0.05, 0.1, 0.2, 0.4, 0.8, 1, 1, 1 and 0.45
    seconds. Any other exception propagates at once.
    """
    budget = RETRY_SECONDS if retry_seconds is None else retry_seconds
    deadline = clock() + budget
    delay = FIRST_DELAY_SECONDS
    while True:
        try:
            action()
            return
        except PermissionError:
            remaining = deadline - clock()
            if remaining <= 0:
                raise
            sleep(min(delay, remaining))
            delay = min(delay * 2, MAX_DELAY_SECONDS)


def write_text_atomic(
    path: Path,
    text: str,
    *,
    temporary: Path | None = None,
    retry_seconds: float | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> None:
    """Replace ``path`` with ``text``, so a reader sees the whole old file or the whole new one.

    The text goes to a new temporary file beside ``path`` (created exclusively, so nothing
    is ever overwritten), which is flushed and fsynced before it replaces ``path``. A replace
    refused with ``PermissionError`` is retried for up to ``retry_seconds``
    (``RETRY_SECONDS`` by default). On any failure the temporary file this call created is
    deleted and the error is raised. ``temporary`` names that file instead of a random
    name; if it already exists, ``FileExistsError`` is raised and it is left alone. The
    caller creates the parent directory.
    """
    staging = (
        temporary
        if temporary is not None
        else path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    )
    # Opened before the try: if this fails, the file is not ours to delete.
    stream = staging.open("x", encoding="utf-8")
    try:
        with stream:
            stream.write(text)
            stream.flush()
            os.fsync(stream.fileno())
        _retry_while_locked(
            lambda: os.replace(staging, path),
            retry_seconds=retry_seconds,
            sleep=sleep,
            clock=clock,
        )
    except BaseException:
        # Keep the original error even if the temporary cannot be deleted either.
        with contextlib.suppress(OSError):
            staging.unlink(missing_ok=True)
        raise


def remove_file(
    path: Path,
    *,
    retry_seconds: float | None = None,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> bool:
    """Delete ``path``, retrying a refused delete for up to ``retry_seconds``.

    Returns False when there was no file to delete and True once it is deleted. A delete
    still refused when the budget (``RETRY_SECONDS`` by default) runs out raises
    ``PermissionError``; any other error is raised at once.
    """
    try:
        _retry_while_locked(
            lambda: os.unlink(path), retry_seconds=retry_seconds, sleep=sleep, clock=clock
        )
    except FileNotFoundError:
        return False
    return True
