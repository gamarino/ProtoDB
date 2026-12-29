"""What a block of code does to files, seen through the interpreter's audit events (W7; D122, D124).

``with recording() as seen:`` collects, while the block runs in any thread, every file the process opens
(``seen.opened``: ``(path, writes)``, ``writes`` true when the open can write or create) and every rename, removal,
directory creation or truncation (``seen.changed``).  One audit hook is installed the first time and stays (an audit
hook cannot be removed); it does nothing while no block records.
"""
from __future__ import annotations

import contextlib
import os
import sys
import threading

_WRITE_FLAGS = os.O_WRONLY | os.O_RDWR | os.O_CREAT | os.O_TRUNC | os.O_APPEND
_CHANGES = {"os.rename", "os.remove", "os.mkdir", "os.rmdir", "os.truncate", "os.link", "os.symlink", "os.chmod",
            "shutil.rmtree", "shutil.copyfile", "shutil.move"}
_lock = threading.Lock()
_active: list = []
_installed = False


class Seen:
    def __init__(self):
        self.opened: list = []
        self.changed: list = []

    def written(self) -> list:
        """The paths opened for writing, and the changes."""
        return [path for path, writes in self.opened if writes] + self.changed

    def outside(self, directory: str) -> list:
        """The paths opened or changed outside ``directory`` (after resolving links and ``..``)."""
        root = os.path.realpath(directory)
        found = [path for path, _ in self.opened] + [str(args[0]) for _, args in self.changed if args]
        return sorted({path for path in found
                       if os.path.commonpath([root, os.path.realpath(path)]) != root})


def _hook(event, args):
    if not _active:
        return
    if event == "open":
        path, mode, flags = args
        if isinstance(path, int) or path is None:
            return
        writes = (isinstance(flags, int) and bool(flags & _WRITE_FLAGS)) or \
            (isinstance(mode, str) and any(c in mode for c in "wax+"))
        entry = (os.fsdecode(path), writes)
        for seen in list(_active):
            seen.opened.append(entry)
    elif event in _CHANGES:
        for seen in list(_active):
            seen.changed.append((event, args))


@contextlib.contextmanager
def recording():
    global _installed
    with _lock:
        if not _installed:
            sys.addaudithook(_hook)
            _installed = True
    seen = Seen()
    _active.append(seen)
    try:
        yield seen
    finally:
        _active.remove(seen)
