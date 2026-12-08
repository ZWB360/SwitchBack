"""The guards of an isolated lakehouse run: memory, and the live service's tested build.

Spec Section 2, "Guards: stop and restart, never pause in place". An isolated
run's parent asks these before it starts each child and while one runs, and a
child asks ``pressure`` at each unit boundary (``supervisor.py``):

- **Memory.** A child starts only while available RAM covers the job's cap plus
  ``RQ_LAKEHOUSE_RAM_RESERVE``, and stops at a unit boundary once available RAM is
  below the reserve. *Available* RAM is what processes can still get without
  pushing other processes' pages out to the page file (psutil's
  ``virtual_memory().available``).
- **The tested dbt build.** The live service's daily ``dbt build`` (dbt's models
  plus their tests) commits about 27 GB, so the parent ends the job as soon as
  one runs, whatever dataset the isolated run is on: a run on a demo beside
  the service must yield to it too. The fast ``seed`` and ``run`` builds every
  few minutes do not count: the memory guard covers them.

Everything here reads only psutil: the process list and the memory counters. It
never opens a file under the data directory's ``state/`` or ``warehouse/``
folders (spec decision E3): until the module 2 follow-ups are live, a reader
holding one of the service's files can make the service's next write of it fail.
"""

from __future__ import annotations

import json
import os
from collections.abc import Iterable, Sequence
from contextlib import suppress

import psutil

from ridequeues.config import Settings, bytes_from

# A child's exit code when it stopped at a unit boundary because available RAM fell
# below the reserve: 75 is EX_TEMPFAIL in BSD's sysexits.h, "try again later".
PRESSURE_EXIT = 75
# Every dbt process the warehouse starts is `python -c "<runner>" <command> ...`
# (warehouse._run_dbt), and the runner starts with this text.
DBT_RUNNER = "from dbt.cli.main import dbtRunner"
# The tested build's dbt command: `build` runs the models and their tests.
TESTED_COMMAND = "build"
TARGET_OPTION = "--target-path"  # where dbt writes its artifacts: the build's report folder
# dbt's variables, as JSON; the warehouse passes its dataset's is_demo among them.
VARS_OPTION = "--vars"


def available_memory() -> int:
    """The RAM processes can still get without paging others out, in bytes."""
    return int(psutil.virtual_memory().available)


def start_threshold(settings: Settings) -> int:
    """The available RAM a child needs before it starts: the job's cap plus the reserve."""
    return bytes_from(settings.lakehouse_memory_limit) + bytes_from(settings.lakehouse_ram_reserve)


def pressure(settings: Settings) -> bool:
    """Whether available RAM is below the reserve, so a child stops at its next unit boundary."""
    return available_memory() < bytes_from(settings.lakehouse_ram_reserve)


def tested_build_running(settings: Settings) -> bool:
    """Whether a tested dbt build an isolated run yields to is running now (``is_tested_build``).

    Read from the process list only.
    """
    roots = _warehouse_roots(settings)
    for process in psutil.process_iter(["cmdline"]):
        # None when the process belongs to another user (access denied) or has ended.
        command = process.info.get("cmdline")
        if command and _is_tested_build(command, roots):
            return True
    return False


def is_tested_build(command: Sequence[str], settings: Settings) -> bool:
    """Whether a command line is a tested dbt build that a run on ``settings`` yields to.

    ``warehouse._run_dbt`` starts ``python -c "<runner>" build ... --target-path
    <warehouse>/reports/<version>/target ... --vars <JSON>`` for a tested build,
    and the same with ``seed`` or ``run`` for a fast one. Two tested builds count:

    - this dataset's own: its report folder is under this dataset's warehouse;
    - any other dataset's that is not a demo by its own account, as the live
      service's is not: the ``is_demo`` among its ``--vars`` is not true. Nothing
      tells a run on a demo, or on a copy, where the live warehouse is, so any
      dataset that may be the live one counts, as D21 treats every dataset
      without ``demo.json`` as one that may be live. A test's or another
      checkout's dataset can count too; a false alarm only makes the run wait.

    Another demo's tested build (a worktree's, say) does not count.
    """
    return _is_tested_build(command, _warehouse_roots(settings))


def page_file_used() -> int:
    """The page file's use in bytes, reported in run records; never a rule.

    On Windows the page file is usually system-managed, and its use moves by
    gigabytes for reasons unrelated to the lakehouse (spec Section 2).
    """
    return int(psutil.swap_memory().used)


def working_set(pids: Iterable[int]) -> int:
    """The RAM these processes hold now (their resident sets added up), in bytes."""
    total = 0
    for pid in pids:
        with suppress(psutil.Error):  # it ended between the listing and the reading
            total += psutil.Process(pid).memory_info().rss
    return total


def _is_tested_build(command: Sequence[str], roots: set[str]) -> bool:
    runner = next((index for index, part in enumerate(command) if DBT_RUNNER in part), None)
    if runner is None or command[runner + 1 : runner + 2] != [TESTED_COMMAND]:
        return False
    target = _option(command, TARGET_OPTION)
    if target is not None and any(_normal(target).startswith(root) for root in roots):
        return True  # this dataset's own
    return not _builds_a_demo(command)


def _builds_a_demo(command: Sequence[str]) -> bool:
    """Whether a dbt command line's ``--vars`` say it builds a demo (``"is_demo": true``).

    Missing or unreadable variables say nothing, so such a build may be the live one.
    """
    text = _option(command, VARS_OPTION)
    if text is None:
        return False
    try:
        variables = json.loads(text)
    except ValueError:
        return False
    return isinstance(variables, dict) and variables.get("is_demo") is True


def _option(command: Sequence[str], name: str) -> str | None:
    """An option's value, given as ``name value`` or ``name=value``."""
    for index, part in enumerate(command):
        if part == name and index + 1 < len(command):
            return command[index + 1]
        if part.startswith(f"{name}="):
            return part.split("=", 1)[1]
    return None


def _warehouse_roots(settings: Settings) -> set[str]:
    """The warehouse folder as a build's report path starts, both as given and resolved.

    The warehouse resolves its folder (``build_warehouse``), so a dataset reached
    through a link has a different spelling. Only the dataset folder itself is
    resolved, never anything under it.
    """
    folders = (
        os.path.abspath(settings.warehouse_dir),
        str(settings.data_dir.resolve() / settings.warehouse_dir.name),
    )
    return {_normal(folder) + os.sep for folder in folders}


def _normal(path: str) -> str:
    """A path in one spelling: separators, ``..`` and (on Windows) letter case."""
    return os.path.normcase(os.path.normpath(path))
