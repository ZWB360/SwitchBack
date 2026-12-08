"""The three Java archives the lakehouse needs, pinned by size and digest.

Spark runs inside a Java virtual machine (JVM). The ``pyspark`` package ships
Spark's own jars (zip files of compiled Java classes), but Delta Lake's Spark code
and, on Windows, a small file-system shim are separate jars on Maven Central, the
main public repository of Java libraries.

Delta's quickstart, ``configure_spark_with_delta_pip``, has Spark resolve them with
Ivy (a Java dependency resolver) at every session start. RideQueues downloads
exactly these three once, with ``ridequeues lakehouse setup``, instead:

- Ivy also pulled Hadoop 3.4.2 client jars, which clash with the Hadoop 3.5.0
  that PySpark 4.2 bundles;
- on Windows, jars delivered that way make Spark call Hadoop's ``chmod``, which
  needs ``winutils.exe``;
- jobs never touch the network, so the lakehouse works offline after setup.

Every jar is checked against its pinned size, SHA-256 and SHA-1. A download lands
in a uniquely named ``.part`` file and takes its final name only after it
verifies, so a cut-short or altered file never looks like a usable jar.
"""

from __future__ import annotations

import hashlib
import os
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from uuid import uuid4

MAVEN = "https://repo1.maven.org/maven2"
USER_AGENT = "ridequeues-lakehouse-setup"
DOWNLOAD_TIMEOUT_SECONDS = 60


class JarVerificationError(RuntimeError):
    """A jar's bytes differ from its pin, so the file must never be used."""


@dataclass(frozen=True)
class Jar:
    """One pinned jar: where it comes from and the exact bytes accepted."""

    name: str
    url: str
    size: int
    sha256: str
    sha1: str
    windows_only: bool


# Values verified 2026-10-22 against Maven Central and local downloads.
PINNED: tuple[Jar, ...] = (
    # Delta Lake's Spark integration. The artifact name embeds the Spark minor
    # version (4.2) and Scala version (2.13) it was compiled for. SHA-256 from
    # Maven Central's published .sha256, matched by a local download.
    Jar(
        name="delta-spark_4.2_2.13-4.4.1.jar",
        url=f"{MAVEN}/io/delta/delta-spark_4.2_2.13/4.4.1/delta-spark_4.2_2.13-4.4.1.jar",
        size=9_519_346,
        sha256="2b1d2cd411bf0bbced64b96fe621f8ffce7bb6e394c8064ab783fc6edce449be",
        sha1="170d480a71af40697931462e3e0e4d99193248e4",
        windows_only=False,
    ),
    # Delta's storage layer: the LogStore classes that write the transaction log.
    # SHA-256 from Maven Central's published .sha256, matched by a local download.
    Jar(
        name="delta-storage-4.4.1.jar",
        url=f"{MAVEN}/io/delta/delta-storage/4.4.1/delta-storage-4.4.1.jar",
        size=113_863,
        sha256="f585818d646cb3625b305270ec24f3e6f0b6ea63ed9bac1ae8f340f8faaeae8f",
        sha1="ce279a7cd728b5df6dc5d568254bdc0058ffe6b4",
        windows_only=False,
    ),
    # Windows only: a three-class Hadoop file system that reads and writes local
    # files through plain Java, so Spark needs no winutils.exe. Maven Central
    # publishes no .sha256 for it, so the SHA-256 was computed locally; the SHA-1
    # matches Maven's published .sha1. A 2022, single-maintainer jar built for
    # Hadoop 3.3.4 (spec decision D4).
    Jar(
        name="hadoop-bare-naked-local-fs-0.1.0.jar",
        url=(
            f"{MAVEN}/com/globalmentor/hadoop-bare-naked-local-fs/0.1.0/"
            "hadoop-bare-naked-local-fs-0.1.0.jar"
        ),
        size=9_106,
        sha256="e0cc30fb0531eb0b59468dc0abf5b257533d2365b5e9f45e795edd707aa78c62",
        sha1="cd03dc0f6e2b8d8957d97d421e95d9ceaa16b06b",
        windows_only=True,
    ),
)


def jars_for(windows: bool) -> list[Jar]:
    """The pinned jars one platform needs; Linux runs without the Windows shim."""
    return [jar for jar in PINNED if windows or not jar.windows_only]


def _urlopen_bytes(url: str) -> bytes:
    """Fetch ``url`` with a bounded timeout and a User-Agent that names us."""
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(request, timeout=DOWNLOAD_TIMEOUT_SECONDS) as response:
        body: bytes = response.read()
    return body


def ensure_jars(
    directory: Path, *, windows: bool, download: Callable[[str], bytes] = _urlopen_bytes
) -> list[Path]:
    """Make every jar this platform needs present and verified in ``directory``.

    An existing file is kept only if it verifies. One that does not is removed and
    downloaded again: a jar is never trusted because of its name.
    """
    directory.mkdir(parents=True, exist_ok=True)
    paths: list[Path] = []
    for jar in jars_for(windows):
        final = directory / jar.name
        if final.is_file():
            if _mismatch(jar, final) is None:
                paths.append(final)
                continue
            final.unlink()
        _fetch(jar, final, download)
        paths.append(final)
    return paths


def _fetch(jar: Jar, final: Path, download: Callable[[str], bytes]) -> None:
    """Download ``jar`` to a unique temporary file, verify it, then rename it."""
    try:
        body = download(jar.url)
    except OSError as error:  # urllib's URLError and timeouts are OSErrors
        raise RuntimeError(f"Could not download {jar.name} from {jar.url}: {error}") from error
    part = final.with_name(f".{jar.name}.{uuid4().hex}.part")
    try:
        part.write_bytes(body)
        # Check the bytes on disk, not only the bytes received.
        problem = _mismatch(jar, part)
        if problem is not None:
            raise JarVerificationError(problem)
        # Atomic on one volume: the final name holds a verified jar or nothing.
        os.replace(part, final)
    finally:
        part.unlink(missing_ok=True)


def _mismatch(jar: Jar, path: Path) -> str | None:
    """Describe how ``path`` differs from ``jar``'s pin, or None when it matches."""
    size, sha256, sha1 = _measure(path)
    if (size, sha256, sha1) == (jar.size, jar.sha256, jar.sha1):
        return None
    return (
        f"{jar.name} failed verification: expected size {jar.size}, sha256 {jar.sha256}, "
        f"sha1 {jar.sha1}; got size {size}, sha256 {sha256}, sha1 {sha1}"
    )


def _measure(path: Path) -> tuple[int, str, str]:
    """Return a file's size, SHA-256 and SHA-1, reading it in 1 MiB blocks."""
    sha256 = hashlib.sha256()
    sha1 = hashlib.sha1()  # cross-checks Maven's .sha1; SHA-256 is the strong check
    size = 0
    with path.open("rb") as stream:
        while block := stream.read(1 << 20):
            size += len(block)
            sha256.update(block)
            sha1.update(block)
    return size, sha256.hexdigest(), sha1.hexdigest()
