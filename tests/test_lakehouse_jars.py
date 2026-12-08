"""Pinned Delta jars and ``ridequeues lakehouse setup``, without the network.

A fake download serves bytes from a dict and counts its calls, and the tests that
download swap the real pins for test-only pins that describe those fake bytes.
"""

from __future__ import annotations

import hashlib
import json
import sys
import urllib.error
from pathlib import Path

import duckdb
import pytest

from ridequeues import cli
from ridequeues.lakehouse import duckdb_delta, jars

DELTA_SPARK = "delta-spark_4.2_2.13-4.4.1.jar"
DELTA_STORAGE = "delta-storage-4.4.1.jar"
SHIM = "hadoop-bare-naked-local-fs-0.1.0.jar"
FAKE_BODIES = {"a.jar": b"delta spark classes", "b.jar": b"delta storage", "shim.jar": b"shim"}


class FakeDownload:
    """Serve jar bodies by URL and record every request."""

    def __init__(self, bodies: dict[str, bytes]) -> None:
        self.bodies = bodies
        self.calls: list[str] = []

    def __call__(self, url: str) -> bytes:
        self.calls.append(url)
        return self.bodies[url]


def fake_pin(name: str, body: bytes) -> jars.Jar:
    """A test-only pin whose size and digests describe ``body``."""
    return jars.Jar(
        name=name,
        url=f"https://repo.test/{name}",
        size=len(body),
        sha256=hashlib.sha256(body).hexdigest(),
        sha1=hashlib.sha1(body).hexdigest(),
        windows_only=name == "shim.jar",
    )


@pytest.fixture
def download(monkeypatch: pytest.MonkeyPatch) -> FakeDownload:
    """Swap in three small fake pins and a download that serves their bytes."""
    pins = tuple(fake_pin(name, body) for name, body in FAKE_BODIES.items())
    monkeypatch.setattr(jars, "PINNED", pins)
    return FakeDownload({pin.url: FAKE_BODIES[pin.name] for pin in pins})


def names(directory: Path) -> list[str]:
    return sorted(path.name for path in directory.iterdir())


def test_pins_are_exactly_three_and_never_hadoop_client() -> None:
    assert [jar.name for jar in jars.PINNED] == [DELTA_SPARK, DELTA_STORAGE, SHIM]
    # Ivy also resolves Hadoop 3.4.2 client jars, which clash with PySpark 4.2's 3.5.0.
    assert not any("hadoop-client" in jar.name or "hadoop-client" in jar.url for jar in jars.PINNED)
    assert [jar.name for jar in jars.PINNED if jar.windows_only] == [SHIM]
    for jar in jars.PINNED:
        assert jar.url.startswith("https://repo1.maven.org/maven2/")
        assert jar.url.endswith(f"/{jar.name}")
        assert len(jar.sha256) == 64 and len(jar.sha1) == 40 and jar.size > 0


def test_linux_set_excludes_the_windows_shim() -> None:
    assert [jar.name for jar in jars.jars_for(False)] == [DELTA_SPARK, DELTA_STORAGE]
    assert [jar.name for jar in jars.jars_for(True)] == [DELTA_SPARK, DELTA_STORAGE, SHIM]


def test_ensure_downloads_verifies_and_renames(tmp_path: Path, download: FakeDownload) -> None:
    directory = tmp_path / "jars"

    paths = jars.ensure_jars(directory, windows=True, download=download)

    assert paths == [directory / name for name in FAKE_BODIES]
    assert [path.read_bytes() for path in paths] == list(FAKE_BODIES.values())
    # Only the final names remain: every temporary .part file was renamed.
    assert names(directory) == sorted(FAKE_BODIES)
    assert len(download.calls) == 3


def test_a_valid_existing_jar_is_not_downloaded_again(
    tmp_path: Path, download: FakeDownload
) -> None:
    first = jars.ensure_jars(tmp_path, windows=True, download=download)
    calls = len(download.calls)

    assert jars.ensure_jars(tmp_path, windows=True, download=download) == first
    assert len(download.calls) == calls


def test_a_mismatched_download_is_rejected_and_removed(
    tmp_path: Path, download: FakeDownload
) -> None:
    download.bodies["https://repo.test/b.jar"] = b"tampered delta storage"

    with pytest.raises(jars.JarVerificationError) as caught:
        jars.ensure_jars(tmp_path, windows=True, download=download)

    message = str(caught.value)
    assert "b.jar" in message
    assert hashlib.sha256(FAKE_BODIES["b.jar"]).hexdigest() in message
    assert hashlib.sha256(b"tampered delta storage").hexdigest() in message
    assert not (tmp_path / "b.jar").exists()
    assert not [name for name in names(tmp_path) if name.endswith(".part")]


def test_a_corrupt_existing_jar_is_replaced(tmp_path: Path, download: FakeDownload) -> None:
    jars.ensure_jars(tmp_path, windows=True, download=download)
    # Same length, different bytes: only the digests can catch this one.
    (tmp_path / "a.jar").write_bytes(FAKE_BODIES["a.jar"].upper())
    calls = len(download.calls)

    jars.ensure_jars(tmp_path, windows=True, download=download)

    assert download.calls[calls:] == ["https://repo.test/a.jar"]
    assert (tmp_path / "a.jar").read_bytes() == FAKE_BODIES["a.jar"]
    # The replacement verifies, so a further run downloads nothing.
    jars.ensure_jars(tmp_path, windows=True, download=download)
    assert len(download.calls) == calls + 1
    assert names(tmp_path) == sorted(FAKE_BODIES)


def test_a_failed_download_names_the_jar_and_keeps_no_corrupt_file(
    tmp_path: Path, download: FakeDownload
) -> None:
    (tmp_path / "a.jar").write_bytes(b"cut short")

    def offline(url: str) -> bytes:
        raise urllib.error.URLError("network unreachable")

    with pytest.raises(RuntimeError, match=r"Could not download a\.jar"):
        jars.ensure_jars(tmp_path, windows=True, download=offline)
    # The corrupt jar was removed, not left behind to be loaded later.
    assert names(tmp_path) == []


def test_setup_command_prints_jar_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)  # no developer .env file
    jars_dir = tmp_path / "spark-jars"
    monkeypatch.setenv("RQ_SPARK_JARS_DIR", str(jars_dir))
    requested: list[tuple[Path, bool]] = []

    def fake_ensure_jars(directory: Path, *, windows: bool) -> list[Path]:
        requested.append((directory, windows))
        return [directory / DELTA_SPARK, directory / DELTA_STORAGE]

    monkeypatch.setattr(jars, "ensure_jars", fake_ensure_jars)
    # DuckDB's delta extension is fetched by setup too, and only by setup.
    installs: list[str] = []
    monkeypatch.setattr(duckdb_delta, "install", lambda: installs.append("delta") or "abc1234")

    assert cli.main(["--data-dir", str(tmp_path / "data"), "lakehouse", "setup"]) == 0

    printed = json.loads(capsys.readouterr().out)
    assert requested == [(jars_dir, sys.platform == "win32")]
    assert printed["jars"] == [str(jars_dir / DELTA_SPARK), str(jars_dir / DELTA_STORAGE)]
    assert installs == ["delta"]
    assert printed["duckdb_delta"] == "abc1234"
    assert printed["duckdb"] == duckdb.__version__
    # Informational: a version line, or the reason Java or PySpark is unavailable.
    assert printed["java"] and printed["pyspark"]
