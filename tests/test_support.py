"""Tests for shared test helpers."""

from __future__ import annotations

import errno
import os

import pytest
import support
from support import import_or_skip, link_or_copy, required, skip_unless_required


def test_required_features_come_from_a_comma_list(monkeypatch):
    monkeypatch.setenv("RQ_REQUIRE", "demo, spark")
    assert required("spark") and required("demo")
    assert not required("azure")


def test_required_feature_fails_instead_of_skipping(monkeypatch):
    monkeypatch.setenv("RQ_REQUIRE", "spark")
    with pytest.raises(pytest.fail.Exception, match="spark"):
        skip_unless_required("spark", "pyspark is missing")


def test_optional_feature_still_skips_locally(monkeypatch):
    monkeypatch.delenv("RQ_REQUIRE", raising=False)
    with pytest.raises(pytest.skip.Exception):
        skip_unless_required("spark", "pyspark is missing")


def test_required_import_raises_instead_of_skipping(monkeypatch):
    monkeypatch.setenv("RQ_REQUIRE", "azure")
    with pytest.raises(ModuleNotFoundError):
        import_or_skip("ridequeues_module_that_does_not_exist", "azure")


def test_optional_import_skips(monkeypatch):
    monkeypatch.delenv("RQ_REQUIRE", raising=False)
    with pytest.raises(pytest.skip.Exception):
        import_or_skip("ridequeues_module_that_does_not_exist", "azure")


def test_same_drive_uses_a_hard_link(tmp_path):
    source = tmp_path / "source.duckdb"
    source.write_bytes(b"database")
    link_or_copy(source, tmp_path / "linked.duckdb")
    assert os.stat(tmp_path / "linked.duckdb").st_nlink == 2


def test_cross_drive_link_failure_copies(tmp_path, monkeypatch):
    source = tmp_path / "source.duckdb"
    source.write_bytes(b"database")

    def refuse(src, dst):
        # Windows maps ERROR_NOT_SAME_DEVICE (17) to errno EXDEV.
        raise OSError(errno.EXDEV, "Invalid cross-device link")

    monkeypatch.setattr(support.os, "link", refuse)
    link_or_copy(source, tmp_path / "copied.duckdb")
    assert (tmp_path / "copied.duckdb").read_bytes() == b"database"
    assert os.stat(tmp_path / "copied.duckdb").st_nlink == 1


def test_unrelated_link_errors_stay_visible(tmp_path, monkeypatch):
    with pytest.raises(FileNotFoundError):
        link_or_copy(tmp_path / "missing.duckdb", tmp_path / "copy.duckdb")

    def deny(src, dst):
        raise PermissionError(errno.EACCES, "Access is denied")

    source = tmp_path / "source.duckdb"
    source.write_bytes(b"database")
    monkeypatch.setattr(support.os, "link", deny)
    with pytest.raises(PermissionError):
        link_or_copy(source, tmp_path / "copy.duckdb")
    assert not (tmp_path / "copy.duckdb").exists()
