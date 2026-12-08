from __future__ import annotations

import hashlib
import logging
from pathlib import Path

import pytest

from ridequeues.blobstore import (
    BlobExistsError,
    BlobProperties,
    LocalDirBlobStore,
    blob_store_from_settings,
    file_md5,
)
from ridequeues.config import Settings


def test_backup_settings_default_to_local_only() -> None:
    settings = Settings(_env_file=None)
    assert settings.backup_azure_account_url == ""
    assert settings.backup_azure_container == "backups"
    assert settings.backup_local_keep == 7
    assert settings.backup_remote_state_keep == 30
    assert settings.backup_azure_client_certificate_path == ""


def test_backup_account_url_is_normalized_and_must_use_https() -> None:
    settings = Settings(
        _env_file=None, backup_azure_account_url=" https://acct.blob.core.windows.net/ "
    )
    assert settings.backup_azure_account_url == "https://acct.blob.core.windows.net"
    with pytest.raises(ValueError, match="HTTPS"):
        Settings(_env_file=None, backup_azure_account_url="http://acct.blob.core.windows.net")


def test_local_store_round_trip_and_refuses_overwrite(tmp_path: Path) -> None:
    store = LocalDirBlobStore(tmp_path / "remote")
    source = tmp_path / "a.zip"
    source.write_bytes(b"archive")
    store.upload_file("evidence/t1.zip", source, file_md5(source))
    assert store.properties("evidence/t1.zip") == BlobProperties(
        size=7, md5=hashlib.md5(b"archive").digest()
    )
    with pytest.raises(BlobExistsError):
        store.upload_file("evidence/t1.zip", source, file_md5(source))
    store.upload_bytes("manifests/evidence/t1.json", b"{}")
    assert store.list_names("manifests/") == ["manifests/evidence/t1.json"]
    assert store.read_bytes("manifests/evidence/t1.json") == b"{}"
    store.download_file("evidence/t1.zip", tmp_path / "copy" / "a.zip")
    assert (tmp_path / "copy" / "a.zip").read_bytes() == b"archive"
    store.delete("evidence/t1.zip")
    assert store.properties("evidence/t1.zip") is None


@pytest.mark.parametrize("name", ["../x", "/abs", "a\\b", ""])
def test_local_store_rejects_unsafe_names(tmp_path: Path, name: str) -> None:
    with pytest.raises(ValueError, match="Unsafe"):
        LocalDirBlobStore(tmp_path).upload_bytes(name, b"x")


def test_no_remote_store_without_url_or_for_demo(tmp_path: Path) -> None:
    assert blob_store_from_settings(Settings(_env_file=None, data_dir=tmp_path)) is None
    demo = Settings(
        _env_file=None,
        data_dir=tmp_path,
        is_demo=True,
        backup_azure_account_url="https://acct.blob.core.windows.net",
    )
    assert blob_store_from_settings(demo) is None


def test_partial_service_principal_settings_are_rejected(tmp_path: Path) -> None:
    settings = Settings(
        _env_file=None,
        data_dir=tmp_path,
        backup_azure_account_url="https://acct.blob.core.windows.net",
        backup_azure_client_id="11111111-1111-1111-1111-111111111111",
    )
    with pytest.raises(ValueError, match="or none"):
        blob_store_from_settings(settings)


def test_azure_request_logging_is_quiet_under_info_logging(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # The CLI and service log at INFO; the SDK would log every HTTP request.
    caplog.set_level(logging.INFO)
    policy = logging.getLogger("azure.core.pipeline.policies.http_logging_policy")
    assert not policy.isEnabledFor(logging.INFO)
    assert policy.isEnabledFor(logging.WARNING)
