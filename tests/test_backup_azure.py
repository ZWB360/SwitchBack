"""Tests needing the optional Azure extra. Azurite-backed tests skip without Azurite."""

from __future__ import annotations

import contextlib
import socket
import uuid
from collections.abc import Iterator
from pathlib import Path

import pytest
from support import import_or_skip, skip_unless_required

pytestmark = pytest.mark.azure
import_or_skip("azure.storage.blob", "azure")
import_or_skip("azure.identity", "azure")

from ridequeues.backup_identity import create_backup_certificate  # noqa: E402
from ridequeues.blobstore import (  # noqa: E402
    AzureBlobStore,
    BackupAuthError,
    BlobExistsError,
    BlobProperties,
    blob_store_from_settings,
    file_md5,
)
from ridequeues.config import Settings  # noqa: E402
from ridequeues.incremental_backup import restore_remote, run_backup  # noqa: E402
from ridequeues.ingestion.storage import initialize_raw  # noqa: E402

# Azurite's published development account; not a secret.
AZURITE = (
    "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;"
    "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/"
    "K1SZFPTOtr/KBHBeksoGMGw==;BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1;"
)


def _azurite_running() -> bool:
    with (
        contextlib.suppress(OSError),
        socket.create_connection(("127.0.0.1", 10000), timeout=0.5),
    ):
        return True
    return False


@pytest.fixture
def azurite_store() -> Iterator[AzureBlobStore]:
    if not _azurite_running():
        skip_unless_required("azurite", "Azurite is not listening on 127.0.0.1:10000")
    from azure.storage.blob import BlobServiceClient

    service = BlobServiceClient.from_connection_string(AZURITE)
    name = f"test-{uuid.uuid4().hex[:12]}"
    service.create_container(name)
    try:
        yield AzureBlobStore.from_connection_string(AZURITE, name)
    finally:
        service.delete_container(name)


def test_default_credential_is_used_without_identity_settings(tmp_path: Path) -> None:
    settings = Settings(
        _env_file=None,
        data_dir=tmp_path,
        backup_azure_account_url="https://acct.blob.core.windows.net",
    )
    store = blob_store_from_settings(settings)
    assert store is not None and "DefaultAzureCredential" in store.description


def test_azure_store_round_trip_md5_and_no_overwrite(
    azurite_store: AzureBlobStore, tmp_path: Path
) -> None:
    source = tmp_path / "a.zip"
    source.write_bytes(b"archive")
    azurite_store.upload_file("evidence/t1.zip", source, file_md5(source))
    assert azurite_store.properties("evidence/t1.zip") == BlobProperties(7, file_md5(source))
    with pytest.raises(BlobExistsError):
        azurite_store.upload_file("evidence/t1.zip", source, file_md5(source))
    azurite_store.upload_bytes("manifests/evidence/t1.json", b"{}")
    assert azurite_store.list_names("manifests/") == ["manifests/evidence/t1.json"]
    assert azurite_store.read_bytes("manifests/evidence/t1.json") == b"{}"
    azurite_store.download_file("evidence/t1.zip", tmp_path / "copy.zip")
    assert (tmp_path / "copy.zip").read_bytes() == b"archive"
    azurite_store.delete("evidence/t1.zip")
    assert azurite_store.properties("evidence/t1.zip") is None


def test_rejected_identity_is_reported_as_auth_error(azurite_store: AzureBlobStore) -> None:
    wrong_key = AZURITE.replace("AccountKey=Eby8", "AccountKey=AAAA")
    store = AzureBlobStore.from_connection_string(wrong_key, azurite_store.container.container_name)
    with pytest.raises(BackupAuthError, match="Storage Blob Data Contributor"):
        store.list_names("")


def test_backup_chain_round_trips_through_azurite(
    azurite_store: AzureBlobStore, tmp_path: Path
) -> None:
    settings = Settings(
        _env_file=None,
        data_dir=tmp_path / "live",
        backup_dir=tmp_path / "backups",
        parks_file=tmp_path / "parks.yml",
    )
    initialize_raw(settings)
    settings.state_dir.mkdir()
    (settings.raw_dir / "x").mkdir()
    (settings.raw_dir / "x" / "a.parquet").write_bytes(b"a")
    report = run_backup(settings, azurite_store)
    assert report["pending_uploads"] == 0
    local = Path(report["evidence_archive"])
    assert azurite_store.properties(f"evidence/{local.stem}.zip") == BlobProperties(
        local.stat().st_size, file_md5(local)
    )
    restored = restore_remote(settings, tmp_path / "restored", azurite_store)
    assert (restored / "raw/x/a.parquet").read_bytes() == b"a"


TENANT = "00000000-0000-0000-0000-000000000000"
CLIENT = "11111111-1111-1111-1111-111111111111"


def test_backup_certificate_is_usable_and_never_overwritten(tmp_path: Path) -> None:
    from azure.identity import CertificateCredential

    result = create_backup_certificate(tmp_path / "identity")
    CertificateCredential(TENANT, CLIENT, certificate_path=result["private_key_and_certificate"])
    public = Path(result["public_certificate"]).read_text(encoding="utf-8")
    assert "BEGIN CERTIFICATE" in public and "PRIVATE KEY" not in public
    assert result["not_after"].endswith("Z")
    with pytest.raises(ValueError, match="--force"):
        create_backup_certificate(tmp_path / "identity")
    assert create_backup_certificate(tmp_path / "identity", replace=True)["not_after"]


def test_service_principal_settings_select_the_certificate(tmp_path: Path) -> None:
    result = create_backup_certificate(tmp_path / "identity")
    settings = Settings(
        _env_file=None,
        data_dir=tmp_path,
        backup_azure_account_url="https://acct.blob.core.windows.net",
        backup_azure_tenant_id=TENANT,
        backup_azure_client_id=CLIENT,
        backup_azure_client_certificate_path=result["private_key_and_certificate"],
    )
    store = blob_store_from_settings(settings)
    assert store is not None and f"service principal {CLIENT}" in store.description
