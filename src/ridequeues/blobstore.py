"""Remote object storage for backup archives, and a local-directory double for tests."""

from __future__ import annotations

import hashlib
import logging
import shutil
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any, Protocol

from ridequeues.config import Settings

if TYPE_CHECKING:
    from azure.storage.blob import ContainerClient

# The Azure SDK logs every HTTP request at INFO. The CLI and service log at INFO,
# so one multi-GB upload would write thousands of request/response entries.
logging.getLogger("azure.core.pipeline.policies.http_logging_policy").setLevel(logging.WARNING)


class BlobExistsError(RuntimeError):
    """A blob with this name already exists; the caller decides whether it matches."""


class BackupAuthError(RuntimeError):
    """Remote storage rejected the configured identity."""


@dataclass(frozen=True)
class BlobProperties:
    size: int
    md5: bytes | None


def file_md5(path: Path) -> bytes:
    digest = hashlib.md5(usedforsecurity=False)
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.digest()


class BlobStore(Protocol):
    description: str

    def upload_file(self, name: str, source: Path, md5: bytes) -> None: ...

    def upload_bytes(self, name: str, data: bytes) -> None: ...

    def properties(self, name: str) -> BlobProperties | None: ...

    def list_names(self, prefix: str) -> list[str]: ...

    def download_file(self, name: str, destination: Path) -> None: ...

    def read_bytes(self, name: str) -> bytes: ...

    def delete(self, name: str) -> None: ...


def _blob_path(name: str) -> PurePosixPath:
    path = PurePosixPath(name)
    if not name or path.is_absolute() or ".." in path.parts or "\\" in name:
        raise ValueError(f"Unsafe blob name: {name!r}")
    return path


class LocalDirBlobStore:
    """Directory-backed store with Azure-like no-overwrite semantics."""

    def __init__(self, root: Path) -> None:
        self.root = root
        self.description = f"local directory {root}"

    def _path(self, name: str) -> Path:
        return self.root.joinpath(*_blob_path(name).parts)

    def upload_file(self, name: str, source: Path, md5: bytes) -> None:
        target = self._path(name)
        if target.exists():
            raise BlobExistsError(name)
        target.parent.mkdir(parents=True, exist_ok=True)
        temporary = target.with_name(f".{target.name}.partial")
        shutil.copyfile(source, temporary)
        temporary.replace(target)

    def upload_bytes(self, name: str, data: bytes) -> None:
        target = self._path(name)
        if target.exists():
            raise BlobExistsError(name)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(data)

    def properties(self, name: str) -> BlobProperties | None:
        target = self._path(name)
        if not target.is_file():
            return None
        return BlobProperties(size=target.stat().st_size, md5=file_md5(target))

    def list_names(self, prefix: str) -> list[str]:
        if not self.root.is_dir():
            return []
        names = (
            path.relative_to(self.root).as_posix()
            for path in self.root.rglob("*")
            if path.is_file() and not path.name.startswith(".")
        )
        return sorted(name for name in names if name.startswith(prefix))

    def download_file(self, name: str, destination: Path) -> None:
        destination.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self._path(name), destination)

    def read_bytes(self, name: str) -> bytes:
        return self._path(name).read_bytes()

    def delete(self, name: str) -> None:
        self._path(name).unlink()


AZURE_EXTRA = "Install the optional Azure dependencies: uv sync --extra azure"


def _azure_blob() -> Any:
    try:
        import azure.storage.blob as blob
    except ImportError as exc:
        raise RuntimeError(AZURE_EXTRA) from exc
    return blob


def _credential(settings: Settings) -> tuple[Any, str]:
    """Certificate service principal when fully configured, else DefaultAzureCredential."""
    values = (
        settings.backup_azure_tenant_id,
        settings.backup_azure_client_id,
        settings.backup_azure_client_certificate_path,
    )
    if any(values) and not all(values):
        raise ValueError(
            "Set all of RQ_BACKUP_AZURE_TENANT_ID, RQ_BACKUP_AZURE_CLIENT_ID and "
            "RQ_BACKUP_AZURE_CLIENT_CERTIFICATE_PATH, or none of them"
        )
    try:
        from azure.identity import CertificateCredential, DefaultAzureCredential
    except ImportError as exc:
        raise RuntimeError(AZURE_EXTRA) from exc
    if all(values):
        certificate = Path(settings.backup_azure_client_certificate_path).expanduser()
        if not certificate.is_file():
            raise ValueError(f"Backup certificate not found: {certificate}")
        credential = CertificateCredential(
            settings.backup_azure_tenant_id,
            settings.backup_azure_client_id,
            certificate_path=str(certificate),
        )
        return credential, f"service principal {settings.backup_azure_client_id}"
    return (
        DefaultAzureCredential(exclude_interactive_browser_credential=True),
        "DefaultAzureCredential",
    )


class AzureBlobStore:
    """Container-scoped Azure Blob Storage client with actionable authentication errors."""

    def __init__(self, container: ContainerClient, description: str) -> None:
        self.container = container
        self.description = description

    @classmethod
    def from_settings(cls, settings: Settings) -> AzureBlobStore:
        credential, identity = _credential(settings)
        container = _azure_blob().ContainerClient(
            settings.backup_azure_account_url,
            settings.backup_azure_container,
            credential=credential,
        )
        location = f"{settings.backup_azure_account_url}/{settings.backup_azure_container}"
        return cls(container, f"{location} as {identity}")

    @classmethod
    def from_connection_string(cls, connection_string: str, container_name: str) -> AzureBlobStore:
        container = _azure_blob().ContainerClient.from_connection_string(
            connection_string, container_name
        )
        return cls(container, f"container {container_name} (connection string)")

    def _auth_message(self, exc: Exception) -> str:
        return (
            f"Azure rejected {self.description} ({type(exc).__name__}). For the backup "
            "service principal, check RQ_BACKUP_AZURE_TENANT_ID, RQ_BACKUP_AZURE_CLIENT_ID, "
            "RQ_BACKUP_AZURE_CLIENT_CERTIFICATE_PATH and the certificate expiry. "
            "Interactively, run `az login --tenant <TENANT_ID>`. The identity needs "
            "Storage Blob Data Contributor."
        )

    @contextmanager
    def _errors(self) -> Iterator[None]:
        from azure.core.exceptions import ClientAuthenticationError, HttpResponseError

        try:
            yield
        except ClientAuthenticationError as exc:
            raise BackupAuthError(self._auth_message(exc)) from exc
        except HttpResponseError as exc:
            if exc.status_code == 403:
                raise BackupAuthError(self._auth_message(exc)) from exc
            raise

    def _upload(self, name: str, data: Any, md5: bytes) -> None:
        from azure.core.exceptions import ResourceExistsError

        settings = _azure_blob().ContentSettings(content_md5=bytearray(md5))
        with self._errors():
            try:
                self.container.upload_blob(
                    name, data, overwrite=False, content_settings=settings, max_concurrency=4
                )
            except ResourceExistsError as exc:
                raise BlobExistsError(name) from exc

    def upload_file(self, name: str, source: Path, md5: bytes) -> None:
        _blob_path(name)
        with source.open("rb") as stream:
            self._upload(name, stream, md5)

    def upload_bytes(self, name: str, data: bytes) -> None:
        _blob_path(name)
        self._upload(name, data, hashlib.md5(data, usedforsecurity=False).digest())

    def properties(self, name: str) -> BlobProperties | None:
        from azure.core.exceptions import ResourceNotFoundError

        with self._errors():
            try:
                found = self.container.get_blob_client(name).get_blob_properties()
            except ResourceNotFoundError:
                return None
        md5 = found.content_settings.content_md5
        return BlobProperties(size=int(found.size), md5=bytes(md5) if md5 else None)

    def list_names(self, prefix: str) -> list[str]:
        with self._errors():
            return sorted(blob.name for blob in self.container.list_blobs(name_starts_with=prefix))

    def download_file(self, name: str, destination: Path) -> None:
        destination.parent.mkdir(parents=True, exist_ok=True)
        with self._errors(), destination.open("wb") as output:
            self.container.download_blob(name, max_concurrency=4).readinto(output)

    def read_bytes(self, name: str) -> bytes:
        with self._errors():
            return bytes(self.container.download_blob(name).readall())

    def delete(self, name: str) -> None:
        with self._errors():
            self.container.delete_blob(name)


def blob_store_from_settings(settings: Settings) -> BlobStore | None:
    """The remote store for a live dataset; None keeps backups local.

    Demo datasets are never uploaded: `ridequeues demo` regenerates them.
    """
    if not settings.backup_azure_account_url or settings.is_demo:
        return None
    return AzureBlobStore.from_settings(settings)
