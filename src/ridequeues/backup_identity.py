"""Local certificate for the unattended backup service principal.

The private key stays on this machine and never enters Terraform state:
Terraform uploads only the public certificate to the service principal.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

CERTIFICATE_NAME = "backup-sp"


def create_backup_certificate(
    directory: Path, *, days: int = 365, replace: bool = False
) -> dict[str, Any]:
    """Write ``backup-sp.pem`` (key + certificate), ``.crt`` (public) and ``.json`` (validity)."""
    if not 1 <= days <= 730:
        raise ValueError("Certificate validity must be between 1 and 730 days")
    try:
        from cryptography import x509
        from cryptography.hazmat.primitives import hashes, serialization
        from cryptography.hazmat.primitives.asymmetric import rsa
        from cryptography.x509.oid import NameOID
    except ImportError as exc:
        raise RuntimeError(
            "Install the optional Azure dependencies: uv sync --extra azure"
        ) from exc
    directory = directory.expanduser().resolve()
    paths = {
        suffix: directory / f"{CERTIFICATE_NAME}.{suffix}" for suffix in ("pem", "crt", "json")
    }
    if not replace and any(path.exists() for path in paths.values()):
        raise ValueError(
            f"A backup certificate already exists in {directory}; pass --force to rotate it"
        )
    directory.mkdir(parents=True, exist_ok=True)
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    subject = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "ridequeues-backup")])
    now = datetime.now(UTC).replace(microsecond=0)
    not_before = now - timedelta(minutes=5)
    not_after = now + timedelta(days=days)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(not_before)
        .not_valid_after(not_after)
        .sign(key, hashes.SHA256())
    )
    public = certificate.public_bytes(serialization.Encoding.PEM)
    private = key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    validity = {
        "not_before": not_before.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "not_after": not_after.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "thumbprint_sha1": certificate.fingerprint(hashes.SHA1()).hex(),
    }
    paths["pem"].write_bytes(private + public)
    paths["crt"].write_bytes(public)
    paths["json"].write_text(json.dumps(validity, indent=2), encoding="utf-8")
    return {
        "private_key_and_certificate": str(paths["pem"]),
        "public_certificate": str(paths["crt"]),
        **validity,
    }
