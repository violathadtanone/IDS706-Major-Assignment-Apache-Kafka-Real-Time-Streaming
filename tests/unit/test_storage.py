from __future__ import annotations

from pathlib import Path

import pytest

from hospitalflow import storage
from hospitalflow.storage import StorageSettings


def _settings(
    *,
    sslmode: str | None = None,
    root_certificate: str | None = None,
) -> StorageSettings:
    return StorageSettings(
        bootstrap_servers="localhost:9092",
        topic="hospital-patient-events",
        group_id="hospital-storage",
        postgres_host="localhost",
        postgres_port=5432,
        postgres_db="hospitalflow",
        postgres_user="hospitalflow",
        postgres_password="test-password",
        postgres_sslmode=sslmode,
        postgres_sslrootcert=root_certificate,
    )


def test_from_env_preserves_plaintext_compatible_defaults(monkeypatch) -> None:
    monkeypatch.setenv("POSTGRES_PASSWORD", "test-password")
    monkeypatch.delenv("POSTGRES_SSLMODE", raising=False)
    monkeypatch.delenv("POSTGRES_SSLROOTCERT", raising=False)

    settings = StorageSettings.from_env()

    assert settings.postgres_sslmode is None
    assert settings.postgres_sslrootcert is None


def test_verified_tls_requires_a_root_certificate(monkeypatch) -> None:
    monkeypatch.setenv("POSTGRES_PASSWORD", "test-password")
    monkeypatch.setenv("POSTGRES_SSLMODE", "verify-full")
    monkeypatch.delenv("POSTGRES_SSLROOTCERT", raising=False)

    with pytest.raises(ValueError, match="POSTGRES_SSLROOTCERT is required"):
        StorageSettings.from_env()


def test_invalid_tls_mode_fails_explicitly(monkeypatch) -> None:
    monkeypatch.setenv("POSTGRES_PASSWORD", "test-password")
    monkeypatch.setenv("POSTGRES_SSLMODE", "silently-allow")

    with pytest.raises(ValueError, match="POSTGRES_SSLMODE must be one of"):
        StorageSettings.from_env()


def test_connect_database_passes_verified_tls_settings(monkeypatch, tmp_path) -> None:
    certificate = tmp_path / "root.crt"
    certificate.write_text("test root certificate", encoding="ascii")
    captured: dict[str, object] = {}

    def fake_connect(**parameters):
        captured.update(parameters)
        return object()

    monkeypatch.setattr(storage.psycopg, "connect", fake_connect)

    storage.connect_database(
        _settings(sslmode="verify-full", root_certificate=str(certificate))
    )

    assert captured["sslmode"] == "verify-full"
    assert captured["sslrootcert"] == str(certificate)


def test_inline_root_certificate_is_temporary_and_not_exposed_in_parameters(
    monkeypatch,
) -> None:
    certificate = (
        "-----BEGIN CERTIFICATE-----\n"
        "test-certificate\n"
        "-----END CERTIFICATE-----\n"
    )
    captured_path: Path | None = None

    def fake_connect(**parameters):
        nonlocal captured_path
        captured_path = Path(str(parameters["sslrootcert"]))
        assert captured_path.read_text(encoding="ascii") == certificate
        return object()

    monkeypatch.setattr(storage.psycopg, "connect", fake_connect)

    storage.connect_database(
        _settings(sslmode="verify-full", root_certificate=certificate)
    )

    assert captured_path is not None
    assert not captured_path.exists()
