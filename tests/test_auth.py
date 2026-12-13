import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from unittest.mock import Mock

import pytest
from azure.core.credentials import AccessToken
from azure.core.exceptions import ClientAuthenticationError, ServiceRequestError
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID

from fabric.spark.livy.connect.auth import (
    FABRIC_RESOURCE_SCOPE,
    INTERACTIVE_SCOPES,
    AuthenticationMethod,
    FabricCredential,
    create_credential,
    normalize_authentication,
)
from fabric.spark.livy.connect.errors import FabricAuthenticationError

TENANT = "11111111-1111-4111-8111-111111111111"
CLIENT = "22222222-2222-4222-8222-222222222222"


def test_cli_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    factory = Mock()
    monkeypatch.setattr("fabric.spark.livy.connect.auth.AzureCliCredential", factory)
    provider = create_credential("azure-cli", TENANT, None)
    factory.assert_called_once_with(tenant_id=TENANT, process_timeout=30)
    assert provider.scopes == (FABRIC_RESOURCE_SCOPE,)
    provider.close()
    factory.return_value.close.assert_called_once()


def test_interactive_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    factory = Mock()
    monkeypatch.setattr("fabric.spark.livy.connect.auth.InteractiveBrowserCredential", factory)
    provider = create_credential("interactive", TENANT, CLIENT)
    factory.assert_called_once_with(
        tenant_id=TENANT, client_id=CLIENT, redirect_uri="http://localhost", timeout=300
    )
    assert provider.scopes == INTERACTIVE_SCOPES


@pytest.mark.parametrize(
    ("method", "tenant", "client"),
    [
        ("unknown", None, None),
        ("interactive", None, CLIENT),
        ("interactive", TENANT, None),
        ("azure-cli", TENANT, CLIENT),
        ("azure-cli", "bad", None),
    ],
)
def test_invalid_auth(method: str, tenant: str | None, client: str | None) -> None:
    with pytest.raises(ValueError):
        create_credential(method, tenant, client)


@pytest.mark.parametrize("method", [
    "azure-cli", "interactive", "client-secret", "client-certificate",
])
def test_token_cache_and_refresh(method: AuthenticationMethod) -> None:
    credential = Mock()
    credential.get_token.side_effect = [
        AccessToken("first", int(time.time()) + 3600),
        AccessToken("second", int(time.time()) + 3600),
    ]
    provider = FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), method)
    assert provider.get_token(FABRIC_RESOURCE_SCOPE).token == "first"
    assert provider.get_token(FABRIC_RESOURCE_SCOPE).token == "first"
    credential.get_token.assert_called_once()
    provider._token = AccessToken("expired", 0)
    assert provider.get_token(FABRIC_RESOURCE_SCOPE).token == "second"
    provider.close()
    with pytest.raises(FabricAuthenticationError, match="closed"):
        provider.get_token(FABRIC_RESOURCE_SCOPE)


def test_concurrent_refresh_is_coordinated() -> None:
    credential = Mock()
    credential.get_token.return_value = AccessToken("cached", int(time.time()) + 3600)
    provider = FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), "azure-cli")
    with ThreadPoolExecutor(max_workers=4) as executor:
        tokens = list(executor.map(lambda _: provider.get_token(FABRIC_RESOURCE_SCOPE), range(8)))
    assert all(token.token == "cached" for token in tokens)
    credential.get_token.assert_called_once()


def test_auth_failure_redacts_provider_details() -> None:
    credential = Mock()
    credential.get_token.side_effect = ClientAuthenticationError("secret-token and private-data")
    provider = FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), "azure-cli")
    with pytest.raises(FabricAuthenticationError) as error:
        provider.get_token(FABRIC_RESOURCE_SCOPE)
    assert "secret" not in str(error.value)
    assert "az login" in str(error.value)
    assert error.value.__suppress_context__


def test_expired_provider_token_is_rejected() -> None:
    credential = Mock()
    credential.get_token.return_value = AccessToken("expired", 0)
    provider = FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), "azure-cli")
    with pytest.raises(FabricAuthenticationError, match="expired"):
        provider.get_token(FABRIC_RESOURCE_SCOPE)


@pytest.mark.parametrize(("alias", "expected"), [
    ("AZURE_CLI", "azure-cli"), (" True ", None), ("FILE_TOKEN", None),
    ("BROWSER_BASED", "interactive"), ("INTERACTIVE", "interactive"),
    ("CLIENT_CREDENTIAL", "client-secret"), ("Client_Secret_Credential", "client-secret"),
    ("CLIENT_CERTIFICATE_CREDENTIAL", "client-certificate"),
    ("CLIENT_CERTIFICATE", "client-certificate"), ("client-secret", "client-secret"),
    ("ACCESS_TOKEN", "access-token"), ("AUTH_ACCESS_TOKEN", "access-token"),
    (" access-token ", "access-token"),
])
def test_method_aliases(alias: str, expected: str | None) -> None:
    if expected is None:
        with pytest.raises(ValueError, match="authentication"):
            normalize_authentication(alias)
    else:
        assert normalize_authentication(alias) == expected


@pytest.mark.parametrize(("method", "sdk_name", "options", "sdk_options"), [
    ("client-secret", "ClientSecretCredential", {"client_secret": "private-secret"},
     {"client_secret": "private-secret"}),
    ("client-certificate", "CertificateCredential",
     {"certificate_path": "private.pfx", "certificate_password": "private-password",
      "send_certificate_chain": True},
     {"certificate_path": "private.pfx", "password": "private-password",
      "send_certificate_chain": True}),
])
def test_application_providers(
    monkeypatch: pytest.MonkeyPatch, method: str, sdk_name: str,
    options: dict, sdk_options: dict, legacy_auth_environment: dict[str, str],
) -> None:
    factory = Mock()
    monkeypatch.setattr(f"fabric.spark.livy.connect.auth.{sdk_name}", factory)
    provider = create_credential(method, TENANT, CLIENT, **options)
    factory.assert_called_once_with(tenant_id=TENANT, client_id=CLIENT, **sdk_options)
    factory.return_value.get_token.assert_not_called()
    assert provider.scopes == (FABRIC_RESOURCE_SCOPE,)
    provider.close()
    provider.close()
    factory.return_value.close.assert_called_once()


@pytest.mark.parametrize(("method", "tenant", "client", "options"), [
    ("client-secret", None, CLIENT, {"client_secret": "secret"}),
    ("client-secret", TENANT, None, {"client_secret": "secret"}),
    ("client-secret", TENANT, CLIENT, {}),
    ("client-secret", TENANT, CLIENT, {"client_secret": " "}),
    ("client-certificate", None, CLIENT, {"certificate_path": "app.pem"}),
    ("client-certificate", TENANT, None, {"certificate_path": "app.pem"}),
    ("client-certificate", TENANT, CLIENT, {}),
    ("azure-cli", None, None, {"client_secret": "secret"}),
    ("interactive", TENANT, CLIENT, {"access_token": "secret"}),
    ("client-secret", TENANT, CLIENT, {"certificate_path": "app.pem"}),
    ("access-token", TENANT, None, {"access_token": "secret"}),
    ("access-token", None, CLIENT, {"access_token": "secret"}),
    ("access-token", None, None, {}),
    ("azure-cli", None, None, {"certificate_password": "secret"}),
    ("azure-cli", None, None, {"send_certificate_chain": True}),
    ("client-certificate", TENANT, CLIENT, {"send_certificate_chain": "true"}),
])
def test_required_and_incompatible_options(
    method: str, tenant: str | None, client: str | None, options: dict,
) -> None:
    with pytest.raises(ValueError):
        create_credential(method, tenant, client, **options)


@pytest.mark.parametrize("method", ["client-secret", "client-certificate", "interactive"])
@pytest.mark.parametrize("failure", [ClientAuthenticationError, ServiceRequestError])
def test_managed_errors_are_redacted(
    method: AuthenticationMethod, failure: type[Exception],
) -> None:
    credential = Mock()
    credential.get_token.side_effect = failure("private-secret certificate-path password token")
    provider = FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), method)
    with pytest.raises(FabricAuthenticationError) as error:
        provider.get_token(FABRIC_RESOURCE_SCOPE)
    assert "private-secret" not in "".join(traceback.format_exception(error.value))
    credential.get_token.assert_called_once()


@pytest.fixture(scope="module")
def certificate_material() -> tuple[rsa.RSAPrivateKey, x509.Certificate]:
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "offline-test")])
    now = datetime.now(UTC)
    certificate = (
        x509.CertificateBuilder().subject_name(name).issuer_name(name)
        .public_key(key.public_key()).serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1)).not_valid_after(now + timedelta(days=1))
        .sign(key, hashes.SHA256())
    )
    return key, certificate


@pytest.mark.parametrize("format_name", ["pem", "pfx"])
@pytest.mark.parametrize("encrypted", [False, True])
def test_real_sdk_loads_private_key_certificates(
    tmp_path: Path, certificate_material: tuple[rsa.RSAPrivateKey, x509.Certificate],
    format_name: str, encrypted: bool,
) -> None:
    key, certificate = certificate_material
    encryption = (
        serialization.BestAvailableEncryption(b"test-password")
        if encrypted else serialization.NoEncryption()
    )
    data = (
        certificate.public_bytes(serialization.Encoding.PEM)
        + key.private_bytes(
            serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, encryption,
        )
        if format_name == "pem"
        else pkcs12.serialize_key_and_certificates(b"test", key, certificate, None, encryption)
    )
    path = tmp_path / f"application.{format_name}"
    path.write_bytes(data)
    provider = create_credential(
        "client-certificate", TENANT, CLIENT, certificate_path=str(path),
        certificate_password="test-password" if encrypted else None,
    )
    provider.close()
    if encrypted:
        with pytest.raises(FabricAuthenticationError, match="Cannot load"):
            create_credential(
                "client-certificate", TENANT, CLIENT, certificate_path=str(path),
                certificate_password="wrong-password",
            )


@pytest.mark.parametrize("kind", ["missing", "invalid", "public-only"])
def test_bad_certificate_errors_do_not_expose_paths(
    tmp_path: Path, certificate_material: tuple[rsa.RSAPrivateKey, x509.Certificate], kind: str,
) -> None:
    path = tmp_path / "private-sensitive-path.pem"
    if kind != "missing":
        path.write_bytes(
            certificate_material[1].public_bytes(serialization.Encoding.PEM)
            if kind == "public-only" else b"not a certificate"
        )
    with pytest.raises(FabricAuthenticationError, match="Cannot load") as error:
        create_credential("client-certificate", TENANT, CLIENT, certificate_path=str(path))
    assert str(path) not in "".join(traceback.format_exception(error.value))


@pytest.mark.parametrize("value", ["", " ", "Bearer token", "a\nb", "a\tb", "\u00e9", "a" * 32_769],
                         ids=["empty", "blank", "prefix", "newline", "tab", "non-ascii", "large"])
def test_invalid_supplied_tokens(value: str) -> None:
    with pytest.raises(ValueError):
        create_credential("access-token", None, None, access_token=value)


def test_supplied_token_size_boundary() -> None:
    provider = create_credential("access-token", None, None, access_token="a" * 32_768)
    assert len(provider.get_token(FABRIC_RESOURCE_SCOPE).token) == 32_768
    provider.close()


@pytest.mark.parametrize("value", ["opaque-token", "eyJhbGciOiJub25lIn0.eyJleHAiOjB9.signature"])
def test_supplied_token_has_no_expiry_or_refresh(value: str) -> None:
    provider = create_credential("ACCESS_TOKEN", None, None, access_token=f" {value} ")
    for _ in range(3):
        result = provider.get_token(FABRIC_RESOURCE_SCOPE)
        assert result.token == value
        assert not hasattr(result, "expires_on")
        assert value not in repr(result)
        assert value not in repr(provider)
    with pytest.raises(FabricAuthenticationError, match="scope"):
        provider.get_token("wrong")
    provider.close()
    provider.close()
    with pytest.raises(FabricAuthenticationError, match="closed"):
        provider.get_token(FABRIC_RESOURCE_SCOPE)


def test_cli_does_not_read_authentication_environment(
    monkeypatch: pytest.MonkeyPatch, legacy_auth_environment: dict[str, str],
) -> None:
    factory = Mock()
    monkeypatch.setattr("fabric.spark.livy.connect.auth.AzureCliCredential", factory)
    provider = create_credential("azure-cli", None, None)
    factory.assert_called_once_with(process_timeout=30)
    provider.close()


@pytest.mark.parametrize(("method", "tenant", "client", "missing"), [
    ("interactive", None, None, "tenant_id"),
    ("client-secret", TENANT, CLIENT, "client_secret"),
    ("client-certificate", TENANT, CLIENT, "certificate_path"),
    ("access-token", None, None, "access_token"),
])
def test_environment_cannot_supply_missing_credentials(
    legacy_auth_environment: dict[str, str], method: str,
    tenant: str | None, client: str | None, missing: str,
) -> None:
    with pytest.raises(ValueError, match=missing):
        create_credential(method, tenant, client)


def test_certificate_options_do_not_read_environment(
    monkeypatch: pytest.MonkeyPatch, legacy_auth_environment: dict[str, str],
) -> None:
    factory = Mock()
    monkeypatch.setattr("fabric.spark.livy.connect.auth.CertificateCredential", factory)
    provider = create_credential(
        "client-certificate", TENANT, CLIENT, certificate_path="explicit.pem",
    )
    factory.assert_called_once_with(
        tenant_id=TENANT, client_id=CLIENT, certificate_path="explicit.pem",
        password=None, send_certificate_chain=False,
    )
    provider.close()


@pytest.mark.parametrize(("tenant", "client"), [(None, CLIENT), ("", None)])
def test_explicit_invalid_options_are_not_ignored(
    tenant: str | None, client: str | None,
) -> None:
    with pytest.raises(ValueError):
        create_credential("azure-cli", tenant, client)


@pytest.mark.parametrize(("expires_on", "refreshed"), [(1121, False), (1120, True), (1000, True)])
def test_managed_refresh_margin_exact_boundary(
    monkeypatch: pytest.MonkeyPatch, expires_on: int, refreshed: bool,
) -> None:
    monkeypatch.setattr("fabric.spark.livy.connect.auth.time.time", lambda: 1000)
    credential = Mock()
    original = AccessToken("original", expires_on)
    renewed = AccessToken("renewed", 2000)
    credential.get_token.return_value = renewed
    provider = FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), "azure-cli")
    provider._token = original
    assert provider.get_token(FABRIC_RESOURCE_SCOPE) is (renewed if refreshed else original)
    assert credential.get_token.call_count == int(refreshed)
    provider.close()
    assert provider._token is None


@pytest.mark.parametrize("supplied", [False, True])
def test_scope_and_options_fail_without_fetching_or_discarding_token(supplied: bool) -> None:
    credential = Mock()
    credential.get_token.return_value = AccessToken("original", int(time.time()) + 3600)
    provider = (
        create_credential("access-token", None, None, access_token="original")
        if supplied else FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), "azure-cli")
    )
    for scopes, kwargs in (
        ((), {}), (("wrong",), {}), ((FABRIC_RESOURCE_SCOPE, FABRIC_RESOURCE_SCOPE), {}),
        ((FABRIC_RESOURCE_SCOPE,), {"claims": "private-claims"}),
        ((FABRIC_RESOURCE_SCOPE,), {"enable_cae": False}),
    ):
        with pytest.raises(FabricAuthenticationError, match="Unexpected authentication scope"):
            provider.get_token(*scopes, **kwargs)
    credential.get_token.assert_not_called()
    assert provider.get_token(FABRIC_RESOURCE_SCOPE).token == "original"
    provider.close()


def test_failed_refresh_retries_without_reusing_stale_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("fabric.spark.livy.connect.auth.time.time", lambda: 1000)
    credential = Mock()
    renewed = AccessToken("renewed", 2000)
    credential.get_token.side_effect = [
        ServiceRequestError("private-refresh-detail"), renewed,
    ]
    provider = FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), "azure-cli")
    provider._token = AccessToken("stale", 1100)
    with pytest.raises(FabricAuthenticationError) as caught:
        provider.get_token(FABRIC_RESOURCE_SCOPE)
    assert "private-refresh-detail" not in "".join(traceback.format_exception(caught.value))
    assert provider.get_token(FABRIC_RESOURCE_SCOPE) is renewed
    assert credential.get_token.call_count == 2
    provider.close()


@pytest.mark.parametrize("token", [AccessToken("", 2000), AccessToken("expired", 1000)])
def test_invalid_provider_result_is_not_cached(
    monkeypatch: pytest.MonkeyPatch, token: AccessToken,
) -> None:
    monkeypatch.setattr("fabric.spark.livy.connect.auth.time.time", lambda: 1000)
    credential = Mock()
    credential.get_token.return_value = token
    provider = FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), "azure-cli")
    with pytest.raises(FabricAuthenticationError, match="expired"):
        provider.get_token(FABRIC_RESOURCE_SCOPE)
    assert provider._token is None
    provider.close()


def test_non_azure_provider_errors_are_not_hidden() -> None:
    credential = Mock()
    failure = RuntimeError("provider implementation failure")
    credential.get_token.side_effect = failure
    provider = FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), "azure-cli")
    with pytest.raises(RuntimeError) as caught:
        provider.get_token(FABRIC_RESOURCE_SCOPE)
    assert caught.value is failure
    provider.close()


def test_close_failure_still_revokes_cached_credential() -> None:
    credential = Mock()
    credential.close.side_effect = RuntimeError("close failed")
    provider = FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), "azure-cli")
    provider._token = AccessToken("cached", int(time.time()) + 3600)
    with pytest.raises(RuntimeError, match="close failed"):
        provider.close()
    assert provider._token is None
    with pytest.raises(FabricAuthenticationError, match="closed"):
        provider.get_token(FABRIC_RESOURCE_SCOPE)
    provider.close()
    credential.close.assert_called_once()
    credential.get_token.assert_not_called()
