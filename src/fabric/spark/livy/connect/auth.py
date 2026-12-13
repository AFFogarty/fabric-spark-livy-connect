"""Explicit Fabric authentication with managed or caller-supplied tokens."""

import threading
import time
from dataclasses import dataclass, field
from typing import Literal, Protocol
from uuid import UUID

from azure.core.credentials import AccessToken, TokenCredential
from azure.core.exceptions import AzureError
from azure.identity import (
    AzureCliCredential,
    CertificateCredential,
    ClientSecretCredential,
    InteractiveBrowserCredential,
)

from fabric.spark.livy.connect.errors import FabricAuthenticationError

AuthenticationMethod = Literal[
    "azure-cli", "interactive", "client-secret", "client-certificate", "access-token",
]
AUTHENTICATION_METHODS: tuple[AuthenticationMethod, ...] = (
    "azure-cli", "interactive", "client-secret", "client-certificate", "access-token",
)
FABRIC_RESOURCE_SCOPE = "https://api.fabric.microsoft.com/.default"
INTERACTIVE_SCOPES = (
    "https://api.fabric.microsoft.com/Lakehouse.Execute.All",
    "https://api.fabric.microsoft.com/Lakehouse.Read.All",
    "https://api.fabric.microsoft.com/Code.AccessFabric.All",
    "https://api.fabric.microsoft.com/Code.AccessStorage.All",
)

_METHOD_ALIASES: dict[str, AuthenticationMethod] = {
    "azure-cli": "azure-cli",
    "interactive": "interactive",
    "browser-based": "interactive",
    "client-secret": "client-secret",
    "client-credential": "client-secret",
    "client-secret-credential": "client-secret",
    "client-certificate": "client-certificate",
    "client-certificate-credential": "client-certificate",
    "access-token": "access-token",
    "auth-access-token": "access-token",
}
_AUTH_ACTIONS = {
    "azure-cli": "Run az login for the correct tenant and confirm Fabric permissions.",
    "interactive": (
        "Complete browser sign-in and verify the public-client app's redirect URI, "
        "delegated Fabric permissions, and tenant consent."
    ),
    "client-secret": (
        "Verify the tenant, application, unexpired client secret, and Fabric permissions."
    ),
    "client-certificate": (
        "Verify the tenant, application, registered certificate, private key, "
        "and Fabric permissions."
    ),
}


class BearerToken(Protocol):
    @property
    def token(self) -> str: ...


class BearerTokenProvider(Protocol):
    def get_token(self, *scopes: str) -> BearerToken: ...


def normalize_authentication(value: str) -> AuthenticationMethod:
    if isinstance(value, str):
        method = _METHOD_ALIASES.get(value.strip().lower().replace("_", "-"))
        if method is not None:
            return method
    raise ValueError("authentication must be one of: " + ", ".join(AUTHENTICATION_METHODS))


@dataclass(frozen=True)
class _SuppliedToken:
    token: str = field(repr=False)


class SuppliedTokenCredential:
    """Pass a caller-managed token through without inventing expiry or attempting renewal."""

    scopes = (FABRIC_RESOURCE_SCOPE,)

    def __init__(self, token: str) -> None:
        self._token: str | None = token
        self._lock = threading.Lock()

    def get_token(self, *scopes: str, **kwargs: object) -> _SuppliedToken:
        if tuple(scopes) != self.scopes or kwargs:
            raise FabricAuthenticationError("Unexpected authentication scope or token options.")
        with self._lock:
            if self._token is None:
                raise FabricAuthenticationError("The credential provider is closed.")
            return _SuppliedToken(self._token)

    def close(self) -> None:
        with self._lock:
            self._token = None


class FabricCredential:
    def __init__(
        self,
        credential: TokenCredential,
        scopes: tuple[str, ...],
        method: AuthenticationMethod,
    ) -> None:
        self._credential = credential
        self.scopes = scopes
        self._method = method
        self._token: AccessToken | None = None
        self._lock = threading.Lock()
        self._closed = False

    def get_token(self, *scopes: str, **kwargs: object) -> AccessToken:
        if tuple(scopes) != self.scopes or kwargs:
            raise FabricAuthenticationError("Unexpected authentication scope or token options.")
        with self._lock:
            if self._closed:
                raise FabricAuthenticationError("The credential provider is closed.")
            if self._token is not None and self._token.expires_on > time.time() + 120:
                return self._token
            try:
                token = self._credential.get_token(*self.scopes)
            except AzureError:
                action = _AUTH_ACTIONS[self._method]
                raise FabricAuthenticationError(f"Fabric authentication failed. {action}") from None
            if not token.token or token.expires_on <= time.time():
                raise FabricAuthenticationError("The identity provider returned an expired token.")
            self._token = token
            return token

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            self._token = None
            close = getattr(self._credential, "close", None)
            if callable(close):
                close()


def create_credential(
    authentication: str,
    tenant_id: str | None,
    client_id: str | None,
    *,
    client_secret: str | None = None,
    certificate_path: str | None = None,
    certificate_password: str | None = None,
    send_certificate_chain: bool = False,
    access_token: str | None = None,
) -> FabricCredential | SuppliedTokenCredential:
    method = normalize_authentication(authentication)
    for name, value in (("tenant_id", tenant_id), ("client_id", client_id)):
        if value is not None:
            try:
                UUID(value)
            except (ValueError, TypeError, AttributeError):
                raise ValueError(f"{name} must be a UUID string.") from None
    for name, value, expected in (
        ("client_secret", client_secret, "client-secret"),
        ("certificate_path", certificate_path, "client-certificate"),
        ("certificate_password", certificate_password, "client-certificate"),
        ("access_token", access_token, "access-token"),
    ):
        if value is not None:
            if method != expected:
                raise ValueError(f"{name} is only used with {expected} authentication.")
            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"{name} must be a non-empty string.")
    if type(send_certificate_chain) is not bool:
        raise ValueError("send_certificate_chain must be boolean.")
    if send_certificate_chain and method != "client-certificate":
        raise ValueError("send_certificate_chain is only used with certificate authentication.")
    if method == "azure-cli":
        if client_id is not None:
            raise ValueError("client_id is not used with Azure CLI authentication.")
        cli = (
            AzureCliCredential(tenant_id=tenant_id, process_timeout=30)
            if tenant_id is not None
            else AzureCliCredential(process_timeout=30)
        )
        return FabricCredential(cli, (FABRIC_RESOURCE_SCOPE,), method)
    if method == "access-token":
        if tenant_id is not None or client_id is not None:
            raise ValueError("Tenant and client IDs are not used with supplied access tokens.")
        if access_token is None:
            raise ValueError("access_token is required for access-token authentication.")
        token = access_token.strip()
        if len(token) > 32_768 or any(not 33 <= ord(char) <= 126 for char in token):
            raise ValueError("Supply a raw access token without a Bearer prefix, up to 32 KB.")
        return SuppliedTokenCredential(token)
    if tenant_id is None or client_id is None:
        raise ValueError(f"{method} authentication requires tenant_id and client_id.")
    if method == "interactive":
        browser = InteractiveBrowserCredential(
            tenant_id=tenant_id,
            client_id=client_id,
            redirect_uri="http://localhost",
            timeout=300,
        )
        return FabricCredential(browser, INTERACTIVE_SCOPES, method)
    if method == "client-secret":
        if client_secret is None:
            raise ValueError("client_secret is required for client-secret authentication.")
        credential = ClientSecretCredential(
            tenant_id=tenant_id, client_id=client_id, client_secret=client_secret,
        )
        return FabricCredential(credential, (FABRIC_RESOURCE_SCOPE,), method)
    if certificate_path is None:
        raise ValueError("certificate_path is required for client-certificate authentication.")
    try:
        certificate = CertificateCredential(
            tenant_id=tenant_id,
            client_id=client_id,
            certificate_path=certificate_path,
            password=certificate_password,
            send_certificate_chain=send_certificate_chain,
        )
    except (OSError, ValueError, TypeError):
        raise FabricAuthenticationError(
            "Cannot load the client certificate. Provide a readable PEM or PKCS12 file "
            "containing an RSA private key and the correct certificate password."
        ) from None
    return FabricCredential(certificate, (FABRIC_RESOURCE_SCOPE,), method)
