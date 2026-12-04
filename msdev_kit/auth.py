import hashlib
import os
from pathlib import Path
import tempfile
from typing import Literal
import warnings

from azure.core.credentials import TokenCredential

from azure.identity import (
    AuthenticationRecord,
    AuthenticationRequiredError,
    ClientSecretCredential,
    InteractiveBrowserCredential,
    TokenCachePersistenceOptions,
)

_SCOPES = {
    "pbi": "https://analysis.windows.net/powerbi/api/.default",
    "fabric": "https://api.fabric.microsoft.com/.default",
    "azure": "https://management.azure.com/.default",
    "graph": "https://graph.microsoft.com/.default",
}


class ClientSecretDeprecationWarning(FutureWarning):
    """Client-secret authentication in unattended workloads is deprecated."""


ExecutionContext = Literal["auto", "local", "ci", "cloud"]


def _is_unattended(context: ExecutionContext) -> bool:
    if context not in ("auto", "local", "ci", "cloud"):
        raise ValueError("execution_context must be auto, local, ci, or cloud")
    if context != "auto":
        return context in ("ci", "cloud")
    ci_flags = ("CI", "GITHUB_ACTIONS", "TF_BUILD", "GITLAB_CI", "CIRCLECI")
    cloud_markers = (
        "WEBSITE_INSTANCE_ID", "FUNCTIONS_WORKER_RUNTIME",
        "AWS_LAMBDA_FUNCTION_NAME", "K_SERVICE", "CONTAINER_APP_NAME",
    )
    return any(
        os.getenv(name, "").strip().lower() in ("1", "true", "yes")
        for name in ci_flags
    ) or any(bool(os.getenv(name, "").strip()) for name in cloud_markers)


def _warn_client_secret(context: ExecutionContext, strict: bool) -> None:
    if not _is_unattended(context):
        return
    message = (
        "Client-secret authentication in CI/CD or unattended cloud workloads "
        "is deprecated. Migrate to Microsoft Entra workload identity federation "
        "(OIDC with immutable repository and owner IDs on GitHub) or managed "
        "identity on supported Azure hosts. No removal date has been set."
    )
    if strict:
        raise ValueError(message)
    warnings.warn(message, ClientSecretDeprecationWarning, stacklevel=3)


class Auth:
    """Acquire Microsoft API tokens through an explicitly configured credential.

    Existing complete SPN arguments remain supported. Inject an Azure Identity
    TokenCredential for federated, managed or other intentionally chosen modes.
    """

    def __init__(
        self,
        tenant_id: str = "",
        client_id: str = "",
        client_secret: str = "",
        *,
        credential: TokenCredential | None = None,
        execution_context: ExecutionContext = "auto",
        strict: bool = False,
        interactive: bool = False,
    ):
        _is_unattended(execution_context)
        if not all(isinstance(value, str) for value in (tenant_id, client_id, client_secret)):
            raise TypeError("tenant_id, client_id and client_secret must be strings")
        if credential is not None and (client_id or client_secret or interactive):
            raise ValueError("credential cannot be combined with SPN arguments or interactive mode")
        if interactive and (client_id or client_secret):
            raise ValueError("interactive mode cannot be combined with SPN credentials")
        self.tenant_id = tenant_id
        self.client_id = client_id
        self._user_cache_dir = Path.home() / ".msdev-kit" / "auth"

        if credential is not None:
            if not callable(getattr(credential, "get_token", None)):
                raise TypeError("credential must implement get_token")
            # Detect direct Azure Identity client-secret credentials as well as
            # the legacy constructor. Arbitrary custom providers are opaque.
            if isinstance(ClientSecretCredential, type) and isinstance(credential, ClientSecretCredential):
                _warn_client_secret(execution_context, strict)
            self._credential = credential
        elif interactive or not any((tenant_id, client_id, client_secret)):
            options = {"cache_persistence_options": TokenCachePersistenceOptions()}
            if tenant_id:
                options["tenant_id"] = tenant_id
            self._credential = InteractiveBrowserCredential(**options)
        elif all(value.strip() for value in (tenant_id, client_id, client_secret)):
            _warn_client_secret(execution_context, strict)
            self._credential = ClientSecretCredential(
                authority="https://login.microsoftonline.com/",
                tenant_id=tenant_id,
                client_id=client_id,
                client_secret=client_secret,
            )
        else:
            raise ValueError("SPN authentication requires tenant_id, client_id and client_secret")

    def get_token(self, service: str = "pbi") -> str:
        scope = _SCOPES.get(service)
        if not scope:
            raise ValueError(
                f"Invalid service specified. Choose one of: {', '.join(_SCOPES)}"
            )
        return self._credential.get_token(scope).token

    def get_token_for_user(
        self,
        service: str = "pbi",
        allow_unencrypted_storage: bool = False,
        *,
        account: str | None = None,
    ) -> str:
        """Acquire a user token, optionally reusing a tenant-scoped account record.

        Args:
            service (str, optional): Target service name. Defaults to 'pbi'.
            allow_unencrypted_storage (bool, optional): Must be False. Plaintext
                token persistence is no longer supported.
            account (str | None, optional): The exact username to cache and reuse.
                Requires tenant_id. If omitted, retains fresh interactive behavior.

        Returns:
            str: OAuth access token for the selected service.

        Raises:
            ValueError: If service is not supported or plaintext caching is requested.
        """
        if allow_unencrypted_storage:
            raise ValueError("Unencrypted token storage is not supported")
        scope = _SCOPES.get(service)
        if not scope:
            raise ValueError(
                f"Invalid service specified. Choose one of: {', '.join(_SCOPES)}"
            )
        if account is None:
            options = {
                "cache_persistence_options": TokenCachePersistenceOptions(
                    allow_unencrypted_storage=False
                )
            }
            if self.tenant_id:
                options["tenant_id"] = self.tenant_id
            credential = InteractiveBrowserCredential(**options)
            return credential.get_token(scope).token

        if not isinstance(account, str) or not account.strip():
            raise ValueError("account must be a non-empty username")
        if not self.tenant_id:
            raise ValueError("tenant_id is required for a cached user session")

        account = account.strip()
        cache_key = hashlib.sha256(
            f"{self.tenant_id.casefold()}\0{account.casefold()}".encode("utf-8")
        ).hexdigest()
        if self._user_cache_dir.is_symlink():
            raise ValueError(
                "user authentication cache directory must not be a symlink"
            )
        record_path = self._user_cache_dir / f"{cache_key}.json"
        cache_options = TokenCachePersistenceOptions(
            name=f"msdev-kit-user-{cache_key}",
            allow_unencrypted_storage=False,
        )
        options = {
            "cache_persistence_options": cache_options,
            "tenant_id": self.tenant_id,
            "disable_automatic_authentication": True,
            "login_hint": account,
        }

        if record_path.exists():
            if record_path.is_symlink():
                raise ValueError("cached authentication record must not be a symlink")
            record = AuthenticationRecord.deserialize(
                record_path.read_text(encoding="utf-8")
            )
            if record.username.casefold() != account.casefold():
                raise ValueError(
                    "cached authentication record belongs to another account"
                )
            options["authentication_record"] = record
        credential = InteractiveBrowserCredential(**options)
        if "authentication_record" in options:
            try:
                return credential.get_token(scope).token
            except AuthenticationRequiredError:
                pass

        record = credential.authenticate(scopes=[scope])
        if record.username.casefold() != account.casefold():
            raise ValueError("authenticated account does not match requested account")
        self._write_user_record(record_path, record)
        return credential.get_token(scope).token

    def _write_user_record(
        self, record_path: Path, record: AuthenticationRecord
    ) -> None:
        cache_dir = record_path.parent
        cache_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
        if cache_dir.is_symlink():
            raise ValueError(
                "user authentication cache directory must not be a symlink"
            )
        os.chmod(cache_dir, 0o700)
        descriptor, temporary_path = tempfile.mkstemp(dir=cache_dir)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as file:
                file.write(record.serialize())
            os.chmod(temporary_path, 0o600)
            os.replace(temporary_path, record_path)
        finally:
            Path(temporary_path).unlink(missing_ok=True)
