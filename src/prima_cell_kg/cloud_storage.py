"""Act as one planned identity and open the private checkpoint bucket."""

import importlib
import json
import re
from collections.abc import Callable
from typing import Any, cast

from prima_cell_kg.checkpoint import Hold
from prima_cell_kg.checkpoint_storage import Bucket


def provider(name: str) -> Any:
    """Import one optional provider module."""
    try:
        return importlib.import_module(name)
    except ImportError:
        raise Hold("Install the compute extra") from None


_SCOPES = (
    "https://www.googleapis.com/auth/cloud-platform",
    "https://www.googleapis.com/auth/userinfo.email",
)
_WHOAMI = "https://oauth2.googleapis.com/tokeninfo"


def impersonate(account: str, project: str) -> Any:
    """Return short-lived credentials of one account, whatever login is active.

    The active login needs permission to act as that account and gets no other
    use. Ask the issuer whom the token identifies before handing it out.
    """
    auth = provider("google.auth")
    impersonated = provider("google.auth.impersonated_credentials")
    request = provider("google.auth.transport.requests").Request()
    try:
        source, _ = auth.default(scopes=_SCOPES[:1])
        credentials = impersonated.Credentials(
            source,
            target_principal=account,
            target_scopes=list(_SCOPES),
            quota_project_id=project,
        )
        credentials.refresh(request)
        headers = {
            "Authorization": f"Bearer {credentials.token}",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        reply = request(_WHOAMI, method="POST", headers=headers, timeout=30)
        effective = json.loads(reply.data).get("email")
    except Exception:  # noqa: BLE001 - suppress provider diagnostics
        raise Hold("Could not act as the planned identity") from None
    if effective != account:
        raise Hold("Unexpected effective identity")
    return credentials


def _client(**options: Any) -> Any:
    return provider("google.cloud.storage").Client(**options)


def open_bucket(
    name: str,
    *,
    credentials: Any,
    project: str,
    project_number: int,
    make_client: Callable[..., Any] = _client,
) -> Bucket:
    """Check ownership and access policy before returning a writable handle.

    Take both project pins from the independent owner. Bucket names are global,
    so only the project number returned by the service proves who owns one. The
    client keeps its default retries, which are safe with generation conditions
    and absorb the limit of about one write per second to a single object.
    """
    if not (
        re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", project)
        and type(project_number) is int
        and project_number > 0
    ):
        raise Hold("Missing explicit project")
    # An explicit endpoint outranks STORAGE_EMULATOR_HOST and similar settings.
    client = make_client(
        project=project,
        credentials=credentials,
        client_options={"api_endpoint": "https://storage.googleapis.com"},
    )
    if client.project != project:
        raise Hold("Client project mismatch")
    try:
        bucket = client.get_bucket(name)
        policy = bucket.iam_configuration
        verified = (
            bucket.name == name
            and int(bucket.project_number) == project_number
            and policy.uniform_bucket_level_access_enabled is True
            and policy.public_access_prevention == "enforced"
        )
    except Exception:  # noqa: BLE001 - suppress provider diagnostics
        raise Hold("Bucket unavailable") from None
    if not verified:
        raise Hold("Bucket owner or access policy mismatch")
    return cast(Bucket, bucket)
