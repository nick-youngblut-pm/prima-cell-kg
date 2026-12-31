"""Open the private checkpoint bucket in one explicitly verified project."""

import importlib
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


def _client(**options: Any) -> Any:
    return provider("google.cloud.storage").Client(**options)


def open_bucket(
    name: str,
    *,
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
    # Set both projects, so that no active setting or credential default applies.
    client = make_client(project=project, client_options={"quota_project_id": project})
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
