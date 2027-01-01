"""Build one development image and resolve its platform manifest.

Only Slurm also needs `convert`, which writes a SquashFS file with enroot.

An owner authorizes each step as provisioning, outside any scheduled run. Keep
the record directory in restricted storage outside the checkout.
"""

import argparse
import json
import os
import re
import subprocess
import tempfile
import urllib.request
from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.parse import urlunsplit

from containers.provenance import Conversion, digest
from prima_cell_kg.development import development_plan
from prima_cell_kg.images import ContainerImage

ROOT = Path(__file__).resolve().parents[1]
_INDEX = (
    "application/vnd.oci.image.index.v1+json",
    "application/vnd.docker.distribution.manifest.list.v2+json",
)
_MANIFEST = (
    "application/vnd.oci.image.manifest.v1+json",
    "application/vnd.docker.distribution.manifest.v2+json",
)
_SHA = "sha256:[0-9a-f]{64}"
_SQUASH_OPTIONS = "-b 262144 -noD -noI"
# Apart from worker uploads, which share the staging bucket.
_SOURCE = "build-source"

# Send one GET request for a registry path and return the exact bytes.
Fetch = Callable[[str], bytes]
Command = Callable[..., str]


def _require(ok: bool, message: str) -> None:
    if not ok:
        raise ValueError(message)


def command(argv: Sequence[str], *, env: Mapping[str, str] | None = None) -> str:
    result = subprocess.run(
        argv, env=env, check=True, stdout=subprocess.PIPE, text=True, cwd=ROOT
    )
    return result.stdout


def access_token(account: str, run: Command = command) -> str:
    """Impersonate the one planned identity instead of the active login."""
    login = f"--impersonate-service-account={account}"
    return run(["gcloud", "auth", "print-access-token", login]).strip()


def _write(path: Path, data: bytes) -> None:
    """Create a new private record. Never replace evidence."""
    with open(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as f:
        f.write(data)


def _json(value: object) -> bytes:
    return (json.dumps(value, indent=2, sort_keys=True) + "\n").encode()


def build(
    plan: Mapping[str, Any], records: Path, revision: str, run: Command = command
) -> str:
    """Submit one Cloud Build of a reviewed commit and return its pushed digest.

    Take the commit from the review record, never from the checkout itself.
    The request record is created first, so an interrupted build is inspected
    by its tag and never started twice.
    """
    _require(re.fullmatch("[0-9a-f]{40}", revision) is not None, "full commit required")
    _require(
        run(["git", "rev-parse", "HEAD"]).strip() == revision
        and not run(["git", "status", "--porcelain"]).strip(),
        "clean checkout of the reviewed commit required",
    )
    # The default bucket would be shared with every other build in the project.
    staging = plan["storage"]["staging"]
    _require(
        staging["object_prefix"] != _SOURCE + "/", "worker uploads need another prefix"
    )
    folder = urlunsplit(("gs", staging["bucket"], _SOURCE, "", ""))
    name = plan["gar"]["image"].split("@")[0]
    tag = f"{name}:build-{revision[:12]}"
    writer = plan["service_accounts"][plan["gar"]["writer"]]
    config = {
        "steps": [
            {
                "name": "gcr.io/cloud-builders/docker",
                "args": ["build", "--platform=linux/amd64", f"--tag={tag}", "."],
            }
        ],
        "images": [tag],
        "serviceAccount": f"projects/{plan['project']}/serviceAccounts/{writer}",
        "options": {"logging": "CLOUD_LOGGING_ONLY"},
        "timeout": "1200s",
    }
    inputs = {p: digest(ROOT / p) for p in ("Dockerfile", "uv.lock")}
    request = {"revision": revision, "inputs": inputs, "config": config}
    _write(records / "build-request.json", _json(request))
    _write(records / "cloudbuild.json", _json(config))
    source = records / "source.tar.gz"
    run(["git", "archive", "--format=tar.gz", f"--output={source}", revision])
    output = run(
        [
            "gcloud",
            "builds",
            "submit",
            str(source),
            f"--project={plan['project']}",
            f"--region={plan['region']}",
            f"--config={records / 'cloudbuild.json'}",
            f"--gcs-source-staging-dir={folder}",
            "--suppress-logs",
            "--format=json",
        ]
    )
    _write(records / "build.json", output.encode())
    return pushed(records, revision)


def pushed(records: Path, revision: str) -> str:
    """Return the digest that the recorded build of this commit pushed."""
    request = json.loads((records / "build-request.json").read_bytes())
    result = json.loads((records / "build.json").read_bytes())
    images = result.get("results", {}).get("images", [])
    _require(
        request["revision"] == revision
        and result.get("status") == "SUCCESS"
        and len(images) == 1
        and [images[0]["name"]] == request["config"]["images"]
        and re.fullmatch(_SHA, images[0]["digest"]) is not None,
        "unverified build result",
    )
    return str(images[0]["digest"])


def registry(reference: str, token: str) -> Fetch:
    """Read one repository over HTTPS without a local container runtime."""
    host, _, path = reference.partition("/")

    def fetch(resource: str) -> bytes:
        request = urllib.request.Request(
            f"https://{host}/v2/{path}/{resource}",
            headers={"Accept": ", ".join((*_INDEX, *_MANIFEST))},
        )
        # Blob reads can redirect to storage. Never forward the credential.
        request.add_unredirected_header("Authorization", f"Bearer {token}")
        with urllib.request.urlopen(request, timeout=60) as response:
            return bytes(response.read(1 << 22))

    return fetch


def _verified(fetch: Fetch, kind: str, reference: str) -> tuple[bytes, dict[str, Any]]:
    _require(re.fullmatch(_SHA, reference) is not None, "digest required")
    data = fetch(f"{kind}/{reference}")
    _require("sha256:" + sha256(data).hexdigest() == reference, "digest mismatch")
    return data, json.loads(data)


def resolve(fetch: Fetch, reference: str) -> tuple[str, bytes]:
    """Return the linux/amd64 platform manifest behind a pushed digest."""
    raw, manifest = _verified(fetch, "manifests", reference)
    if manifest.get("mediaType") in _INDEX or "manifests" in manifest:
        # Build attestations appear as children for an unknown platform.
        children = [
            child["digest"]
            for child in manifest["manifests"]
            if (child.get("platform") or {}).get("os") == "linux"
            and child["platform"].get("architecture") == "amd64"
        ]
        _require(len(children) == 1, "missing or ambiguous linux/amd64 image")
        reference = children[0]
        raw, manifest = _verified(fetch, "manifests", reference)
    # OCI manifests may omit their media type.
    _require(
        manifest.get("mediaType", _MANIFEST[0]) in _MANIFEST and "config" in manifest,
        "platform manifest required",
    )
    _, config = _verified(fetch, "blobs", manifest["config"]["digest"])
    _require(
        (config.get("os"), config.get("architecture")) == ("linux", "amd64"),
        "platform mismatch",
    )
    return reference, raw


def convert(
    reference: str,
    manifest: Path,
    output: Path,
    token: str,
    run: Command = command,
) -> ContainerImage:
    """Import exactly the pinned manifest into a fresh SquashFS with enroot."""
    name, _, pinned = reference.partition("@")
    host, _, path = name.partition("/")
    _require(digest(manifest) == pinned, "OCI manifest mismatch")
    content = json.loads(manifest.read_bytes())
    parts = {content["config"]["digest"], *(x["digest"] for x in content["layers"])}
    user = "oauth2accesstoken"
    squashfs = output / "image.sqsh"
    recipe = output / "recipe.json"
    argv = [
        "enroot",
        "import",
        "--arch=x86_64",
        f"--output={squashfs}",
        f"docker://{user}@{host}#{path}@{pinned}",
    ]
    tools = ("enroot", "enroot-mksquashovlfs", "mksquashfs")
    _write(
        recipe,
        _json(
            {
                "input": reference,
                "platform": "linux/amd64",
                "arguments": argv,
                "settings": {"ENROOT_SQUASH_OPTIONS": _SQUASH_OPTIONS},
                "enroot": run(["enroot", "version"]).strip(),
                "tools": {t: digest(Path("/usr/bin") / t) for t in tools},
                "importer": digest(Path("/usr/lib/enroot/docker.sh")),
                "mounts": [],
            }
        ),
    )
    with tempfile.TemporaryDirectory() as scratch:
        # Fresh directories rule out a reused cache and end the credential's life.
        folders = {
            key: Path(scratch) / key.lower() for key in ("CONFIG", "CACHE", "RUNTIME")
        }
        for folder in folders.values():
            folder.mkdir(mode=0o700)
        line = f"machine {host} login {user} password {token}\n"
        _write(folders["CONFIG"] / ".credentials", line.encode())
        env = {
            "PATH": "/usr/bin:/bin",
            "HOME": scratch,
            "TMPDIR": scratch,
            "ENROOT_SQUASH_OPTIONS": _SQUASH_OPTIONS,
            **{f"ENROOT_{key}_PATH": str(path) for key, path in folders.items()},
        }
        run(argv, env=env)
        # enroot checks each blob it downloads against its name in the cache.
        cached = {f"sha256:{path.name}" for path in folders["CACHE"].iterdir()}
        _require(parts <= cached, "conversion used other layers")
    squashfs.chmod(0o400)
    image = ContainerImage(reference, digest(recipe), digest(squashfs))
    Conversion(image).verify(
        approved_reference=reference,
        manifest=manifest,
        recipe=recipe,
        squashfs=squashfs,
    )
    _write(output / "image.json", _json(asdict(image)))
    return image


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("build", "resolve", "convert"))
    parser.add_argument("--project", required=True, help="explicit development project")
    parser.add_argument("--settings", type=Path, required=True)
    parser.add_argument("--owner-pin", type=Path, required=True)
    parser.add_argument("--records", type=Path, required=True)
    parser.add_argument("--revision", help="full commit named by its review record")
    options = parser.parse_args()
    plan = development_plan(
        options.settings,
        owner_pin=options.owner_pin,
        effective_project=options.project,
        resource_project=options.project,
    )
    records: Path = options.records.resolve(strict=True)
    _require(not records.is_relative_to(ROOT), "records belong outside the checkout")
    if options.action == "build":
        print(build(plan, records, options.revision or ""))
        return
    reference = plan["gar"]["image"]
    accounts = plan["service_accounts"]
    if options.action == "resolve":
        # The Batch identity can only read the repository.
        token = access_token(accounts["batch_pull"])
        fetch = registry(reference.split("@")[0], token)
        built = pushed(records, options.revision or "")
        resolved, raw = resolve(fetch, built)
        _write(records / "manifest.json", raw)
        print(resolved)
    else:
        _require("converter" in accounts, "no planned converter")
        token = access_token(accounts["converter"])
        image = convert(reference, records / "manifest.json", records, token)
        print(json.dumps(asdict(image)))


if __name__ == "__main__":
    main()
