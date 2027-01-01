"""Build, platform resolution and conversion with fake commands and registry."""

import json
from collections.abc import Mapping, Sequence
from hashlib import sha256
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest

from containers.provenance import digest
from prima_cell_kg.images import ContainerImage
from tools import image

REVISION = "a" * 40
NAME = "region-docker.pkg.dev/example-test/registry/probe"
PLAN: dict[str, Any] = {
    "project": "example-test",
    "region": "region",
    "gar": {"image": f"{NAME}@sha256:{'0' * 64}", "writer": "image_publisher"},
    "service_accounts": {"image_publisher": "publisher@example"},
    "storage": {"staging": {"bucket": "example-staging", "object_prefix": "runs/"}},
}
DOCKER = "application/vnd.docker.distribution"
OCI = "application/vnd.oci.image"


def sha(data: bytes) -> str:
    return "sha256:" + sha256(data).hexdigest()


class Registry:
    def __init__(self) -> None:
        self.data: dict[str, bytes] = {}

    def add(self, kind: str, value: object) -> str:
        data = json.dumps(value).encode()
        self.data[f"{kind}/{sha(data)}"] = data
        return sha(data)

    def platform(self, media: str, architecture: str = "amd64") -> str:
        config = self.add("blobs", {"os": "linux", "architecture": architecture})
        manifest = {"mediaType": media, "config": {"digest": config}, "layers": []}
        return self.add("manifests", manifest)

    def __call__(self, resource: str) -> bytes:
        return self.data[resource]


@pytest.mark.parametrize(
    ("index", "manifest"),
    [
        (None, f"{DOCKER}.manifest.v2+json"),
        (f"{DOCKER}.manifest.list.v2+json", f"{DOCKER}.manifest.v2+json"),
        (f"{OCI}.index.v1+json", f"{OCI}.manifest.v1+json"),
    ],
)
def test_resolve_platform_manifest(index: str | None, manifest: str) -> None:
    registry = Registry()
    child = pushed = registry.platform(manifest)
    if index is not None:
        children = [
            {"digest": child, "platform": {"os": "linux", "architecture": "amd64"}},
            {
                "digest": registry.platform(manifest, "arm64"),
                "platform": {"os": "linux", "architecture": "arm64"},
            },
            # Build attestation.
            {
                "digest": "sha256:" + "f" * 64,
                "platform": {"os": "unknown", "architecture": "unknown"},
            },
        ]
        pushed = registry.add("manifests", {"mediaType": index, "manifests": children})
    resolved, raw = image.resolve(registry, pushed)
    assert resolved == child == sha(raw)


def test_resolve_refusals() -> None:
    registry = Registry()
    media = f"{OCI}.manifest.v1+json"
    amd64 = {
        "digest": registry.platform(media),
        "platform": {"os": "linux", "architecture": "amd64"},
    }
    for children in ([], [amd64, amd64]):
        index = {"mediaType": f"{OCI}.index.v1+json", "manifests": children}
        with pytest.raises(ValueError, match="ambiguous"):
            image.resolve(registry, registry.add("manifests", index))
    with pytest.raises(ValueError, match="platform mismatch"):
        image.resolve(registry, registry.platform(media, "arm64"))
    with pytest.raises(ValueError, match="digest required"):
        image.resolve(registry, "latest")
    changed = registry.platform(media)
    registry.data[f"manifests/{changed}"] += b" "
    with pytest.raises(ValueError, match="digest mismatch"):
        image.resolve(registry, changed)


def test_build_once(tmp_path: Path) -> None:
    builds: list[list[str]] = []
    dirty = ""

    def run(argv: Sequence[str], **_: Any) -> str:
        if argv[:2] == ["git", "rev-parse"]:
            return REVISION + "\n"
        if argv[:2] == ["git", "status"]:
            return dirty
        if argv[0] == "git":
            return ""
        assert argv[:3] == ["gcloud", "builds", "submit"]
        assert "--project=example-test" in argv
        (folder,) = [x for x in argv if x.startswith("--gcs-source-staging-dir=")]
        url = urlsplit(folder.partition("=")[2])
        assert url[:3] == ("gs", "example-staging", "/build-source")
        builds.append(list(argv))
        name = f"{NAME}:build-{REVISION[:12]}"
        images = [{"name": name, "digest": "sha256:" + "b" * 64}]
        return json.dumps({"status": "SUCCESS", "results": {"images": images}})

    with pytest.raises(ValueError, match="clean checkout"):
        image.build(PLAN, tmp_path, "b" * 40, run)
    dirty = " M file"
    with pytest.raises(ValueError, match="clean checkout"):
        image.build(PLAN, tmp_path, REVISION, run)
    dirty = ""
    shared = {
        "staging": {"bucket": "example-staging", "object_prefix": "build-source/"}
    }
    with pytest.raises(ValueError, match="another prefix"):
        image.build({**PLAN, "storage": shared}, tmp_path, REVISION, run)
    assert not builds and not list(tmp_path.iterdir())
    assert image.build(PLAN, tmp_path, REVISION, run) == "sha256:" + "b" * 64
    assert image.pushed(tmp_path, REVISION) == "sha256:" + "b" * 64
    with pytest.raises(ValueError, match="unverified build"):
        image.pushed(tmp_path, "b" * 40)
    record = tmp_path / "build.json"
    original = record.read_text()
    for old, new in (("SUCCESS", "FAILURE"), ("build-aaa", "build-bbb")):
        record.write_text(original.replace(old, new))
        with pytest.raises(ValueError, match="unverified build"):
            image.pushed(tmp_path, REVISION)
    config = json.loads((tmp_path / "cloudbuild.json").read_text())
    assert config["serviceAccount"].endswith("/publisher@example")
    assert "--platform=linux/amd64" in config["steps"][0]["args"]
    with pytest.raises(FileExistsError):
        image.build(PLAN, tmp_path, REVISION, run)
    assert len(builds) == 1


@pytest.mark.parametrize("problem", [None, "layer", "manifest"])
def test_convert(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, problem: str | None
) -> None:
    blobs = [b"config", b"layer"]
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "config": {"digest": sha(blobs[0])},
                "layers": [{"digest": sha(blobs[1])}],
            }
        )
    )
    reference = f"{NAME}@{digest(manifest)}"
    if problem == "manifest":
        manifest.write_text("{}")
    # The tools are not installed on every machine that runs this test.
    monkeypatch.setattr(
        image,
        "digest",
        lambda p: digest(p) if p.is_relative_to(tmp_path) else sha(str(p).encode()),
    )
    scratch: list[Path] = []

    def run(argv: Sequence[str], *, env: Mapping[str, str] | None = None) -> str:
        if argv == ["enroot", "version"]:
            return "4.2.1\n"
        assert env is not None and argv[:2] == ["enroot", "import"]
        assert argv[-1] == "docker://oauth2accesstoken@" + reference.replace(
            "/", "#", 1
        )
        scratch.append(Path(env["HOME"]))
        login = Path(env["ENROOT_CONFIG_PATH"]) / ".credentials"
        assert "short-lived" in login.read_text()
        assert login.stat().st_mode & 0o777 == 0o600
        for blob in blobs[: 1 if problem == "layer" else 2]:
            name = sha(blob).removeprefix("sha256:")
            (Path(env["ENROOT_CACHE_PATH"]) / name).touch()
        (tmp_path / "image.sqsh").write_bytes(b"converted")
        return ""

    def convert() -> Any:
        return image.convert(reference, manifest, tmp_path, "short-lived", run)

    if problem is not None:
        with pytest.raises(ValueError):
            convert()
        assert not (tmp_path / "image.json").exists()
        return
    result = convert()
    assert result.squashfs == sha(b"converted")
    recipe = (tmp_path / "recipe.json").read_text()
    assert reference in recipe and "short-lived" not in recipe
    assert not scratch[0].exists()


@pytest.mark.parametrize("external", [True, False])
def test_each_action_uses_its_planned_identity(
    external: bool,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Resolve reads as the Batch identity. Convert needs a planned converter."""
    accounts = {"batch_pull": "pull@example"}
    if external:
        accounts["converter"] = "converter@example"
    used: list[str] = []

    def token(account: str) -> str:
        used.append(account)
        return "token"

    def converted(reference: str, *_: object) -> ContainerImage:
        return ContainerImage(reference)

    plan = PLAN | {"service_accounts": accounts}
    monkeypatch.setattr(image, "development_plan", lambda *_, **__: plan)
    monkeypatch.setattr(image, "access_token", token)
    monkeypatch.setattr(image, "registry", lambda *_: None)
    monkeypatch.setattr(image, "pushed", lambda *_: "sha256:example")
    monkeypatch.setattr(image, "resolve", lambda *_: ("resolved", b"manifest"))
    monkeypatch.setattr(image, "convert", converted)

    def act(action: str) -> None:
        options = ["--project", "example-test", "--records", str(tmp_path)]
        options += ["--settings", "settings", "--owner-pin", "pin"]
        monkeypatch.setattr("sys.argv", ["image", action, *options])
        image.main()

    act("resolve")
    assert used == ["pull@example"]
    assert capsys.readouterr().out == "resolved\n"
    if external:
        act("convert")
        assert used == ["pull@example", "converter@example"]
    else:
        with pytest.raises(ValueError, match="no planned converter"):
            act("convert")
        assert used == ["pull@example"]
