import subprocess
from pathlib import Path

import pytest


@pytest.fixture
def deployment(tmp_path: Path) -> Path:
    root = Path(__file__).resolve().parents[3]
    for name in ("deployment.yaml", "migrate.yaml"):
        target = tmp_path / "k8s" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes((root / "k8s" / name).read_bytes())
    kubectl = tmp_path / "kubectl"
    kubectl.write_text(
        "#!/bin/sh\n"
        'case "$*" in\n'
        '  "kustomize k8s") cat k8s/deployment.yaml;;\n'
        '  *" apply -f -") cat > applied; exit "$APPLY_EXIT";;\n'
        '  *" rollout status "*) touch rollout;;\n'
        "  *) exit 99;;\n"
        "esac\n"
    )
    kubectl.chmod(0o755)
    return tmp_path


def deploy(directory: Path, apply_exit: int = 0) -> int:
    makefile = Path(__file__).resolve().parents[3] / "Makefile"
    return subprocess.run(
        ["make", "-f", str(makefile), "deploy", "IMAGE=aiip-integrations:fresh"],
        cwd=directory,
        env={"PATH": f"{directory}:/usr/bin:/bin", "APPLY_EXIT": str(apply_exit)},
    ).returncode


@pytest.mark.case(id="INT-DEPLOY-001")
@pytest.mark.parametrize("apply_exit", [0, 42])
def test_deploy_rolls_out_only_after_apply(deployment: Path, apply_exit: int) -> None:
    result = deploy(deployment, apply_exit)
    assert (result == 0) == (apply_exit == 0)
    applied = (deployment / "applied").read_text()
    assert applied.count("image: aiip-integrations:fresh\n") == 1
    assert (deployment / "rollout").exists() == (apply_exit == 0)


@pytest.mark.case(id="INT-DEPLOY-002")
@pytest.mark.parametrize("replacement", ["", "image: aiip-integrations:previous"])
def test_deploy_rejects_invalid_image(deployment: Path, replacement: str) -> None:
    path = deployment / "k8s" / "deployment.yaml"
    image = "image: aiip-integrations:dev"
    manifest = path.read_text()
    assert image in manifest
    path.write_text(manifest.replace(image, replacement) + f"\n# {image}\n")
    assert deploy(deployment) != 0
    assert not (deployment / "applied").exists()
    assert not (deployment / "rollout").exists()
