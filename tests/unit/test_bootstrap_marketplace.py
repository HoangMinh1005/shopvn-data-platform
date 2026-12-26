"""Bootstrap pin logic: container discovery by Compose service label and placeholder handling."""

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]


def _load():
    spec = importlib.util.spec_from_file_location(
        "bootstrap_marketplace", ROOT / "scripts" / "bootstrap" / "bootstrap_marketplace.py"
    )
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


bootstrap = _load()
FP = "SHA256:abc123"


def test_single_sftp_container_is_selected_whatever_the_project_name():
    assert bootstrap.choose_sftp_container(["shopvn-src-sftp"]) == "shopvn-src-sftp"


def test_override_wins_over_discovery():
    assert bootstrap.choose_sftp_container(["a", "b"], override="mine") == "mine"


@pytest.mark.parametrize("names", [[], ["one", "two"], ["", ""]])
def test_zero_or_ambiguous_containers_fail_loudly(names):
    with pytest.raises(ValueError, match="exactly one"):
        bootstrap.choose_sftp_container(names)


def test_placeholder_pin_is_replaced_not_rejected():
    assert bootstrap.pin_decision("replace-with-trusted-server-public-key-fingerprint", FP) == (
        "replace",
        FP,
    )


def test_absent_pin_is_appended():
    assert bootstrap.pin_decision(None, FP) == ("append", FP)


def test_matching_pin_is_kept():
    assert bootstrap.pin_decision(FP, FP) == ("keep", FP)


def test_different_real_pin_still_refuses_rotation():
    with pytest.raises(ValueError, match="Existing pin differs"):
        bootstrap.pin_decision("SHA256:other", FP)
