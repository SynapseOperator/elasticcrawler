"""Namespace identity and initializer options must stay under runner control."""

import sys
from argparse import Namespace
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "scripts"))
from p6 import manifest_inputs, namespace  # noqa: E402


def test_run_identity_cannot_be_overridden_by_extra_arguments():
    args = Namespace(
        profile="configs/small.toml",
        run_id="trial",
        revision="abc123",
        fetchers=2,
        parsers=1,
        create_arg=["--prefetch", "4"],
    )
    assert manifest_inputs(args)["create_args"] == ["--prefetch", "4"]
    for options in (
        ["--run-id", "other"],
        ["--profile", "configs/formal.toml"],
        ["--seed", "--revision"],
        ["--revis", "different"],
    ):
        args.create_arg = options
        with pytest.raises(ValueError):
            manifest_inputs(args)


def test_namespace_is_a_single_dns_label_and_profile_is_scoped():
    assert namespace("scale-1") == "ec-p6-scale-1"
    for run in ("default/../keda", "A", "-", "k" * 64):
        with pytest.raises(ValueError):
            namespace(run)
    with pytest.raises(ValueError, match="profile"):
        manifest_inputs(Namespace(profile="pyproject.toml"))
