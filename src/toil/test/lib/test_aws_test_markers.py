"""Tests for the optional AWS markers shared by Toil's test modules."""

import os
import subprocess
import sys
from textwrap import dedent

import pytest


def test_import_does_not_probe_aws_credentials() -> None:
    pytest.importorskip("boto3")
    # Start in a fresh interpreter: pytest has already imported toil.test here.
    subprocess.run(
        [
            sys.executable,
            "-c",
            dedent("""
                from unittest.mock import patch

                with patch("boto3.Session.get_credentials") as credentials:
                    from toil.test import pneeds_aws_ec2, pneeds_aws_s3
                    credentials.assert_not_called()
                    assert not bool(pneeds_aws_s3.args[0])
                    assert not bool(pneeds_aws_ec2.args[0])
                    credentials.assert_called_once()
                """),
        ],
        env={**os.environ, "TOIL_SKIP_ONLINE": "false", "TOIL_AWS_KEYNAME": "test"},
        check=True,
    )
