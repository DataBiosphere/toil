import json
import logging
import os
import re
import string
import subprocess
import unittest
from collections.abc import Generator
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch
from urllib.parse import quote
from uuid import uuid4

import pytest
import WDL.Error
import WDL.Expr
from pytest_httpserver import HTTPServer

from toil import physicalMemory
from toil.common import Config
from toil.fileStores import FileID
from toil.lib.threading import cpu_count
from toil.test import (
    get_data,
    needs_docker,
    needs_docker_cuda,
    needs_google_storage,
    needs_online,
    needs_singularity,
    needs_singularity_or_docker,
    slow,
)
from toil.version import exactPython
from toil.wdl.wdltoil import (
    WDLSectionJob,
    WDLWorkflowGraph,
    compute_requirements,
    parse_disks,
)

logger = logging.getLogger(__name__)


WDL_CONFORMANCE_TEST_REPO = "https://github.com/DataBiosphere/wdl-conformance-tests.git"
WDL_CONFORMANCE_TEST_COMMIT = "56df9b2b3018c5bca7fd078ca4d8c539f3e5984c"
# These tests are known to require things not implemented by
# Toil and will not be run in CI.
WDL_CONFORMANCE_TESTS_UNSUPPORTED_BY_TOIL = [
    "object",  # Basic object test (deprecated and removed in 1.1); MiniWDL and toil-wdl-runner do not support Objects, so this will fail if ran by them
    "string_placeholders_conditionals_1_0",  # Parser: expression placeholders in strings in conditional expressions in 1.0, Cromwell style; Fails with MiniWDL and toil-wdl-runner
    "as_map",  # Legacy test for as_map_as_input; It looks like MiniWDL does not have the function as_map()
    "array_coerce",  # Test that array cannot coerce to a string. WDL 1.1 does not allow compound types to coerce into a string. This should return a TypeError.
    "sibling_directories",  # TODO: This has started failing in CI despite passing locally on Mac and Linux. Come up with a more consistent test!
]

# These tests (in the same order as in SPEC.md) are known to fail
WDL_11_UNIT_TESTS_UNSUPPORTED_BY_TOIL = [
    "test_object",  # Objects are not supported
    "test_gpu_task",  # needs gpu to run, else warning
    "input_ref_call",  # Inputs referring into workflow body not yet implemented: see https://github.com/DataBiosphere/toil/issues/4993
    "call_imported",  # Same as input_ref_call since it imports it
    "write_json_fail",  # miniwdl (and toil) bug, unserializable json is serialized, see https://github.com/chanzuckerberg/miniwdl/issues/702
    "read_object_task",  # object not supported
    "read_objects_task",  # object not supported
    "write_object_task",  # object not supported
    "write_objects_task",  # object not supported
]

WDL_12_UNIT_TESTS_UNSUPPORTED_BY_TOIL = WDL_11_UNIT_TESTS_UNSUPPORTED_BY_TOIL + [
    "relative_paths_context",  # Workflow succeeds but output content does not match expected ("Expected and result do not match!")
    "file_directory_equality",  # String to Directory coercion not yet implemented.
    "single_return_code_task",  # Task correctly exits 1 as declared via requirements.return_codes, but Toil/miniwdl still requires exit code 0 - return_codes override is not honored
    "all_return_codes_task",  # Task correctly exits 42 as declared via requirements.return_codes: "*", but Toil/miniwdl still requires exit code 0 - return_codes override is not honored
    "test_runtime_info_task",  # WDL.Error.EvalError from a KeyError; task runtime global still not fully exposed
    "placeholder_none",  # WDL.Error.EvalError: select_first() given empty or all-null array; prevent this or append a default value
    "environment_variable_should_echo",  # Now parses; Expected and result do not match!
    "multi_nested_inputs",  # Workflow did not fail! Fails for toil-wdl and miniwdl
    "join_paths_task",  # PermissionError: [Errno 13] Permission denied: '/usr/bin/sudo'
    "file_sizes_task",  # WDL.Error.InputError: cannot coerce Map[String,Pair[Int,File?]] to Array[File?]
    "read_tsv_task",  # Ln 21 Col 5: Unknown type Object
]


@pytest.fixture(scope="function")
def wdl_conformance_test_repo(tmp_path: Path) -> Generator[Path]:
    try:
        p = subprocess.Popen(
            f"git clone {WDL_CONFORMANCE_TEST_REPO} {str(tmp_path)} && cd {str(tmp_path)} && git checkout {WDL_CONFORMANCE_TEST_COMMIT}",
            shell=True,
        )

        p.communicate()

        if p.returncode > 0:
            raise RuntimeError("Could not clone WDL conformance tests")
        yield tmp_path
    finally:
        pass  # no cleanup needed


class TestWDLConformance:
    """
    WDL conformance tests for Toil.
    """

    def check(self, p: "subprocess.CompletedProcess[bytes]") -> None:
        """
        Make sure a call completed or explain why it failed.
        """

        if p.returncode != 0:
            logger.error(
                "Failed process standard output: %s",
                p.stdout.decode("utf-8", errors="replace"),
            )
            logger.error(
                "Failed process standard error: %s",
                p.stderr.decode("utf-8", errors="replace"),
            )
        else:
            logger.debug(
                "Successful process standard output: %s",
                p.stdout.decode("utf-8", errors="replace"),
            )
            logger.debug(
                "Successful process standard error: %s",
                p.stderr.decode("utf-8", errors="replace"),
            )

        p.check_returncode()

    @slow
    @needs_docker
    def test_unit_tests_v11(self, wdl_conformance_test_repo: Path) -> None:
        # WDL has been known to introduce new behaviors (like coercions that
        # weren't previously allowed becoming required) in patch releases of
        # the spec. So we need to track a tag and not a branch.
        os.chdir(wdl_conformance_test_repo)
        repo_url = "https://github.com/openwdl/wdl.git"
        repo_ref = "v1.1.3"
        commands1 = [
            exactPython,
            "setup_unit_tests.py",
            "-v",
            "1.1",
            "--extra-patch-data",
            "unit_tests_patch_data.yaml",
            "--repo",
            repo_url,
            "--branch",
            repo_ref,
            "--force-pull",
        ]
        p1 = subprocess.run(commands1, capture_output=True)
        self.check(p1)
        commands2 = [
            exactPython,
            "run_unit.py",
            "-r",
            "toil-wdl-runner",
            "-v",
            "1.1",
            "--progress",
            "--exclude-ids",
            ",".join(WDL_11_UNIT_TESTS_UNSUPPORTED_BY_TOIL),
        ]
        p2 = subprocess.run(commands2, capture_output=True)
        self.check(p2)

    @slow
    @needs_docker
    def test_unit_tests_v12(self, wdl_conformance_test_repo: Path) -> None:
        # TODO: Using a branch lets Toil commits that formerly passed start to
        # fail CI when the branch moves.
        os.chdir(wdl_conformance_test_repo)
        repo_url = "https://github.com/adamnovak/wdl.git"
        repo_ref = "wdl-1.2-fix-json"
        commands1 = [
            exactPython,
            "setup_unit_tests.py",
            "-v",
            "1.2",
            "--extra-patch-data",
            "unit_tests_patch_data.yaml",
            "--repo",
            repo_url,
            "--branch",
            repo_ref,
            "--force-pull",
        ]
        p1 = subprocess.run(commands1, capture_output=True)
        self.check(p1)
        commands2 = [
            exactPython,
            "run_unit.py",
            "-r",
            "toil-wdl-runner",
            "-v",
            "1.2",
            "--progress",
            "--exclude-ids",
            ",".join(WDL_12_UNIT_TESTS_UNSUPPORTED_BY_TOIL),
        ]
        p2 = subprocess.run(commands2, capture_output=True)
        self.check(p2)

    @slow
    @needs_docker
    def test_single_unit_test(self, wdl_conformance_test_repo: Path) -> None:
        """
        Run a single WDL spec unit test.  Defaults to ``glob_task`` on WDL
        1.1, but both can be overridden via environment variables:

        - ``WDL_UNIT_TEST_ID``: id of the test to run (e.g. ``serde_pair``)
        - ``WDL_UNIT_TEST_VERSION``: WDL version to use (e.g. ``1.2``)
        - ``WDL_UNIT_TEST_TAG``: WDL spec tag to use instead (e.g. ``v1.1.3``)
        """
        test_id = os.environ.get("WDL_UNIT_TEST_ID", "glob_task")
        wdl_version = os.environ.get("WDL_UNIT_TEST_VERSION", "1.1")
        os.chdir(wdl_conformance_test_repo)
        repo_url = "https://github.com/openwdl/wdl.git"
        repo_ref = os.environ.get("WDL_UNIT_TEST_TAG", f"wdl-{wdl_version}")
        commands1 = [
            exactPython,
            "setup_unit_tests.py",
            "-v",
            wdl_version,
            "--extra-patch-data",
            "unit_tests_patch_data.yaml",
            "--repo",
            repo_url,
            "--branch",
            repo_ref,
            "--force-pull",
        ]
        p1 = subprocess.run(commands1, capture_output=True)
        self.check(p1)
        commands2 = [
            exactPython,
            "run_unit.py",
            "-r",
            "toil-wdl-runner",
            "-v",
            wdl_version,
            "--progress",
            "--id",
            test_id,
        ]
        p2 = subprocess.run(commands2, capture_output=True)
        self.check(p2)

    # estimated running time: 10 minutes
    @slow
    @needs_docker
    def test_conformance_tests_v10(self, wdl_conformance_test_repo: Path) -> None:
        os.chdir(wdl_conformance_test_repo)
        commands = [
            exactPython,
            "run.py",
            "--runner",
            "toil-wdl-runner",
            "--conformance-file",
            "conformance.yaml",
            "-v",
            "1.0",
        ]
        if WDL_CONFORMANCE_TESTS_UNSUPPORTED_BY_TOIL:
            commands.append("--exclude-ids")
            commands.append(",".join(WDL_CONFORMANCE_TESTS_UNSUPPORTED_BY_TOIL))
        p = subprocess.run(commands, capture_output=True)

        self.check(p)

    # estimated running time: 10 minutes
    @slow
    @needs_docker
    def test_conformance_tests_v11(self, wdl_conformance_test_repo: Path) -> None:
        os.chdir(wdl_conformance_test_repo)
        commands = [
            exactPython,
            "run.py",
            "--runner",
            "toil-wdl-runner",
            "--conformance-file",
            "conformance.yaml",
            "-v",
            "1.1",
        ]
        if WDL_CONFORMANCE_TESTS_UNSUPPORTED_BY_TOIL:
            commands.append("--exclude-ids")
            commands.append(",".join(WDL_CONFORMANCE_TESTS_UNSUPPORTED_BY_TOIL))
        p = subprocess.run(commands, capture_output=True)

        self.check(p)

    # estimated running time: 10 minutes (once all the appropriate tests get
    # marked as "development")
    @slow
    @needs_docker
    def test_conformance_tests_development(
        self, wdl_conformance_test_repo: Path
    ) -> None:
        os.chdir(wdl_conformance_test_repo)
        commands = [
            exactPython,
            "run.py",
            "--runner",
            "toil-wdl-runner",
            "--conformance-file",
            "conformance.yaml",
            "-v",
            "development",
        ]
        if WDL_CONFORMANCE_TESTS_UNSUPPORTED_BY_TOIL:
            commands.append("--exclude-ids")
            commands.append(",".join(WDL_CONFORMANCE_TESTS_UNSUPPORTED_BY_TOIL))
        p = subprocess.run(commands, capture_output=True)

        self.check(p)

    @slow
    @needs_docker
    def test_conformance_tests_integration(
        self, wdl_conformance_test_repo: Path
    ) -> None:
        os.chdir(wdl_conformance_test_repo)
        commands = [
            exactPython,
            "run.py",
            "--runner",
            "toil-wdl-runner",
            "-v",
            "1.0",
            "--conformance-file",
            "integration.yaml",
            "--id",
            "encode,tut01,tut02,tut03,tut04",
        ]
        p = subprocess.run(
            commands,
            capture_output=True,
        )

        self.check(p)


class TestWDL:
    """Tests for Toil's MiniWDL-based implementation."""

    base_command = [exactPython, "-m", "toil.wdl.wdltoil"]

    # We inherit a testMD5sum but it is going to need Singularity or Docker
    # now. And also needs to have a WDL 1.0+ WDL file. So we replace it.
    @needs_singularity_or_docker
    def test_MD5sum(self, tmp_path: Path) -> None:
        """Test if Toil produces the same outputs as known good outputs for WDL's
        GATK tutorial #1."""
        with get_data("test/wdl/md5sum/md5sum.1.0.wdl") as wdl:
            with get_data("test/wdl/md5sum/md5sum.json") as json_file:
                result_json = subprocess.check_output(
                    self.base_command
                    + [
                        str(wdl),
                        str(json_file),
                        "-o",
                        str(tmp_path),
                        "--logDebug",
                        "--retryCount=0",
                    ]
                )
                result = json.loads(result_json)

                assert "ga4ghMd5.value" in result
                assert isinstance(result["ga4ghMd5.value"], str)
                assert os.path.exists(result["ga4ghMd5.value"])
                assert os.path.basename(result["ga4ghMd5.value"]) == "md5sum.txt"

    @needs_singularity_or_docker
    def test_documentation_quickstart(self, tmp_path: Path) -> None:
        """Test the WDL quickstart example from the documentation."""
        with get_data("test/docs/scripts/wdl-helloworld.wdl") as wdl:
            with get_data("test/docs/scripts/wdl-helloworld.json") as json_file:
                result_json = subprocess.check_output(
                    self.base_command
                    + [
                        str(wdl),
                        str(json_file),
                        "-o",
                        str(tmp_path),
                        "--logDebug",
                        "--retryCount=0",
                    ]
                )
                result = json.loads(result_json)

                assert "write_simple_file.write_file.test" in result
                output_path = result["write_simple_file.write_file.test"]
                assert os.path.exists(output_path)
                with open(output_path) as f:
                    assert f.read().strip() == "Hello world!"

    @needs_singularity
    def test_sif_image(self, tmp_path: Path) -> None:
        """Test if Toil can run a SIF image as a container"""

        # We need to grab a SIF somewhere.
        sif_file = tmp_path / "image.sif"
        # The SIF needs to have Bash for WDL to use it. So we grab an Ubuntu
        # image off a friendly server. This is probably too big to check in.
        subprocess.check_call([
            "singularity",
            "pull",
            str(sif_file),
            "docker://mirror.gcr.io/library/ubuntu:25.10"
        ])

        with get_data("test/wdl/singularity/singularity.wdl") as wdl:
            inputs =  {
                "singularity_wf.leader_sif_path": str(os.path.abspath(sif_file))
            }

            result_json = subprocess.check_output(
                self.base_command
                + [
                    str(wdl),
                    json.dumps(inputs),
                    "-o",
                    str(tmp_path),
                    "--logDebug",
                    "--retryCount=0",
                    "--container=singularity",
                ]
            )
            result = json.loads(result_json)

            assert "singularity_wf.value" in result
            assert isinstance(result["singularity_wf.value"], str)
            assert result["singularity_wf.value"] == "questing"

        # TODO: This only tests absolute path, but we ought to also support
        # relative path.

    @needs_singularity_or_docker
    def test_file_uri_no_hostname(self, tmp_path: Path, subtests: pytest.Subtests) -> None:
        """Test if Toil handles file URIs without even empty hostnames"""

        # We need to test file:/absolute/path/to/the/file in conjunction with
        # worker imports, which didn't work in
        # https://github.com/DataBiosphere/toil/issues/5392
        with get_data("test/wdl/md5sum/md5sum.1.0.wdl") as wdl:
            with get_data("test/wdl/md5sum/md5sum.input") as input_file:
                # We need to wrap the absolute path to the input file in a JSON as a URI.
                file_uri = f"file:{quote(os.path.abspath(input_file))}"

                # Then put that in inline input JSON
                input_json = json.dumps({"ga4ghMd5.inputFile": file_uri})

                for worker_import in (False, True):
                    with subtests.test(msg=f"Worker import: {worker_import}"):

                        result_json = subprocess.check_output(
                            self.base_command
                            + [
                                str(wdl),
                                input_json,
                                "-o",
                                str(tmp_path),
                                "--logDebug",
                                "--retryCount=0",
                            ]
                            + (
                                [
                                    "--runImportsOnWorkers",
                                ]
                                if worker_import
                                else []
                            )
                        )
                        result = json.loads(result_json)

                        assert "ga4ghMd5.value" in result
                        assert isinstance(result["ga4ghMd5.value"], str)
                        assert os.path.exists(result["ga4ghMd5.value"])
                        assert (
                            os.path.basename(result["ga4ghMd5.value"]) == "md5sum.txt"
                        )

    @needs_online
    def test_url_to_file(self, tmp_path: Path) -> None:
        """
        Test if web URL strings can be coerced to usable Files.
        """
        with get_data("test/wdl/testfiles/url_to_file.wdl") as wdl:
            result_json = subprocess.check_output(
                self.base_command
                + [str(wdl), "-o", str(tmp_path), "--logInfo", "--retryCount=0"]
            )
            result = json.loads(result_json)

            assert "url_to_file.first_line" in result
            assert isinstance(result["url_to_file.first_line"], str)
            assert result["url_to_file.first_line"] == "chr1\t248387328"

    @needs_docker
    def test_string_file_coercion(self, tmp_path: Path) -> None:
        """
        Test if input Files can be coerced to string and back.
        """
        with get_data("test/wdl/testfiles/string_file_coercion.wdl") as wdl:
            with get_data("test/wdl/testfiles/string_file_coercion.json") as json_file:
                result_json = subprocess.check_output(
                    self.base_command
                    + [
                        str(wdl),
                        str(json_file),
                        "-o",
                        str(tmp_path),
                        "--logInfo",
                        "--retryCount=0",
                    ]
                )
                result = json.loads(result_json)

                assert "StringFileCoercion.output_file" in result

    def test_cromwell_pair_input(self, tmp_path: Path) -> None:
        """
        Test that Cromwell-style Pair inputs using capitalised Left/Right keys
        are accepted. Cromwell allows ``{"Left": x, "Right": y}`` in input JSON.
        """
        with get_data("test/wdl/testfiles/cromwell_pair.wdl") as wdl:
            inputs = json.dumps(
                {
                    "cromwell_pair.p": {"Left": 1, "Right": 2},
                    "cromwell_pair.nested": {
                        "Left": "hello",
                        "Right": {"Left": 3, "Right": 4},
                    },
                }
            )
            result_json = subprocess.check_output(
                self.base_command
                + [str(wdl), inputs, "-o", str(tmp_path), "--retryCount=0"]
            )
            result = json.loads(result_json)

            assert result["cromwell_pair.left_out"] == 1
            assert result["cromwell_pair.right_out"] == 2
            assert result["cromwell_pair.nested_left_out"] == "hello"
            assert result["cromwell_pair.nested_inner_left_out"] == 3
            assert result["cromwell_pair.nested_inner_right_out"] == 4

    @needs_docker
    def test_runtime_overrides(self, tmp_path: Path) -> None:
        """
        Test that runtime and requirements values set in the input JSON are
        used to schedule tasks.
        """
        with get_data("test/wdl/testfiles/runtime_overrides.wdl") as wdl:
            inputs = json.dumps(
                {
                    "runtime_overrides.with_requirements.requirements.cpu": 2,
                    "runtime_overrides.with_requirements.requirements.memory": "3 GiB",
                    "runtime_overrides.with_runtime.runtime.cpu": 3,
                    "runtime_overrides.with_runtime.runtime.memory": "4 GiB",
                }
            )
            process = subprocess.run(
                self.base_command
                + [str(wdl), inputs, "-o", str(tmp_path), "--retryCount=0"],
                capture_output=True,
                text=True,
                check=True,
            )

            for task, memory, cores in [
                ("with_requirements", "3.0 Gi", "2.0"),
                ("with_runtime", "4.0 Gi", "3.0"),
            ]:
                assert re.search(
                    rf"Issued job 'WDLTaskJob' runtime_overrides\.{task}\.command "
                    rf".* memory: {re.escape(memory)}, cores: {re.escape(cores)},",
                    process.stderr,
                ), f"{task} was not scheduled with memory {memory} and cores {cores}"

    @needs_docker
    def test_hint_overrides(self, tmp_path: Path) -> None:
        """
        Test that hints set in the input JSON are used to schedule tasks.
        """
        with get_data("test/wdl/testfiles/hint_overrides.wdl") as wdl:
            inputs = json.dumps(
                {
                    "hint_overrides.with_hints.hints.max_cpu": 2,
                    "hint_overrides.with_hints.hints.max_memory": "3 GiB",
                }
            )
            process = subprocess.run(
                self.base_command
                + [str(wdl), inputs, "-o", str(tmp_path), "--retryCount=0"],
                capture_output=True,
                text=True,
                check=True,
            )

            assert re.search(
                r"Issued job 'WDLTaskJob' hint_overrides\.with_hints\.command "
                r".* memory: 3\.0 Gi, cores: 2\.0,",
                process.stderr,
            ), "with_hints was not scheduled with the overridden hints"

    def test_bad_hint_override(self, tmp_path: Path) -> None:
        """
        Test that a hint override that can't be applied fails before running.
        """
        with get_data("test/wdl/testfiles/hint_overrides.wdl") as wdl:
            inputs = json.dumps({"hint_overrides.with_hints.hints.inputs": {}})
            process = subprocess.run(
                self.base_command
                + [str(wdl), inputs, "-o", str(tmp_path), "--retryCount=0"],
                capture_output=True,
                text=True,
            )

            assert process.returncode != 0
            assert "unsupported hint override 'inputs'" in process.stderr
            assert "Issued job 'WDLTaskJob'" not in process.stderr

    @needs_docker
    def test_hint_override_cache_hit(self, tmp_path: Path) -> None:
        """
        Test that changing only a hint override still uses the call cache.
        """
        with get_data("test/wdl/testfiles/hint_overrides.wdl") as wdl:
            cachedir = tmp_path / "cache"
            cachedir.mkdir()
            caching_env = dict(os.environ)
            caching_env["MINIWDL__CALL_CACHE__GET"] = "true"
            caching_env["MINIWDL__CALL_CACHE__PUT"] = "true"
            caching_env["MINIWDL__CALL_CACHE__DIR"] = str(cachedir)

            results = []
            for run, max_cpu in [("out1", 1), ("out2", 2)]:
                result_json = subprocess.check_output(
                    self.base_command
                    + [
                        str(wdl),
                        json.dumps(
                            {"hint_overrides.with_hints.hints.max_cpu": max_cpu}
                        ),
                        "-o",
                        str(tmp_path / run),
                        "--retryCount=0",
                    ],
                    env=caching_env,
                )
                results.append(json.loads(result_json)["hint_overrides.out"])

            assert results[0] == results[1]

    @needs_docker
    def test_gather(self, tmp_path: Path) -> None:
        """
        Test files with the same name from different scatter tasks.
        """
        with get_data("test/wdl/testfiles/gather.wdl") as wdl:
            result_json = subprocess.check_output(
                self.base_command
                + [str(wdl), "-o", str(tmp_path), "--logInfo", "--retryCount=0"]
            )
            result = json.loads(result_json)

            assert "gather.outfile" in result
            assert isinstance(result["gather.outfile"], str)
            assert open(result["gather.outfile"]).read() == "1\n2\n3\n"

    @needs_docker
    def test_wait(self, tmp_path: Path) -> None:
        """
        Test if Bash "wait" works in WDL scripts.
        """
        with get_data("test/wdl/testfiles/wait.wdl") as wdl:
            result_json = subprocess.check_output(
                self.base_command
                + [
                    str(wdl),
                    "-o",
                    str(tmp_path),
                    "--logInfo",
                    "--retryCount=0",
                    "--wdlContainer=docker",
                ]
            )
            result = json.loads(result_json)

            assert "wait.result" in result
            assert isinstance(result["wait.result"], str)
            assert result["wait.result"] == "waited"

    def test_restart(self, tmp_path: Path) -> None:
        """
        Test if a WDL workflow can be restarted and finish successfully.
        """
        with get_data("test/wdl/testfiles/read_file.wdl") as wdl:
            out_dir = tmp_path / "out"
            file_path = tmp_path / "file"
            jobstore_path = tmp_path / "tree"
            command = self.base_command + [
                str(wdl),
                "-o",
                str(out_dir),
                "-i",
                json.dumps({"read_file.input_string": str(file_path)}),
                "--jobStore",
                str(jobstore_path),
                "--retryCount=0",
            ]
            with pytest.raises(subprocess.CalledProcessError):
                # The first time we run it, it should fail because it's trying
                # to work on a nonexistent file from a string path.
                result_json = subprocess.check_output(command + ["--logCritical"])

            # Then create the file
            with open(file_path, "w") as f:
                f.write("This is a line\n")
                f.write("This is a different line")

            # Now it should work
            result_json = subprocess.check_output(command + ["--restart"])
            result = json.loads(result_json)

            assert "read_file.lines" in result
            assert isinstance(result["read_file.lines"], list)
            assert result["read_file.lines"] == [
                "This is a line",
                "This is a different line",
            ]

            # Since we were catching
            # <https://github.com/DataBiosphere/toil/issues/5247> at file
            # export, make sure we actually exported a file.
            assert "read_file.remade_file" in result
            assert isinstance(result["read_file.remade_file"], str)
            assert os.path.exists(result["read_file.remade_file"])

    def test_restart_with_bad_worker(self, tmp_path: Path) -> None:
        """
        Test that a WDL workflow can recover from --badWorker-induced worker deaths,
        restart, and still export its output files.
        """
        with get_data("test/wdl/testfiles/read_file.wdl") as wdl:
            out_dir = tmp_path / "out"
            file_path = tmp_path / "file"
            jobstore_path = tmp_path / "tree"

            # Unlike test_restart, create the file upfront so failures only come from --badWorker
            with open(file_path, "w") as f:
                f.write("This is a line\n")
                f.write("This is a different line")

            command = self.base_command + [
                str(wdl),
                "-o",
                str(out_dir),
                "-i",
                json.dumps({"read_file.input_string": str(file_path)}),
                "--jobStore",
                str(jobstore_path),
                "--retryCount=0",
                "--badWorker=1.0",
                "--badWorkerFailInterval=0.01",
            ]

            # With --badWorker=1.0, the first run is guaranteed to fail
            result_json = None
            try:
                result_json = subprocess.check_output(command + ["--logCritical"])
            except subprocess.CalledProcessError:
                pass

            if result_json is None:
                # Restart without --badWorker so it is guaranteed to succeed
                restart_command = self.base_command + [
                    str(wdl),
                    "-o",
                    str(out_dir),
                    "-i",
                    json.dumps({"read_file.input_string": str(file_path)}),
                    "--jobStore",
                    str(jobstore_path),
                    "--retryCount=0",
                    "--restart",
                    "--logCritical",
                ]
                result_json = subprocess.check_output(restart_command)

            assert result_json is not None
            result = json.loads(result_json)

            assert "read_file.lines" in result
            assert isinstance(result["read_file.lines"], list)
            assert result["read_file.lines"] == [
                "This is a line",
                "This is a different line",
            ]

            # Make sure we actually exported a file, even after restarting
            assert "read_file.remade_file" in result
            assert isinstance(result["read_file.remade_file"], str)
            assert os.path.exists(result["read_file.remade_file"])

    @needs_singularity_or_docker
    def test_workflow_file_deletion(self, tmp_path: Path) -> None:
        """
        Test if Toil can delete non-output outputs at the end of a workflow.
        """
        # Keep a job store around to inspect for files.
        (tmp_path / "jobStore").mkdir()
        job_store = tmp_path / "jobStore" / "tree"

        # Make a working directory to run in
        work_dir = tmp_path / "workDir"
        work_dir.mkdir()
        # Make the file that will be imported from a string in the workflow
        referenced_file = work_dir / "localfile.txt"
        with referenced_file.open("w") as f:
            f.write("This file is imported by local path in the workflow")
        # Make the file to pass as input
        sent_in_file = work_dir / "sent_in.txt"
        with sent_in_file.open("w") as f:
            f.write("This file is sent in as input")

        with get_data("test/wdl/testfiles/drop_files.wdl") as wdl:
            result_json = subprocess.check_output(
                self.base_command
                + [
                    str(wdl),
                    "-o",
                    str(tmp_path / "output"),
                    "--jobStore",
                    job_store,
                    "--clean=never",
                    "--logInfo",
                    "--retryCount=0",
                    '--input={"file_in": "' + str(sent_in_file) + '"}',
                ],
                cwd=work_dir,
            )
            result = json.loads(result_json)

            # Get all the file values in the job store.
            all_file_values = set()
            for directory, _, files in os.walk(
                job_store
            ):  # can't switch to job_store.walk() until Python 3.12 is the minimum version
                for filename in files:
                    with (Path(directory) / filename).open(
                        encoding="utf-8", errors="replace"
                    ) as f:
                        all_file_values.add(f.read().rstrip())

            # Make sure the files with the right contents are in the job store and
            # the files with the wrong contents aren't anymore.
            #
            # This assumes no top-level cleanup in the main driver script.

            # These are all created inside the workflow and not output
            assert (
                "This file is imported by local path in the workflow"
                not in all_file_values
            )
            assert "This file is consumed by a task call" not in all_file_values
            assert (
                "This file is created in a task inputs section" not in all_file_values
            )
            assert "This file is created in a runtime section" not in all_file_values
            assert "This task file is not used" not in all_file_values
            assert "This file should be discarded" not in all_file_values
            assert "This file is dropped by a subworkflow" not in all_file_values
            assert "This file gets stored in a variable" not in all_file_values
            assert "This file never gets stored in a variable" not in all_file_values

            # These are created inside the workflow and output
            assert "3" in all_file_values
            assert "This file is collected as a task output twice" in all_file_values
            assert "This file should be kept" in all_file_values
            assert "This file is kept by a subworkflow" in all_file_values

            # These are sent into the workflow from the enclosing environment and
            # should not be deleted.
            assert "This file is sent in as input" in all_file_values

            # Make sure we didn't somehow delete the file sent as input
            assert sent_in_file.exists()

    @needs_singularity_or_docker
    def test_all_call_outputs(self, tmp_path: Path) -> None:
        """
        Test if Toil can collect all call outputs from a workflow that doesn't expose them.
        """
        with get_data("test/wdl/testfiles/not_enough_outputs.wdl") as wdl:
            # With no flag we don't include the call outputs
            result_json = subprocess.check_output(
                self.base_command
                + [str(wdl), "-o", str(tmp_path), "--logInfo", "--retryCount=0"]
            )
            result = json.loads(result_json)

            assert "wf.only_result" in result
            assert "wf.do_math.square" not in result
            assert "wf.do_math.cube" not in result
            assert "wf.should_never_output" not in result

            # With flag off we don't include the call outputs
            result_json = subprocess.check_output(
                self.base_command
                + [
                    str(wdl),
                    "-o",
                    str(tmp_path),
                    "--logInfo",
                    "--retryCount=0",
                    "--allCallOutputs=false",
                ]
            )
            result = json.loads(result_json)

            assert "wf.only_result" in result
            assert "wf.do_math.square" not in result
            assert "wf.do_math.cube" not in result
            assert "wf.should_never_output" not in result

            # With flag on we do include the call outputs
            result_json = subprocess.check_output(
                self.base_command
                + [
                    str(wdl),
                    "-o",
                    str(tmp_path),
                    "--logInfo",
                    "--retryCount=0",
                    "--allCallOutputs=on",
                ]
            )
            result = json.loads(result_json)

            assert "wf.only_result" in result
            assert "wf.do_math.square" in result
            assert "wf.do_math.cube" in result
            assert "wf.should_never_output" not in result

    @needs_singularity_or_docker
    def test_croo_detection(self, tmp_path: Path) -> None:
        """
        Test if Toil can detect and do something sensible with Cromwell Output Organizer workflows.
        """
        with get_data("test/wdl/testfiles/croo.wdl") as wdl:
            # With no flag we should include all task outputs
            result_json = subprocess.check_output(
                self.base_command
                + [str(wdl), "-o", str(tmp_path), "--logInfo", "--retryCount=0"]
            )
            result = json.loads(result_json)

            assert "wf.only_result" in result
            assert "wf.do_math.square" in result
            assert "wf.do_math.cube" in result
            assert "wf.should_never_output" not in result

            # With flag off we obey the WDL spec even if we're suspicious
            result_json = subprocess.check_output(
                self.base_command
                + [
                    str(wdl),
                    "-o",
                    str(tmp_path),
                    "--logInfo",
                    "--retryCount=0",
                    "--allCallOutputs=off",
                ]
            )
            result = json.loads(result_json)

            assert "wf.only_result" in result
            assert "wf.do_math.square" not in result
            assert "wf.do_math.cube" not in result
            assert "wf.should_never_output" not in result

    @needs_singularity_or_docker
    def test_caching(self, tmp_path: Path) -> None:
        """
        Test if Toil can cache task runs.
        """
        with get_data("test/wdl/testfiles/random.wdl") as wdl:
            cachedir = tmp_path / "cache"
            cachedir.mkdir()
            caching_env = dict(os.environ)
            caching_env["MINIWDL__CALL_CACHE__GET"] = "true"
            caching_env["MINIWDL__CALL_CACHE__PUT"] = "true"
            caching_env["MINIWDL__CALL_CACHE__DIR"] = str(cachedir)

            result_json = subprocess.check_output(
                self.base_command
                + [
                    str(wdl),
                    "-o",
                    str(tmp_path / "out1"),
                    "--logInfo",
                    "--retryCount=0",
                    '--inputs={"random.task_1_input": 1, "random.task_2_input": 1}',
                ],
                env=caching_env,
            )
            result_initial = json.loads(result_json)

            assert "random.value_seen" in result_initial
            assert "random.value_written" in result_initial

            result_json = subprocess.check_output(
                self.base_command
                + [
                    str(wdl),
                    "-o",
                    str(tmp_path / "out2"),
                    "--logInfo",
                    "--retryCount=0",
                    '--inputs={"random.task_1_input": 1, "random.task_2_input": 1}',
                ],
                env=caching_env,
            )
            result_cached = json.loads(result_json)

            assert "random.value_seen" in result_cached
            assert "random.value_written" in result_cached

            assert (
                result_cached["random.value_seen"]
                == result_initial["random.value_seen"]
            )
            assert (
                result_cached["random.value_written"]
                == result_initial["random.value_written"]
            )

            result_json = subprocess.check_output(
                self.base_command
                + [
                    str(wdl),
                    "-o",
                    str(tmp_path / "out3"),
                    "--logInfo",
                    "--retryCount=0",
                    '--inputs={"random.task_1_input": 2, "random.task_2_input": 1}',
                ],
                env=caching_env,
            )
            result_not_cached = json.loads(result_json)

            assert "random.value_seen" in result_not_cached
            assert "random.value_written" in result_not_cached

            assert (
                result_not_cached["random.value_seen"]
                != result_initial["random.value_seen"]
            )
            assert (
                result_not_cached["random.value_written"]
                != result_initial["random.value_written"]
            )

            result_json = subprocess.check_output(
                self.base_command
                + [
                    str(wdl),
                    "-o",
                    str(tmp_path / "out4"),
                    "--logInfo",
                    "--retryCount=0",
                    '--inputs={"random.task_1_input": 1, "random.task_2_input": 2}',
                ],
                env=caching_env,
            )
            result_part_cached = json.loads(result_json)

            assert "random.value_seen" in result_part_cached
            assert "random.value_written" in result_part_cached

            assert (
                result_part_cached["random.value_seen"]
                == result_initial["random.value_seen"]
            )
            assert (
                result_part_cached["random.value_written"]
                != result_initial["random.value_written"]
            )
            assert (
                result_part_cached["random.value_written"]
                != result_not_cached["random.value_written"]
            )

    def test_url_to_optional_file(self, tmp_path: Path, httpserver: HTTPServer) -> None:
        """
        Test if missing and error-producing URLs are handled correctly for optional File? values.
        """
        with get_data("test/wdl/testfiles/url_to_optional_file.wdl") as wdl:

            def run_for_code(code: int) -> dict[str, Any]:
                """
                Run a workflow coercing URL to File? where the URL returns the given status code.

                Return the parsed output.
                """
                logger.info("Test optional file with HTTP code %s", code)
                httpserver.expect_request("/" + str(code)).respond_with_data(
                    "Some data", status=code, content_type="text/plain"
                )
                base_url = httpserver.url_for("/")
                json_value = (
                    '{"url_to_optional_file.http_code": %d, "url_to_optional_file.base_url": "%s"}'
                    % (code, base_url)
                )
                result_json = subprocess.check_output(
                    self.base_command
                    + [
                        str(wdl),
                        json_value,
                        "-o",
                        str(tmp_path),
                        "--logInfo",
                        "--retryCount=0",
                    ]
                )
                result = json.loads(result_json)
                return cast(dict[str, Any], json.loads(result_json))

            # Check files that exist
            result = run_for_code(200)
            assert "url_to_optional_file.out_file" in result
            assert result["url_to_optional_file.out_file"] is not None

            for code in (404, 410):
                # Check files that definitely don't
                result = run_for_code(code)
                assert "url_to_optional_file.out_file" in result
                assert result["url_to_optional_file.out_file"] is None

            for code in (402, 418, 500, 502):
                # Check that cases where the server refuses to say if the file
                # exists stop the workflow.
                with pytest.raises(subprocess.CalledProcessError):
                    run_for_code(code)

    @needs_singularity_or_docker
    def test_missing_output_directory(self, tmp_path: Path) -> None:
        """
        Test if Toil can run a WDL workflow into a new directory.
        """
        with get_data("test/wdl/md5sum/md5sum.1.0.wdl") as wdl:
            with get_data("test/wdl/md5sum/md5sum.json") as json_file:
                subprocess.check_call(
                    self.base_command
                    + [
                        str(wdl),
                        str(json_file),
                        "-o",
                        str(tmp_path / "does" / "not" / "exist"),
                        "--logDebug",
                        "--retryCount=0",
                    ]
                )

    @needs_singularity_or_docker
    def test_run_dir(self, tmp_path: Path) -> None:
        """
        Test that a WDL run with --runDir set succeeds end-to-end.
        """
        run_dir = tmp_path / "rundir"
        with get_data("test/wdl/md5sum/md5sum.1.0.wdl") as wdl:
            with get_data("test/wdl/md5sum/md5sum.json") as json_file:
                subprocess.check_call(
                    self.base_command
                    + [
                        str(wdl),
                        str(json_file),
                        "-o",
                        str(tmp_path / "out"),
                        f"--runDir={run_dir}",
                        "--retryCount=0",
                    ]
                )

    @needs_singularity_or_docker
    def test_miniwdl_self_test(
        self, tmp_path: Path, extra_args: list[str] | None = None
    ) -> None:
        """Test if the MiniWDL self test runs and produces the expected output."""
        with get_data("test/wdl/miniwdl_self_test/self_test.wdl") as wdl_file:
            with get_data("test/wdl/miniwdl_self_test/inputs.json") as json_file:

                result_json = subprocess.check_output(
                    self.base_command
                    + [
                        str(wdl_file),
                        str(json_file),
                        "--logDebug",
                        "-o",
                        str(tmp_path),
                        "--outputDialect",
                        "miniwdl",
                    ]
                    + (extra_args or [])
                )
                result = json.loads(result_json)

                # Expect MiniWDL-style output with a designated "dir"

                assert "dir" in result
                assert isinstance(result["dir"], str)
                out_dir = result["dir"]

                assert "outputs" in result
                assert isinstance(result["outputs"], dict)
                outputs = result["outputs"]

                assert "hello_caller.message_files" in outputs
                assert isinstance(outputs["hello_caller.message_files"], list)
                assert len(outputs["hello_caller.message_files"]) == 2
                for item in outputs["hello_caller.message_files"]:
                    # All the files should be strings in the "out" directory
                    assert isinstance(item, str), "File output must be a string"
                    assert item.startswith(
                        out_dir
                    ), "File output must be in the output directory"

                    # Look at the filename within that directory
                    name_in_out_dir = item[len(out_dir) :]

                    # Ity should contain the job name of "hello", so they are human-readable.
                    assert (
                        "hello" in name_in_out_dir
                    ), f"File output {name_in_out_dir} should have the originating task name in it"

                    # And it should not contain non-human-readable content.
                    #
                    # We use a threshold number of digits as a proxy for this, but
                    # don't try and get around this by just rolling other random
                    # strings; we want these outputs to be human-readable!!!
                    digit_count = len(
                        [c for c in name_in_out_dir if c in string.digits]
                    )
                    assert (
                        digit_count < 3
                    ), f"File output {name_in_out_dir} has {digit_count} digits, which is too many to be plausibly human-readable"

                assert "hello_caller.messages" in outputs
                assert outputs["hello_caller.messages"] == [
                    "Hello, Alyssa P. Hacker!",
                    "Hello, Ben Bitdiddle!",
                ]

    @needs_singularity_or_docker
    def test_miniwdl_self_test_by_reference(self, tmp_path: Path) -> None:
        """
        Test if the MiniWDL self test works when passing input files by URL reference.
        """
        self.test_miniwdl_self_test(
            tmp_path=tmp_path, extra_args=["--referenceInputs=True"]
        )

    @pytest.mark.integrative
    @needs_singularity_or_docker
    def test_dockstore_trs(
        self, tmp_path: Path, extra_args: list[str] | None = None
    ) -> None:
        wdl_file = "#workflow/github.com/dockstore/bcc2020-training/HelloWorld:master"
        # Needs an input but doesn't provide a good one.
        json_input = json.dumps(
            {
                "hello_world.hello.myName": "https://raw.githubusercontent.com/dockstore/bcc2020-training/refs/heads/master/wdl-training/exercise1/name.txt"
            }
        )

        result_json = subprocess.check_output(
            self.base_command
            + [
                wdl_file,
                json_input,
                "--logDebug",
                "-o",
                str(tmp_path),
                "--outputDialect",
                "miniwdl",
            ]
            + (extra_args or [])
        )
        result = json.loads(result_json)

        with open(result.get("outputs", {}).get("hello_world.helloFile")) as f:
            result_text = f.read().strip()

        assert result_text == "Hello World!\nMy name is potato."

    # TODO: Should this move to the TRS/Dockstore tests file?
    @pytest.mark.integrative
    @needs_singularity_or_docker
    def test_dockstore_metrics_publication(
        self, tmp_path: Path, extra_args: list[str] | None = None
    ) -> None:
        wdl_file = "#workflow/github.com/dockstore/bcc2020-training/HelloWorld:master"
        # Needs an input but doesn't provide a good one.
        json_input = json.dumps(
            {
                "hello_world.hello.myName": "https://raw.githubusercontent.com/dockstore/bcc2020-training/refs/heads/master/wdl-training/exercise1/name.txt"
            }
        )

        env = dict(os.environ)
        # Set credentials we got permission to publish from the Dockstore team,
        # and work on the staging Dockstore.
        env["TOIL_TRS_ROOT"] = "https://staging.dockstore.org"
        env["TOIL_DOCKSTORE_TOKEN"] = (
            "99cf5578ebe94b194d7864630a86258fa3d6cedcc17d757b5dd49e64ee3b68c3"
        )
        # Enable history for when <https://github.com/DataBiosphere/toil/pull/5258> merges
        env["TOIL_HISTORY"] = "True"

        try:
            output_log = subprocess.check_output(
                self.base_command
                + [
                    wdl_file,
                    json_input,
                    "--logDebug",
                    "-o",
                    str(tmp_path),
                    "--outputDialect",
                    "miniwdl",
                    "--publishWorkflowMetrics=current",
                ]
                + (extra_args or []),
                stderr=subprocess.STDOUT,
                env=env,
            ).decode("utf-8", errors="replace")
        except subprocess.CalledProcessError as e:
            logger.error(
                "Test run of Toil failed: %s",
                e.stdout.decode("utf-8", errors="replace"),
            )
            raise

        assert (
            "Workflow metrics were accepted by Dockstore." in output_log
        ), f"No acceptance message in log: {output_log}"

    @slow
    @needs_docker_cuda
    def test_giraffe_deepvariant(self, tmp_path: Path) -> None:
        """Test if Giraffe and GPU DeepVariant run. This could take 25 minutes."""
        # TODO: enable test if nvidia-container-runtime and Singularity are installed but Docker isn't.

        json_dir = tmp_path / "json"
        json_dir.mkdir()
        base_uri = "https://raw.githubusercontent.com/vgteam/vg_wdl/fc6654db25e3e2c2bb85cc6dc5e3bb81dfe7a236"

        wdl_file = f"{base_uri}/workflows/giraffe_and_deepvariant.wdl"
        json_file = f"{base_uri}/params/giraffe_and_deepvariant.json"

        result_json = subprocess.check_output(
            self.base_command
            + [
                wdl_file,
                json_file,
                "-o",
                str(tmp_path / "out"),
                "--outputDialect",
                "miniwdl",
            ]
        )
        result = json.loads(result_json)

        # Expect MiniWDL-style output with a designated "dir"
        assert "dir" in result
        assert isinstance(result["dir"], str)
        out_dir = result["dir"]

        assert "outputs" in result
        assert isinstance(result["outputs"], dict)
        outputs = result["outputs"]

        # Expect a VCF file to have been written
        assert "GiraffeDeepVariant.output_vcf" in outputs
        assert isinstance(outputs["GiraffeDeepVariant.output_vcf"], str)
        assert os.path.exists(outputs["GiraffeDeepVariant.output_vcf"])

    @slow
    @needs_singularity_or_docker
    def test_giraffe(self, tmp_path: Path) -> None:
        """Test if Giraffe runs. This could take 12 minutes. Also we scale it down but it still demands lots of memory."""
        # TODO: enable test if nvidia-container-runtime and Singularity are installed but Docker isn't.
        # TODO: Reduce memory requests with custom/smaller inputs.
        # TODO: Skip if node lacks enough memory.

        base_uri = "https://raw.githubusercontent.com/vgteam/vg_wdl/fc6654db25e3e2c2bb85cc6dc5e3bb81dfe7a236"
        wdl_file = f"{base_uri}/workflows/giraffe.wdl"
        json_file = f"{base_uri}/params/giraffe.json"

        result_json = subprocess.check_output(
            self.base_command
            + [
                wdl_file,
                json_file,
                "-o",
                str(tmp_path),
                "--outputDialect",
                "miniwdl",
                "--scale",
                "0.1",
                "--logDebug",
            ]
        )
        result = json.loads(result_json)

        # Expect MiniWDL-style output with a designated "dir"
        assert "dir" in result
        assert isinstance(result["dir"], str)
        out_dir = result["dir"]

        assert "outputs" in result
        assert isinstance(result["outputs"], dict)
        outputs = result["outputs"]

        # Expect a BAM file to have been written
        assert "Giraffe.output_bam" in outputs
        assert isinstance(outputs["Giraffe.output_bam"], str)
        assert os.path.exists(outputs["Giraffe.output_bam"])

    @needs_singularity_or_docker
    @needs_google_storage
    def test_gs_uri(self, tmp_path: Path) -> None:
        """Test if Toil can access Google Storage URIs."""
        with get_data("test/wdl/md5sum/md5sum.1.0.wdl") as wdl:
            with get_data("test/wdl/md5sum/md5sum-gs.json") as json_file:
                result_json = subprocess.check_output(
                    self.base_command
                    + [str(wdl), str(json_file), "-o", str(tmp_path), "--logDebug"]
                )
                result = json.loads(result_json)

                assert "ga4ghMd5.value" in result
                assert isinstance(result["ga4ghMd5.value"], str)
                assert os.path.exists(result["ga4ghMd5.value"])
                assert os.path.basename(result["ga4ghMd5.value"]) == "md5sum.txt"

    def test_check(self, tmp_path: Path) -> None:
        """Test that Toil's lint check works"""
        with get_data("test/wdl/lint_error.wdl") as wdl:
            out = subprocess.check_output(
                self.base_command + [str(wdl), "-o", str(tmp_path), "--logInfo"],
                stderr=subprocess.STDOUT,
            )

            assert b"UnnecessaryQuantifier" in out

            p = subprocess.Popen(
                self.base_command + [wdl, "--strict=True", "--logCritical"],
                stderr=subprocess.PIPE,
            )
            # Not actually a test assert; we need this to teach MyPy that we
            # get an stderr when we pass stderr=subprocess.PIPE.
            assert p.stderr is not None
            stderr = p.stderr.read()
            p.wait()
            assert p.returncode == 2
            assert b"Workflow did not pass linting in strict mode" in stderr


class TestWDLToilBench(unittest.TestCase):
    """Tests for Toil's MiniWDL-based implementation that don't run workflows."""

    def test_coalesce(self) -> None:
        """
        Test if WDLSectionJob can coalesce WDL decls.

        White box test; will need to be changed or removed if the WDL interpreter changes.
        """

        # Set up data structures for our fake workflow graph to pull from.
        # This has all decl-type nodes
        all_decls: set[str] = set()
        # And this has all transitive dependencies for all nodes.
        all_deps: dict[str, set[str]] = {}

        def mock_is_decl(self: Any, node_id: str) -> bool:
            """
            Replacement function to determine if a node is a decl or not.
            """
            return node_id in all_decls

        def mock_get_transitive_dependencies(self: Any, node_id: str) -> set[str]:
            """
            Replacement function to get all the transitive dependencies of a node.
            """
            return all_deps[node_id]

        # These are the only two methods coalesce_nodes calls, so we can
        # replace them to ensure our graph is used without actually needing to
        # make any WDL objects for it.
        #
        # If that changes, the test will need to change! Maybe then it will be
        # worth extracting a base type for this interface.
        with patch.object(WDLWorkflowGraph, "is_decl", mock_is_decl):
            with patch.object(
                WDLWorkflowGraph,
                "get_transitive_dependencies",
                mock_get_transitive_dependencies,
            ):
                with self.subTest(msg="Two unrelated decls can coalesce"):
                    # Set up two unrelated decls
                    all_decls = {"decl1", "decl2"}
                    all_deps = {"decl1": set(), "decl2": set()}

                    result = WDLSectionJob.coalesce_nodes(
                        ["decl1", "decl2"], WDLWorkflowGraph([])
                    )

                    # Make sure they coalesced
                    assert len(result) == 1
                    assert "decl1" in result[0]
                    assert "decl2" in result[0]

                with self.subTest(msg="A decl will not coalesce with a non-decl"):
                    all_decls = {"decl"}
                    all_deps = {"decl": set(), "nondecl": set()}

                    result = WDLSectionJob.coalesce_nodes(
                        ["decl", "nondecl"], WDLWorkflowGraph([])
                    )

                    assert len(result) == 2
                    assert len(result[0]) == 1
                    assert len(result[1]) == 1

                with self.subTest(
                    msg="Two adjacent decls with a common dependency can coalesce"
                ):
                    all_decls = {"decl1", "decl2"}
                    all_deps = {"decl1": {"base"}, "decl2": {"base"}, "base": set()}

                    result = WDLSectionJob.coalesce_nodes(
                        ["base", "decl1", "decl2"], WDLWorkflowGraph([])
                    )

                    assert len(result) == 2
                    assert "base" in result[0]
                    assert "decl1" in result[1]
                    assert "decl2" in result[1]

                with self.subTest(
                    msg="Two adjacent decls with different dependencies will not coalesce"
                ):
                    all_decls = {"decl1", "decl2"}
                    all_deps = {"decl1": {"base"}, "decl2": set(), "base": set()}

                    result = WDLSectionJob.coalesce_nodes(
                        ["base", "decl1", "decl2"], WDLWorkflowGraph([])
                    )

                    assert len(result) == 3
                    assert "base" in result[0]

                with self.subTest(
                    msg="Two adjacent decls with different successors will coalesce"
                ):
                    all_decls = {"decl1", "decl2"}
                    all_deps = {"decl1": set(), "decl2": set(), "successor": {"decl2"}}

                    result = WDLSectionJob.coalesce_nodes(
                        ["decl1", "decl2", "successor"], WDLWorkflowGraph([])
                    )

                    assert len(result) == 2
                    assert "decl1" in result[0]
                    assert "decl2" in result[0]
                    assert "successor" in result[1]

    def make_string_expr(
        self, to_parse: str, expr_type: type[WDL.Expr.String] = WDL.Expr.String
    ) -> WDL.Expr.String:
        """
        Parse pseudo-WDL for testing whitespace removal.
        """

        pos = WDL.Error.SourcePosition("nowhere", "nowhere", 0, 0, 0, 0)

        parts: list[str | WDL.Expr.Placeholder] = re.split("(~{[^}]*})", to_parse)
        for i in range(1, len(parts), 2):
            parts[i] = WDL.Expr.Placeholder(pos, {}, WDL.Expr.Null(pos))

        return expr_type(pos, parts)

    def test_choose_human_readable_directory(self) -> None:
        """
        Test to make sure that we pick sensible but non-colliding directories to put files in.
        """

        from toil.wdl.wdltoil import choose_human_readable_directory

        # The first time we should get a path with the task name
        first_chosen = choose_human_readable_directory(
            "root", "taskname", "https://example.com/some/directory"
        )
        assert first_chosen.startswith("root")

        # If we use the same parent we should get the same result
        same_parent = choose_human_readable_directory(
            "root", "taskname", "https://example.com/some/directory"
        )
        assert same_parent == first_chosen

        # If we use a lower parent with a URL, we do not necessarily need to be
        # inside the higher parent.

        # If we use a URL with a creative number of slashes, it should be distinct.
        slash_parent = choose_human_readable_directory(
            "root", "taskname", "https://example.com/some/directory//////"
        )
        assert slash_parent != first_chosen

        # If we use the same parent URL but a different task we should get the same result
        other_task = choose_human_readable_directory(
            "root", "taskname2", "https://example.com/some/directory"
        )
        assert other_task == first_chosen

        # If we use a different parent we should get a different result still obeying the constraints
        diff_parent = choose_human_readable_directory(
            "root", "taskname", "/data/tmp/files/somewhere"
        )
        assert diff_parent != first_chosen
        assert diff_parent.startswith("root")
        assert "taskname" in diff_parent

        # If we use a subpath parent with a filename we should get a path inside it.
        diff_parent_subpath = choose_human_readable_directory(
            "root", "taskname", "/data/tmp/files/somewhere/else"
        )
        assert os.path.dirname(diff_parent_subpath) == diff_parent

        # If we use the same parent path but a different task we should get a different result.
        other_task_directory = choose_human_readable_directory(
            "root", "taskname2", "/data/tmp/files/somewhere"
        )
        assert other_task_directory != diff_parent
        assert other_task_directory.startswith("root")
        assert "taskname2" in other_task_directory

    def test_uri_packing(self) -> None:
        """
        Test to make sure Toil URI packing brings through the required information.
        """

        from toil.wdl.wdltoil import pack_toil_uri, unpack_toil_uri

        # Set up a file
        file_id = FileID("fileXYZ", 123, True)
        task_path = "the_wf.the_task"
        dir_id = uuid4()
        file_basename = "thefile.txt"

        # Pack and unpack it
        uri = pack_toil_uri(file_id, task_path, str(dir_id), file_basename)
        unpacked = unpack_toil_uri(uri)

        # Make sure we got what we put in
        assert unpacked[0] == file_id
        assert unpacked[0].size == file_id.size
        assert unpacked[0].executable == file_id.executable

        assert unpacked[1] == task_path

        # TODO: We don't make the UUIDs back into UUID objects
        assert unpacked[2] == str(dir_id)

        assert unpacked[3] == file_basename

    def test_disk_parse(self) -> None:
        """
        Test to make sure the disk parsing is correct
        """
        # Test cromwell compatibility
        spec = "local-disk 5 SSD"
        specified_mount_point, part_size, part_suffix = parse_disks(spec, spec)
        assert specified_mount_point is None
        assert part_size == 5
        assert part_suffix == "GB"

        # Test spec conformance
        # https://github.com/openwdl/wdl/blob/e43e042104b728df1f1ad6e6145945d2b32331a6/SPEC.md?plain=1#L5072-L5082
        spec = "10"
        specified_mount_point, part_size, part_suffix = parse_disks(spec, spec)
        assert specified_mount_point is None
        assert part_size == 10
        assert part_suffix == "GiB"  # WDL spec default

        spec = "1 MB"
        specified_mount_point, part_size, part_suffix = parse_disks(spec, spec)
        assert specified_mount_point is None
        assert part_size == 1
        assert part_suffix == "MB"

        spec = "MOUNT_POINT 3"
        specified_mount_point, part_size, part_suffix = parse_disks(spec, spec)
        assert specified_mount_point == "MOUNT_POINT"
        assert part_size == 3
        assert part_suffix == "GiB"

        spec = "MOUNT_POINT 2 MB"
        specified_mount_point, part_size, part_suffix = parse_disks(spec, spec)
        assert specified_mount_point == "MOUNT_POINT"
        assert part_size == 2
        assert part_suffix == "MB"


class TestWDLToilHints(unittest.TestCase):
    """
    Tests for how task hints set the requirements a WDL task is scheduled with.

    See https://github.com/openwdl/wdl/blob/wdl-1.2/SPEC.md#reserved-task-hints
    """

    def get_requirements(
        self,
        runtime: dict[str, WDL.Value.Base] | None = None,
        hints: dict[str, WDL.Value.Base] | None = None,
        version: str = "1.2",
        config: Config | None = None,
    ) -> Any:
        """
        Get the requirements for a task with the given runtime values and hints.
        """
        document = WDL.parse_document(
            f"version {version}\ntask t {{\n  command <<<\n  >>>\n}}\n"
        )
        document.typecheck()
        runtime_bindings: WDL.Env.Bindings[WDL.Value.Base] = WDL.Env.Bindings()
        for name, value in (runtime or {}).items():
            runtime_bindings = runtime_bindings.bind(name, value)
        reqs, _ = compute_requirements(
            document.tasks[0], config or Config(), runtime_bindings, hints or {}
        )
        return reqs

    def test_max_cpu(self) -> None:
        """
        Test if the max_cpu hint sets the cores when there is no cpu requirement.
        """
        with self.subTest(msg="max_cpu sets the cores"):
            reqs = self.get_requirements(hints={"max_cpu": WDL.Value.Int(2)})
            assert reqs.cores == 2.0

        with self.subTest(msg="The cpu requirement takes priority"):
            reqs = self.get_requirements(
                runtime={"cpu": WDL.Value.Int(1)}, hints={"max_cpu": WDL.Value.Int(8)}
            )
            assert reqs.cores == 1.0

        with self.subTest(msg="max_cpu is capped at maxCores"):
            config = Config()
            config.maxCores = 1
            reqs = self.get_requirements(
                hints={"max_cpu": WDL.Value.Int(64)}, config=config
            )
            assert reqs.cores == 1.0

        with self.subTest(msg="max_cpu is capped at the cores on a single machine"):
            reqs = self.get_requirements(hints={"max_cpu": WDL.Value.Int(1000000)})
            assert reqs.cores == cpu_count()

        for value in [WDL.Value.String("lots"), WDL.Value.Int(0), WDL.Value.Int(-2)]:
            with self.subTest(msg=f"max_cpu of {value} is ignored"):
                reqs = self.get_requirements(hints={"max_cpu": value})
                assert reqs.cores is None

    def test_max_memory(self) -> None:
        """
        Test if the max_memory hint sets the memory when there is no memory requirement.
        """
        with self.subTest(msg="max_memory as a String sets the memory"):
            reqs = self.get_requirements(hints={"max_memory": WDL.Value.String("3 GiB")})
            assert reqs.memory == 3 * 1024**3

        with self.subTest(msg="max_memory as an Int is bytes"):
            reqs = self.get_requirements(hints={"max_memory": WDL.Value.Int(1000)})
            assert reqs.memory == 1000

        with self.subTest(msg="The memory requirement takes priority"):
            reqs = self.get_requirements(
                runtime={"memory": WDL.Value.String("1 GiB")},
                hints={"max_memory": WDL.Value.String("3 GiB")},
            )
            assert reqs.memory == 1024**3

        with self.subTest(msg="max_memory is capped at maxMemory"):
            config = Config()
            config.maxMemory = 1024**3
            reqs = self.get_requirements(
                hints={"max_memory": WDL.Value.String("3 GiB")}, config=config
            )
            assert reqs.memory == 1024**3

        with self.subTest(msg="max_memory is capped at the memory on a single machine"):
            reqs = self.get_requirements(
                hints={"max_memory": WDL.Value.String("1000000 GiB")}
            )
            assert reqs.memory == physicalMemory()

        for value in ["lots", "", "-1 GiB"]:
            with self.subTest(msg=f"max_memory of {value!r} is ignored"):
                reqs = self.get_requirements(
                    hints={"max_memory": WDL.Value.String(value)}
                )
                assert reqs.memory is None

    def test_gpu(self) -> None:
        """
        Test if the gpu hint sets the GPU count or model when GPUs are required.
        """
        gpu_required: dict[str, WDL.Value.Base] = {"gpu": WDL.Value.Boolean(True)}

        with self.subTest(msg="An Int gpu hint sets the count"):
            reqs = self.get_requirements(
                runtime=gpu_required, hints={"gpu": WDL.Value.Int(4)}
            )
            assert reqs.accelerators == [{"kind": "gpu", "count": 4}]

        with self.subTest(msg="A String gpu hint sets the model"):
            reqs = self.get_requirements(
                runtime=gpu_required, hints={"gpu": WDL.Value.String("a100")}
            )
            assert reqs.accelerators == [{"kind": "gpu", "count": 1, "model": "a100"}]

        with self.subTest(msg="gpuCount takes priority"):
            reqs = self.get_requirements(
                runtime={**gpu_required, "gpuCount": WDL.Value.Int(2)},
                hints={"gpu": WDL.Value.Int(4)},
            )
            assert reqs.accelerators == [{"kind": "gpu", "count": 2}]

        with self.subTest(msg="The gpu hint does nothing without the gpu requirement"):
            reqs = self.get_requirements(hints={"gpu": WDL.Value.Int(4)})
            assert reqs.accelerators is None

        with self.subTest(msg="A gpu hint of the wrong type is ignored"):
            reqs = self.get_requirements(
                runtime=gpu_required, hints={"gpu": WDL.Value.Boolean(True)}
            )
            assert reqs.accelerators == [{"kind": "gpu", "count": 1}]

    def test_short_task(self) -> None:
        """
        Test if the short_task hint makes the task preemptible.
        """
        with self.subTest(msg="short_task true makes the task preemptible"):
            reqs = self.get_requirements(hints={"short_task": WDL.Value.Boolean(True)})
            assert reqs.preemptible is True

        for value in [WDL.Value.Boolean(False), WDL.Value.String("yes")]:
            with self.subTest(msg=f"short_task of {value} leaves preemptible unset"):
                reqs = self.get_requirements(hints={"short_task": value})
                assert reqs.preemptible is None
