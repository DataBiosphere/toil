import os
from unittest.mock import patch

from configargparse import ArgParser

from toil.common import Toil, addOptions
from toil.job import Job
from toil.test import ToilTest
from toil.worker import main as worker_main, NO_JOB_STORE_EXIT_CODE


class OptionsTest(ToilTest):
    """
    Class to test functionality of all Toil options
    """

    def test_prefix_isolates_explicit_toil_config(self):
        directory = self._createTempDir()
        default_config = os.path.join(directory, "default.yaml")
        explicit_config = os.path.join(directory, "explicit.yaml")
        with open(default_config, "w") as config_file:
            config_file.write("config_version: 1.0\nworkDir: ignored\n")
        with open(explicit_config, "w") as config_file:
            config_file.write("toil-workDir: from-config\ntoil-maxCores: 2\n")

        with patch("toil.common.get_default_config_path", return_value=default_config):
            parser = Job.Runner.getDefaultArgumentParser(
                jobstore_as_flag=True, option_prefix="toil-"
            )
            parser.add_argument("--workDir", dest="application_work_dir")
            options = parser.parse_args(
                ["--toil-config", explicit_config, "--workDir", "application"]
            )
            default_options = parser.parse_args([])

        self.assertEqual(options.workDir, os.path.abspath("from-config"))
        self.assertEqual(options.maxCores, 2)
        self.assertEqual(options.application_work_dir, "application")
        self.assertIsNone(default_options.workDir)
        self.assertIsNone(default_options.application_work_dir)

    def test_default_caching_slurm(self):
        """
        Test to ensure that caching will be set to false when running on Slurm
        :return:
        """
        parser = ArgParser()
        addOptions(parser, jobstore_as_flag=True, wdl=False, cwl=False)
        test_args = ["--jobstore=example-jobstore", "--batchSystem=slurm"]
        options = parser.parse_args(test_args)
        with Toil(options) as toil:
            caching_value = toil.config.caching
        self.assertEqual(caching_value, False)

    def test_worker_exits_with_sentinel_code_on_missing_job_store(self):
        """Worker should exit with NO_JOB_STORE_EXIT_CODE when the job store is unreachable."""
        with self.assertRaises(SystemExit) as cm:
            worker_main(["_toil_worker", "test_job", "file:/nonexistent/path/jobstore", "some_job_id"])
        self.assertEqual(cm.exception.code, NO_JOB_STORE_EXIT_CODE)

    def test_caching_option_priority(self):
        """
        Test to ensure that the --caching option takes priority over the default_caching() return value
        :return:
        """
        parser = ArgParser()
        addOptions(parser, jobstore_as_flag=True, wdl=False, cwl=False)
        # the kubernetes batchsystem (and I think all batchsystems including singlemachine) return False
        # for default_caching
        test_args = [
            "--jobstore=example-jobstore",
            "--batchSystem=kubernetes",
            "--caching=True",
        ]
        options = parser.parse_args(test_args)
        with Toil(options) as toil:
            caching_value = toil.config.caching
        self.assertEqual(caching_value, True)

    def test_workdir_created_if_missing(self):
        """
        --workDir should be created automatically if it doesn't exist.
        """
        parser = ArgParser()
        addOptions(parser, jobstore_as_flag=True, wdl=False, cwl=False)
        work_dir = os.path.join(self._createTempDir(), "missing-workdir")
        test_args = [
            f"--jobstore=file:{self._getTestJobStorePath()}",
            f"--workDir={work_dir}",
        ]
        options = parser.parse_args(test_args)
        self.assertFalse(os.path.exists(work_dir))
        with Toil(options):
            pass
        self.assertTrue(os.path.isdir(work_dir))

    def test_coordination_dir_created_if_missing(self):
        """
        --coordinationDir should be created automatically if it doesn't exist.
        """
        parser = ArgParser()
        addOptions(parser, jobstore_as_flag=True, wdl=False, cwl=False)
        coordination_dir = os.path.join(self._createTempDir(), "missing-coordination")
        test_args = [
            f"--jobstore=file:{self._getTestJobStorePath()}",
            f"--coordinationDir={coordination_dir}",
        ]
        options = parser.parse_args(test_args)
        self.assertFalse(os.path.exists(coordination_dir))
        with Toil(options):
            pass
        self.assertTrue(os.path.isdir(coordination_dir))

    def test_resolved_paths_are_logged(self):
        """
        Entering Toil(options) should log the resolved job store, work dir,
        and coordination dir at INFO.
        """
        parser = ArgParser()
        addOptions(parser, jobstore_as_flag=True, wdl=False, cwl=False)
        job_store = self._getTestJobStorePath()
        options = parser.parse_args([f"--jobstore=file:{job_store}"])
        with self.assertLogs("toil.common", level="INFO") as cm:
            with Toil(options):
                pass
        self.assertTrue(
            any("Resolved Toil run paths" in message for message in cm.output)
        )
