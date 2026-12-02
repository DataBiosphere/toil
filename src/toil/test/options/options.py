import os
from unittest.mock import patch

from configargparse import ArgParser

from toil.common import Toil, addOptions
from toil.test import ToilTest
from toil.worker import main as worker_main, NO_JOB_STORE_EXIT_CODE


class OptionsTest(ToilTest):
    """
    Class to test functionality of all Toil options
    """

    def test_fit_jobs_to_machine_defaults(self):
        config_path = os.path.join(self._createTempDir(), "default.yaml")
        with open(config_path, "w") as config_file:
            config_file.write("config_version: 1.0\n")
        with patch("toil.common.get_default_config_path", return_value=config_path):
            generic = ArgParser()
            addOptions(generic, jobstore_as_flag=True)
            cwl = ArgParser()
            addOptions(cwl, jobstore_as_flag=True, cwl=True)

        self.assertFalse(generic.parse_args([]).fitJobsToMachine)
        self.assertTrue(generic.parse_args(["--fitJobsToMachine"]).fitJobsToMachine)
        self.assertTrue(cwl.parse_args(["workflow.cwl"]).fitJobsToMachine)
        self.assertFalse(
            cwl.parse_args(["--fitJobsToMachine=false", "workflow.cwl"]).fitJobsToMachine
        )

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
