import os

from configargparse import ArgParser

from toil.common import Toil, addOptions
from toil.statsAndLogging import add_logging_options
from toil.test import ToilTest
from toil.worker import main as worker_main, NO_JOB_STORE_EXIT_CODE


class OptionsTest(ToilTest):
    """
    Class to test functionality of all Toil options
    """

    def test_default_caching_slurm(self):
        """
        Test to ensure that caching will be set to false when running on Slurm
        :return:
        """
        parser = ArgParser()
        addOptions(parser, jobstore_as_flag=True, wdl=False, cwl=False)
        test_args = [f"--jobstore={self._getTestJobStorePath()}", "--batchSystem=slurm"]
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
            f"--jobstore={self._getTestJobStorePath()}",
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

    def test_logging_options_group_is_returned(self):
        """
        More options can be added to the group that add_logging_options() returns.
        """
        parser = ArgParser()
        group = add_logging_options(parser)
        group.add_argument("--extraLogOption", default="unset")
        options = parser.parse_args(["--logDebug", "--extraLogOption=set"])
        self.assertEqual(options.extraLogOption, "set")
        logging_help = parser.format_help().split("Logging Options:")[1]
        self.assertIn("--extraLogOption", logging_help)

    def test_all_base_options_have_help(self):
        """
        The command line options documentation is generated from the help text, so
        every option needs to have some.
        """
        parser = ArgParser(add_help=False)
        addOptions(parser, jobstore_as_flag=True)
        undocumented = [
            action.option_strings for action in parser._actions if not action.help
        ]
        self.assertEqual(undocumented, [])
