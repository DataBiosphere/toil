# Copyright (C) 2015-2021 Regents of the University of California
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.


import os
from unittest import mock

from toil.common import Config
from toil.job import CheckpointJobDescription, Job, JobDescription, Promise
from toil.jobStores.fileJobStore import FileJobStore
from toil.test import ToilTest
from toil.worker import TIME_LIMIT_ENV_VAR, nextChainable

# Requirements any test machine can meet. A job and its follow-on both use
# these, so only walltime decides whether they chain.
SMALL_JOB = {"cores": 1, "memory": "100M", "disk": "100M"}


class WorkerTests(ToilTest):
    """Test miscellaneous units of the worker."""

    def setUp(self):
        super().setUp()
        path = self._getTestJobStorePath()
        self.jobStore = FileJobStore(path)
        self.config = Config()
        self.config.jobStore = "file:%s" % path
        self.jobStore.initialize(self.config)
        self.jobNumber = 0

    def testNextChainable(self):
        """Make sure chainable/non-chainable jobs are identified correctly."""

        def createTestJobDesc(
            memory,
            cores,
            disk,
            walltime: int | None = None,
            preemptible: bool = True,
            checkpoint: bool = False,
            local: bool | None = None,
            accelerators: list[str] | None = None,
        ):
            """
            Create a JobDescription with no command (representing a Job that
            has already run) and return the JobDescription.
            """
            name = "job%d" % self.jobNumber
            self.jobNumber += 1

            descClass = CheckpointJobDescription if checkpoint else JobDescription
            jobDesc = descClass(
                requirements={
                    "memory": memory,
                    "cores": cores,
                    "disk": disk,
                    "walltime": walltime,
                    "preemptible": preemptible,
                    "accelerators": accelerators or [],
                },
                jobName=name,
                local=local,
            )

            # Assign an ID
            self.jobStore.assign_job_id(jobDesc)

            # Save and return the JobDescription
            return self.jobStore.create_job(jobDesc)

        for successorType in ["addChild", "addFollowOn"]:
            # Try with the branch point at both child and follow-on stages

            # Identical non-checkpoint jobs should be chainable.
            jobDesc1 = createTestJobDesc(1, 2, 3)
            jobDesc2 = createTestJobDesc(1, 2, 3)
            getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
            chainable = nextChainable(jobDesc1, self.jobStore, self.config)
            self.assertNotEqual(chainable, None)
            self.assertEqual(chainable.jobStoreID, jobDesc2.jobStoreID)

            # Identical checkpoint jobs should not be chainable.
            jobDesc1 = createTestJobDesc(1, 2, 3, checkpoint=True)
            jobDesc2 = createTestJobDesc(1, 2, 3, checkpoint=True)
            getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
            self.assertEqual(nextChainable(jobDesc1, self.jobStore, self.config), None)

            # Changing checkpoint from false to true should make it not chainable.
            jobDesc1 = createTestJobDesc(1, 2, 3, checkpoint=False)
            jobDesc2 = createTestJobDesc(1, 2, 3, checkpoint=True)
            getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
            self.assertEqual(nextChainable(jobDesc1, self.jobStore, self.config), None)

            # If there is no child we should get nothing to chain.
            jobDesc1 = createTestJobDesc(1, 2, 3)
            self.assertEqual(nextChainable(jobDesc1, self.jobStore, self.config), None)

            # If there are 2 or more children we should get nothing to chain.
            jobDesc1 = createTestJobDesc(1, 2, 3)
            jobDesc2 = createTestJobDesc(1, 2, 3)
            jobDesc3 = createTestJobDesc(1, 2, 3)
            getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
            getattr(jobDesc1, successorType)(jobDesc3.jobStoreID)
            self.assertEqual(nextChainable(jobDesc1, self.jobStore, self.config), None)

            # If there is an increase in resource requirements we should get nothing to chain.
            base_reqs = {
                "memory": 1,
                "cores": 2,
                "disk": 3,
                "preemptible": True,
                "checkpoint": False,
            }
            for increased_attribute in ("memory", "cores", "disk"):
                reqs = dict(base_reqs)
                jobDesc1 = createTestJobDesc(**reqs)
                reqs[increased_attribute] += 1
                jobDesc2 = createTestJobDesc(**reqs)
                getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
                self.assertEqual(
                    nextChainable(jobDesc1, self.jobStore, self.config), None
                )

            # A change in preemptability from True to False should be disallowed.
            jobDesc1 = createTestJobDesc(1, 2, 3, preemptible=True)
            jobDesc2 = createTestJobDesc(1, 2, 3, preemptible=False)
            getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
            self.assertEqual(nextChainable(jobDesc1, self.jobStore, self.config), None)

            # Any difference in accelerators should be disallowed: the
            # successor would lack ones it needs or hold ones it does not use.
            for accelerators1, accelerators2 in (
                (["cuda:1"], []),
                ([], ["cuda:1"]),
                (["cuda:2"], ["cuda:1"]),
            ):
                jobDesc1 = createTestJobDesc(1, 2, 3, accelerators=accelerators1)
                jobDesc2 = createTestJobDesc(1, 2, 3, accelerators=accelerators2)
                getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
                self.assertEqual(
                    nextChainable(jobDesc1, self.jobStore, self.config), None
                )

            # Identical accelerators should be chainable.
            jobDesc1 = createTestJobDesc(1, 2, 3, accelerators=["cuda:1"])
            jobDesc2 = createTestJobDesc(1, 2, 3, accelerators=["cuda:1"])
            getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
            chainable = nextChainable(jobDesc1, self.jobStore, self.config)
            self.assertNotEqual(chainable, None)
            self.assertEqual(chainable.jobStoreID, jobDesc2.jobStoreID)

            # A change in local-ness from True to False should be disallowed.
            jobDesc1 = createTestJobDesc(1, 2, 3, local=True)
            jobDesc2 = createTestJobDesc(1, 2, 3, local=False)
            getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
            self.assertEqual(nextChainable(jobDesc1, self.jobStore, self.config), None)

            # A change in local-ness from False to True should be allowed,
            # since running locally is an optional optimization.
            jobDesc1 = createTestJobDesc(1, 2, 3, local=False)
            jobDesc2 = createTestJobDesc(1, 2, 3, local=True)
            getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
            chainable = nextChainable(jobDesc1, self.jobStore, self.config)
            self.assertNotEqual(chainable, None)
            self.assertEqual(chainable.jobStoreID, jobDesc2.jobStoreID)

            # Under a time limit, the successor's walltime must fit in the
            # time left, and a walltime of 0 (no limit) never does.
            for walltime, time_left, chains in (
                (100, None, True),
                (0, None, True),
                (100, 100, True),
                (100, 99, False),
                (0, 100, False),
            ):
                jobDesc1 = createTestJobDesc(1, 2, 3)
                jobDesc2 = createTestJobDesc(1, 2, 3, walltime=walltime)
                getattr(jobDesc1, successorType)(jobDesc2.jobStoreID)
                chainable = nextChainable(
                    jobDesc1, self.jobStore, self.config, time_left
                )
                if chains:
                    self.assertNotEqual(chainable, None)
                    self.assertEqual(chainable.jobStoreID, jobDesc2.jobStoreID)
                else:
                    self.assertEqual(chainable, None)

    def testChainingTimeLimit(self):
        """
        A follow-on is chained only if its walltime fits in the time left
        before the time limit the batch system gives the worker.
        """
        for time_limit, chains in ((None, True), (1000, True), (10, False)):
            options = Job.Runner.getDefaultOptions(self._getTestJobStorePath())
            options.clean = "always"
            root = Job.wrapJobFn(pid_and_follow_on_pid, **SMALL_JOB)
            # Single-machine workers inherit the leader's environment, so
            # this stands in for a batch system that sets a time limit.
            limit_env = (
                {} if time_limit is None else {TIME_LIMIT_ENV_VAR: str(time_limit)}
            )
            with mock.patch.dict(os.environ, limit_env):
                first_pid, follow_on_pid = Job.Runner.startToil(root, options)
            # Chained jobs run in the same worker process.
            self.assertEqual(first_pid == follow_on_pid, chains)


def pid_and_follow_on_pid(job: Job) -> tuple[int, Promise]:
    """Return this job's process ID and that of a follow-on with a 10 second walltime."""
    follow_on = job.addFollowOnJobFn(pid, walltime=10, **SMALL_JOB)
    return os.getpid(), follow_on.rv()


def pid(job: Job) -> int:
    """Return this job's process ID."""
    return os.getpid()
