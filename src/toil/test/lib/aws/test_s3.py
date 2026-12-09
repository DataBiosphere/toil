# Copyright (C) 2021 Michael R. Crusoe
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
import logging
import os
import uuid
from typing import TYPE_CHECKING, Any, Optional
from unittest.mock import MagicMock

from botocore.exceptions import ClientError

from toil.test import ToilTest, needs_aws_s3

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.DEBUG)

if TYPE_CHECKING:
    from mypy_boto3_s3 import S3ServiceResource
    from mypy_boto3_s3.service_resource import Bucket


@needs_aws_s3
class S3Test(ToilTest):
    """Confirm the workarounds for us-east-1."""

    s3_resource: Optional["S3ServiceResource"]

    @classmethod
    def setUpClass(cls) -> None:
        super().setUpClass()
        from toil.lib.aws.session import establish_boto3_session
        session = establish_boto3_session(region_name="us-east-1")
        cls.s3_resource = session.resource("s3", region_name="us-east-1")

    def test_create_bucket(self) -> None:
        """Test bucket creation for us-east-1."""
        from toil.lib.aws.s3 import create_s3_bucket, delete_s3_bucket
        from toil.lib.aws.utils import get_bucket_region
        bucket_name = f"toil-s3test-{uuid.uuid4()}"
        assert self.s3_resource
        bucket: Optional["Bucket"] = None
        try:
            bucket = create_s3_bucket(self.s3_resource, bucket_name, "us-east-1")
            bucket.wait_until_exists()
            owner_tag = os.environ.get("TOIL_OWNER_TAG")
            if owner_tag:
                bucket_tagging = self.s3_resource.BucketTagging(bucket_name)
                bucket_tagging.put(
                    Tagging={"TagSet": [{"Key": "Owner", "Value": owner_tag}]}
                )
            self.assertEqual(get_bucket_region(bucket_name), "us-east-1")

            # Make sure all the bucket location getting strategies work on a bucket we created
            self.assertEqual(
                get_bucket_region(bucket_name, only_strategies={1}), "us-east-1"
            )
            self.assertEqual(
                get_bucket_region(bucket_name, only_strategies={2}), "us-east-1"
            )
            self.assertEqual(
                get_bucket_region(bucket_name, only_strategies={3}), "us-east-1"
            )
        finally:
            # Clean up the bucket if we managed to make it
            if bucket is not None:
                delete_s3_bucket(self.s3_resource, bucket_name)

    def test_get_bucket_location_public_bucket(self) -> None:
        """
        Test getting bucket location for a bucket we don't own.
        """

        from toil.lib.aws.utils import get_bucket_region
        bucket_name = "spacenet-dataset"
        # This bucket happens to live in us-east-1
        self.assertEqual(get_bucket_region(bucket_name), "us-east-1")


def _make_client_error(code: str, status: int) -> ClientError:
    response: Any = {
        "Error": {"Code": code, "Message": "nope"},
        "ResponseMetadata": {"HTTPStatusCode": status},
    }
    return ClientError(response, "OperationName")


class CreateS3BucketCompatTest(ToilTest):
    """
    Test bucket creation behavior against S3-compatible stores that do not
    implement bucket tagging.
    """

    def _mock_resource(self) -> MagicMock:
        s3_resource = MagicMock(spec=["create_bucket", "BucketTagging", "meta"])
        bucket = MagicMock()
        s3_resource.create_bucket.return_value = bucket
        return s3_resource

    def test_no_tagging_call_without_tags(self) -> None:
        """With no tags to set, the tagging subresource should not be touched."""
        from toil.lib.aws.s3 import create_s3_bucket

        s3_resource = self._mock_resource()
        create_s3_bucket(s3_resource, "example-bucket", "us-east-1", tags={})
        s3_resource.BucketTagging.assert_not_called()

    def test_unsupported_tagging_does_not_retry_creation(self) -> None:
        """
        A store that answers PutBucketTagging with "not implemented" should not
        fail bucket creation, and bucket creation should not be retried.
        """
        from toil.lib.aws.s3 import create_s3_bucket

        s3_resource = self._mock_resource()
        tagging = MagicMock()
        tagging.put.side_effect = _make_client_error("NotImplemented", 501)
        s3_resource.BucketTagging.return_value = tagging
        bucket = create_s3_bucket(
            s3_resource,
            "example-bucket",
            "us-east-1",
            tags={"Owner": "me"},
        )
        self.assertIsNotNone(bucket)
        # Exactly one create_bucket call: the ClientError must not escape to
        # the @retry on create_s3_bucket, which would fail on the second pass.
        self.assertEqual(s3_resource.create_bucket.call_count, 1)
        tagging.put.assert_called_once()
