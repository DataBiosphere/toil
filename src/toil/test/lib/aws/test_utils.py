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
import logging
from typing import Any, TYPE_CHECKING

import pytest
if TYPE_CHECKING:
    from botocore.exceptions import ClientError

from toil.test import ToilTest

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.DEBUG)


class TagGenerationTest(ToilTest):
    """
    Test for tag generation from environment variables
    """

    def test_build_tag(self) -> None:
        from toil.lib.aws import build_tag_dict_from_env
        environment = dict()
        environment["TOIL_OWNER_TAG"] = "😀"
        environment["TOIL_AWS_TAGS"] = ""
        tag_dict = build_tag_dict_from_env(environment)
        assert tag_dict == {"Owner": "😀"}

    def test_empty_aws_tags(self) -> None:
        from toil.lib.aws import build_tag_dict_from_env
        environment = dict()
        environment["TOIL_OWNER_TAG"] = ""
        environment["TOIL_AWS_TAGS"] = "{}"
        tag_dict = build_tag_dict_from_env(environment)
        assert tag_dict == dict()

    def test_incorrect_json_object(self) -> None:
        from toil.lib.aws import build_tag_dict_from_env
        with pytest.raises(SystemExit):
            environment = dict()
            environment["TOIL_OWNER_TAG"] = ""
            environment["TOIL_AWS_TAGS"] = "231"
            tag_dict = build_tag_dict_from_env(environment)

    def test_incorrect_json_emoji(self) -> None:
        from toil.lib.aws import build_tag_dict_from_env
        with pytest.raises(SystemExit):
            environment = dict()
            environment["TOIL_OWNER_TAG"] = ""
            environment["TOIL_AWS_TAGS"] = "😀"
            tag_dict = build_tag_dict_from_env(environment)

    def test_build_tag_with_tags(self) -> None:
        from toil.lib.aws import build_tag_dict_from_env
        environment = dict()
        environment["TOIL_OWNER_TAG"] = "😀"
        environment["TOIL_AWS_TAGS"] = '{"1": "2", " ":")"}'
        tag_dict = build_tag_dict_from_env(environment)
        assert tag_dict == {"Owner": "😀", "1": "2", " ": ")"}


class UnsupportedOKTest(ToilTest):
    """
    Test that unsupported_ok accepts a "not implemented" answer from an
    S3-compatible store and nothing else.
    """

    def _client_error(self, code: str, status: int) -> "ClientError":
        response: Any = {
            "Error": {"Code": code, "Message": "nope"},
            "ResponseMetadata": {"HTTPStatusCode": status},
        }
        from botocore.exceptions import ClientError
        return ClientError(response, "OperationName")

    def test_unsupported_is_accepted(self) -> None:
        """
        A store that answers "not implemented", by code or by status, should
        let the block finish instead of raising.
        """
        from toil.lib.aws.utils import unsupported_ok
        for code, status in [("NotImplemented", 501), ("MethodNotAllowed", 405)]:
            with self.subTest(code=code, status=status):
                with unsupported_ok("doing a thing"):
                    raise self._client_error(code, status)

    def test_real_errors_propagate(self) -> None:
        """Errors that are not "not implemented" must not be swallowed."""
        from toil.lib.aws.utils import unsupported_ok
        from botocore.exceptions import ClientError
        with self.assertRaises(ClientError):
            with unsupported_ok("doing a thing"):
                raise self._client_error("AccessDenied", 403)
        with self.assertRaises(ValueError):
            with unsupported_ok("doing a thing"):
                raise ValueError("not even a client error")
