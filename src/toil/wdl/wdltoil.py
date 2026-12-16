#!/usr/bin/env python3
# Copyright (C) 2018-2022 UCSC Computational Genomics Lab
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
from __future__ import annotations

import asyncio
import collections
import copy
import errno
import hashlib
import io
import json
import logging
import os
import platform
import re
import shlex
import shutil
import stat
import subprocess
import sys
import tempfile
import textwrap
import uuid
from collections.abc import Callable, Generator, Iterable, Iterator, Sequence
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from graphlib import TopologicalSorter
from tempfile import mkstemp
from typing import (
    IO,
    Any,
    Optional,
    Protocol,
    TypedDict,
    TypeGuard,
    TypeVar,
    Union,
    cast,
    overload,
)

from toil.jobStores.utils import generate_default_job_store

if sys.version_info < (3, 11):
    from typing_extensions import NotRequired
else:
    # NotRequired is recommended for TypedDicts over Optional but was introduced in Python 3.11
    from typing import NotRequired

from functools import partial
from urllib.error import HTTPError
from urllib.parse import quote, unquote, urljoin, urlsplit

import WDL.Error
import WDL.Lint
import WDL.runtime.config
from configargparse import ArgParser, Namespace
from WDL._util import byte_size_units, chmod_R_plus
from WDL.CLI import outline, print_error
from WDL.runtime.backend.docker_swarm import SwarmContainer
from WDL.runtime.backend.singularity import SingularityContainer
from WDL.runtime.backend.cli_subprocess import SubprocessBase
from WDL.runtime.error import DownloadFailed
from WDL.runtime.task_container import TaskContainer
from WDL.Tree import ReadSourceResult

from toil import physicalMemory
from toil.batchSystems.abstractBatchSystem import InsufficientSystemResources
from toil.common import (
    Toil,
    addOptions,
    derive_run_dir_defaults,
    InconsistentConfigurationError,
    Config,
)
from toil.exceptions import FailedJobsException
from toil.fileStores import FileID
from toil.fileStores.abstractFileStore import AbstractFileStore
from toil.job import (
    AcceleratorRequirement,
    FileMetadata,
    ImportsJob,
    Job,
    ParseableIndivisibleResource,
    Promise,
    Promised,
    TemporaryID,
    get_file_sizes,
    parse_accelerator,
    potential_absolute_uris,
    unwrap,
    unwrap_all,
)
from toil.jobStores.abstractJobStore import (
    AbstractJobStore,
    InvalidImportExportUrlException,
    LocatorException,
)
from toil.lib.accelerators import get_individual_local_accelerators
from toil.lib.conversions import VALID_PREFIXES, convert_units, human2bytes
from toil.lib.directory import (
    DirectoryContents,
    decode_directory,
    directory_contents_items,
    directory_item_exists,
    directory_items,
    encode_directory,
    get_directory_contents_item,
    get_directory_item,
)
from toil.lib.exceptions import UnimplementedURLException
from toil.lib.io import (
    TOIL_URI_SCHEME,
    is_any_url,
    is_directory_url,
    is_file_url,
    is_remote_url,
    is_standard_url,
    is_toil_dir_url,
    is_toil_file_url,
    is_toil_url,
    mkdtemp,
)
from toil.lib.memoize import memoize
from toil.lib.misc import get_user_name
from toil.lib.resources import ResourceMonitor
from toil.statsAndLogging import set_logging_from_options
from toil.lib.threading import cpu_count, global_mutex
from toil.lib.trs import resolve_workflow
from toil.lib.url import URLAccess
from toil.provisioners.clusterScaler import JobTooBigError
from toil.lib.interpreter import (
    INJECTED_MESSAGE_DIR,
    add_injections,
    handle_message_file,
)

logger = logging.getLogger(__name__)

# To allow working with WDL File and Directory values in a consistent way, we
# define a named union. We call both files and directories "inodes" by analogy
# with Unix filesystems.
WDLINode = Union[WDL.Value.File, WDL.Value.Directory]

# Some functions take either a File or Directory and return the same type.
AnyINode = TypeVar("AnyINode", bound=WDLINode)


# TODO: Is there a way to get out of needing this? Or make this support N types?
class INodeTransform(Protocol):
    """
    A type for a function that transforms a File or Directory to a modified copy or None.

    If you use Callable[[AnyINode], AnyINode] as an argument type, it makes *your
    function* generic on the type variable; it doesn't mean that you take a
    function that is itself generic on the type variable. So we define a
    complicated type for functions that transform inodes to the same type of
    inodes.
    """

    @overload
    def __call__(self, __file: WDL.Value.File) -> WDL.Value.File | None: ...
    @overload
    def __call__(
        self, __directory: WDL.Value.Directory
    ) -> WDL.Value.Directory | None: ...


def is_inode(value: WDL.Value.Base) -> TypeGuard[WDLINode]:
    """
    Determine if a WDL value is either a File or Directory.

    Is a MyPy type guard, so code protected by this function in an if
    statement will convince MyPy that it can safely use what it passed to
    this function as a File-or-Directory.
    """
    return isinstance(value, WDL.Value.File) or isinstance(value, WDL.Value.Directory)


# In regards to "toilfile:" URIs:
# We define a URI scheme kind of like but not actually compatible with the one
# we use for CWL. CWL brings along the file basename in its file and directory
# types, but WDL inode types don't. So we need to make sure we stash that
# somewhere in the URI.


# We want to use hashlib.file_digest to avoid a 3-line hashing loop like
# MiniWDL has. But it is only in 3.11+
#
# So we need to have a function that is either it or a fallback with the
# hashing loop.
#
# So we need to be able to articulate the type of that function for MyPy, to
# avoid needing to write a function with the *exact* signature of the import
# (and not e.g. one that needs slightly different methods of its fileobjs or is
# missing some kwarg features).
#
# So we need to define some protocols.
#
# TODO: Move this into lib somewhere?
# TODO: Give up and license the 3 line loop MiniWDL has?
class ReadableFileObj(Protocol):
    """
    Protocol that is more specific than what file_digest takes as an argument.
    Also guarantees a read() method.

    Would extend the protocol from Typeshed for hashlib but those are only
    declared for 3.11+.
    """

    def readinto(self, buf: bytearray, /) -> int: ...
    def readable(self) -> bool: ...
    def read(self, number: int) -> bytes: ...


class FileDigester(Protocol):
    """
    Protocol for the features we need from hashlib.file_digest.
    """

    # We need __ prefixes here or the name of the argument becomes part of the required interface.
    def __call__(self, __f: ReadableFileObj, __alg_name: str) -> hashlib._Hash: ...


if sys.version_info >= (3, 11):
    from hashlib import file_digest as file_digest_impl

    file_digest: FileDigester = file_digest_impl
else:  # Polyfill file_digest from 3.11+

    def file_digest_fallback_impl(f: ReadableFileObj, alg_name: str) -> hashlib._Hash:
        BUFFER_SIZE = 1024 * 1024
        hasher = hashlib.new(alg_name)
        buffer = f.read(BUFFER_SIZE)
        while buffer:
            hasher.update(buffer)
            buffer = f.read(BUFFER_SIZE)
        return hasher

    file_digest = file_digest_fallback_impl


class WDLContext(TypedDict):
    """WDL options to pass into the WDL jobs and standard libraries"""

    execution_dir: NotRequired[str]
    """Directory to use as the working directory for workflow code"""
    source_dir: NotRequired[str]
    """Directory containing the WDL source document, for resolving WDL 1.2 source-relative File/Directory paths"""
    container: NotRequired[str]
    """The type of container to use when executing a WDL task. Carries through the value of the commandline --container option."""
    task_path: str
    """Dotted WDL name of the part of the workflow this library is working for"""
    namespace: str
    """Namespace of the WDL that the current job is in"""
    all_call_outputs: bool
    """Whether a job should include all calls outputs"""
    run_dir: NotRequired[str]
    """Value of Toil's --runDir option, if set. Used to default container
    image cache locations when the corresponding environment variables
    aren't already set."""


class InsufficientMountDiskSpace(Exception):
    def __init__(
        self, mount_targets: list[str], desired_bytes: int, available_bytes: int
    ) -> None:
        super().__init__(
            "Not enough available disk space for the target mount points %s. Needed %d bytes but there is only %d available."
            % (", ".join(mount_targets), desired_bytes, available_bytes)
        )


@contextmanager
def wdl_error_reporter(
    task: str, exit: bool = False, log: Callable[[str], None] = logger.critical
) -> Generator[None]:
    """
    Run code in a context where WDL errors will be reported with pretty formatting.
    """

    try:
        yield
    except (
        WDL.Error.EvalError,
        WDL.Error.SyntaxError,
        WDL.Error.ImportError,
        WDL.Error.ValidationError,
        WDL.Error.MultipleValidationErrors,
        WDL.Error.InputError,
        DownloadFailed,
        FileNotFoundError,
        InsufficientSystemResources,
        LocatorException,
        InvalidImportExportUrlException,
        UnimplementedURLException,
        JobTooBigError,
        InsufficientMountDiskSpace,
    ) as e:
        logger.exception(e)
        # Don't expose tracebacks to the user for exceptions that may be expected
        log("Could not " + task + " because:")

        # These are the errors that MiniWDL's parser can raise and its reporter
        # can report (plus some extras). See
        # https://github.com/chanzuckerberg/miniwdl/blob/a780b1bf2db61f18de37616068968b2bb4c2d21c/WDL/CLI.py#L91-L97.
        #
        # We are going to use MiniWDL's pretty printer to print them.
        # Make the MiniWDL stuff on stderr loud so people see it
        sys.stderr.write("\n" + "🚨" * 3 + "\n")
        print_error(e)
        sys.stderr.write("🚨" * 3 + "\n\n")
        if exit:
            # Stop right now
            sys.exit(1)
        else:
            # Reraise the exception to stop
            raise


F = TypeVar("F", bound=Callable[..., Any])


def report_wdl_errors(
    task: str, exit: bool = False, log: Callable[[str], None] = logger.critical
) -> Callable[[F], F]:
    """
    Create a decorator to report WDL errors with the given task message.

    Decorator can then be applied to a function, and if a WDL error happens it
    will say that it could not {task}.
    """

    def decorator(decoratee: F) -> F:
        """
        Decorate a function with WDL error reporting.
        """

        def decorated(*args: Any, **kwargs: Any) -> Any:
            """
            Run the decoratee and handle WDL errors.
            """
            with wdl_error_reporter(task, exit=exit, log=log):
                return decoratee(*args, **kwargs)

        return cast(F, decorated)

    return decorator


async def toil_read_source(
    uri: str, path: list[str], importer: WDL.Tree.Document | None
) -> ReadSourceResult:
    """
    Implementation of a MiniWDL read_source function that can use any
    filename or URL supported by Toil.

    Needs to be async because MiniWDL will await its result.
    """

    # We track our own failures for debugging
    tried = []

    for candidate_uri in potential_absolute_uris(
        uri, path, importer=importer.pos.abspath if importer else None
    ):
        # For each place to try in order
        destination_buffer = io.BytesIO()
        logger.debug("Fetching %s", candidate_uri)
        tried.append(candidate_uri)
        try:
            # TODO: this is probably sync work that would be better as async work here
            URLAccess.read_from_url(candidate_uri, destination_buffer)
        except Exception as e:
            if isinstance(e, SyntaxError) or isinstance(e, NameError):
                # These are probably actual problems with the code and not
                # failures in reading the URL.
                raise
            # TODO: we need to assume in general that an error is just a
            # not-found, because the exceptions thrown by read_from_url()
            # implementations are not specified.
            logger.debug(
                "Tried to fetch %s from %s but got %s: %s",
                uri,
                candidate_uri,
                type(e),
                e,
            )
            continue
        # If we get here, we got it probably.
        try:
            string_data = destination_buffer.getvalue().decode("utf-8")
        except UnicodeDecodeError:
            # But if it isn't actually unicode text, pretend it doesn't exist.
            logger.warning("Data at %s is not text; skipping!", candidate_uri)
            continue

        # Return our result and its URI. TODO: Should we de-URI files?
        return ReadSourceResult(string_data, candidate_uri)

    # If we get here we could not find it anywhere. Do exactly what MiniWDL
    # does:
    # https://github.com/chanzuckerberg/miniwdl/blob/e3e8ef74e80fbe59f137b0ad40b354957915c345/WDL/Tree.py#L1493
    # TODO: Make a more informative message?
    logger.error("Could not find %s at any of: %s", uri, tried)
    raise FileNotFoundError(errno.ENOENT, os.strerror(errno.ENOENT), uri)


def virtualized_equal(value1: WDL.Value.Base, value2: WDL.Value.Base) -> bool:
    """
    Check if two WDL values are equal when taking into account file virtualization.

    Treats virtualized and non-virtualized Files and Directories referring to
    the same underlying thing as equal.

    :param value1: WDL value
    :param value2: WDL value
    :return: Whether the two values are equal with file and directory
        virtualization accounted for
    """

    def f(inode: AnyINode) -> AnyINode:
        return set_inode_value(inode, get_inode_virtualized_value(inode) or inode.value)

    return map_over_typed_inodes_in_value(value1, f) == map_over_typed_inodes_in_value(
        value2, f
    )


# Bindings have a long type name
WDLBindings = WDL.Env.Bindings[WDL.Value.Base]


def combine_bindings(all_bindings: Sequence[WDLBindings]) -> WDLBindings:
    """
    Combine variable bindings from multiple predecessor tasks into one set for
    the current task.
    """

    # We can't just use WDL.Env.merge, because if a value is shadowed in a
    # binding, WDL.Env.merge can resurrect it to haunt us and become the
    # winning value in the merge result. See
    # <https://github.com/chanzuckerberg/miniwdl/issues/637>
    #
    # It also just strings the resolution chains of all the bindings together,
    # which is a bad plan if we aren't careful to avoid shadowing most of the
    # time. Whereas we actually routinely merge bindings of the whole current
    # environment together to propagate one or zero new values.
    #
    # So we do the merge manually.

    if len(all_bindings) == 0:
        # Combine nothing
        return WDL.Env.Bindings()
    else:
        # Sort, largest first
        all_bindings = sorted(all_bindings, key=lambda x: -len(x))

        merged = all_bindings[0]
        for bindings in all_bindings[1:]:
            for binding in bindings:
                if binding.name in merged:
                    # This is a duplicate
                    existing_value = merged[binding.name]
                    if not virtualized_equal(existing_value, binding.value):
                        raise RuntimeError(
                            "Conflicting bindings for %s with values %s and %s",
                            binding.name,
                            existing_value,
                            binding.value,
                        )
                    else:
                        logger.debug("Drop duplicate binding for %s", binding.name)
                else:
                    merged = merged.bind(binding.name, binding.value, binding.info)

    return merged


# TODO: Develop a Protocol that can match the logging function type more closely
def log_bindings(
    log_function: Callable[..., None],
    message: str,
    all_bindings: Sequence[Promised[WDLBindings]],
) -> None:
    """
    Log bindings to the console, even if some are still promises.

    :param log_function: Function (like logger.info) to call to log data
    :param message: Message to log before the bindings
    :param all_bindings: A list of bindings or promises for bindings, to log
    """
    log_function(message)
    for bindings in all_bindings:
        if isinstance(bindings, WDL.Env.Bindings):
            for binding in bindings:
                log_function("%s = %s", binding.name, binding.value)
                if is_inode(binding.value):
                    # For a file or directory, log all the attributes
                    virtualized_location = get_inode_virtualized_value(binding.value)
                    if virtualized_location is not None:
                        log_function("\tVirtualized as %s", virtualized_location)
                    shared_location = get_shared_fs_path(binding.value)
                    if shared_location is not None:
                        log_function("\tCached as %s", shared_location)
                    if get_inode_nonexistent(binding.value):
                        log_function("\tNONEXISTENT!")
        elif isinstance(bindings, Promise):
            log_function("<Unfulfilled promise for bindings>")


def get_supertype(types: Sequence[WDL.Type.Base]) -> WDL.Type.Base:
    """
    Get the supertype that can hold values of all the given types.
    """
    supertype = None
    optional = False
    for typ in types:
        if isinstance(typ, WDL.Type.Any):
            # ignore an Any type, as we represent a bottom type as Any. See https://miniwdl.readthedocs.io/en/latest/WDL.html#WDL.Type.Any
            # and https://github.com/openwdl/wdl/blob/e43e042104b728df1f1ad6e6145945d2b32331a6/SPEC.md?plain=1#L1484
            optional = optional or typ.optional
        elif supertype is None:
            supertype = typ
            optional = optional or typ.optional
        else:
            # We have conflicting types
            raise RuntimeError(
                f"Cannot generate a supertype from conflicting types: {types}"
            )
    if supertype is None:
        return WDL.Type.Any(null=optional)  # optional flag isn't used in Any
    return supertype.copy(optional=optional)


def for_each_node(root: WDL.Tree.WorkflowNode) -> Iterator[WDL.Tree.WorkflowNode]:
    """
    Iterate over all WDL workflow nodes in the given node, including inputs,
    internal nodes of conditionals and scatters, and gather nodes.
    """

    yield root
    for child_node in root.children:
        if isinstance(child_node, WDL.Tree.WorkflowNode):
            yield from for_each_node(child_node)


def recursive_dependencies(root: WDL.Tree.WorkflowNode) -> set[str]:
    """
    Get the combined workflow_node_dependencies of root and everything under
    it, which are not on anything in that subtree.

    Useful because section nodes can have internal nodes with dependencies not
    reflected in those of the section node itself.
    """

    # What are all dependencies?
    needed: set[str] = set()
    # And what dependencies are provided internally?
    provided: set[str] = set()

    for node in for_each_node(root):
        # Record everything each node needs
        needed |= node.workflow_node_dependencies
        # And the ID it makes
        provided.add(node.workflow_node_id)

    # And produce the diff
    return needed - provided


def parse_disks(
    spec: str, disks_spec: list[WDL.Value.String] | str
) -> tuple[str | None, float, str]:
    """
    Parse a WDL disk spec into a disk mount specification.
    :param spec: Disks spec to parse
    :param disks_spec: All disks spec as specified in the WDL file. Only used for better error messages.
    :return: Specified mount point (None if omitted or local-disk), number of units, size of unit (ex GB)
    """
    # Split up each spec as space-separated. We assume no fields
    # are empty, and we want to allow people to use spaces after
    # their commas when separating the list, like in Cromwell's
    # examples, so we strip whitespace.
    spec_parts = spec.strip().split(" ")

    # First check that this is a format we support. Both the WDL spec and Cromwell allow a max 3-piece specification
    # So if there are more than 3 pieces, raise an error
    if len(spec_parts) > 3:
        raise RuntimeError(
            f"Could not parse disks = {disks_spec} because {spec_parts} contains more than 3 parts"
        )
    part_size = None
    # default to GiB as per spec
    part_suffix: str = "GiB"  # The WDL spec's default is 1 GiB
    # default to the execution directory
    specified_mount_point = None
    # first get the size, since units should always be some nonnumerical string, get the last numerical value
    for i, part in reversed(list(enumerate(spec_parts))):
        if part.replace(".", "", 1).isdigit():
            part_size = int(float(part))
            spec_parts.pop(i)
            break
    # unit specification is only allowed to be at the end
    if len(spec_parts) > 0:
        unit_spec = spec_parts[-1]
        if part_suffix == "LOCAL":
            # TODO: Cromwell rounds LOCAL disks up to the nearest 375 GB. I
            # can't imagine that ever being standardized; just leave it
            # alone so that the workflow doesn't rely on this weird and
            # likely-to-change Cromwell detail.
            logger.warning(
                "Not rounding LOCAL disk to the nearest 375 GB; workflow execution will differ from Cromwell!"
            )
        elif unit_spec in ("HDD", "SSD"):
            # For cromwell compatibility, assume this means GB in units
            # We don't actually differentiate between HDD and SSD
            part_suffix = "GB"
        if unit_spec.lower() in VALID_PREFIXES:
            part_suffix = spec_parts[-1]
            spec_parts.pop(-1)
        #  The last remaining element, if it exists, is the mount point
    if len(spec_parts) > 0:
        specified_mount_point = spec_parts[0]

    if specified_mount_point == "local-disk":
        # Don't mount local-disk. This isn't in the spec, but is carried over from cromwell
        # When the mount point is omitted, default to the task's execution directory, which None will represent
        specified_mount_point = None

    if part_size is None:
        # Disk spec did not include a size
        raise ValueError(
            f"Could not parse disks = {disks_spec} because {spec} does not specify a disk size"
        )

    return specified_mount_point, part_size, part_suffix


def pack_toil_uri(
    file_id: FileID, task_path: str, parent: str, file_basename: str
) -> str:
    """
    Encode a Toil file ID and metadata about who wrote it as a URI.

    The URI will start with the scheme in TOIL_URI_SCHEME.

    :param parent: bare path or URI to the parent of the file. Only one unique
        value may be used for a given parent location. Must be the same as the
        name parameter of :meth:`toil.lib.directory.encode_directory`. May be
        absolute or relative, but to avoid collisions should only be relative
        for worker temp storage.
    """

    # We urlencode everything, including any slashes. We need to use a slash to
    # set off the actual filename, so the WDL standard library basename
    # function works correctly.
    return TOIL_URI_SCHEME + "/".join(
        [
            quote(file_id.pack(), safe=""),
            quote(task_path, safe=""),
            quote(parent, safe=""),
            quote(file_basename, safe=""),
        ]
    )


def unpack_toil_uri(toil_uri: str) -> tuple[FileID, str, str, str]:
    """
    Unpack a URI made by make_toil_uri.

    :returns: the FileID, source task, source parent path or URI, and basename.
    """

    # Split out scheme and rest of URL
    parts = toil_uri.split(":")
    if len(parts) != 2:
        raise ValueError(f"Wrong number of colons in URI: {toil_uri}")
    if parts[0] + ":" != TOIL_URI_SCHEME:
        raise ValueError(
            f"URI doesn't start with {TOIL_URI_SCHEME} and should: {toil_uri}"
        )
    # Split encoded file ID from filename
    parts = parts[1].split("/")
    if len(parts) != 4:
        raise ValueError(f"Wrong number of path segments in URI: {toil_uri}")
    file_id = FileID.unpack(unquote(parts[0]))
    task_path = unquote(parts[1])
    parent_dir = unquote(parts[2])
    file_basename = unquote(parts[3])

    return file_id, task_path, parent_dir, file_basename


###
# Caching machinery and file accessors
###

# TODO: Move to new file?

# We store the shared FS path in an attribute on the WDL File.
SHARED_PATH_ATTR = "_shared_fs_path"


def clone_metadata(old_inode: AnyINode, new_inode: AnyINode) -> None:
    """
    Copy all Toil metadata from one WDL File/Directory to another.
    """
    for attribute in ["virtualized_value", "nonexistent", SHARED_PATH_ATTR]:
        if hasattr(old_inode, attribute):
            setattr(new_inode, attribute, getattr(old_inode, attribute))


def make_inode(
    example_inode: AnyINode, value: str, expr: WDL.Expr.Base | None
) -> AnyINode:
    """
    Make a new File or Directory of the same type as the example with the given arguments.

    We use this because MyPy can't tell that type(a)(args) has the same type as
    a when a is typed with a TypeVar.
    """

    return type(example_inode)(value, expr)


def set_inode_value(inode: AnyINode, new_value: str) -> AnyINode:
    """
    Return a copy of a WDL File/Directory with the value changed.

    Preserves all Toil metadata.
    """

    new_inode = make_inode(inode, new_value, inode.expr)
    clone_metadata(inode, new_inode)
    return new_inode


def set_inode_nonexistent(inode: AnyINode, nonexistent: bool) -> AnyINode:
    """
    Return a copy of a WDL File/Directory with the nonexistent flag changed.

    Preserves all Toil metadata.
    """
    new_inode = make_inode(inode, inode.value, inode.expr)
    clone_metadata(inode, new_inode)
    setattr(new_inode, "nonexistent", nonexistent)
    return new_inode


def get_inode_nonexistent(inode: WDLINode) -> bool:
    """
    Return the nonexistent flag for a File/Directory.
    """
    return cast(bool, getattr(inode, "nonexistent", False))


def set_inode_virtualized_value(inode: AnyINode, virtualized_value: str) -> AnyINode:
    """
    Return a copy of a WDL File/Directory with the virtualized_value attribute set.

    Preserves all Toil metadata.
    """
    new_inode = make_inode(inode, inode.value, inode.expr)
    clone_metadata(inode, new_inode)
    setattr(new_inode, "virtualized_value", virtualized_value)
    return new_inode


def get_inode_virtualized_value(inode: WDLINode) -> str | None:
    """
    Get the virtualized storage location for a File/Directory.
    """
    return cast(Optional[str], getattr(inode, "virtualized_value", None))


def get_shared_fs_path(inode: WDLINode) -> str | None:
    """
    If a File/Directory has a shared filesystem path, get that path.

    This will be the path the File was initially imported from, or the path that it has in the call cache.
    """
    if hasattr(inode, SHARED_PATH_ATTR):
        result = cast(str, getattr(inode, SHARED_PATH_ATTR))
        assert not result.startswith(
            "file://"
        ), f"Found URI shared FS path of {result} on {inode}"
        return result
    return None


def set_shared_fs_path(inode: AnyINode, path: str) -> AnyINode:
    """
    Return a copy of the given File/Directory with a shared filesystem path.

    This should be the path it was initially imported from, or the path that it has in the call cache.
    """
    # We should not have URLs here, only real paths.
    assert not path.startswith(
        "file://"
    ), f"Cannot assign URI shared FS path of {path} to {inode}"
    new_inode = make_inode(inode, inode.value, inode.expr)
    clone_metadata(inode, new_inode)
    setattr(new_inode, SHARED_PATH_ATTR, path)
    return new_inode


def view_shared_fs_paths(
    bindings: WDLBindings,
) -> WDLBindings:
    """
    Given WDL bindings, return a copy where all files have their shared filesystem paths as their values.
    """

    def path_to_use(inode: AnyINode) -> AnyINode:
        """
        Return a File at the shared FS path if we have one, or the original File otherwise.
        """
        shared_path = get_shared_fs_path(inode)
        result_path = shared_path or inode.value
        assert not result_path.startswith(
            "file://"
        ), f"Found file URI {result_path} instead of a path for {inode}"
        return set_inode_value(inode, result_path)

    return map_over_inodes_in_bindings(bindings, path_to_use)


def poll_execution_cache(
    node: WDL.Tree.Workflow | WDL.Tree.Task, bindings: WDLBindings
) -> tuple[WDLBindings | None, str]:
    """
    Return the cached result of calling this workflow or task, and its key.

    Returns None and the key if the cache has no result for us.

    Deals in un-namespaced bindings. Hint overrides don't affect the key.
    """
    bindings = WDL.runtime.task._without_hint_overrides(node.available_inputs, bindings)
    # View the inputs as shared FS files.
    transformed_bindings = view_shared_fs_paths(bindings)
    log_bindings(logger.debug, "Digesting input bindings:", [transformed_bindings])
    input_digest = WDL.Value.digest_env(transformed_bindings)
    cache_key = f"{node.name}/{node.digest}/{input_digest}"
    miniwdl_logger = logging.getLogger("MiniWDL")
    # TODO: Ship config from leader? It might not see the right environment.
    miniwdl_config = WDL.runtime.config.Loader(miniwdl_logger)
    miniwdl_cache = WDL.runtime.cache.new(miniwdl_config, miniwdl_logger)
    cached_result: WDLBindings | None = miniwdl_cache.get(
        cache_key, transformed_bindings, node.effective_outputs
    )
    if cached_result is not None:
        logger.info("Found call in cache")
        return cached_result, cache_key
    else:
        logger.debug("No cache hit for %s", cache_key)
        return None, cache_key


def fill_execution_cache(
    cache_key: str,
    output_bindings: WDLBindings,
    file_store: AbstractFileStore,
    wdl_options: WDLContext,
    input_bindings: WDLBindings,
    miniwdl_logger: logging.Logger | None = None,
    miniwdl_config: WDL.runtime.config.Loader | None = None,
) -> WDLBindings:
    """
    Cache the result of calling a workflow or task.

    Deals in un-namespaced bindings.

    :returns: possibly modified bindings to continue on with, that may
        reference the cache.
    """

    if miniwdl_logger is None:
        miniwdl_logger = logging.getLogger("MiniWDL")
    if miniwdl_config is None:
        miniwdl_config = WDL.runtime.config.Loader(miniwdl_logger)

    miniwdl_cache = WDL.runtime.cache.new(miniwdl_config, miniwdl_logger)
    if not miniwdl_cache._cfg["call_cache"].get_bool("put"):
        # Do nothing since the cache does not want new entries.
        # TODO: Get MiniWDL to expose this.
        return output_bindings

    # Set up deduplication just for these outputs.
    devirtualized_to_virtualized: dict[str, str] = dict()
    virtualized_to_devirtualized: dict[str, str] = dict()
    # TODO: if a URL is passed through multiple tasks it will be saved multiple times. Also save on input???

    # Determine where we will save our cached versions of files.
    #
    # We can't use just one directory for the task ever because if multiple
    # jobs are running the same task at the same time we don't have a good way
    # for them to clobber each others' output atomically.
    #
    # In that case we just pout up with useless/unreferenced files in the
    # cache.
    output_directory = os.path.join(
        miniwdl_cache._call_cache_dir, cache_key, str(uuid.uuid4())
    )

    # Adjust all files and directories in the output bindings to have shared FS
    # paths outside the job store.
    def assign_shared_fs_path(inode: AnyINode) -> AnyINode:
        """
        Assign a File/Directory a shared FS path outside the jobstore.

        Returns a modified copy of the WDL File/Directory.
        """

        if get_shared_fs_path(inode) is None:
            # We need all the incoming paths that aren't cache paths to have
            # virtualized paths, or devirtualizing them to export them will not
            # work.
            #
            # This ought to be the case because we just virtualized
            # them all for transport out of the machine.
            virtualized = get_inode_virtualized_value(inode)
            if virtualized is None:
                # TODO: If we're passing things around by URL reference and
                # some of them are file: is this actually allowed?
                raise RuntimeError(f"{inode} caught escaping from task unvirtualized")

            # We need to save this somewhere.
            # This needs to exist before we can export to it. And now we know
            # we will export something, so make sure it exists.
            os.makedirs(output_directory, exist_ok=True)

            # Devirtualize the virtualized path to save the data
            exported_path = ToilWDLStdLibBase.devirtualize_to(
                virtualized,
                output_directory,
                file_store,
                wdl_options,
                devirtualized_to_virtualized,
                virtualized_to_devirtualized,
                export=True,
            )

            # Remember where it went
            inode = set_shared_fs_path(inode, exported_path)

        return inode

    output_bindings = map_over_inodes_in_bindings(
        output_bindings, assign_shared_fs_path
    )

    # Save the bindings to the cache, representing all files with their shared filesystem paths.
    miniwdl_cache.put(
        cache_key,
        view_shared_fs_paths(output_bindings),
        inputs=view_shared_fs_paths(input_bindings),
        add_paths=WDL.runtime.cache.CallCacheAddPaths(),
    )
    logger.debug("Saved result to cache under %s", cache_key)

    # Keep using the transformed bindings so that later tasks use
    # the cached files in their input digests.
    return output_bindings


def choose_human_readable_directory(
    root_dir: str,
    source_task_path: str,
    parent: str,
) -> str:
    """
    Select a good directory to save files from a task and source directory in.

    The directories involved may not exist.

    :param root_dir: Directory that the path will be under
    :param source_task_path: The dotted WDL name of whatever generated the
        file. We assume this is an acceptable filename component.
    :param parent: Directory path or parent URI that the file came from. If a
        path, may be either absolute (on the worker or leader filesystem) or
        relative.
    """

    logger.debug(
        "Pick location for parent %s source %s root %s",
        parent,
        source_task_path,
        root_dir,
    )

    if is_file_url(parent):
        # Convert files back to paths.
        parent = unquote(urlsplit(parent).path)

    if is_any_url(parent):
        # Parent might contain exciting things like "/../" or "///". The spec
        # says the parent is everything up to the last / so we just encode the
        # URL. We also make sure we can't collide with a task or workflow name.
        parent_component = os.path.join("@url", quote(parent, safe=""))

        # Don't include task name because it's from a URL and invariant across
        # tasks.
        result = os.path.join(root_dir, parent_component)
        logger.debug("Picked URL-based path %s", result)
        return result

    # Otherwise, this is a path.

    if parent.startswith("/"):
        # Absolute source paths need to be stashed somewhere separate from
        # relative ones, so we adjust the task part of the path to avoid
        # another layer of directory hierarchy.
        parent_component = parent.lstrip("/")
        source_component = source_task_path + "@root"
    else:
        # Relative source paths need to be kept out of the absolute ones.
        parent_component = parent
        source_component = source_task_path

    result = os.path.join(root_dir, source_task_path, parent_component)
    logger.debug("Picked path %s", result)
    return result


def evaluate_decls_to_bindings(
    decls: list[WDL.Tree.Decl],
    all_bindings: WDLBindings,
    standard_library: ToilWDLStdLibBase,
    include_previous: bool = False,
    drop_missing_files: bool = False,
    expressions_are_defaults: bool = False,
) -> WDLBindings:
    """
    Evaluate decls with a given bindings environment and standard library.

    Creates a new bindings object that only contains the bindings from the given decls.
    Guarantees that each decl in `decls` can access the variables defined by the previous ones.

    :param all_bindings: Environment to use when evaluating decls
    :param decls: Decls to evaluate
    :param standard_library: Standard library
    :param include_previous: Whether to include the existing environment in the
        new returned environment. This will be false for outputs where only
        defined decls should be included
    :param drop_missing_files: Whether to coerce nonexistent files to null. The
        coerced elements will be checked that the transformation is valid.
        Currently should only be enabled in output sections, see
        https://github.com/openwdl/wdl/issues/673#issuecomment-2248828116.
    :param expressions_are_defaults: If True, value expressions in decls are
        treated as default values, and there may be existing values in the
        incoming environment that take precedence. If False, each decl is taken
        to be a fresh definition, and expressions are always evaluated and
        used.
    :return: New bindings object
    """
    # all_bindings contains current bindings + previous all_bindings
    # bindings only contains the decl bindings themselves so that bindings from other sections prior aren't included
    bindings: WDLBindings = WDL.Env.Bindings()
    for each_decl in decls:
        if expressions_are_defaults:
            output_value = evaluate_defaultable_decl(
                each_decl, all_bindings, standard_library
            )
        else:
            output_value = evaluate_decl(each_decl, all_bindings, standard_library)
        if drop_missing_files:
            dropped_output_value = map_over_typed_inodes_in_value(
                output_value, missing_inode_dropper(standard_library)
            )
            # Typecheck that the new binding value with dropped files is valid for the declaration's type
            # If a dropped file exists where the type is not optional File?, raise FileNotFoundError
            # Ideally, map_over_typed_inodes_in_value should do this check, but that will require retooling the map functions
            # to carry through WDL types as well; currently miniwdl's WDL value has a type which we use, but that does not carry the optional flag through
            ensure_null_inodes_are_nullable(
                dropped_output_value, output_value, each_decl.type
            )
            output_value = dropped_output_value
        all_bindings = all_bindings.bind(each_decl.name, output_value)
        bindings = bindings.bind(each_decl.name, output_value)
    return all_bindings if include_previous else bindings


class NonDownloadingSize(WDL.StdLib._Size):
    """
    WDL size() implementation that avoids downloading files.

    MiniWDL's default size() implementation downloads the whole file to get its
    size. We want to be able to get file sizes from code running on the leader,
    where there may not be space to download the whole file. So we override the
    fancy class that implements it so that we can handle sizes for FileIDs
    using the FileID's stored size info.
    """

    # TODO: For WDL 1.2, this needs to handle directories and also recursively
    # finding files and directories inside container values.

    def _call_eager(
        self, expr: WDL.Expr.Apply, arguments: list[WDL.Value.Base]
    ) -> WDL.Value.Base:
        """
        Replacement evaluation implementation that avoids downloads.
        """

        # Get all the URIs of files that actually are set.
        file_objects: list[WDL.Value.File] = [
            f
            for f in arguments[0]
            .coerce(WDL.Type.Array(WDL.Type.File(optional=True)))
            .value
            if not isinstance(f, WDL.Value.Null)
        ]

        total_size = 0.0
        for file in file_objects:
            # Sum up the sizes of all the files, if any.
            uri = get_inode_virtualized_value(file) or file.value
            if is_remote_url(uri):
                if uri.startswith(TOIL_URI_SCHEME):
                    # This is a Toil File ID we encoded; we have the size
                    # available.
                    file_id = unpack_toil_uri(uri)[0]
                    # Use the encoded size
                    total_size += file_id.size
                else:
                    # This is some other kind of remote file.
                    # We need to get its size from the URI.
                    item_size = URLAccess.get_size(uri)
                    if item_size is None:
                        # User asked for the size and we can't figure it out efficiently, so bail out.
                        raise RuntimeError(f"Attempt to check the size of {uri} failed")
                    total_size += item_size
            else:
                # This is actually a file we can use locally.
                local_path = self.stdlib._devirtualize_filename(uri)
                total_size += os.path.getsize(local_path)

        if len(arguments) > 1:
            # Need to convert units. See
            # <https://github.com/chanzuckerberg/miniwdl/blob/498dc98d08e3ea3055b34b5bec408ae51dae0f0f/WDL/StdLib.py#L735-L740>
            unit_name: str = arguments[1].coerce(WDL.Type.String()).value
            if unit_name not in byte_size_units:
                raise WDL.Error.EvalError(expr, "size(): invalid unit " + unit_name)
            # Divide down to the right unit
            total_size /= float(byte_size_units[unit_name])

        # Return the result as a WDL float value
        return WDL.Value.Float(total_size)


def extract_inode_values(environment: WDLBindings) -> list[str]:
    """
    Get a list of all File or Directory object values in the given bindings.
    """
    values = list()

    def add_value(inode: AnyINode) -> AnyINode:
        values.append(inode.value)
        return inode

    map_over_inodes_in_bindings(environment, add_value)
    return values


def extract_inode_virtualized_values(environment: WDLBindings) -> list[str]:
    """
    Get a list of all File/Directory object virtualized values in the bindings.

    If a value hasn't been virtualized, it won't contribute to the list.
    """
    values = list()

    def add_value(inode: AnyINode) -> AnyINode:
        value = get_inode_virtualized_value(inode)
        if value is not None:
            values.append(value)
        return inode

    map_over_inodes_in_bindings(environment, add_value)
    return values


def extract_toil_file_uris(environment: WDLBindings) -> Iterable[str]:
    """
    Get the toilfile: URIs in the given bindings.

    Looks at for all Files in the given bindings, and all files inside
    Directories in the given bindings.
    """

    for stored_uri in extract_inode_virtualized_values(environment):
        if is_toil_file_url(stored_uri):
            # It's actually a file
            yield stored_uri
        elif is_toil_dir_url(stored_uri):
            # It's a directory and may have file children.
            for _, child_uri in directory_items(stored_uri):
                if child_uri is not None and is_toil_file_url(child_uri):
                    # This is a Toil file within a Directory.
                    yield child_uri


def virtualize_inodes_in_bindings(
    environment: WDLBindings,
    file_to_id: dict[str, FileID],
    file_to_metadata: dict[str, FileMetadata],
    task_path: str,
) -> WDLBindings:
    """
    Fill in the virtualized_value fields for File/Directory objects.

    :param environment: Bindings to evaluate on. Will not be modified.
    :param file_to_id: Maps from imported URI to Toil FileID with the data.
    :param file_to_metadata: Maps from WDL-level file value to metadata about
        the file, including URI that would have been imported.
    :return: new bindings object with the annotated File objects in it.
    """

    def virtualize_inode(inode: AnyINode) -> AnyINode:
        """
        Produce a WDL File with the virtualized_value set to the Toil URI for
        the already-imported data, but the same value.
        """

        if isinstance(inode, WDL.Value.Directory):
            # TODO: Implement directory virtualization here!
            raise NotImplementedError

        candidate_uri = file_to_metadata[inode.value].source
        file_id = file_to_id[candidate_uri]

        # Work out what the basename for the inode was
        file_basename = os.path.basename(urlsplit(candidate_uri).path)

        if file_basename == "":
            # We can't have files with no basename because we need to
            # download them at that basename later.
            raise RuntimeError(
                f"File {candidate_uri} has no basename and so cannot be a WDL File"
            )

        toil_uri = pack_toil_uri(
            file_id,
            task_path,
            file_to_metadata[inode.value].parent_dir,
            file_basename,
        )

        # Don't mutate the original file object
        return set_inode_virtualized_value(inode, toil_uri)

    return map_over_inodes_in_bindings(environment, virtualize_inode)


def convert_remote_files(
    environment: WDLBindings,
    file_source: AbstractJobStore,
    task_path: str,
    search_paths: list[str] | None = None,
    import_remote_files: bool = True,
    execution_dir: str | None = None,
) -> WDLBindings:
    """
    Resolve relative-URI files in the given environment and import all files.

    Returns an environment where each File's value is set to the URI it was
    found at, its virtualized value is set to what it was loaded into the
    filestore as (if applicable), and its shared filesystem path is set if it
    came from the local filesystem.

    :param environment: Bindings to evaluate on
    :param file_source: Context to search for files with
    :param task_path: Dotted WDL name of the user-level code doing the
        importing (probably the workflow name).
    :param search_paths: If set, try resolving input location relative to the URLs or
        directories in this list.
    :param import_remote_files: If set, import files from remote locations. Else leave them as URI references.
    """
    path_to_id: dict[str, uuid.UUID] = {}

    @memoize
    def import_filename(filename: str) -> tuple[str | None, str | None]:
        """
        Given a relative URI that a file comes from, poll the possible absolute
        URIs that that could mean until one is found. If one is found, returns
        the found absolute URI and the imported Toil URI.

        Memoized, so the same filename is only searched and imported once. If
        two relative URIs somehow manage to point to the same absolute URI, it
        will be imported multiple times.

        :param filename: Filename to import
        :return: Tuple of the uri the file was found at and the virtualized import
        """
        # Search through any input search paths passed in and download it if found
        tried = []
        for candidate_uri in potential_absolute_uris(
            filename,
            search_paths if search_paths is not None else [],
            execution_dir=execution_dir,
        ):
            tried.append(candidate_uri)
            try:
                # Try polling existence first.
                polled_existence = URLAccess.url_exists(candidate_uri)
                if polled_existence is False:
                    # Known not to exist
                    logger.debug("URL does not exist: %s", candidate_uri)
                    continue
                if not import_remote_files and is_remote_url(candidate_uri):
                    # Use remote URIs in place. But we need to find the one that exists.
                    if not polled_existence:
                        # Not known to exist, and we're doing a reference.
                        logger.debug("URL does not exist: %s", candidate_uri)
                        continue

                    # Now we know this exists, so pass it through
                    logger.debug("URL found: %s", candidate_uri)
                    return candidate_uri, None
                else:
                    # Actually import (or at least try to)
                    imported = file_source.import_file(candidate_uri)
                    # It might raise, or return None
                    logger.debug("Imported URL %s as %s", candidate_uri, imported)
            except UnimplementedURLException as e:
                # We can't find anything that can even support this URL scheme.
                # Report to the user, they are probably missing an extra.
                logger.critical("Error: " + str(e))
                raise
            except HTTPError as e:
                # Something went wrong looking for it there.
                logger.warning(
                    "Checked URL %s but got HTTP status %s", candidate_uri, e.code
                )
                # Try the next location.
                continue
            except FileNotFoundError:
                # Wasn't found there
                logger.debug("URL does not exist: %s", candidate_uri)
                continue
            except Exception:
                # Something went wrong besides the file not being found. Maybe
                # we have no auth.
                logger.error(
                    "Something went wrong when testing for existence of %s",
                    candidate_uri,
                )
                raise

            if imported is None:
                # Wasn't found there
                # Mostly to satisfy mypy
                logger.debug("URL did not import: %s", candidate_uri)
                continue

            # Work out what the basename for the file was
            file_basename = os.path.basename(urlsplit(candidate_uri).path)

            if file_basename == "":
                # We can't have files with no basename because we need to
                # download them at that basename later.
                raise RuntimeError(
                    f"File {candidate_uri} has no basename and so cannot be a WDL File"
                )

            # Was actually found
            if is_any_url(candidate_uri):
                # Might be a file URI or other URI.
                # We need to make sure file URIs and local paths that point to
                # the same place are treated the same.
                parsed = urlsplit(candidate_uri)
                if parsed.scheme == "file":
                    # This is a local file URI. Convert to a path for source directory tracking.
                    parent_dir = os.path.dirname(unquote(parsed.path))
                else:
                    # This is some other URL. Get the URL to the parent directory and use that.
                    parent_dir = urljoin(candidate_uri, ".")
            else:
                # Must be a local path
                parent_dir = os.path.dirname(candidate_uri)

            toil_uri = pack_toil_uri(imported, task_path, parent_dir, file_basename)

            logger.info("Converting input file path %s to %s", filename, candidate_uri)

            return candidate_uri, toil_uri
        # Not found, return None
        logger.warning("Could not find %s at any of: %s", filename, tried)
        return None, None

    def convert_file_to_uri(inode: AnyINode) -> AnyINode:
        """
        Calls import_filename to detect if a potential URI exists and imports it. Will modify the File object value to the new URI and tack on the virtualized file.
        """

        if isinstance(inode, WDL.Value.Directory):
            # TODO: add code to import directories here
            raise NotImplementedError()

        candidate_uri, toil_uri = import_filename(inode.value)

        if candidate_uri is None and toil_uri is None:
            # If we get here we tried all the candidates
            raise RuntimeError(
                f"Could not find {inode.value} at any of: {list(potential_absolute_uris(inode.value, search_paths if search_paths is not None else []))}"
            )
        elif candidate_uri is not None and toil_uri is None:
            # A candidate exists but importing is disabled because import_remote_files is false
            new_inode = set_inode_value(inode, candidate_uri)
        else:
            # Was actually found and imported
            assert candidate_uri is not None
            assert toil_uri is not None
            new_inode = set_inode_virtualized_value(
                set_inode_value(inode, candidate_uri), toil_uri
            )
        if candidate_uri is not None and (
            is_file_url(candidate_uri) or not is_any_url(candidate_uri)
        ):
            # We imported a file:// URI so we have a local path
            assert candidate_uri is not None
            if is_file_url(candidate_uri):
                candidate_path = unquote(urlsplit(candidate_uri).path)
            else:
                candidate_path = candidate_uri
            # Store the local path in the value
            new_inode = set_shared_fs_path(new_inode, candidate_path)
        return new_inode

    return map_over_inodes_in_bindings(environment, convert_file_to_uri)


# Both the WDL code itself **and** the commands that it runs will deal in
# "virtualized" filenames.

# We have to guarantee that "When a WDL author uses a File input in their
# Command Section, the fully qualified, localized path to the file is
# substituted when that declaration is referenced in the command template."

# This has to be true even if the File is the result of a WDL function that is
# run *during* the evaluation of the command string, via a placeholder
# expression evaluation.

# Really there are 3 filename spaces in play: Toil filestore URLs,
# outside-the-container host filenames, and inside-the-container filenames. But
# the MiniWDL machinery only gives us 2 levels to work with: "virtualized"
# (visible to the workflow) and "devirtualized" (openable by this process).

# Also, the workflow can depend on the string contents of the workflow-visible
# names. So we always need to have those hold the original file paths/URLs in
# leader space when we are at workflow scope.

# So we have our own notion of a "virtualized" file path that we hide in an
# attribute on the File values, and our own separate set of virtualizing and
# devirtualizing functions to fill this in or to download the file and put a
# local-node path into the file value (which we confusingly call
# "devirtualizing").

# TODO: De-overload the "virtualized"/"devirtualized" notion.


class ToilWDLStdLibBase(WDL.StdLib.Base):
    """
    Standard library implementation for WDL as run on Toil.
    """

    def __init__(
        self,
        file_store: AbstractFileStore,
        wdl_options: WDLContext,
        share_files_with: ToilWDLStdLibBase | None = None,
    ):
        """
        Set up the standard library.
        :param wdl_options: Options to pass into the standard library to use.
        """
        if share_files_with is not None:
            # Use the existing file writing directory
            write_dir = share_files_with._write_dir
        else:
            # We need a new file writing directory.

            # Where should we be writing files that write_file() makes?
            # This can't be inside the container work dir because the container
            # work dir needs to not exist until MiniWDL makes it.
            write_dir = file_store.localTempDir

        # TODO: Just always be the 1.2 standard library.
        wdl_version = "1.2"

        # Set up miniwdl's implementation (which may be WDL.StdLib.TaskOutputs)
        super().__init__(wdl_version, write_dir)

        # Replace the MiniWDL size() implementation with one that doesn't need
        # to always download the file.
        self.size = NonDownloadingSize(self)

        # Set up _wdl_options
        self._wdl_options: WDLContext = wdl_options

        # Keep the file store around so we can access files.
        self._file_store = file_store

        if share_files_with is None:
            # We get fresh file download/upload state

            # Map forward from virtualized files to absolute devirtualized ones.
            self._virtualized_to_devirtualized: dict[str, str] = {}
            # Allow mapping back from absolute devirtualized files to virtualized
            # paths, to save re-uploads.
            self._devirtualized_to_virtualized: dict[str, str] = {}
        else:
            # Share file download/upload state
            self._virtualized_to_devirtualized = (
                share_files_with._virtualized_to_devirtualized
            )
            self._devirtualized_to_virtualized = (
                share_files_with._devirtualized_to_virtualized
            )

    @property
    def execution_dir(self) -> str:
        return self._wdl_options.get("execution_dir", ".")

    def _resolve_source_relative_path(self, filename: str) -> str:
        """
        Resolve a WDL 1.2 source-relative File/Directory path to an absolute path.
        """
        if os.path.isabs(filename) or is_any_url(filename):
            return filename
        source_dir = self._wdl_options.get("source_dir") or self.execution_dir
        # The later pass over whole bindings handles virtualization.
        return urljoin(source_dir, filename)

    def _coerce_source_relative_path(
        self, value: WDL.Value.Base, desired_type: WDL.Type.Base
    ) -> WDL.Value.Base:
        """
        Coerce a value, resolving source-relative paths in the Files and
        Directories that Toil hasn't already virtualized.
        """
        value = value.coerce(desired_type)

        def rewrite_path(inode: WDL.Value.File | WDL.Value.Directory) -> str:
            filename: str = inode.value
            if (
                get_inode_virtualized_value(inode) is not None
                or get_shared_fs_path(inode) is not None
            ):
                return filename
            if isinstance(inode, WDL.Value.Directory):
                filename = filename.rstrip("/") + "/"
            return self._resolve_source_relative_path(filename)

        return WDL.Value.rewrite_paths(value, rewrite_path).coerce(desired_type)

    @property
    def task_path(self) -> str:
        task_path: str = self._wdl_options["task_path"]
        return task_path

    def get_local_paths(self) -> list[str]:
        """
        Get all the local paths of files devirtualized (or virtualized) through the stdlib.
        """

        return list(self._virtualized_to_devirtualized.values())

    def _read(
        self, parse: Callable[[str], WDL.Value.Base]
    ) -> Callable[[WDL.Value.File], WDL.Value.Base]:
        # To only virtualize on task/function boundaries, rely on the _read function
        # as this is called before every WDL function that takes a file input
        # We want to virtualize before any function call so we can control the caching
        # and to support all Toil supported formats (ex Google buckets)
        # Since we also want to preserve the URL/path *and* store the virtualized URI, use setattr
        # I can't think of another way to do this. I still need to remember the original URL/path,
        # but I need to virtualize as well, so I can't remove one or the other.
        def _f(file: WDL.Value.File) -> WDL.Value.Base:
            if get_inode_virtualized_value(file) is None:
                file = set_inode_virtualized_value(
                    file, self._virtualize_filename(file.value)
                )
            with open(
                self._devirtualize_filename(get_inode_virtualized_value(file))
            ) as infile:
                return parse(infile.read())

        return _f

    def _write(
        self, serialize: Callable[[WDL.Value.Base, IO[bytes]], None]
    ) -> Callable[[WDL.Value.Base], WDL.Value.File]:
        "generate write_* function implementation based on serialize"

        def _f(
            v: WDL.Value.Base,
        ) -> WDL.Value.File:
            os.makedirs(self._write_dir, exist_ok=True)
            with tempfile.NamedTemporaryFile(
                dir=self._write_dir, delete=False
            ) as outfile:
                serialize(v, outfile)
                filename = outfile.name
            chmod_R_plus(filename, file_bits=0o660)
            return WDL.Value.File(filename)

        return _f

    def _devirtualize_file(self, inode: AnyINode) -> AnyINode:
        """
        Extend _devirtualize_file to also work on Directory objects.
        """

        # We track whether files do not exist with the nonexistent flag in
        # order to coerce to Null/error on use
        logger.debug("Devirtualizing %s", inode)
        if get_inode_nonexistent(inode):
            logger.debug("Marked nonexistent so passing it through")
            return inode
        virtualized_filename = get_inode_virtualized_value(inode)
        if virtualized_filename is not None:
            devirtualized_path = self._devirtualize_filename(virtualized_filename)
            inode = set_inode_value(inode, devirtualized_path)
            logger.debug(
                "For virtualized filename %s got devirtualized %s",
                virtualized_filename,
                inode,
            )
        else:
            logger.debug("No virtualized value, so not changing value")
        return inode

    def _resolve_devirtualized_to_uri(self, devirtualized: str) -> str:
        """
        Get a URI pointing to whatever URI or divirtualized file path is provided.

        Handles resolving symlinks using in-container paths if necessary.
        """

        return Toil.normalize_uri(devirtualized, dir_path=self.execution_dir)

    def _virtualize_inode(
        self, inode: AnyINode, enforce_existence: bool = True
    ) -> AnyINode:
        if get_inode_virtualized_value(inode) is not None:
            # Already virtualized
            return inode

        logger.debug("Virtualizing %s", inode)

        try:
            # Let the actual virtualization implementation signal a missing path
            virtualized_filename = self._virtualize_filename(inode.value)
        except FileNotFoundError:
            if enforce_existence:
                raise
            else:
                logger.debug("File appears nonexistent so marking it nonexistent")
                # Mark the inode nonexistent.
                return set_inode_nonexistent(inode, True)

        logger.debug("For %s got virtualized value %s", inode, virtualized_filename)
        marked_inode = set_inode_virtualized_value(inode, virtualized_filename)
        return marked_inode

    @memoize
    def _devirtualize_filename(self, filename: str) -> str:
        """
        'devirtualize' filename passed to a read_* function: return a filename that can be open()ed
        on the local host.
        """
        result = self.devirtualize_to(
            filename,
            self._file_store.localTempDir,
            self._file_store,
            self._wdl_options,
            self._devirtualized_to_virtualized,
            self._virtualized_to_devirtualized,
        )
        return result

    @classmethod
    def _write_uri_to(
        cls,
        filename: str,
        dest_path: str,
        file_source: AbstractFileStore | Toil,
        export: bool | None = None,
        symlink: bool | None = None,
    ) -> None:
        """
        Given a filename/URI, write it to the given dest_path.

        Only handles single files, not directories.

        :param export: Always create exported copies of files rather than views
            that a FileStore might clean up.

        :param symlink: If False, do not allow a symlink. Always use a full
            copy or a hard link. This does *not* prevent FileStore cleanup; see
            export.
        """
        if is_toil_file_url(filename):
            # Deserialize file ID
            # TODO: we already deserialized the metadata in _devirtualize_uri
            file_id = unpack_toil_uri(filename)[0]
            # Get a local path to the file
            if isinstance(file_source, Toil) or export:
                # Read from the Toil context
                file_source.export_file(file_id, dest_path)
                result = dest_path
            elif isinstance(file_source, AbstractFileStore):
                # Read from the file store.
                # File is not allowed to be modified by the task. See
                # <https://github.com/openwdl/wdl/issues/495>.
                # If we're planning to mount the file directly later, we can
                # use a symlink. Otherwise (like if we're mounting a parent
                # directory only) we can't.
                result = file_source.readGlobalFile(
                    file_id,
                    dest_path,
                    mutable=False,
                    symlink=True if symlink is None else symlink,
                )
                if result != dest_path:
                    # We definitely want this to be put where we asked.
                    raise RuntimeError(
                        f"Tried to read file to {dest_path} but it went to {result} instead"
                    )
            else:
                raise RuntimeError(f"Unsupported file source: {file_source}")
        else:
            # Download to a local file with the right name and execute bit.
            # Open it exclusively
            with open(dest_path, "xb") as dest_file:
                # And save to it
                size, executable = URLAccess.read_from_url(filename, dest_file)
                if executable:
                    # Set the execute bit in the file's permissions
                    os.chmod(dest_path, os.stat(dest_path).st_mode | stat.S_IXUSR)

    @classmethod
    def devirtualize_to(
        cls,
        filename: str,
        dest_dir: str,
        file_source: AbstractFileStore | Toil,
        wdl_options: WDLContext,
        devirtualized_to_virtualized: dict[str, str],
        virtualized_to_devirtualized: dict[str, str],
        export: bool | None = None,
    ) -> str:
        """
        Download or export a WDL virtualized filename/URL to the given directory.

        The destination directory must already exist. No other devirtualize_to
        call may be writing to it, including the case of another workflow
        writing the same task to the same place in the call cache at the same
        time.

        Makes sure sibling files stay siblings and files with the same name
        don't clobber each other. Makes sure Files or Directories within
        Directories stay at their proper place in the hierarchy. Called from
        within this class for tasks, and statically at the end of the workflow
        for outputs.

        Returns the local path to the file. If the file is already a local
        path, or if it already has an entry in virtualized_to_devirtualized,
        that path will be reused instead of creating a new copy in dest_dir.

        The input filename could already be devirtualized. In this case, the filename
        should not be added to the cache.

        :param wdl_options: WDL options to carry through.
        :param export: Always create exported copies of files rather than views that a FileStore might clean up.
        """
        if not os.path.isdir(dest_dir):
            # os.mkdir fails saying the directory *being made* caused a
            # FileNotFoundError. So check the dest_dir before trying to make
            # directories under it.
            raise RuntimeError(
                f"Cannot devirtualize {filename} into nonexistent directory {dest_dir}"
            )

        if is_remote_url(filename):
            if filename in virtualized_to_devirtualized:
                # The virtualized file is in the cache, so grab the already devirtualized result
                result = virtualized_to_devirtualized[filename]
                logger.debug(
                    "Found virtualized %s in cache with devirtualized path %s",
                    filename,
                    result,
                )
                return result
            else:
                logger.debug(
                    "Virtualized filename %s is not any of the %s cached items",
                    filename,
                    len(virtualized_to_devirtualized),
                )

            if is_directory_url(filename):
                # This points to a directory, so handle it as a tree.
                # Because WDL identifies URL-based Directories by everything up
                # to the last slash, even in places like S3 where they may have
                # subtrees addressable by other URLs, we need to do the whole
                # download in the context of a base URL and can't recurse back
                # to ourselves.
                logger.debug("Trying to devirtualize from Directory: %s", filename)

                if is_toil_dir_url(filename):
                    # This is a Toil directory URL directory.
                    (
                        base_dir_decoded,
                        remaining_path,
                        _,
                        base_dir_source_uri,
                        source_task,
                    ) = decode_directory(filename)
                    # We always set the directory URI and source task.
                    assert base_dir_source_uri is not None
                    assert source_task is not None

                    contents = get_directory_contents_item(
                        base_dir_decoded, remaining_path
                    )

                    # This is a directory and we have its decoded structure.
                    assert not isinstance(contents, str)

                    # Work out where the root uploaded directory would go
                    dir_basename = os.path.basename(urlsplit(base_dir_source_uri).path)
                    parent_url = urljoin(base_dir_source_uri, ".")
                    parent_path = os.path.join(
                        choose_human_readable_directory(
                            dest_dir, source_task, parent_url
                        ),
                        dir_basename,
                    )

                    # And where this particular subdirectory we're fetching goes
                    dest_path = (
                        os.path.join(parent_path, remaining_path)
                        if remaining_path is not None
                        else parent_path
                    )

                    # contents is already a dict from basename to sub-dict or full URL.
                else:
                    # This is a non-toildir: URL but still a directory to recursively handle.

                    # Parse the URL and extract the basename
                    dir_basename = os.path.basename(urlsplit(filename).path)
                    # Get the URL to the directory this thing came from. Since
                    # the WDL Directory's parent is ID'd by everything up to
                    # the last /, we need to track that parent.
                    parent_url = urljoin(filename, ".")
                    # Turn it into a string we can make a directory for
                    parent_path = os.path.join(dest_dir, quote(parent_url, safe=""))

                    # And work out where the directory we're fetching goes inside its parent.
                    dest_path = os.path.join(parent_path, dir_basename)

                    # Synthesize a contents dict
                    contents = {}

                    def list_recursively(
                        url: str, contents_to_fill: DirectoryContents
                    ) -> None:
                        """
                        Recursively list the given URL into the given dict.

                        The URL must correspond to a directory and end in /.

                        Mutates the contents dict.
                        """
                        assert url.endswith("/"), f"URL to list {url} must end in /"
                        for child in URLAccess.list_url(url[:-1]):
                            if child.endswith("/"):
                                # This is a subdirectory
                                subdir_contents: DirectoryContents = {}
                                contents_to_fill[child[:-1]] = subdir_contents
                                list_recursively(f"{url}/{child}", subdir_contents)
                            else:
                                # This is a file
                                contents_to_fill[child] = f"{url}/{child}"

                    # Fill in a contents dict recursively.
                    list_recursively(urljoin(parent_url, dir_basename) + "/", contents)

                # Now we know we have filename (the directory), dest_path (the
                # desired local path), and contents (all the files and
                # subdirectories we need to materialize).
                logger.debug(
                    "Devirtualizing %s directly contained items, and their children",
                    len(contents),
                )

                for relative_path, item_value in directory_contents_items(contents):
                    # Recursively visit the directory itself and its contents.
                    logger.debug("Devirtualizing relative path: %s", relative_path)

                    # Work out what this item is relative to the directory, and where it goes..
                    if relative_path == "":
                        # Joining "" onto the end adds a trailing slash we don't want.
                        item_virtualized_path = filename
                        item_devirtualized_path = dest_path
                    else:
                        item_virtualized_path = os.path.join(filename, relative_path)
                        item_devirtualized_path = os.path.join(dest_path, relative_path)
                    if item_virtualized_path in virtualized_to_devirtualized:
                        # This has been downloaded already
                        assert (
                            virtualized_to_devirtualized[item_virtualized_path]
                            == item_devirtualized_path
                        ), f"Devirtualized version of {item_virtualized_path} expected at {item_devirtualized_path} but is actually already at {virtualized_to_devirtualized[item_virtualized_path]}"
                        # We don't do the back-check because we will have
                        # entries with the directory URL *and* the base file ID
                        # URL for files.
                        assert os.path.exists(item_devirtualized_path)
                    elif (
                        item_value is not None
                        and item_value in virtualized_to_devirtualized
                    ):
                        # The target file is already downloaded.
                        # TODO: Are there circumstances where we're going to
                        # need multiple copies, such as distinct base
                        # directories that can't be nested?
                        logger.debug(
                            "%s points to %s which is already cached",
                            item_virtualized_path,
                            item_value,
                        )
                        assert (
                            virtualized_to_devirtualized[item_value]
                            == item_devirtualized_path
                        ), f"Directory item {item_virtualized_path} points to file {item_value}, which was already devirtualized to {virtualized_to_devirtualized[item_value]}, but for the directory we need it to be at {item_devirtualized_path} instead!"
                        assert os.path.exists(item_devirtualized_path)
                        # Cache the file's devirtualized version also under the directory-based path.
                        virtualized_to_devirtualized[item_virtualized_path] = (
                            virtualized_to_devirtualized[item_value]
                        )
                        logger.debug(
                            "Cache now has %s items", len(virtualized_to_devirtualized)
                        )
                    else:
                        # We need to download this now and cache it.
                        if item_value is None:
                            # Make directories to hold things (and empty directories).
                            # We don't enforce nonexistence here because we may
                            # have already downloaded something in a subpath
                            # but not the whole subpath yet.
                            os.makedirs(item_devirtualized_path, exist_ok=True)

                            # Cache the directory
                            logger.debug(
                                "Add %s to cache at %s",
                                item_virtualized_path,
                                item_devirtualized_path,
                            )
                            virtualized_to_devirtualized[item_virtualized_path] = (
                                item_devirtualized_path
                            )
                            devirtualized_to_virtualized[item_devirtualized_path] = (
                                item_virtualized_path
                            )
                        else:
                            # Download files from their stored locations.
                            assert not os.path.exists(
                                item_devirtualized_path
                            ), f"Virtualized file {item_virtualized_path} pointing to {item_value} already exists at {item_devirtualized_path}, but is not in cache. Back-cache says: {devirtualized_to_virtualized.get(item_devirtualized_path)}"

                            # Download, not allowing a symlink.
                            #
                            # If any directory entries were already downloaded
                            # separately as Files, it's fine if they are
                            # already present as symlinks, because they will be
                            # separately mounted.
                            #
                            # TODO: Allow symlinks here *and* mount over them
                            # with the link tagests when mounting into the
                            # container, as long as this won't create "too
                            # many" distinct mounts, whatever that means.
                            cls._write_uri_to(
                                item_value,
                                item_devirtualized_path,
                                file_source,
                                export,
                                symlink=False,
                            )

                            logger.debug(
                                "Add %s pointing to %s to cache at %s",
                                item_virtualized_path,
                                item_value,
                                item_devirtualized_path,
                            )
                            # Cache the file in its own right
                            virtualized_to_devirtualized[item_value] = (
                                item_devirtualized_path
                            )
                            devirtualized_to_virtualized[item_devirtualized_path] = (
                                item_value
                            )
                            # And the directory entry as pointing to the file.
                            virtualized_to_devirtualized[item_virtualized_path] = (
                                virtualized_to_devirtualized[item_value]
                            )

                        logger.debug(
                            "Cache now has %s items", len(virtualized_to_devirtualized)
                        )

                # We should now have it in the cache.
                assert (
                    virtualized_to_devirtualized[filename] == dest_path
                ), f"Cached devirtualized path for {filename} should be {dest_path} but is {virtualized_to_devirtualized[filename]} instead!"
                logger.debug(
                    "Devirtualized %s as local directory %s", filename, dest_path
                )
                # Return where we put it.
                return dest_path

            else:
                if is_toil_dir_url(filename):
                    # This refers into a Toil directory but to a leaf file.
                    # Download it by its stored URL.
                    #
                    # TODO: This assumes the item also knows shere it came
                    # from, internally. But that means we're breaking
                    # no-forgery by storing its source both internally and in
                    # its location in the structure.
                    leaf_filename = get_directory_item(filename)
                    assert isinstance(leaf_filename, str)
                    return cls.devirtualize_to(
                        leaf_filename,
                        dest_dir,
                        file_source,
                        wdl_options,
                        devirtualized_to_virtualized,
                        virtualized_to_devirtualized,
                        export,
                    )
                # Otherwise, we have a direct URL to a file to get. Base case.

                # Figure out destination for the URL. TODO: deduplicate with
                # similar parent-finding logic above for directories.
                if is_toil_file_url(filename):
                    # This is a reference to the Toil filestore.
                    # Deserialize the metadata about where the file came from
                    _, task_path, parent, file_basename = unpack_toil_uri(filename)

                    # Decide where it should be put.
                    parent_path = choose_human_readable_directory(
                        dest_dir, task_path, parent
                    )
                    # And work out where the file we're fetching goes inside its parent.
                    dest_path = os.path.join(parent_path, file_basename)
                else:
                    # Parse the URL and extract the basename
                    file_basename = os.path.basename(urlsplit(filename).path)
                    # Get the URL to the directory this thing came from.
                    parent_url = urljoin(filename, ".")
                    # Turn it into a string we can make a directory for
                    parent_path = os.path.join(dest_dir, quote(parent_url, safe=""))

                    # And work out where the file we're fetching goes inside its parent.
                    dest_path = os.path.join(parent_path, file_basename)

                # Make sure the chosen directory exists
                os.makedirs(parent_path, exist_ok=True)
                # Download the file into it.
                cls._write_uri_to(filename, dest_path, file_source, export)

                logger.debug(
                    "Devirtualized %s as openable file %s", filename, dest_path
                )

                # Store it in the cache
                virtualized_to_devirtualized[filename] = dest_path
                devirtualized_to_virtualized[dest_path] = filename
                logger.debug(
                    "Cache now has %s items", len(virtualized_to_devirtualized)
                )
                return dest_path
        else:
            # This is a local file or file URL
            if is_file_url(filename):
                filename = unquote(urlsplit(filename).path)
            # To support relative paths, join the execution dir and filename
            # if filename is already an abs path, join() will do nothing
            execution_dir = wdl_options.get("execution_dir")
            if execution_dir is not None:
                result = os.path.join(execution_dir, filename)
            else:
                result = filename
            logger.debug("Virtualized file %s is already a local path", filename)

            if not os.path.exists(result):
                raise RuntimeError(
                    f"Virtualized file {filename} looks like a local file but isn't!"
                )

            return result

    def _nice_source_name(self, path: str) -> str:
        """
        Given a local directory path, produce a nice human-readable version.

        The human-readable version may be "" (an empty relative path).

        When we send files to other jobs, or export them, those jobs will have
        to arrange them hierarchically based on the original source path the
        files had when we virtualized them. But Toil puts a lot of things in
        ugly temp directories with long hexadecimal workflow IDs and such in
        them, and we don't want to have those ugly directory names reporduced
        whenever someone downloads or exports the files.

        So we adjust the real source paths to replace any of the Toil-managed
        temp directories with descriptive, human-readable paths.

        This means the workflow can't properly reach into the Toil-managed temp
        directory tree by absolute path and get WDL-specified behavior in
        there, but it shouldn't be doing that anyway.
        """

        assert not is_any_url(path), f"URL {path} passed to path niceification function"

        # We need to use realpath instead of abspath here to account for MacOS
        # /var and /private/var being the same thing.
        real_path = os.path.realpath(path).rstrip("/") + "/"
        # The execution directory is here
        execution_prefix = os.path.realpath(self.execution_dir).rstrip("/") + "/"

        # And the job's local temp directory (where WDL-code-written files might go) is here
        ltd_prefix = os.path.realpath(self._file_store.localTempDir).rstrip("/") + "/"

        if real_path.startswith(execution_prefix):
            # This is a task working firectory relative file
            return real_path[len(execution_prefix) :]

        if real_path.startswith(ltd_prefix):
            # This file is relative to the Toil working directory.
            #
            # TODO: How are we allowed to hide this in the task working
            # directory's hierarchy without a risk of name conflicts?
            #
            # We already inject _miniwdl_inputs in there, so just inject
            # another underscore-prefixed thing.
            return "_toil_job/" + real_path[len(ltd_prefix) :]

        return path

    @memoize
    def _virtualize_filename(self, filename: str) -> str:
        """
        From a local path or other URL, 'virtualize' it to be portable.

        New in Toil: the path or URL may not actually exist.

        :param filename: Can be a local file path, URL (http, https, s3, gs),
            or toilfile
        :returns: The value the engine should present to the workflow in a
            File/Directory value.
        :raises FileNotFoundError: if the file doesn't actually exist (new
            addition in Toil over MiniWDL)
        """

        if is_toil_url(filename):
            # Already virtual
            logger.debug("Already virtual: %s", filename)
            return filename

        # Make all the bare paths absolute file URIs
        normalized_uri = Toil.normalize_uri(filename, dir_path=self.execution_dir)

        if URLAccess.get_is_directory(normalized_uri):
            # Need to handle this as a directory, since it exists and is a directory

            def handle_directory(dir_location: str) -> DirectoryContents:
                """
                Recursively find all child files and directories and virtualize the files.
                """
                contents: DirectoryContents = {}
                for child in URLAccess.list_url(dir_location):
                    child_location = dir_location.rstrip("/") + "/" + child
                    if child.endswith("/"):
                        # Child is a directory, so recurse
                        contents[child.rstrip("/")] = handle_directory(child_location)
                    else:
                        # Child is a file
                        contents[child] = self._virtualize_filename(child_location)
                return contents

            contents = handle_directory(normalized_uri)

            if is_file_url(normalized_uri):
                # For the "name" (source path) field, we need to have a path
                # for local locations, not a file URI. And it needs to be
                # prettified, to match what we do for files.
                name = self._nice_source_name(unquote(urlsplit(normalized_uri).path))
            else:
                # For URLs, just pass them through
                name = normalized_uri

            result = encode_directory(contents, name=name, source=self.task_path)
            self._devirtualized_to_virtualized[normalized_uri] = result
            return result
        elif is_standard_url(normalized_uri):
            # This is a URL (http, s3, etc) that we want to virtualize
            # First check the cache
            if normalized_uri in self._devirtualized_to_virtualized:
                # Note: this is a little duplicative with the local file path branch, but the keys are different
                result = self._devirtualized_to_virtualized[normalized_uri]
                logger.debug(
                    "Reusing virtualized WDL %s for %s", result, normalized_uri
                )
                return result

            try:
                imported = self._file_store.import_file(normalized_uri)
            except FileNotFoundError:
                # This might happen because we're also along the code path for
                # optional file outputs.
                logger.info(
                    "URL %s does not exist or is inaccessible." % normalized_uri
                )
                raise
            except HTTPError as e:
                # Something went wrong with the connection
                logger.error(
                    "%s could not be downloaded due to HTTP error %d",
                    normalized_uri,
                    e.code,
                )
                # We don't need to handle translating error codes for not
                # found; import_file does it already.
                raise
            if imported is None:
                # Satisfy mypy. This should never happen though as we don't
                # pass a shared file name (which is the only way import_file
                # returns None)
                raise RuntimeError(
                    "Failed to import URL %s into jobstore." % normalized_uri
                )
            file_basename = os.path.basename(urlsplit(normalized_uri).path)
            # Get the URL to the parent directory and use that.
            parent_dir = urljoin(normalized_uri, ".")
            result = pack_toil_uri(
                imported,
                self.task_path,
                parent_dir,
                file_basename,
            )
            logger.debug("Virtualized %s as WDL %s", normalized_uri, result)
            # We can't put the Toil URI in the virtualized_to_devirtualized
            # cache because it would point to the URL instead of a local file
            # on the machine, so only store the forward mapping
            self._devirtualized_to_virtualized[normalized_uri] = result
            return result
        else:
            # Otherwise this is a local file name or URI and we want to fake it
            # as a Toil file store file

            # Extract the absolute path name
            abs_filename = unquote(urlsplit(normalized_uri).path)

            if abs_filename in self._devirtualized_to_virtualized:
                # This is a previously devirtualized thing so we can just use the
                # virtual version we remembered instead of reuploading it.
                result = self._devirtualized_to_virtualized[abs_filename]
                logger.debug("Reusing virtualized WDL %s for %s", result, filename)
                return result

            if not os.path.exists(abs_filename):
                raise FileNotFoundError(abs_filename)

            file_id = self._file_store.writeGlobalFile(
                abs_filename, hints=self.task_path.split(".")
            )

            file_dir = os.path.dirname(abs_filename)
            result = pack_toil_uri(
                file_id,
                self.task_path,
                self._nice_source_name(file_dir),
                os.path.basename(abs_filename),
            )
            logger.debug("Virtualized %s as WDL %s", filename, result)
            # Remember the upload in case we share a cache
            self._devirtualized_to_virtualized[abs_filename] = result
            # And remember the local path in case we want a redownload
            self._virtualized_to_devirtualized[result] = abs_filename
            return result


class ToilWDLStdLibWorkflow(ToilWDLStdLibBase):
    """
    Standard library implementation for workflow scope.

    Handles deduplicating files generated by write_* calls at workflow scope
    with copies already in the call cache, so that tasks that depend on them
    can also be fulfilled from the cache.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)

        self._miniwdl_cache: WDL.runtime.cache.CallCache | None = None

    def _virtualize_inode(
        self, inode: AnyINode, enforce_existence: bool = True
    ) -> AnyINode:
        # When a workflow coerces a string path or file: URI to a File or
        # Directory at workflow scope, we need to fill in the cache filesystem
        # path.
        if (
            get_inode_virtualized_value(inode) is None
            and get_shared_fs_path(inode) is None
            and (not is_any_url(inode.value) or is_file_url(inode.value))
        ):
            # This is a never-virtualized inode that is a path or URI and
            # has no shared FS path associated with it. We just made it at
            # workflow scope. (If it came from a task, it would have a
            # virtualized value already.)

            # If we are loading it at workflow scope, the inode path can be used
            # as the cache path.

            if not is_any_url(inode.value):
                # Handle path
                cache_path = inode.value
            else:
                # Handle pulling path out of file URI
                cache_path = unquote(urlsplit(inode.value).path)

            # Apply the path
            inode = set_shared_fs_path(inode, cache_path)

            logger.info(
                "Applied shared filesystem path %s to %s that appears to "
                "have been coerced from String at workflow scope.",
                cache_path,
                inode,
            )

        # Do the virtualization
        return super()._virtualize_inode(inode, enforce_existence)

        # TODO: If the workflow coerces a File to a String and back again, we
        # should have some way to recover the toilfile: URL it had in the job
        # store to avoid re-importing it.

    # This needs to be hash-compatible with MiniWDL.
    # MiniWDL hooks _virtualize_filename
    # <https://github.com/chanzuckerberg/miniwdl/blob/475dd3f3784d1390e6a0e880d43316a620114de3/WDL/runtime/workflow.py#L699-L729>,
    # but we probably don't want to hash all files virtualized at workflow
    # scope, just dynamic ones.
    #
    # TODO: Test cache compatibility with MiniWDL when a file is virtualized
    # from a string at workflow scope!
    def _write(
        self, serialize: Callable[[WDL.Value.Base, IO[bytes]], None]
    ) -> Callable[[WDL.Value.Base], WDL.Value.File]:

        # Note that the parent class constructor calls this method, but doesn't
        # invoke the resulting function.

        # Get the normal writer
        writer = super()._write(serialize)

        def wrapper(v: WDL.Value.Base) -> WDL.Value.File:
            """
            Call the normal writer, and then deduplicate its result with the cache.
            """
            # TODO: If we did this before the _virtualize_filename call in the
            # base _write, we could let the cache bring the info between nodes
            # and not need to use the job store.

            virtualized_file = writer(v)

            if self._miniwdl_cache is None:
                # We do indeed need a MiniWDL cache.
                # Setting it up logs so make it lazily.
                miniwdl_logger = logging.getLogger("MiniWDL")
                # TODO: Ship config from leader? It might not see the right environment.
                miniwdl_config = WDL.runtime.config.Loader(miniwdl_logger)
                self._miniwdl_cache = WDL.runtime.cache.new(
                    miniwdl_config, miniwdl_logger
                )

            # TODO: If we did this before the _virtualize_filename call in the
            # base _write we wouldn't need to immediately devirtualize. But we
            # have internal caches to lean on.
            devirtualized_filename = self._devirtualize_filename(virtualized_file.value)
            # Hash the file to hex
            hex_digest = file_digest(
                open(devirtualized_filename, "rb"), "sha256"
            ).hexdigest()
            file_input_bindings = WDL.Env.Bindings(
                WDL.Env.Binding(
                    "file_sha256", cast(WDL.Value.Base, WDL.Value.String(hex_digest))
                )
            )
            # Make an environment of "file_sha256" to that as a WDL string, and
            # digest that, and make a write_ cache key. No need to transform to
            # shared FS paths since no paths are in it.
            log_bindings(
                logger.debug, "Digesting file bindings:", [file_input_bindings]
            )
            input_digest = WDL.Value.digest_env(file_input_bindings)
            file_cache_key = "write_/" + input_digest
            # Construct a description of the types we expect to get from the
            # cache: just a File-type variable named "file"
            expected_types = WDL.Env.Bindings(
                WDL.Env.Binding("file", cast(WDL.Type.Base, WDL.Type.File()))
            )
            # Query the cache
            assert self._miniwdl_cache is not None
            file_output_bindings = self._miniwdl_cache.get(
                file_cache_key, file_input_bindings, expected_types
            )
            if file_output_bindings:
                # File with this hash is cached.
                # Adjust virtualized_file to carry that path as its local-filesystem path.
                virtualized_file = set_shared_fs_path(
                    virtualized_file, file_output_bindings.resolve("file").value
                )
            elif self._miniwdl_cache._cfg["call_cache"].get_bool("put"):
                # Save our novel file to the cache.

                # Determine where we will save the file.
                output_directory = os.path.join(
                    self._miniwdl_cache._call_cache_dir, file_cache_key
                )
                # This needs to exist before we can export to it
                os.makedirs(output_directory, exist_ok=True)

                # Export the file to the cache.
                # write_* files will never really need to being siblings, so we
                # don't need any real persistent state here.
                # TODO: Will they secretly be siblings on a first run?
                exported_path = self.devirtualize_to(
                    virtualized_file.value,
                    output_directory,
                    self._file_store,
                    self._wdl_options,
                    {},
                    {},
                    export=True,
                )

                # Save the cache entry pointing to it
                self._miniwdl_cache.put(
                    file_cache_key,
                    WDL.Env.Bindings(
                        WDL.Env.Binding("file", WDL.Value.File(exported_path))
                    ),
                    inputs=file_input_bindings,
                    add_paths=WDL.runtime.cache.CallCacheAddPaths(),
                )

                # Apply the shared filesystem path to the virtualized file
                set_shared_fs_path(virtualized_file, exported_path)

            return virtualized_file

        return wrapper


class ToilWDLStdLibTaskCommand(ToilWDLStdLibBase):
    """
    Standard library implementation to use inside a WDL task command evaluation.

    Expects all the filenames in variable bindings to be container-side paths;
    these are the "virtualized" filenames, while the "devirtualized" filenames
    are host-side paths.
    """

    def __init__(
        self,
        file_store: AbstractFileStore,
        container: TaskContainer,
        wdl_options: WDLContext,
    ):
        """
        Set up the standard library for the task command section.
        """

        # TODO: Don't we want to make sure we don't actually use the file store?
        super().__init__(file_store, wdl_options=wdl_options)
        self.container = container

    # Revert the _read and _write functions to the parent WDL.StdLib.Base implementation
    # This is because the task command standard library is used in MiniWDL's internals when executing a task
    # which we don't have much control over (miniwdl will create its own file objects that represent files within the container)
    # and MiniWDL seems to treat the task standard library and the base standard library different (mainly in how it creates File objects;
    # the file values are valid paths in the base standard library but are container paths in the task library)
    # In _read, we typically always ensure a file is virtualized before use. Here, we can't virtualize a within-container file because
    # MiniWDL created a file representing the in-container path, which does not exist on the host machine
    # In _write, we need virtualize to an in-container path from a host machine path because we mount the file through. The ideal spot for this virtualization
    # to happen is here before the path injection
    def _read(
        self, parse: Callable[[str], WDL.Value.Base]
    ) -> Callable[[WDL.Value.File], WDL.Value.Base]:
        # todo: figure out better way than reoverriding overridden function
        def _f(file: WDL.Value.File) -> WDL.Value.Base:
            with open(self._devirtualize_filename(file.value)) as infile:
                return parse(infile.read())

        return _f

    def _write(
        self, serialize: Callable[[WDL.Value.Base, IO[bytes]], None]
    ) -> Callable[[WDL.Value.Base], WDL.Value.File]:
        def _f(
            v: WDL.Value.Base,
        ) -> WDL.Value.File:
            os.makedirs(self._write_dir, exist_ok=True)
            with tempfile.NamedTemporaryFile(
                dir=self._write_dir, delete=False
            ) as outfile:
                serialize(v, outfile)
                filename = outfile.name
            chmod_R_plus(filename, file_bits=0o660)
            vfn = self._virtualize_filename(filename)
            return WDL.Value.File(vfn)

        return _f

    @memoize
    def _devirtualize_filename(self, filename: str) -> str:
        """
        Go from a virtualized WDL-side filename to a local disk filename.

        Any WDL-side filenames which are paths will be paths in the container.
        """
        if is_any_url(filename):
            # We shouldn't have to deal with URLs here; we want to have exactly
            # two nicely stacked/back-to-back layers of virtualization, joined
            # on the out-of-container paths.
            raise RuntimeError(
                f"File {filename} is a URL but should already be an in-container-virtualized filename"
            )

        # If this is a local path it will be in the container. Make sure we
        # use the out-of-container equivalent.
        result = self.container.host_path(filename)

        if result is None:
            # We really shouldn't have files in here that we didn't virtualize.
            raise RuntimeError(
                f"File {filename} in container is not mounted from the host and can't be opened from the host"
            )

        logger.debug("Devirtualized %s as out-of-container file %s", filename, result)
        return result

    @memoize
    def _virtualize_filename(self, filename: str) -> str:
        """
        From a local path in write_dir, 'virtualize' into the filename as it should present in a
        File or Directory value, when substituted into a command in the container.
        """

        if filename not in self.container.input_path_map:
            # Mount the file.
            #
            # TODO: we assume this overload only actually handles
            # dynamically-created Files, and doesn't have to deal with putting
            # things in their parent Directories or Directories around their
            # children. But we might want some asserts here to enforce that.
            # Most assignment of container paths should happen in the free
            # function add_paths().
            self.container.add_paths([filename])

        result = self.container.input_path_map[filename]

        logger.debug("Virtualized %s as WDL file %s", filename, result)
        return result


class ToilWDLStdLibTaskOutputs(ToilWDLStdLibBase, WDL.StdLib.TaskOutputs):
    """
    Standard library implementation for WDL as run on Toil, with additional
    functions only allowed in task output sections.
    """

    def __init__(
        self,
        file_store: AbstractFileStore,
        stdout_path: str,
        stderr_path: str,
        file_to_mountpoint: dict[str, str],
        wdl_options: WDLContext,
        share_files_with: ToilWDLStdLibBase | None = None,
    ):
        """
        Set up the standard library for a task output section. Needs to know
        where standard output and error from the task have been stored, and
        what local paths to pretend are where for resolving symlinks.

        :param current_directory_override: If set, resolves relative paths and
            globs from there instead of from the real current directory.
        :param share_files_with: If set to an existing standard library
            instance, use the same file upload and download paths as it.
        """

        # Just set up as ToilWDLStdLibBase, but it will call into
        # WDL.StdLib.TaskOutputs next.
        super().__init__(file_store, wdl_options, share_files_with)

        # Remember task output files
        self._stdout_path = stdout_path
        self._stderr_path = stderr_path

        # Remember that the WDL code has not referenced them yet.
        self._stdout_used = False
        self._stderr_used = False

        # Reverse and store the file mount dict
        self._mountpoint_to_file = {v: k for k, v in file_to_mountpoint.items()}

        # We need to attach implementations for WDL's stdout(), stderr(), and glob().
        # TODO: Can we use the fancy decorators instead of this wizardry?
        setattr(
            self,
            "stdout",
            WDL.StdLib.StaticFunction("stdout", [], WDL.Type.File(), self._stdout),
        )
        setattr(
            self,
            "stderr",
            WDL.StdLib.StaticFunction("stderr", [], WDL.Type.File(), self._stderr),
        )
        setattr(
            self,
            "glob",
            WDL.StdLib.StaticFunction(
                "glob", [WDL.Type.String()], WDL.Type.Array(WDL.Type.File()), self._glob
            ),
        )

    def _resolve_source_relative_path(self, filename: str) -> str:
        """
        Leave relative paths as they are, since they are relative to the task's working directory.
        """
        return filename

    def _stdout(self) -> WDL.Value.File:
        """
        Get the standard output of the command that ran, as a WDL File, outside the container.
        """
        self._stdout_used = True
        return WDL.Value.File(self._stdout_path)

    def stdout_used(self) -> bool:
        """
        Return True if the standard output was read by the WDL.
        """
        return self._stdout_used

    def _stderr(self) -> WDL.Value.File:
        """
        Get the standard error of the command that ran, as a WDL File, outside the container.
        """
        self._stderr_used = True
        return WDL.Value.File(self._stderr_path)

    def stderr_used(self) -> bool:
        """
        Return True if the standard error was read by the WDL.
        """
        return self._stderr_used

    def _glob(self, pattern: WDL.Value.String) -> WDL.Value.Array:
        """
        Get a WDL Array of WDL Files left behind by the job that ran, matching the given glob pattern, outside the container.
        """

        # Unwrap the pattern
        pattern_string = pattern.coerce(WDL.Type.String()).value

        # The spec says we really are supposed to invoke `bash` and pass it
        # `echo <the pattern>`, and that `bash` is allowed to be
        # "non-standard", so if you use a Docker image you could ship any code
        # you want as "bash" and we have to run it and then filter out the
        # directories.

        # Problem: `echo <the pattern>` just dumps space-delimited filenames which may themselves contain spaces, so we can't actually correctly recover them, if we need to allow for `echo <the pattern>` being able to do arbitrary things in the container's Bash other than interpreting the pattern
        # So we send a little Bash script that can delimit the files with something, and assume the Bash really is a Bash.

        # This needs to run in the work directory that the container used, if any.
        work_dir = self.execution_dir

        # TODO: get this to run in the right container if there is one
        # We would use compgen -G to resolve the glob but that doesn't output
        # files in the same (lexicographical) order as actually using a glob on
        # the command line.
        #
        # But we still want to support spaces in filenames so we can't actually
        # parse the result of `echo <glob>` like the spec shows.
        #
        # So we use the method of <https://unix.stackexchange.com/a/766527>
        # where dumping a glob with spaces onto the command line from an
        # unquoted variable, with IFS cleared, allows it to be globbed as a
        # single unit. Then we loop over the results and print them
        # newline-delimited.
        lines = subprocess.run(
            [
                "bash",
                "-c",
                "".join(
                    [
                        "cd ",
                        shlex.quote(work_dir),
                        ' && (shopt -s nullglob; IFS=""; PATTERN=',
                        shlex.quote(pattern_string),
                        '; for RESULT in ${PATTERN} ; do echo "${RESULT}" ; done)',
                    ]
                ),
            ],
            stdout=subprocess.PIPE,
        ).stdout.decode("utf-8")

        # Get each name that is a file
        results = []
        for line in lines.split("\n"):
            if not line:
                continue
            if not line.startswith("/"):
                # Make sure to be working with absolute paths since the glob
                # might not share our current directory
                line = os.path.join(work_dir, line)
            if not os.path.isfile(line):
                continue
            results.append(line)

        # Just turn them all into WDL File objects with local disk out-of-container names.
        return WDL.Value.Array(WDL.Type.File(), [WDL.Value.File(x) for x in results])

    @memoize
    def _devirtualize_filename(self, filename: str) -> str:
        """
        Go from a virtualized WDL-side filename to a local disk filename.

        Any WDL-side filenames which are relative will be relative to the
        current directory override, if set.
        """
        if not is_any_url(filename) and not filename.startswith("/"):
            # We are getting a bare relative path from the WDL side.
            # Find a real path to it relative to the current directory override.
            work_dir = self.execution_dir
            filename = os.path.join(work_dir, filename)

        return super()._devirtualize_filename(filename)

    @memoize
    def _virtualize_filename(self, filename: str) -> str:
        """
        Go from a local disk filename to a virtualized WDL-side filename.

        Any relative paths will be relative to the current directory override,
        if set, to account for how they might not be *real* devirtualized
        filenames.
        """

        logger.debug("WDL task outputs stdlib asked to virtualize %s", filename)

        if not is_any_url(filename) and not filename.startswith("/"):
            # We are getting a bare relative path on the supposedly devirtualized side.
            # Find a real path to it relative to the current directory override.
            work_dir = self.execution_dir
            filename = os.path.join(work_dir, filename)

        if filename in self._devirtualized_to_virtualized:
            result = self._devirtualized_to_virtualized[filename]
            logger.debug("Reusing virtualized filename %s for %s", result, filename)
            return result

        if os.path.islink(filename):
            # Recursively resolve symlinks
            here = filename
            # Notice if we have a symlink loop
            seen = {here}
            while os.path.islink(here):
                dest = os.readlink(here)
                if not dest.startswith("/"):
                    # Make it absolute
                    dest = os.path.join(os.path.dirname(here), dest)
                here = dest
                if here in self._mountpoint_to_file:
                    # This points to something mounted into the container, so use that path instead.
                    here = self._mountpoint_to_file[here]
                if here in self._devirtualized_to_virtualized:
                    # Check the virtualized filenames before following symlinks
                    # all the way back to workflow inputs.
                    result = self._devirtualized_to_virtualized[here]
                    logger.debug(
                        "Reusing virtualized filename %s for %s linked from %s",
                        result,
                        here,
                        filename,
                    )
                    return result
                if here in seen:
                    raise RuntimeError(
                        f"Symlink {filename} leads to symlink loop at {here}"
                    )
                seen.add(here)

            if os.path.exists(here):
                logger.debug("Handling symlink %s ultimately to %s", filename, here)
            else:
                logger.error(
                    "Handling broken symlink %s ultimately to %s", filename, here
                )
                # This should produce a FileNotFoundError since we think of
                # broken symlinks as nonexistent.
                raise FileNotFoundError(filename)
            filename = here

        logger.debug(
            "WDL task outputs stdlib thinks we really need to virtualize %s", filename
        )
        return super()._virtualize_filename(filename)


def evaluate_named_expression(
    context: WDL.Error.SourceNode | WDL.Error.SourcePosition,
    name: str,
    expected_type: WDL.Type.Base | None,
    expression: WDL.Expr.Base | None,
    environment: WDLBindings,
    stdlib: WDL.StdLib.Base,
) -> WDL.Value.Base:
    """
    Evaluate an expression when we know the name of it.
    """

    if expression is None:
        if expected_type and expected_type.optional:
            # We can just leave the value as null
            value: WDL.Value.Base = WDL.Value.Null()
        else:
            raise WDL.Error.EvalError(
                context, "Cannot evaluate no expression for " + name
            )
    else:
        logger.debug("Evaluate expression for %s: %s", name, expression)
        try:
            if expected_type:
                # Make sure the types are allowed
                expression.typecheck(expected_type)

            # Do the actual evaluation
            value = expression.eval(environment, stdlib)
            logger.debug("Got value %s of type %s", value, value.type)
        except Exception:
            # If something goes wrong, dump.
            logger.exception(
                "Expression evaluation failed for %s: %s", name, expression
            )
            log_bindings(logger.error, "Expression was evaluated in:", [environment])
            raise

    if expected_type:
        # Coerce to the type it should be, resolving source-relative paths
        # the same way StdLib functions and operators do.
        value = stdlib._coerce_source_relative_path(value, expected_type)

    return value


def evaluate_decl(
    node: WDL.Tree.Decl, environment: WDLBindings, stdlib: WDL.StdLib.Base
) -> WDL.Value.Base:
    """
    Evaluate the expression of a declaration node, or raise an error.
    """
    try:
        return evaluate_named_expression(
            node, node.name, node.type, node.expr, environment, stdlib
        )
    except Exception:
        # If something goes wrong, dump.
        logger.exception("Evaluation failed for %s", node)
        log_bindings(logger.error, "Statement was evaluated in:", [environment])
        raise


def evaluate_call_inputs(
    context: WDL.Error.SourceNode | WDL.Error.SourcePosition,
    expressions: dict[str, WDL.Expr.Base],
    environment: WDLBindings,
    stdlib: WDL.StdLib.Base,
    inputs_dict: dict[str, WDL.Type.Base] | None = None,
) -> WDLBindings:
    """
    Evaluate a bunch of expressions with names, and make them into a fresh set of bindings. `inputs_dict` is a mapping of
    variable names to their expected type for the input decls in a task.
    """
    new_bindings: WDLBindings = WDL.Env.Bindings()
    for k, v in expressions.items():
        # Add each binding in turn
        # If the expected type is optional, then don't type check the lhs and rhs as miniwdl will return a StaticTypeMismatch error, so pass in None
        expected_type = None
        if not v.type.optional and inputs_dict is not None:
            # This is done to enable passing in a string into a task input of file type
            expected_type = inputs_dict.get(k, None)
        try:
            new_bindings = new_bindings.bind(
                k,
                evaluate_named_expression(
                    context, k, expected_type, v, environment, stdlib
                ),
            )
        except FileNotFoundError as e:
            # MiniWDL's type coercion will raise this when trying to make a File out of Null.
            raise WDL.Error.EvalError(
                context, f"Cannot evaluate expression for {k} with value {v}"
            )
    return new_bindings


def evaluate_defaultable_decl(
    node: WDL.Tree.Decl, environment: WDLBindings, stdlib: WDL.StdLib.Base
) -> WDL.Value.Base:
    """
    If the name of the declaration is already defined in the environment, return its value. Otherwise, return the evaluated expression.
    """

    if (
        node.name in environment
        and not isinstance(environment[node.name], WDL.Value.Null)
    ) or (
        isinstance(environment.get(node.name), WDL.Value.Null) and node.type.optional
    ):
        logger.debug("Name %s is already defined, not using default", node.name)
        if not isinstance(environment[node.name].type, type(node.type)):
            return environment[node.name].coerce(node.type)
        else:
            return environment[node.name]
    else:
        if node.type is not None and not node.type.optional and node.expr is None:
            # We need a value for this but there isn't one.
            raise WDL.Error.EvalError(
                node,
                f"Value for {node.name} was not provided and no default value is available",
            )
        logger.info("Defaulting %s to %s", node.name, node.expr)
        return evaluate_decl(node, environment, stdlib)


# TODO: make these stdlib methods???
def devirtualize_inodes(
    environment: WDLBindings, stdlib: ToilWDLStdLibBase
) -> WDLBindings:
    """
    Make sure all the File values embedded in the given bindings point to files
    that are actually available to command line commands.
    The same virtual file always maps to the same devirtualized filename even with duplicates
    """
    logger.debug("Devirtualizing files and directories")
    return map_over_inodes_in_bindings(environment, stdlib._devirtualize_file)


def virtualize_inodes(
    environment: WDLBindings, stdlib: ToilWDLStdLibBase, enforce_existence: bool = True
) -> WDLBindings:
    """
    Make sure all the File/Directory values embedded in the given bindings point to files
    that are usable from other machines.
    """
    logger.debug("Virtualizing files and directories")
    virtualize_func = cast(
        INodeTransform,
        partial(stdlib._virtualize_inode, enforce_existence=enforce_existence),
    )
    return map_over_inodes_in_bindings(environment, virtualize_func)


def delete_dead_files(
    internal_bindings: WDLBindings,
    live_bindings_list: list[WDLBindings],
    file_store: AbstractFileStore,
) -> None:
    """
    Delete any files that are in the given bindings but not in the live list.

    Scans the virtualized values of File and Directory objects anywhere
    in the bindings. Only tries to delete leaf files, not whole directories.
    """

    # Get all the files in the first bindings and not any of the others.
    unused_files = set(extract_toil_file_uris(internal_bindings)).difference(
        *(extract_toil_file_uris(bindings) for bindings in live_bindings_list)
    )

    for file_uri in unused_files:
        # Delete them
        assert is_toil_url(
            file_uri
        ), f"Trying to clean up file {file_uri} not managed by Toil"
        logger.debug("Delete file %s that is not needed", file_uri)
        file_id, _, _, _ = unpack_toil_uri(file_uri)
        file_store.deleteGlobalFile(file_id)


def all_parents(path: str) -> Iterable[str]:
    """
    Yield all parents of the given path, up to the filesystem root.

    All yielded parents will end in "/".

    If the path is "/", yields the path itself.

    Otherwise, if the path ends in "/", does not yield the path itself.
    """

    # Track where we are without a trailing slash, with "" for the filesystem
    # root.
    here = path.rstrip("/")

    if here == "":
        # Special case for the root.
        # I couldn't work out a neat way to do this with while...else
        yield "/"
    else:
        while here != "":
            # Yield up to and including the root
            here = os.path.dirname(here).rstrip("/")
            yield here + "/"


def add_paths(task_container: TaskContainer, host_paths: Iterable[str]) -> None:
    """
    Based off of WDL.runtime.task_container.add_paths from miniwdl

    Comes up with a container path for each host path and file in input_path_map
    and input_path_map_rev on the TaskContainer to map from host path to
    container path and visa versa.

    Makes sure directories have trailing slashes.

    Because of File and Directory sibling constraints, anything that's a child
    of something on the host needs to remain a child of the same thing in the
    container. MiniWDL's add_paths didn't do this.

    We also need to enforce that Directories that are at the top of the
    hierarchy of what's included are themselves siblings, if they were
    originally siblings.

    TODO: Deduplicate with the similar CWL mount deduplication code that's
    based on a notion of nonredundant mounts? But unlike that code, we want to
    list every File or Directory mentioned in the input, even if a mount is
    redundant. Probably. Because I'm not sure when/if the mappings we fill in
    are used for reverse lookups.
    """

    # Organize paths by top-level path named explicitly. This is the "top item".
    #
    # TODO: I wish I had a BWT here but that seems fiddly.

    paths_with_slashes = (
        (
            host_path + "/"
            if not host_path.endswith("/") and os.path.isdir(host_path)
            else host_path
        )
        for host_path in host_paths
    )
    paths_by_length = list(sorted(paths_with_slashes, key=len))

    # This stores all the paths that need to be mounted, organized by top
    # item. The top item has a trailing slash if it's a directory.
    paths_by_top_item: dict[str, list[str]] = {}
    for path in paths_by_length:
        # Having sorted by length, when we encounter a path that doesn't have a
        # parent stored already, it is a new top item.
        for parent in all_parents(path):
            if parent in paths_by_top_item:
                # We found the top item, so list this value under it.
                paths_by_top_item[parent].append(path)
                break
        else:
            # This is the first file or directory for a subtree, so it is a top
            # item.
            paths_by_top_item[path] = [path]

    logger.debug("Paths by length: %s", paths_by_length)
    logger.debug("Paths by top item: %s", paths_by_top_item)

    # We need to preserve sibling relationships among top items. So organize them by parents.
    top_items_by_parent = collections.defaultdict(list)
    for top_item in paths_by_top_item.keys():
        top_items_by_parent[os.path.dirname(top_item.rstrip("/")) + "/"].append(
            top_item
        )

    logger.debug("Top items by parent: %s", top_items_by_parent)

    container_base = os.path.join(task_container.container_dir, "work/_miniwdl_inputs")

    used_names: list[set[str]] = [set()]
    for parent, top_items in top_items_by_parent.items():
        # For each set of siblings, get the basenames they need
        top_item_basenames = {os.path.basename(item.rstrip("/")) for item in top_items}
        i = 0
        while len(top_item_basenames.intersection(used_names[i])) > 0:
            # We can't use this input slot because there's a collision with what's used there already.
            i += 1
            if i == len(used_names):
                # Make a new slot
                used_names.append(set())
        # Now we know we have no collisions with what's in slot i
        # TODO: is there a non-quadradic way to pack these slightly?
        # Mark the names as used.
        used_names[i].update(top_item_basenames)

        # Use that number input directory.
        parent_container_base = os.path.join(container_base, str(i))
        for top_item in top_items:
            for host_path in paths_by_top_item[top_item]:
                # Figure out where relative to the parent's assigned path
                # in the container we should put this file/directory.
                container_path = os.path.join(
                    parent_container_base, host_path[len(parent) :]
                )

                # Put it there.
                task_container.input_path_map[host_path] = container_path
                task_container.input_path_map_rev[container_path] = host_path

                logger.debug("Mount %s at %s", host_path, container_path)


def drop_if_missing(
    inode: WDLINode, standard_library: ToilWDLStdLibBase
) -> WDLINode | None:
    """
    Return None if a File/Directory doesn't exist, or its path if it does.
    """
    # work_dir represents the current working directory of the job and is where
    # all relative paths will be interpreted from
    work_dir = standard_library.execution_dir
    reference = get_inode_virtualized_value(inode) or inode.value
    value_type = inode.type
    logger.debug("Consider %s", reference)

    if reference is not None and is_any_url(reference):
        try:
            if (
                is_toil_file_url(reference)
                or (is_toil_dir_url(reference) and directory_item_exists(reference))
                or URLAccess.url_exists(reference)
            ):
                # We assume anything in the filestore actually exists.
                devirtualized_filename = standard_library._devirtualize_filename(
                    reference
                )
                inode = set_inode_value(inode, devirtualized_filename)
                inode = set_inode_virtualized_value(inode, reference)
                return inode
            else:
                logger.warning(
                    "%s with type %s does not actually exist at its URI",
                    reference,
                    value_type,
                )
                return None
        except HTTPError as e:
            # The error doesn't always include the URL in its message.
            logger.error(
                "%s could not be checked for existence due to HTTP error %d",
                reference,
                e.code,
            )
            raise
    else:
        # Get the absolute path, not resolving symlinks
        effective_path = os.path.abspath(os.path.join(work_dir, reference))
        if os.path.islink(effective_path) or os.path.exists(effective_path):
            # This is a broken symlink or a working symlink or a file/directory.
            return inode
        else:
            logger.warning(
                "%s with type %s does not actually exist at %s",
                reference,
                value_type,
                effective_path,
            )
            return None


def missing_inode_dropper(standard_library: ToilWDLStdLibBase) -> INodeTransform:
    """
    Get a function to null out missing File/Directory values.

    A function to do this needs a standard library to get ahold of a current
    directory to use when resolving strings to paths.
    """

    # We need this to wrap partial() because MyPy can't really understand the
    # effects of partial() on making a function match a protocol.
    return cast(
        INodeTransform, partial(drop_if_missing, standard_library=standard_library)
    )


def drop_missing_files(
    environment: WDLBindings, standard_library: ToilWDLStdLibBase
) -> WDLBindings:
    """
    Make sure all the File values embedded in the given bindings point to files
    that exist, or are null.

    Files must not be virtualized.
    """

    return map_over_inodes_in_bindings(
        environment, missing_inode_dropper(standard_library)
    )


def get_paths_in_bindings(environment: WDLBindings) -> list[str]:
    """
    Get the paths of all Files and Directories in the bindings.

    Removes duplicates.

    TODO: Duplicative with WDL.runtime.task._fspaths.
    """

    paths = set()

    def append_to_paths(inode: AnyINode) -> AnyINode | None:
        # Append element and return the element. This is to avoid a logger warning inside map_over_typed_inodes_in_value()
        # But don't process nonexistent inodes
        if get_inode_nonexistent(inode) is False:
            path = inode.value
            paths.add(path)
            return inode

    map_over_inodes_in_bindings(environment, append_to_paths)
    return list(paths)


def map_over_inodes_in_bindings(
    environment: WDLBindings,
    transform: INodeTransform,
) -> WDLBindings:
    """
    Run all File values embedded in the given bindings through the given
    transformation function.

    The transformation function must not mutate the original File.

    TODO: Replace with WDL.Value.rewrite_env_paths or WDL.Value.rewrite_files
    """

    return environment.map(lambda b: map_over_inodes_in_binding(b, transform))


def map_over_inodes_in_binding(
    binding: WDL.Env.Binding[WDL.Value.Base],
    transform: INodeTransform,
) -> WDL.Env.Binding[WDL.Value.Base]:
    """
    Run all File values' types and values embedded in the given binding's value through the given
    transformation function.

    The transformation function must not mutate the original File.
    """

    return WDL.Env.Binding(
        binding.name,
        map_over_typed_inodes_in_value(binding.value, transform),
        binding.info,
    )


def remove_expr_from_value(value: WDL.Value.Base) -> WDL.Value.Base:
    """
    Remove the expression from a WDL value
    :param value: Original WDL value
    :return: New WDL value without the expr field
    """

    # TODO: This is an extra copy that we could get rid of by dropping the immutability idea
    def predicate(value: WDL.Value.Base) -> WDL.Value.Base:
        # Do a shallow copy to preserve immutability
        new_value = copy.copy(value)
        if value.expr:
            # We use a Null expr instead of None here, because when evaluating an expression,
            # MiniWDL applies that expression to the result value *and* all values it contains that
            # have None expressions. Using a Null expression here protects nested values that
            # didn't really get created by the current expression from being attributed to it, while
            # still cutting the reference to the parsed WDL document.
            new_value._expr = WDL.Expr.Null(value.expr.pos)
        else:
            new_value._expr = value.expr
        return new_value

    return map_over_typed_value(value, predicate)


# TODO: We want to type this to say, for anything descended from a WDL type, we
# return something descended from the same WDL type or a null. But I can't
# quite do that with generics, since you could pass in some extended WDL value
# type we've never heard of and expect to get one of those out.
#
# For now we assume that any types extending the WDL value types will implement
# compatible constructors.
def map_over_typed_value(
    value: WDL.Value.Base, transform: Callable[[WDL.Value.Base], WDL.Value.Base]
) -> WDL.Value.Base:
    """
    Apply a transform to a WDL value and all contained WDL values.
    :param value: WDL value to transform
    :param transform: Function that takes a WDL value and returns a new WDL value
    :return: New transformed WDL value
    """
    if isinstance(value, WDL.Value.Array):
        # This is an array, so recurse on the items
        value = WDL.Value.Array(
            value.type.item_type,
            [map_over_typed_value(v, transform) for v in value.value],
            value.expr,
        )
    elif isinstance(value, WDL.Value.Map):
        # This is a map, so recurse on the members of the items, which are tuples (but not wrapped as WDL Pair objects)
        # TODO: Can we avoid a cast in a comprehension if we get MyPy to know that each pair is always a 2-element tuple?
        value = WDL.Value.Map(
            value.type.item_type,
            [
                cast(
                    tuple[WDL.Value.Base, WDL.Value.Base],
                    tuple(map_over_typed_value(v, transform) for v in pair),
                )
                for pair in value.value
            ],
            value.expr,
        )
    elif isinstance(value, WDL.Value.Pair):
        # This is a pair, so recurse on the left and right items
        value = WDL.Value.Pair(
            value.type.left_type,
            value.type.right_type,
            cast(
                tuple[WDL.Value.Base, WDL.Value.Base],
                tuple(map_over_typed_value(v, transform) for v in value.value),
            ),
            value.expr,
        )
    elif isinstance(value, WDL.Value.Struct):
        # This is a struct, so recurse on the values in the backing dict
        value = WDL.Value.Struct(
            cast(Union[WDL.Type.StructInstance, WDL.Type.Object], value.type),
            {k: map_over_typed_value(v, transform) for k, v in value.value.items()},
            value.expr,
        )
    # Run the predicate on the final value
    return transform(value)


def map_over_typed_inodes_in_value(
    value: WDL.Value.Base, transform: INodeTransform
) -> WDL.Value.Base:
    """
    Run all File values embedded in the given value through the given
    transformation function.

    The transformation function must not mutate the original File.

    If the transform returns None, the file value is changed to Null.

    The transform has access to the type information for the value, so it knows
    if it may return None, depending on if the value is optional or not.

    The transform is *allowed* to return None only if the mapping result won't
    actually be used, to allow for scans. So error checking needs to be part of
    the transform itself.
    """

    def predicate(value: WDL.Value.Base) -> WDL.Value.Base:
        if is_inode(value):
            # This is a File or Directory so we need to process it
            orig_stored_value = value.value
            transformed = transform(value)
            assert (
                value.value == orig_stored_value
            ), "Transformation mutated the original"
            if transformed is None:
                # Assume the transform checked types if we actually care about the
                # result.
                logger.warning("%s became Null", value)
                return WDL.Value.Null()
            else:
                # Pass along the transformed result
                return transformed
        return value

    return map_over_typed_value(value, predicate)


def ensure_null_inodes_are_nullable(
    value: WDL.Value.Base, original_value: WDL.Value.Base, expected_type: WDL.Type.Base
) -> None:
    """
    Run through all nested values embedded in the given value and check that the null values are valid.

    If a null value is found that does not have a valid corresponding expected_type, raise an error

    (This is currently only used to check that null values arising from
    File/Directory coercion are in locations with a nullable type. If this is
    to be used elsewhere, the error message should be changed to describe the
    appropriate types and not just talk about files.)

    For example:
    If one of the nested values is null but the equivalent nested expected_type is not optional, a FileNotFoundError will be raised
    :param value: WDL base value to check. This is the WDL value that has been transformed and has the null elements
    :param original_value: The original WDL base value prior to the transformation. Only used for error messages
    :param expected_type: The WDL type of the value
    """
    if is_inode(value):
        pass
    elif isinstance(value, WDL.Value.Array) and isinstance(
        expected_type, WDL.Type.Array
    ):
        for elem, orig_elem in zip(value.value, original_value.value):
            ensure_null_inodes_are_nullable(elem, orig_elem, expected_type.item_type)
    elif isinstance(value, WDL.Value.Map) and isinstance(expected_type, WDL.Type.Map):
        for pair, orig_pair in zip(value.value, original_value.value):
            # The key of the map cannot be optional or else it is not serializable, so we only need to check the value
            ensure_null_inodes_are_nullable(
                pair[1], orig_pair[1], expected_type.item_type[1]
            )
    elif isinstance(value, WDL.Value.Pair) and isinstance(expected_type, WDL.Type.Pair):
        ensure_null_inodes_are_nullable(
            value.value[0], original_value.value[0], expected_type.left_type
        )
        ensure_null_inodes_are_nullable(
            value.value[1], original_value.value[1], expected_type.right_type
        )
    elif isinstance(value, WDL.Value.Struct) and isinstance(
        expected_type, WDL.Type.StructInstance
    ):
        for (k, v), (_, orig_v) in zip(
            value.value.items(), original_value.value.items()
        ):
            # The parameters method for WDL.Type.StructInstance returns the values rather than the dictionary
            # While dictionaries are ordered, this should be more robust; the else branch should never be hit
            if expected_type.members is not None:
                ensure_null_inodes_are_nullable(v, orig_v, expected_type.members[k])
    elif isinstance(value, WDL.Value.Null):
        if not expected_type.optional:
            raise FileNotFoundError(
                errno.ENOENT, os.strerror(errno.ENOENT), original_value.value
            )
    else:
        # Don't check other (unsupported?) types
        return


class WDLBaseJob(Job):
    """
    Base job class for all WDL-related jobs.

    Responsible for post-processing returned bindings, to do things like add in
    null values for things not defined in a section. Post-processing operations
    can be added onto any job before it is saved, and will be applied as long
    as the job's run method calls postprocess().

    Also responsible for remembering the Toil WDL configuration keys and values.
    """

    def __init__(self, wdl_options: WDLContext, **kwargs: Any) -> None:
        """
        Make a WDL-related job.

        Makes sure the global recursive call limit is high enough to allow
        MiniWDL's extremely deep WDL structures to be pickled. We handle this
        in the constructor because it needs to happen in the leader and the
        worker before a job body containing MiniWDL structures can be saved.
        """

        # Default everything to being a local job
        if "local" not in kwargs:
            kwargs["local"] = True

        super().__init__(**kwargs)

        # The jobs can't pickle under the default Python recursion limit of
        # 1000 because MiniWDL data structures are very deep.
        # TODO: Dynamically determine how high this needs to be to serialize the structures we actually have.
        # TODO: Make sure C-level stack size is also big enough for this.
        sys.setrecursionlimit(10000)

        # We need an ordered list of postprocessing steps to apply, because we
        # may have coalesced postprocessing steps deferred by several levels of
        # jobs returning other jobs' promised RVs.
        self._postprocessing_steps: list[tuple[str, str | Promised[WDLBindings]]] = []

        self._wdl_options = wdl_options

        assert self._wdl_options.get("container") is not None

    # TODO: We're not allowed by MyPy to override a method and widen the return
    # type, so this has to be Any.
    def run(self, file_store: AbstractFileStore) -> Any:
        """
        Run a WDL-related job.

        Remember to decorate non-trivial overrides with :func:`report_wdl_errors`.
        """
        # Make sure that pickle is prepared to save our return values, which
        # might take a lot of recursive calls. TODO: This might be because
        # bindings are actually linked lists or something?
        sys.setrecursionlimit(10000)

    def then_underlay(self, underlay: Promised[WDLBindings]) -> None:
        """
        Apply an underlay of backup bindings to the result.
        """
        logger.debug("Underlay %s after %s", underlay, self)
        self._postprocessing_steps.append(("underlay", underlay))

    def then_remove(self, remove: Promised[WDLBindings]) -> None:
        """
        Remove the given bindings from the result.
        """
        logger.debug("Remove %s after %s", remove, self)
        self._postprocessing_steps.append(("remove", remove))

    def then_namespace(self, namespace: str) -> None:
        """
        Put the result bindings into a namespace.
        """
        logger.debug("Namespace %s after %s", namespace, self)
        self._postprocessing_steps.append(("namespace", namespace))

    def then_overlay(self, overlay: Promised[WDLBindings]) -> None:
        """
        Overlay the given bindings on top of the (possibly namespaced) result.
        """
        logger.debug("Overlay %s after %s", overlay, self)
        self._postprocessing_steps.append(("overlay", overlay))

    def remove_expr_from_bindings(self, bindings: WDLBindings) -> WDLBindings:
        # We have to throw out the expressions because they drag the entire WDL document into the WDL outputs
        # which causes duplicate pickling and linear growth in scatter memory usage
        return bindings.map(
            lambda b: WDL.Env.Binding(b.name, remove_expr_from_value(b.value), b.info)
        )

    def postprocess(self, bindings: WDLBindings) -> WDLBindings:
        """
        Apply queued changes to bindings.

        Should be applied by subclasses' run() implementations to their return
        values.
        """

        for action, argument in self._postprocessing_steps:

            logger.debug("Apply postprocessing step: (%s, %s)", action, argument)

            # Interpret the mini language of postprocessing steps.
            # These are too small to justify being their own separate jobs.
            if action == "underlay":
                if not isinstance(argument, WDL.Env.Bindings):
                    raise RuntimeError("Wrong postprocessing argument type")
                # We want to apply values from the underlay if not set in the bindings
                bindings = combine_bindings([bindings, argument.subtract(bindings)])
            elif action == "remove":
                if not isinstance(argument, WDL.Env.Bindings):
                    raise RuntimeError("Wrong postprocessing argument type")
                # We need to take stuff out of scope
                bindings = bindings.subtract(argument)
            elif action == "namespace":
                if not isinstance(argument, str):
                    raise RuntimeError("Wrong postprocessing argument type")
                # We are supposed to put all our results in a namespace
                bindings = bindings.wrap_namespace(argument)
            elif action == "overlay":
                if not isinstance(argument, WDL.Env.Bindings):
                    raise RuntimeError("Wrong postprocessing argument type")
                # We want to apply values from the overlay over the bindings
                bindings = combine_bindings([bindings.subtract(argument), argument])
            else:
                raise RuntimeError(f"Unknown postprocessing action {action}")
        bindings = self.remove_expr_from_bindings(bindings)
        return bindings

    def defer_postprocessing(self, other: WDLBaseJob) -> None:
        """
        Give our postprocessing steps to a different job.

        Use this when you are returning a promise for bindings, on the job that issues the promise.
        """

        other._postprocessing_steps += self._postprocessing_steps
        self._postprocessing_steps = []

        logger.debug("Assigned postprocessing steps from %s to %s", self, other)


@dataclass
class ToilRequirements:
    """
    Resources requested by a WDL task.
    """
    # Fill these in with not-None if the workflow asks for each resource.
    memory: int | None = None
    cores: float | None = None
    disk: int | None = None
    accelerators: list[AcceleratorRequirement] | None = None
    preemptible: bool | None = None


def compute_requirements(
    task: WDL.Tree.Task,
    config: Config,
    runtime_bindings: WDLBindings,
    hints: dict[str, WDL.Value.Base],
) -> tuple[ToilRequirements, dict[str | None, int]]:
    """
    Get the resources a WDL task needs, and its disk mount points and sizes.

    Runtime and requirements values take precedence over hints.
    """
    reqs = ToilRequirements()

    # Hints can't ask for more than these.
    cores_limit: float = config.maxCores
    memory_limit: int = config.maxMemory
    if config.batchSystem == "single_machine":
        cores_limit = min(cores_limit, cpu_count())
        memory_limit = min(memory_limit, physicalMemory())

    if runtime_bindings.has_binding("cpu"):
        cpu_spec: int = runtime_bindings.resolve("cpu").value
        reqs.cores = float(cpu_spec)
    elif "max_cpu" in hints:
        # If hints contains max_cpu binding, we want to use the suggested for 
        # runtime.cores up to the available max cores
        max_cpu = hints["max_cpu"]
        if (
            isinstance(max_cpu, (WDL.Value.Int, WDL.Value.Float))
            and max_cpu.value > 0
        ):
            reqs.cores = float(
                min(float(max_cpu.value), cores_limit)
            )
        else:
            logger.warning(
                "Ignoring max_cpu hint %s for task %s", max_cpu, task.name
            )

    if runtime_bindings.has_binding("memory"):
        # Get the memory requirement and convert to bytes
        memory_spec: int | str = runtime_bindings.resolve("memory").value
        if isinstance(memory_spec, str):
            memory_spec = human2bytes(memory_spec)
        reqs.memory = memory_spec
    elif "max_memory" in hints:
        # If hints contains max_memory binding, we want to use the suggested for 
        # runtime.memory
        max_memory = hints["max_memory"]
        max_memory_bytes: int | None = None
        if isinstance(max_memory, WDL.Value.Int):
            max_memory_bytes = max_memory.value
        elif isinstance(max_memory, WDL.Value.String):
            try:
                max_memory_bytes = human2bytes(max_memory.value)
            except (ValueError, RuntimeError):
                pass
        if max_memory_bytes is not None and max_memory_bytes > 0:
            reqs.memory = min(max_memory_bytes, memory_limit)
        else:
            logger.warning(
                "Ignoring max_memory hint %s for task %s",
                max_memory,
                task.name,
            )

    mount_spec: dict[str | None, int] = dict()
    if runtime_bindings.has_binding("disks"):
        # Miniwdl doesn't have this, but we need to be able to parse things like:
        # local-disk 5 SSD
        # which would mean we need 5 GB space. Cromwell docs for this are at https://cromwell.readthedocs.io/en/stable/RuntimeAttributes/#disks
        # We ignore all disk types, and complain if the mount point is not `local-disk`.
        disks_spec: list[WDL.Value.String] | str = runtime_bindings.resolve(
            "disks"
        ).value
        if isinstance(disks_spec, list):
            # SPEC says to use the first one
            # the parser gives an array of WDL string objects
            all_specs = [part.value for part in disks_spec]
        else:
            all_specs = disks_spec.split(",")
        # Sum up the space in each disk specification
        total_bytes: float = 0
        for spec in all_specs:
            specified_mount_point, part_size, part_suffix = parse_disks(
                spec, disks_spec
            )
            per_part_size = convert_units(part_size, part_suffix)
            total_bytes += per_part_size
            if mount_spec.get(specified_mount_point) is not None:
                if specified_mount_point is not None:
                    # raise an error as all mount points must be unique
                    raise ValueError(
                        f"Could not parse disks = {disks_spec} because the mount point {specified_mount_point} is specified multiple times"
                    )
                else:
                    raise ValueError(
                        f"Could not parse disks = {disks_spec} because the mount point is omitted more than once"
                    )

            # TODO: we always ignore the disk type and assume we have the right one.
            mount_spec[specified_mount_point] = int(per_part_size)
        reqs.disk = int(total_bytes)

    if not runtime_bindings.has_binding(
        "gpu"
    ) and task.effective_wdl_version in ("1.0", "draft-2"):
        # For old WDL versions, guess whether the task wants GPUs if not specified.
        use_gpus = (
            runtime_bindings.has_binding("gpuCount")
            or runtime_bindings.has_binding("gpuType")
            or runtime_bindings.has_binding("nvidiaDriverVersion")
        )
    else:
        # The gpu field is the WDL 1.1 standard with a default value of false,
        # so in 1.1+ documents, this field will be the absolute
        # truth on whether to use GPUs or not.
        # Fields such as gpuType and gpuCount will control what GPUs are provided.
        use_gpus = cast(
            WDL.Value.Boolean, runtime_bindings.get("gpu", WDL.Value.Boolean(False))
        ).value

    if use_gpus:
        # We want to have GPUs
        # TODO: actually coerce types here instead of casting to detect user mistakes
        # Get the GPU count if set, or 1 if not,
        gpu_count: int
        if runtime_bindings.has_binding("gpuCount"):
            gpu_count = cast(
                WDL.Value.Int, runtime_bindings.resolve("gpuCount")
            ).value
        elif isinstance(hints.get("gpu"), WDL.Value.Int):
            # The gpu hint can give the minimum number of GPUs.
            gpu_count = hints["gpu"].value
        else:
            gpu_count = 1
        # Get the GPU model constraint if set, or None if not
        gpu_model: str | None
        if runtime_bindings.has_binding("gpuType"):
            gpu_model = cast(
                Union[WDL.Value.String, WDL.Value.Null],
                runtime_bindings.resolve("gpuType"),
            ).value
        elif isinstance(hints.get("gpu"), WDL.Value.String):
            # The gpu hint can give the GPU model.
            gpu_model = hints["gpu"].value
        else:
            gpu_model = None
        # We can't enforce a driver version, but if an nvidia driver
        # version is set, manually set nvidia brand
        gpu_brand: str | None = (
            "nvidia"
            if runtime_bindings.has_binding("nvidiaDriverVersion")
            else None
        )
        # Make a dict from this
        accelerator_spec: dict[str, str | int] = {"kind": "gpu", "count": gpu_count}
        if gpu_model is not None:
            accelerator_spec["model"] = gpu_model
        if gpu_brand is not None:
            accelerator_spec["brand"] = gpu_brand

        accelerator_requirement = parse_accelerator(accelerator_spec)
        reqs.accelerators = [accelerator_requirement]

    if isinstance(hints.get("short_task"), WDL.Value.Boolean) and hints[
        "short_task"
    ].value:
        # Short tasks can run on preemptible nodes.
        reqs.preemptible = True

    return reqs, mount_spec


class WDLTaskWrapperJob(WDLBaseJob):
    """
    Job that determines the resources needed to run a WDL job.

    Responsible for evaluating the input declarations for unspecified inputs,
    evaluating the runtime section, and scheduling or chaining to the real WDL
    job.

    All bindings are in terms of task-internal names.
    """

    def __init__(
        self,
        task: WDL.Tree.Task,
        prev_node_results: Sequence[Promised[WDLBindings]],
        enclosing_bindings: WDLBindings,
        task_id: list[str],
        wdl_options: WDLContext,
        **kwargs: Any,
    ) -> None:
        """
        Make a new job to determine resources and run a task.

        :param enclosing_bindings: Bindings in the enclosing section,
            containing files not to clean up. Files that are passed as inputs
            but not uses as outputs or present in the enclosing section
            bindings will be deleted after the task call completes.

        :param namespace: The namespace that the task's *contents* exist in.
               The caller has already added the task's own name.
        """
        # task_path in wdl_options is like the namespace, but including subscript numbers for scatters
        super().__init__(
            unitName=wdl_options["task_path"] + ".inputs",
            displayName=wdl_options["namespace"] + ".inputs",
            wdl_options=wdl_options,
            **kwargs,
        )

        logger.info(
            "Preparing to run task code for %s as %s",
            task.name,
            wdl_options["namespace"],
        )
        log_bindings(logger.debug, "Incoming bindings:", prev_node_results)

        self._task = task
        self._prev_node_results = prev_node_results
        self._enclosing_bindings = enclosing_bindings
        self._task_id = task_id

    @report_wdl_errors("evaluate task code", exit=True)
    def run(self, file_store: AbstractFileStore) -> Promised[WDLBindings]:
        """
        Evaluate inputs and runtime and schedule the task.
        """
        super().run(file_store)
        logger.info(
            "Evaluating inputs and runtime for task %s (%s) called as %s",
            self._task.name,
            self._task_id,
            self._wdl_options["namespace"],
        )

        # Set up the WDL standard library
        standard_library = ToilWDLStdLibBase(file_store, self._wdl_options)

        # Combine the bindings we get from previous jobs.
        # For a task we are only passed the inside-the-task namespace.
        bindings = combine_bindings(unwrap_all(self._prev_node_results))

        # At this point we have what MiniWDL would call the "inputs" to the
        # call (i.e. what you would put in a JSON file, without any defaulted
        # or calculated inputs filled in).
        cached_result, cache_key = poll_execution_cache(self._task, bindings)
        if cached_result is not None:
            # Virtualize any files we loaded from the cache, to maintain the
            # invariant that they are in the job store, and to avoid
            # re-virtualizing them later if they pass through other tasks. This
            # should mostly be symlinking because we are probably using the
            # FileJobStore.
            #
            # TODO: Allow just propagating things through by normal path
            # reference into the cache?
            #
            # TODO: What if the same file is passed through several tasks, and
            # we get cache hits on those tasks? Won't we upload it several
            # times?

            # Load output bindings from the cache
            cached_bindings = virtualize_inodes(
                cached_result, standard_library, enforce_existence=False
            )

            # Throw away anything input but not available outside the call or
            # output.
            delete_dead_files(
                bindings, [cached_bindings, self._enclosing_bindings], file_store
            )

            # Postprocess and ship the output bindings.
            return self.postprocess(cached_bindings)

        if self._task.inputs:
            logger.debug("Evaluating task code")
            # Evaluate all the inputs that aren't pre-set
            bindings = evaluate_decls_to_bindings(
                self._task.inputs,
                bindings,
                standard_library,
                include_previous=True,
                expressions_are_defaults=True,
            )
        if self._task.postinputs:
            # Evaluate all the postinput decls.
            # We need these in order to evaluate the runtime.
            # TODO: What if they wanted resources from the runtime?
            bindings = evaluate_decls_to_bindings(
                self._task.postinputs, bindings, standard_library, include_previous=True
            )

        log_bindings(logger.debug, "Task bindings:", [bindings])

        # Evaluate the runtime section
        runtime_bindings = evaluate_call_inputs(
            self._task, self._task.runtime, bindings, standard_library
        )
        # Apply runtime and requirements overrides from the workflow inputs,
        # in the same order as MiniWDL.
        for namespace in ("runtime", "requirements"):
            for override in bindings.enter_namespace(namespace):
                runtime_bindings = runtime_bindings.bind(override.name, override.value)

        # Evaluate the hints section, with hint overrides from the workflow
        # inputs applied.
        hints = WDL.runtime.task._eval_task_hints(
            self._task, bindings, bindings, standard_library
        )
        logger.debug(
            "Task hints: %s", {name: value.json for name, value in hints.items()}
        )
        
        reqs, mount_spec = compute_requirements(
            self._task, file_store.jobStore.config, runtime_bindings, hints
        )

        task_wdl_options = self._wdl_options.copy()
        # A task is not guaranteed to have access to the current execution
        # directory, so get rid of it. The execution directory also is not
        # needed as all files will be virtualized
        task_wdl_options.pop("execution_dir")
        # Schedule to get resources. Pass along the bindings from evaluating
        # all the inputs and decls, and the runtime, with files virtualized.
        run_job = WDLTaskJob(
            self._task,
            virtualize_inodes(bindings, standard_library, enforce_existence=False),
            virtualize_inodes(
                runtime_bindings, standard_library, enforce_existence=False
            ),
            self._enclosing_bindings,
            self._task_id,
            cores=reqs.cores or self.cores,
            memory=reqs.memory or self.memory,
            disk=reqs.disk or self.disk,
            accelerators=reqs.accelerators or self.accelerators,
            preemptible=reqs.preemptible or self.preemptible,
            mount_spec=mount_spec,
            wdl_options=task_wdl_options,
            cache_key=cache_key,
        )
        # Run that as a child
        self.addChild(run_job)

        # Give it our postprocessing steps
        self.defer_postprocessing(run_job)

        # And return its result.
        return run_job.rv()


class WDLTaskJob(WDLBaseJob):
    """
    Job that runs a WDL task.

    Responsible for re-evaluating input declarations for unspecified inputs,
    evaluating the runtime section, re-scheduling if resources are not
    available, running any command, and evaluating the outputs.

    All bindings are in terms of task-internal names.
    """

    def __init__(
        self,
        task: WDL.Tree.Task,
        task_internal_bindings: Promised[WDLBindings],
        runtime_bindings: Promised[WDLBindings],
        enclosing_bindings: WDLBindings,
        task_id: list[str],
        mount_spec: dict[str | None, int],
        wdl_options: WDLContext,
        cache_key: str | None = None,
        **kwargs: Any,
    ) -> None:
        """
        Make a new job to run a task.

        :param enclosing_bindings: Bindings outside the workflow call, with
            files that should not be cleaned up at the end of the task.

        :param namespace: The namespace that the task's *contents* exist in.
               The caller has already added the task's own name.
        """

        # This job should not be local because it represents a real workflow task.
        # task_path in wdl_options is like the namespace, but including subscript numbers for scatters
        super().__init__(
            unitName=wdl_options["task_path"] + ".command",
            displayName=wdl_options["namespace"] + ".command",
            local=False,
            wdl_options=wdl_options,
            **kwargs,
        )

        logger.info(
            "Preparing to run task %s as %s", task.name, wdl_options["namespace"]
        )
        log_bindings(logger.debug, "Internal bindings:", [task_internal_bindings])
        log_bindings(logger.debug, "Runtime bindings:", [runtime_bindings])

        self._task = task
        self._task_internal_bindings = task_internal_bindings
        self._runtime_bindings = runtime_bindings
        self._enclosing_bindings = enclosing_bindings
        self._task_id = task_id
        self._cache_key = cache_key
        self._mount_spec = mount_spec

    def handle_injection_messages(
        self, outputs_library: ToilWDLStdLibTaskOutputs
    ) -> None:
        """
        Handle any data received from injected runtime code in the container.
        """

        message_files = outputs_library._glob(
            WDL.Value.String(os.path.join(INJECTED_MESSAGE_DIR, "*"))
        )
        logger.debug("Handling message files: %s", message_files)
        for message_file in message_files.value:
            handle_message_file(message_file.value)

    ###
    # Helper functions to work out what containers runtime we can use
    ###

    def can_fake_root(self) -> bool:
        """
        Determine if --fakeroot is likely to work for Singularity.
        """

        # We need to have an entry for our user in /etc/subuid to grant us a range of UIDs to use, for fakeroot to work.
        try:
            subuid_file = open("/etc/subuid")
        except OSError as e:
            logger.warning(
                "Cannot open /etc/subuid due to %s; assuming no subuids available", e
            )
            return False
        username = get_user_name()
        for line in subuid_file:
            if line.split(":")[0].strip() == username:
                # We have a line assigning subuids
                return True
        # If there is no line, we have no subuids
        logger.warning("No subuids are assigned to %s; cannot fake root.", username)
        return False

    def can_mount_proc(self) -> bool:
        """
        Determine if --containall will work for Singularity. On Kubernetes, this will result in operation not permitted
        See: https://github.com/apptainer/singularity/issues/5857

        So if Kubernetes is detected, return False
        :return: bool
        """
        return "KUBERNETES_SERVICE_HOST" not in os.environ

    def ensure_mount_point(
        self, file_store: AbstractFileStore, mount_spec: dict[str | None, int]
    ) -> dict[str, str]:
        """
        Ensure the mount point sources are available.

        Will check if the mount point source has the requested amount of space available.

        Note: We are depending on Toil's job scheduling backend to error when the sum of multiple mount points disk requests is greater than the total available
        For example, if a task has two mount points request 100 GB each but there is only 100 GB available, the df check may pass
        but Toil should fail to schedule the jobs internally

        :param mount_spec: Mount specification from the disks attribute in the WDL task. Is a dict where key is the mount point target and value is the size
        :param file_store: File store to create a tmp directory for the mount point source
        :return: Dict mapping mount point target to mount point source
        """
        logger.debug("Detected mount specifications, creating mount points.")
        mount_src_mapping = {}
        # Create one tmpdir to encapsulate all mount point sources, each mount point will be associated with a subdirectory
        tmpdir = file_store.getLocalTempDir()

        # The POSIX standard doesn't specify how to escape spaces in mount points and file system names
        # The only defect of this regex is if the target mount point is the same format as the df output
        # It is likely reliable enough to trust the user has not created a mount with a df output-like name
        regex_df = re.compile(r".+ \d+ +\d+ +(\d+) +\d+% +.+")
        total_mount_size = sum(mount_spec.values())
        try:
            # Use arguments from the df POSIX standard
            df_line = subprocess.check_output(
                ["df", "-k", "-P", tmpdir], encoding="utf-8"
            ).split("\n")[1]
            m = re.match(regex_df, df_line)
            if m is None:
                logger.debug("Output of df may be malformed: %s", df_line)
                logger.warning(
                    "Unable to check disk requirements as output of 'df' command is malformed. Will assume storage is always available."
                )
            else:
                # Block size will always be 1024
                available_space = int(m[1]) * 1024
                if available_space < total_mount_size:
                    # We do not have enough space available for this mount point
                    # An omitted mount point is the task's execution directory so show that to the user instead
                    raise InsufficientMountDiskSpace(
                        [
                            (
                                mount_point
                                if mount_point is not None
                                else "/mnt/miniwdl_task_container/work"
                            )
                            for mount_point in mount_spec.keys()
                        ],
                        total_mount_size,
                        available_space,
                    )
        except subprocess.CalledProcessError as e:
            # If df somehow isn't available
            logger.debug("Unable to call df. stdout: %s stderr: %s", e.stdout, e.stderr)
            logger.warning(
                "Unable to check disk requirements as call to 'df' command failed. Will assume storage is always available."
            )
        for mount_target in mount_spec.keys():
            # Create a new subdirectory for each mount point
            source_location = os.path.join(tmpdir, str(uuid.uuid4()))
            os.mkdir(source_location)
            if mount_target is not None:
                # None represents an omitted mount point, which will default to the task's work directory. MiniWDL's internals will mount the task's work directory by itself
                mount_src_mapping[mount_target] = source_location
        return mount_src_mapping

    @report_wdl_errors("run task command", exit=True)
    def run(self, file_store: AbstractFileStore) -> Promised[WDLBindings]:
        """
        Actually run the task.
        """
        super().run(file_store)
        logger.info(
            "Running task command for %s (%s) called as %s",
            self._task.name,
            self._task_id,
            self._wdl_options["namespace"],
        )

        # If we grab a container by relative path we'll need it relative to the
        # leader execution directory.
        leader_execution_dir = self._wdl_options.get("execution_dir", ".")

        # Pick a host directory for if we use a container.
        host_dir = file_store.localTempDir

        # Adjust the wdl_options so everything sees the working directory of
        # the command as the working directory.
        wdl_options: WDLContext = self._wdl_options.copy()
        # Need to work relative to the command's working directory.
        # MiniWDL guarantees that this will be "work" under the host directory.
        # MiniWDL also insists on creating it.
        wdl_options["execution_dir"] = os.path.join(host_dir, "work")
        # source_dir must come from pos.abspath, since Toil always loads WDL
        # via URI and task.source_dir only recognizes bare local paths.
        wdl_options["source_dir"] = urljoin(self._task.pos.abspath, ".")

        # Set up the WDL standard library.
        # We process nonexistent files in WDLTaskWrapperJob as those must be
        # run locally, so don't try to devirtualize them.
        standard_library = ToilWDLStdLibBase(file_store, wdl_options=wdl_options)

        # Create mount points and get a mapping of target mount points to locations on disk
        mount_mapping = self.ensure_mount_point(file_store, self._mount_spec)

        # Get the bindings from after the input section
        bindings = unwrap(self._task_internal_bindings)
        # And the bindings from evaluating the runtime section
        runtime_bindings = unwrap(self._runtime_bindings)

        log_bindings(logger.debug, "Internal bindings:", [bindings])
        log_bindings(logger.debug, "Runtime bindings:", [runtime_bindings])

        # We have all the resources we need, so run the task

        if shutil.which("singularity") and self._wdl_options.get("container") in [
            "singularity",
            "auto",
        ]:
            # Prepare to use Singularity. We will need plenty of space to
            # download images.
            # Default the Singularity and MiniWDL cache directories. This sets the cache to the same place as
            # Singularity/MiniWDL's default cache directory, unless --runDir was used, in which case we put
            # them under <runDir>/image-cache to match Toil's other --runDir-derived paths.
            # With launch-cluster, the singularity and miniwdl cache is set to /var/lib/toil in abstractProvisioner.py
            # A current limitation with the singularity/miniwdl cache is it cannot check for image updates if the
            # filename is the same
            run_dir = self._wdl_options.get("run_dir")
            if run_dir is not None:
                singularity_cache = os.path.join(run_dir, "image-cache", "singularity")
                miniwdl_singularity_cache = os.path.join(
                    run_dir, "image-cache", "miniwdl"
                )
            else:
                singularity_cache = os.path.join(os.path.expanduser("~"), ".singularity")
                miniwdl_singularity_cache = os.path.join(
                    os.path.expanduser("~"), ".cache/miniwdl"
                )

            # Cache Singularity's layers somewhere known to have space
            os.environ["SINGULARITY_CACHEDIR"] = os.environ.get(
                "SINGULARITY_CACHEDIR", singularity_cache
            )

            # Make sure it exists.
            os.makedirs(os.environ["SINGULARITY_CACHEDIR"], exist_ok=True)

            # Cache Singularity images for the workflow on this machine.
            # Since MiniWDL does only within-process synchronization for pulls,
            # we also will need to pre-pull one image into here at a time.
            os.environ["MINIWDL__SINGULARITY__IMAGE_CACHE"] = os.environ.get(
                "MINIWDL__SINGULARITY__IMAGE_CACHE", miniwdl_singularity_cache
            )

            # Make sure it exists.
            os.makedirs(os.environ["MINIWDL__SINGULARITY__IMAGE_CACHE"], exist_ok=True)

            # Run containers with Singularity
            TaskContainerImplementation: type[TaskContainer] = SingularityContainer
        elif self._wdl_options.get("container") in ["docker", "auto"]:
            # Run containers with Docker
            # TODO: Poll if it is available and don't just try and fail.
            # TODO: Detect if the container image specifically needs Singularity instead.
            TaskContainerImplementation = SwarmContainer
            if (
                runtime_bindings.has_binding("gpuType")
                or runtime_bindings.has_binding("gpuCount")
                or runtime_bindings.has_binding("nvidiaDriverVersion")
            ):
                # Complain to the user that this is unlikely to work.
                logger.warning(
                    "Running job that might need accelerators with Docker. "
                    "Accelerator and GPU support "
                    "is not yet implemented in the MiniWDL Docker "
                    "containerization implementation."
                )
            if runtime_bindings.has_binding("memory") and human2bytes(
                runtime_bindings.resolve("memory").value
            ) < human2bytes("4MiB"):
                runtime_bindings.resolve("memory").value = "4MiB"
        else:
            raise RuntimeError(
                f"Could not find a working container engine to use; told to use {self._wdl_options.get('container')}"
            )

        # Set up the MiniWDL container running stuff
        miniwdl_logger = logging.getLogger("MiniWDL")
        miniwdl_config = WDL.runtime.config.Loader(miniwdl_logger)
        if not getattr(TaskContainerImplementation, "toil_initialized__", False):
            # Initialize the container system
            TaskContainerImplementation.global_init(miniwdl_config, miniwdl_logger)

            # TODO: We don't want to use MiniWDL's resource limit logic, but
            # we'd have to get at the _SubprocessScheduler that is internal to
            # the WDL.runtime.backend.cli_subprocess.SubprocessBase class to
            # hack it out of e.g. SingularityContainer, so for now we bring it
            # up. If we don't do this, we error out trying to make
            # _SubprocessScheduler instances because its class-level condition
            # variable doesn't exist.
            TaskContainerImplementation.detect_resource_limits(
                miniwdl_config, miniwdl_logger
            )

            # And remember we did it
            setattr(TaskContainerImplementation, "toil_initialized__", True)
            # TODO: not thread safe!

        task_path = self._wdl_options["task_path"]

        if self._task.command:
            # When the command string references a File, we need to get a path
            # to the file on a local disk, which the command will be able to
            # actually use, accounting for e.g. containers.
            #
            # TODO: Figure out when the command template actually uses File
            # values and lazily download them.
            #
            # For now we just grab all the File values in the inside-the-task
            # environment, since any of them *might* be used.
            #
            # Some also might be expected to be adjacent to files that are
            # used, like a BAI that doesn't get referenced in a command line
            # but must be next to its BAM.
            #
            # TODO: MiniWDL can parallelize the fetch
            bindings = devirtualize_inodes(bindings, standard_library)

            # Make the container object
            # TODO: What is this?
            run_id = str(uuid.uuid4())
            task_container = TaskContainerImplementation(
                miniwdl_config, run_id, host_dir
            )

            if isinstance(task_container, SingularityContainer):
                # We need to patch the Singularity container run invocation

                # We might need to send GPUs and the current miniwdl doesn't do
                # that for Singularity. And we might need to *not* try and use
                # --fakeroot if we lack sub-UIDs. So we sneakily monkey patch it
                # here.
                original_run_invocation = task_container._run_invocation

                def patched_run_invocation(*args: Any, **kwargs: Any) -> list[str]:
                    """
                    Invoke the original _run_invocation to get a base Singularity
                    command line, and then adjust the result to pass GPUs and not
                    fake root if needed.
                    """
                    command_line: list[str] = original_run_invocation(*args, **kwargs)

                    logger.debug("MiniWDL wants to run command line: %s", command_line)

                    # "exec" can be at index 1 or 2 depending on if we have a --verbose.
                    subcommand_index = 2 if command_line[1] == "--verbose" else 1

                    if "--fakeroot" in command_line and not self.can_fake_root():
                        # We can't fake root so don't try.
                        command_line.remove("--fakeroot")

                    # If on Kubernetes and proc cannot be mounted, get rid of --containall
                    if "--containall" in command_line and not self.can_mount_proc():
                        command_line.remove("--containall")

                    extra_flags: set[str] = set()
                    accelerators_needed: list[AcceleratorRequirement] | None = (
                        self.accelerators
                    )
                    local_accelerators = get_individual_local_accelerators()
                    if accelerators_needed is not None:
                        for accelerator in accelerators_needed:
                            # This logic will not work if a workflow needs to specify multiple GPUs of different types
                            # Right now this assumes all GPUs on the node are the same; we only look at the first available GPU
                            # and assume homogeneity
                            # This shouldn't cause issues unless a user has a very odd machine setup, which should be rare
                            if accelerator["kind"] == "gpu":
                                # Grab detected GPUs
                                local_gpus: list[str | None] = [
                                    accel["brand"]
                                    for accel in local_accelerators
                                    if accel["kind"] == "gpu"
                                ] or [None]
                                # Tell singularity the GPU type
                                gpu_brand = accelerator.get("brand") or local_gpus[0]
                                if gpu_brand == "nvidia":
                                    # Tell Singularity to expose nvidia GPUs
                                    extra_flags.add("--nv")
                                elif gpu_brand == "amd":
                                    # Tell Singularity to expose ROCm GPUs
                                    extra_flags.add("--rocm")
                                else:
                                    raise RuntimeError(
                                        "Cannot expose allocated accelerator %s to Singularity job",
                                        accelerator,
                                    )

                    for flag in extra_flags:
                        # Put in all those flags
                        command_line.insert(subcommand_index + 1, flag)

                    logger.debug("Amended command line to: %s", command_line)

                    # Return the modified command line
                    return command_line

                # Apply the patch
                task_container._run_invocation = patched_run_invocation  # type: ignore

                singularity_original_prepare_mounts = task_container.prepare_mounts

                def patch_prepare_mounts_singularity() -> list[tuple[str, str, bool]]:
                    """
                    Mount the mount points specified from the disk requirements.

                    The singularity and docker patch are separate as they have different function signatures
                    """
                    mounts: list[tuple[str, str, bool]] = (
                        singularity_original_prepare_mounts()
                    )
                    # todo: support AWS EBS/Kubernetes persistent volumes
                    # this logic likely only works for local clusters as we don't deal with the size of each mount point
                    for mount_point, source_location in mount_mapping.items():
                        mounts.append((mount_point, source_location, True))
                    return mounts

                task_container.prepare_mounts = patch_prepare_mounts_singularity  # type: ignore[method-assign]

                # We also need to patch _pull_invocation to allow direct SIF file usage.
                # TODO: Remove this when https://github.com/chanzuckerberg/miniwdl/issues/792 is fixed and MiniWDL has this itself.

                singularity_original_pull_invocation = task_container._pull_invocation

                def patch_pull_invocation_singularity(logger: logging.Logger, cleanup: ExitStack) -> tuple[str, list[str]]:
                    """
                    Get the image path to use, and the pull command to run to populate it, or an empty list.
                    """

                    image, _ = SubprocessBase._pull_invocation(task_container, logger, cleanup)
                    for prefix in ("singularity://", "file://"):
                        if image.startswith(prefix):
                            # This is a Singularity image path.
                            image_path = image[len(prefix):]
                            # Interpret it relative to the leader execution directory
                            image_path = os.path.join(leader_execution_dir, image_path)

                            if not os.path.exists(image_path):
                                raise RuntimeError(f"Singularity image {image_path} does not exist")

                            # The image exists; no need to get it
                            return image_path, []

                    # If we get here we didn't match a prefix.
                    # TODO: Also support the explicit docker:// prefix, which MiniWDL should but doesn't.
                    return singularity_original_pull_invocation(logger, cleanup)

                task_container._pull_invocation = patch_pull_invocation_singularity  # type: ignore[method-assign]

            elif isinstance(task_container, SwarmContainer):
                docker_original_prepare_mounts = task_container.prepare_mounts

                try:
                    # miniwdl depends on docker so this should be available but check just in case
                    pass
                    # docker stubs are still WIP: https://github.com/docker/docker-py/issues/2796
                    from docker.types import Mount  # type: ignore[import-not-found]

                    def patch_prepare_mounts_docker(
                        logger: logging.Logger,
                    ) -> list[Mount]:
                        """
                        Same as the singularity patch but for docker
                        """
                        mounts: list[Mount] = docker_original_prepare_mounts(logger)
                        for mount_point, source_location in mount_mapping.items():
                            mounts.append(
                                Mount(
                                    mount_point.rstrip("/").replace("{{", '{{"{{"}}'),
                                    source_location.rstrip("/").replace(
                                        "{{", '{{"{{"}}'
                                    ),
                                    type="bind",
                                )
                            )
                        return mounts

                    task_container.prepare_mounts = patch_prepare_mounts_docker  # type: ignore[method-assign]
                except ImportError:
                    logger.warning(
                        "Docker package not installed. Unable to add mount points."
                    )
            # Show the runtime info to the container
            task_container.process_runtime(
                miniwdl_logger,
                {
                    binding.name: binding.value
                    for binding in devirtualize_inodes(
                        runtime_bindings, standard_library
                    )
                },
            )

            # Tell the container to take up all these files. It will assign
            # them all new paths in task_container.input_path_map which we can
            # read. We also get a task_container.host_path() to go the other way.
            add_paths(task_container, get_paths_in_bindings(bindings))
            # This maps from outside container to inside container
            logger.debug("Using container path map: %s", task_container.input_path_map)

            # Replace everything with in-container paths for the command.
            # TODO: MiniWDL deals with directory paths specially here.
            def get_path_in_container(inode: AnyINode) -> AnyINode | None:
                if get_inode_nonexistent(inode) is False:
                    inode_path = inode.value.rstrip("/")
                    if isinstance(inode, WDL.Value.Directory):
                        # The path map has trailing slashes on directories
                        inode_path += "/"
                    return set_inode_value(
                        inode, task_container.input_path_map[inode_path]
                    )
                return None

            contained_bindings = map_over_inodes_in_bindings(
                bindings, get_path_in_container
            )

            # Make a new standard library for evaluating the command
            # specifically, which only deals with in-container paths and
            # out-of-container paths.
            command_library = ToilWDLStdLibTaskCommand(
                file_store, task_container, wdl_options=wdl_options
            )

            # Work out the command string, and unwrap it
            command_string: str = (
                evaluate_named_expression(
                    self._task,
                    "command",
                    WDL.Type.String(),
                    self._task.command,
                    contained_bindings,
                    command_library,
                )
                .coerce(WDL.Type.String())
                .value
            )

            # Do command injection for docker container resource monitoring 
            # when a docker container is used
            if isinstance(task_container, SwarmContainer):
                file_mounts = task_container.input_path_map.items()
                # For WDL we're allowed to drop things in the current working
                # directory.
                command_string = add_injections(
                    command_string,
                    file_mounts,
                    INJECTED_MESSAGE_DIR
                )

            # Grab the standard out and error paths. MyPy complains if we call
            # them because in the current MiniWDL version they are untyped.
            # TODO: MyPy will complain if we accommodate this and they later
            # become typed.
            host_stdout_txt: str = task_container.host_stdout_txt()  #  type: ignore
            host_stderr_txt: str = task_container.host_stderr_txt()  #  type: ignore

            if isinstance(task_container, SingularityContainer):
                # Before running the command, we need to make sure the container's
                # image is already pulled, so MiniWDL doesn't try and pull it.
                # MiniWDL only locks its cache directory within a process, and we
                # need to coordinate with other processes sharing the cache.
                with global_mutex(
                    os.environ["MINIWDL__SINGULARITY__IMAGE_CACHE"],
                    "toil_miniwdl_sif_cache_mutex",
                ):
                    # Also lock the Singularity layer cache in case it is shared with a different set of hosts
                    # TODO: Will these locks work well across machines???
                    with global_mutex(
                        os.environ["SINGULARITY_CACHEDIR"],
                        "toil_singularity_cache_mutex",
                    ):
                        with ExitStack() as cleanup:
                            task_container._pull(miniwdl_logger, cleanup)

            # Log that we are about to run the command in the container
            logger.info("Executing command in %s: %s", task_container, command_string)

            # Now our inputs are all downloaded. Let debugging break in (after command is logged).
            # But we need to hint which host paths are meant to be which container paths
            host_and_job_paths: list[tuple[str, str]] = [
                (k, v) for k, v in task_container.input_path_map.items()
            ]
            self.files_downloaded_hook(host_and_job_paths)

            # TODO: Really we might want to set up a fake container working directory, to actually help the user.

            try:
                task_container.run(miniwdl_logger, command_string)
            except Exception:
                if os.path.exists(host_stderr_txt):
                    size = os.path.getsize(host_stderr_txt)
                    logger.error(
                        "Failed task left standard error at %s of %d bytes",
                        host_stderr_txt,
                        size,
                    )
                    if size > 0:
                        # Send the whole error stream.
                        file_store.log_user_stream(
                            task_path + ".stderr", open(host_stderr_txt, "rb")
                        )
                        if logger.isEnabledFor(logging.DEBUG):
                            logger.debug("MiniWDL already logged standard error")
                        else:
                            # At debug level, MiniWDL itself logs command error lines.
                            # But otherwise we just dump into StatsAndLogging;
                            # we also want the messages in the job log that
                            # gets printed at the end of the workflow. So log
                            # the error log ourselves.
                            logger.error("====TASK ERROR LOG====")
                            for line in open(host_stderr_txt, errors="replace"):
                                logger.error("> %s", line.rstrip("\n"))
                            logger.error("====TASK ERROR LOG====")

                if os.path.exists(host_stdout_txt):
                    size = os.path.getsize(host_stdout_txt)
                    logger.info(
                        "Failed task left standard output at %s of %d bytes",
                        host_stdout_txt,
                        size,
                    )
                    if size > 0:
                        # Save the whole output stream.
                        # TODO: We can't tell if this was supposed to be
                        # captured. It might really be huge binary data.
                        file_store.log_user_stream(
                            task_path + ".stdout", open(host_stdout_txt, "rb")
                        )

                # Keep crashing
                raise
        else:
            # We need to fake stdout and stderr, since nothing ran but the
            # standard library lets you grab them. TODO: Can these be None?
            host_stdout_txt = "/dev/null"
            host_stderr_txt = "/dev/null"

        # Evaluate all the outputs in their special library context
        outputs_library = ToilWDLStdLibTaskOutputs(
            file_store,
            host_stdout_txt,
            host_stderr_txt,
            task_container.input_path_map,
            wdl_options=wdl_options,
            share_files_with=standard_library,
        )
        output_bindings = evaluate_decls_to_bindings(
            self._task.outputs, bindings, outputs_library, drop_missing_files=True
        )

        # Now we know if the standard output and error were sent somewhere by
        # the workflow. If not, we should report them to the leader.

        if not outputs_library.stderr_used() and os.path.exists(host_stderr_txt):
            size = os.path.getsize(host_stderr_txt)
            logger.info(
                "Unused standard error at %s of %d bytes", host_stderr_txt, size
            )
            if size > 0:
                # Save the whole error stream because the workflow didn't capture it.
                file_store.log_user_stream(
                    task_path + ".stderr", open(host_stderr_txt, "rb")
                )

        if not outputs_library.stdout_used() and os.path.exists(host_stdout_txt):
            size = os.path.getsize(host_stdout_txt)
            logger.info(
                "Unused standard output at %s of %d bytes", host_stdout_txt, size
            )
            if size > 0:
                # Save the whole output stream because the workflow didn't capture it.
                file_store.log_user_stream(
                    task_path + ".stdout", open(host_stdout_txt, "rb")
                )

        # Collect output messages from any code Toil injected into the task.
        self.handle_injection_messages(outputs_library)

        # Drop any files from the output which don't actually exist
        output_bindings = drop_missing_files(
            output_bindings, standard_library=outputs_library
        )
        for decl in self._task.outputs:
            if not decl.type.optional and output_bindings[decl.name].value is None:
                # todo: make recursive
                # We have an unacceptable null value. This can happen if a file
                # is missing but not optional. Don't let it out to annoy the
                # next task.
                raise WDL.Error.EvalError(
                    decl, f"non-optional value {decl.name} = {decl.expr} is missing"
                )

        # Upload any files in the outputs if not uploaded already. Accounts for
        # how relative paths may still need to be container-relative.
        output_bindings = virtualize_inodes(output_bindings, outputs_library)

        if self._cache_key is not None:
            # We might need to save to the execution cache
            output_bindings = fill_execution_cache(
                self._cache_key,
                output_bindings,
                file_store,
                self._wdl_options,
                unwrap(self._task_internal_bindings),
                miniwdl_logger=miniwdl_logger,
                miniwdl_config=miniwdl_config,
            )

        # Clean up anything from the task call input: block or the runtime
        # section that isn't getting output or available in the enclosing
        # section. Runtime sections aren't meant to have files, but nothing
        # actually stops them from being there.
        delete_dead_files(
            combine_bindings([bindings, runtime_bindings]),
            [output_bindings, self._enclosing_bindings],
            file_store,
        )
        # If File objects somehow made it to the runtime block they shouldn't
        # have been virtualized so don't bother with them.

        # Do postprocessing steps to e.g. apply namespaces.
        output_bindings = self.postprocess(output_bindings)

        return output_bindings


class WDLWorkflowNodeJob(WDLBaseJob):
    """
    Job that evaluates a WDL workflow node.
    """

    def __init__(
        self,
        node: WDL.Tree.WorkflowNode,
        prev_node_results: Sequence[Promised[WDLBindings]],
        wdl_options: WDLContext,
        **kwargs: Any,
    ) -> None:
        """
        Make a new job to run a workflow node to completion.
        """
        super().__init__(
            unitName=node.workflow_node_id,
            displayName=node.workflow_node_id,
            wdl_options=wdl_options,
            **kwargs,
        )

        self._node = node
        self._prev_node_results = prev_node_results

        if isinstance(self._node, WDL.Tree.Call):
            logger.debug("Preparing job for call node %s", self._node.workflow_node_id)

    @report_wdl_errors("run workflow node")
    def run(self, file_store: AbstractFileStore) -> Promised[WDLBindings]:
        """
        Actually execute the workflow node.
        """
        super().run(file_store)
        logger.info("Running node %s", self._node.workflow_node_id)

        # Combine the bindings we get from previous jobs
        incoming_bindings = combine_bindings(unwrap_all(self._prev_node_results))
        # Set up the WDL standard library
        standard_library = ToilWDLStdLibWorkflow(file_store, self._wdl_options)

        if isinstance(self._node, WDL.Tree.Decl):
            # This is a variable assignment
            logger.info("Setting %s to %s", self._node.name, self._node.expr)
            value = evaluate_decl(self._node, incoming_bindings, standard_library)
            bindings = incoming_bindings.bind(self._node.name, value)
            # TODO: Only virtualize the new binding
            return self.postprocess(
                virtualize_inodes(bindings, standard_library, enforce_existence=False)
            )
        elif isinstance(self._node, WDL.Tree.Call):
            # This is a call of a task or workflow

            # Fetch all the inputs we are passing and bind them.
            # The call is only allowed to use these.
            logger.debug("Evaluating step inputs")
            if self._node.callee is None:
                # This should never be None, but mypy gets unhappy and this is better than an assert
                inputs_mapping = None
            else:
                inputs_mapping = {
                    e.name: e.type for e in self._node.callee.inputs or []
                }
            input_bindings = evaluate_call_inputs(
                self._node,
                self._node.inputs,
                incoming_bindings,
                standard_library,
                inputs_mapping,
            )
            # Prepare call inputs to move to another node
            input_bindings = virtualize_inodes(
                input_bindings, standard_library, enforce_existence=False
            )

            # Bindings may also be added in from the enclosing workflow inputs
            # TODO: this is letting us also inject them from the workflow body.
            # TODO: Can this result in picking up non-namespaced values that
            # aren't meant to be inputs, by not changing their names?
            passed_down_bindings = incoming_bindings.enter_namespace(self._node.name)
            task_path = self._wdl_options.get("task_path")
            namespace = self._wdl_options.get("namespace")
            wdl_options = self._wdl_options.copy()
            wdl_options["task_path"] = f"{task_path}.{self._node.name}"
            wdl_options["namespace"] = f"{namespace}.{self._node.name}"

            if isinstance(self._node.callee, WDL.Tree.Workflow):
                # This is a call of a workflow
                wdl_options["source_dir"] = urljoin(
                    self._node.callee.pos.abspath, "."
                )
                subjob: WDLBaseJob = WDLWorkflowJob(
                    self._node.callee,
                    [input_bindings, passed_down_bindings],
                    incoming_bindings,
                    self._node.callee_id,
                    wdl_options=wdl_options,
                    local=True,
                )
                self.addChild(subjob)
            elif isinstance(self._node.callee, WDL.Tree.Task):
                # This is a call of a task
                subjob = WDLTaskWrapperJob(
                    self._node.callee,
                    [input_bindings, passed_down_bindings],
                    incoming_bindings,
                    self._node.callee_id,
                    wdl_options=wdl_options,
                    local=True,
                )
                self.addChild(subjob)
            else:
                raise WDL.Error.InvalidType(
                    self._node, "Cannot call a " + str(type(self._node.callee))
                )

            # We need to aggregate outputs namespaced with our node name, and existing bindings
            subjob.then_namespace(self._node.name)
            subjob.then_overlay(incoming_bindings)
            self.defer_postprocessing(subjob)
            return subjob.rv()
        elif isinstance(self._node, WDL.Tree.Scatter):
            subjob = WDLScatterJob(
                self._node,
                [incoming_bindings],
                wdl_options=self._wdl_options,
                local=True,
            )
            self.addChild(subjob)
            # Scatters don't really make a namespace, just kind of a scope?
            # TODO: Let stuff leave scope!
            self.defer_postprocessing(subjob)
            return subjob.rv()
        elif isinstance(self._node, WDL.Tree.Conditional):
            subjob = WDLConditionalJob(
                self._node,
                [incoming_bindings],
                wdl_options=self._wdl_options,
                local=True,
            )
            self.addChild(subjob)
            # Conditionals don't really make a namespace, just kind of a scope?
            # TODO: Let stuff leave scope!
            self.defer_postprocessing(subjob)
            return subjob.rv()
        else:
            raise WDL.Error.InvalidType(
                self._node, "Unimplemented WorkflowNode: " + str(type(self._node))
            )


class WDLWorkflowNodeListJob(WDLBaseJob):
    """
    Job that evaluates a list of WDL workflow nodes, which are in the same
    scope and in a topological dependency order, and which do not call out to any other
    workflows or tasks or sections.
    """

    def __init__(
        self,
        nodes: list[WDL.Tree.WorkflowNode],
        prev_node_results: Sequence[Promised[WDLBindings]],
        wdl_options: WDLContext,
        **kwargs: Any,
    ) -> None:
        """
        Make a new job to run a list of workflow nodes to completion.
        """
        super().__init__(
            unitName=nodes[0].workflow_node_id + "+",
            displayName=nodes[0].workflow_node_id + "+",
            wdl_options=wdl_options,
            **kwargs,
        )

        self._nodes = nodes
        self._prev_node_results = prev_node_results

        for n in self._nodes:
            if isinstance(n, (WDL.Tree.Call, WDL.Tree.Scatter, WDL.Tree.Conditional)):
                raise RuntimeError(
                    "Node cannot be evaluated with other nodes: " + str(n)
                )

    @report_wdl_errors("run workflow node list")
    def run(self, file_store: AbstractFileStore) -> Promised[WDLBindings]:
        """
        Actually execute the workflow nodes.
        """
        super().run(file_store)

        # Combine the bindings we get from previous jobs
        current_bindings = combine_bindings(unwrap_all(self._prev_node_results))
        # Set up the WDL standard library
        standard_library = ToilWDLStdLibWorkflow(file_store, self._wdl_options)

        for node in self._nodes:
            if isinstance(node, WDL.Tree.Decl):
                # This is a variable assignment
                logger.info("Setting %s to %s", node.name, node.expr)
                value = evaluate_decl(node, current_bindings, standard_library)
                current_bindings = current_bindings.bind(node.name, value)
            else:
                raise WDL.Error.InvalidType(
                    node, "Unimplemented WorkflowNode: " + str(type(node))
                )

        # TODO: Only virtualize the new bindings created
        return self.postprocess(
            virtualize_inodes(
                current_bindings, standard_library, enforce_existence=False
            )
        )


class WDLCombineBindingsJob(WDLBaseJob):
    """
    Job that collects the results from WDL workflow nodes and combines their
    environment changes.
    """

    def __init__(
        self, prev_node_results: Sequence[Promised[WDLBindings]], **kwargs: Any
    ) -> None:
        """
        Make a new job to combine the results of previous jobs.

        If underlay is set, those bindings will be injected to be overridden by other bindings.

        If remove is set, bindings there will be subtracted out of the result.
        """
        super().__init__(**kwargs)

        self._prev_node_results = prev_node_results

    @report_wdl_errors("combine bindings")
    def run(self, file_store: AbstractFileStore) -> WDLBindings:
        """
        Aggregate incoming results.
        """
        super().run(file_store)
        combined = combine_bindings(unwrap_all(self._prev_node_results))

        # Set up the WDL standard library
        standard_library = ToilWDLStdLibBase(file_store, self._wdl_options)

        # Make sure to run the universal postprocessing steps
        return self.postprocess(combined)


class WDLWorkflowGraph:
    """
    Represents a graph of WDL WorkflowNodes.

    Operates at a certain level of instantiation (i.e. sub-sections are
    represented by single nodes).

    Assumes all relevant nodes are provided; dependencies outside the provided
    nodes are assumed to be satisfied already.
    """

    def __init__(self, nodes: Sequence[WDL.Tree.WorkflowNode]) -> None:
        """
        Make a graph for analyzing a set of workflow nodes.
        """

        # For Gather nodes, the Toil interpreter handles them as part of their
        # associated section. So make a map from gather ID to the section node
        # ID.
        self._gather_to_section: dict[str, str] = {}
        for node in nodes:
            if isinstance(node, WDL.Tree.WorkflowSection):
                for gather_node in node.gathers.values():
                    self._gather_to_section[gather_node.workflow_node_id] = (
                        node.workflow_node_id
                    )

        # Store all the nodes by ID, except the gathers which we elide.
        self._nodes: dict[str, WDL.Tree.WorkflowNode] = {
            node.workflow_node_id: node
            for node in nodes
            if not isinstance(node, WDL.Tree.Gather)
        }

    def real_id(self, node_id: str) -> str:
        """
        Map multiple IDs for what we consider the same node to one ID.

        This elides/resolves gathers.
        """
        return self._gather_to_section.get(node_id, node_id)

    def is_decl(self, node_id: str) -> bool:
        """
        Return True if a node represents a WDL declaration, and false
        otherwise.
        """
        return isinstance(self.get(node_id), WDL.Tree.Decl)

    def get(self, node_id: str) -> WDL.Tree.WorkflowNode:
        """
        Get a node by ID.
        """
        return self._nodes[self.real_id(node_id)]

    def get_dependencies(self, node_id: str) -> set[str]:
        """
        Get all the nodes that a node depends on, recursively (into the node if
        it has a body) but not transitively.

        Produces dependencies after resolving gathers and internal-to-section
        dependencies, on nodes that are also in this graph.
        """

        # We need to make sure to bubble up dependencies from inside sections.
        # A conditional might only appear to depend on the variables in the
        # conditional expression, but its body can depend on other stuff, and
        # we need to make sure that that stuff has finished and updated the
        # environment before the conditional body runs. TODO: This is because
        # Toil can't go and get and add successors to the relevant jobs later,
        # while MiniWDL's engine apparently can. This ends up reducing
        # parallelism more than would strictly be necessary; nothing in the
        # conditional can start until the dependencies of everything in the
        # conditional are ready.

        dependencies = set()

        node = self.get(node_id)
        for dependency in recursive_dependencies(node):
            real_dependency = self.real_id(dependency)
            if real_dependency in self._nodes:
                dependencies.add(real_dependency)

        return dependencies

    def get_transitive_dependencies(self, node_id: str) -> set[str]:
        """
        Get all the nodes that a node depends on, transitively.
        """

        dependencies: set[str] = set()
        visited: set[str] = set()
        queue = [node_id]

        while len(queue) > 0:
            # Grab the next thing off the queue
            here = queue[-1]
            queue.pop()
            if here in visited:
                # Skip if we got it already
                continue
            # Mark it got
            visited.add(here)
            # Get all its dependencies
            here_deps = self.get_dependencies(here)
            dependencies |= here_deps
            for dep in here_deps:
                if dep not in visited:
                    # And queue all the ones we haven't visited.
                    queue.append(dep)

        return dependencies

    def topological_order(self) -> list[str]:
        """
        Get a topological order of the nodes, based on their dependencies.
        """

        sorter: TopologicalSorter[str] = TopologicalSorter()
        for node_id in self._nodes.keys():
            # Add all the edges
            sorter.add(node_id, *self.get_dependencies(node_id))
        return list(sorter.static_order())

    def leaves(self) -> list[str]:
        """
        Get all the workflow node IDs that have no dependents in the graph.
        """

        leaves = set(self._nodes.keys())
        for node_id in self._nodes.keys():
            for dependency in self.get_dependencies(node_id):
                if dependency in leaves:
                    # Mark everything depended on as not a leaf
                    leaves.remove(dependency)
        return list(leaves)


class WDLSectionJob(WDLBaseJob):
    """
    Job that can create more graph for a section of the workflow.
    """

    def __init__(self, wdl_options: WDLContext, **kwargs: Any) -> None:
        """
        Make a WDLSectionJob where the interior runs in the given namespace,
        starting with the root workflow.
        """
        super().__init__(wdl_options=wdl_options, **kwargs)

    @staticmethod
    def coalesce_nodes(
        order: list[str], section_graph: WDLWorkflowGraph
    ) -> list[list[str]]:
        """
        Given a topological order of WDL workflow node IDs, produce a list of
        lists of IDs, still in topological order, where each list of IDs can be
        run under a single Toil job.
        """

        # All the buckets of merged nodes
        to_return: list[list[str]] = []
        # The nodes we are currently merging, in topological order
        current_bucket: list[str] = []
        # All the non-decl transitive dependencies of nodes in the bucket
        current_bucket_dependencies: set[str] = set()

        for next_id in order:
            # Consider adding each node to the bucket
            # Get all the dependencies on things that aren't decls.
            next_dependencies = {
                dep
                for dep in section_graph.get_transitive_dependencies(next_id)
                if not section_graph.is_decl(dep)
            }
            if len(current_bucket) == 0:
                # This is the first thing for the bucket
                current_bucket.append(next_id)
                current_bucket_dependencies |= next_dependencies
            else:
                # Get a node already in the bucket
                current_id = current_bucket[0]

                if not section_graph.is_decl(current_id) or not section_graph.is_decl(
                    next_id
                ):
                    # We can only combine decls with decls, so we can't go in
                    # the bucket.

                    # Finish the bucket.
                    to_return.append(current_bucket)
                    # Start a new one with this next node
                    current_bucket = [next_id]
                    current_bucket_dependencies = next_dependencies
                else:
                    # We have a decl in the bucket and a decl we could maybe
                    # add. We know they are part of the same section, so we
                    # aren't jumping in and out of conditionals or scatters.

                    # We are going in a topological order, so we know the
                    # bucket can't depend on the new node.

                    if next_dependencies == current_bucket_dependencies:
                        # We can add this node without adding more dependencies on non-decls on either side.
                        # Nothing in the bucket can be in the dependency set because the bucket is only decls.
                        # Put it in
                        current_bucket.append(next_id)
                        # TODO: With this condition, this is redundant.
                        current_bucket_dependencies |= next_dependencies
                    else:
                        # Finish the bucket.
                        to_return.append(current_bucket)
                        # Start a new one with this next node
                        current_bucket = [next_id]
                        current_bucket_dependencies = next_dependencies

        if len(current_bucket) > 0:
            # Now finish the last bucket
            to_return.append(current_bucket)

        return to_return

    def create_subgraph(
        self,
        nodes: Sequence[WDL.Tree.WorkflowNode],
        gather_nodes: Sequence[WDL.Tree.Gather],
        environment: WDLBindings,
        local_environment: WDLBindings | None = None,
        subscript: int | None = None,
    ) -> WDLBaseJob:
        """
        Make a Toil job to evaluate a subgraph inside a workflow or workflow
        section.

        :returns: a child Job that will return the aggregated environment
                  after running all the things in the section.

        :param gather_nodes: Names exposed by these will always be defined
               with something, even if the code that defines them does
               not actually run.
        :param environment: Bindings in this environment will be used
               to evaluate the subgraph and will be passed through.
        :param local_environment: Bindings in this environment will be
               used to evaluate the subgraph but will go out of scope
               at the end of the section.
        :param subscript: If the subgraph is being evaluated multiple times,
               this should be a disambiguating integer for logging.
        """

        # Work out what to call what we are working on
        task_path = self._wdl_options["task_path"]
        if subscript is not None:
            # We need to include a scatter loop number.
            task_path += f".{subscript}"
        # TODO: MyPy can't tell this dict copy will have the same type
        child_wdl_options = cast(WDLContext, dict(self._wdl_options))
        child_wdl_options["task_path"] = task_path

        if local_environment is not None:
            # Bring local environment into scope
            environment = combine_bindings([environment, local_environment])

        # Make a graph of all the nodes at this level
        section_graph = WDLWorkflowGraph(nodes)

        # To make Toil jobs, we need all the jobs they depend on made so we can
        # call .rv(). So we need to solve the workflow DAG ourselves to set it up
        # properly.

        # When a WDL node depends on another, we need to be able to find the Toil job we need an rv from.
        wdl_id_to_toil_job: dict[str, WDLBaseJob] = {}
        # We need the set of Toil jobs not depended on so we can wire them up to the sink.
        # This maps from Toil job store ID to job.
        toil_leaves: dict[str | TemporaryID, WDLBaseJob] = {}

        def get_job_set_any(wdl_ids: set[str]) -> list[WDLBaseJob]:
            """
            Get the distinct Toil jobs executing any of the given WDL nodes.
            """
            job_ids = set()
            jobs = []
            for job in (wdl_id_to_toil_job[wdl_id] for wdl_id in wdl_ids):
                # For each job that is registered under any of these WDL IDs
                if job.jobStoreID not in job_ids:
                    # If we haven't taken it already, take it
                    job_ids.add(job.jobStoreID)
                    jobs.append(job)
            return jobs

        creation_order = section_graph.topological_order()
        logger.debug("Creation order: %s", creation_order)

        # Now we want to organize the linear list of nodes into collections of nodes that can be in the same Toil job.
        creation_jobs = self.coalesce_nodes(creation_order, section_graph)
        logger.debug("Creation jobs: %s", creation_jobs)

        for node_ids in creation_jobs:
            logger.debug("Make Toil job for %s", node_ids)
            # Collect the return values from previous jobs. Some nodes may have been inputs, without jobs.
            # Don't include stuff in the current batch.
            prev_node_ids = {
                prev_node_id
                for node_id in node_ids
                for prev_node_id in section_graph.get_dependencies(node_id)
                if prev_node_id not in node_ids
            }

            # Get the Toil jobs we depend on
            prev_jobs = get_job_set_any(prev_node_ids)
            for prev_job in prev_jobs:
                if prev_job.jobStoreID in toil_leaves:
                    # Mark them all as depended on
                    del toil_leaves[prev_job.jobStoreID]

            # Get their return values to feed into the new job
            rvs: list[WDLBindings | Promise] = [prev_job.rv() for prev_job in prev_jobs]
            # We also need access to section-level bindings like inputs
            rvs.append(environment)

            if len(node_ids) == 1:
                # Make a one-node job
                job: WDLBaseJob = WDLWorkflowNodeJob(
                    section_graph.get(node_ids[0]),
                    rvs,
                    wdl_options=child_wdl_options,
                    local=True,
                )
            else:
                # Make a multi-node job
                job = WDLWorkflowNodeListJob(
                    [section_graph.get(node_id) for node_id in node_ids],
                    rvs,
                    wdl_options=child_wdl_options,
                    local=True,
                )
            for prev_job in prev_jobs:
                # Connect up the happens-after relationships to make sure the
                # return values are available.
                # We have a graph that only needs one kind of happens-after
                # relationship, so we always use follow-ons.
                prev_job.addFollowOn(job)

            if len(prev_jobs) == 0:
                # Nothing came before this job, so connect it to the workflow.
                self.addChild(job)

            for node_id in node_ids:
                # Save the job for everything it executes
                wdl_id_to_toil_job[node_id] = job

            # It isn't depended on yet
            toil_leaves[job.jobStoreID] = job

        if len(toil_leaves) == 1:
            # There's one final node so we can just tack postprocessing onto that.
            sink: WDLBaseJob = next(iter(toil_leaves.values()))
        else:
            # We need to bring together with a new sink
            # Make the sink job to collect all their results.
            leaf_rvs: list[WDLBindings | Promise] = [
                leaf_job.rv() for leaf_job in toil_leaves.values()
            ]
            # Make sure to also send the section-level bindings
            leaf_rvs.append(environment)
            # And to fill in bindings from code not executed in this instantiation
            # with Null, and filter out stuff that should leave scope.
            sink = WDLCombineBindingsJob(
                leaf_rvs, wdl_options=child_wdl_options, local=True
            )
            # It runs inside us
            self.addChild(sink)
            for leaf_job in toil_leaves.values():
                # And after all the leaf jobs.
                leaf_job.addFollowOn(sink)

        logger.debug("Sink job is: %s", sink)

        # Apply the final postprocessing for leaving the section.
        sink.then_underlay(self.make_gather_bindings(gather_nodes, WDL.Value.Null()))
        if local_environment is not None:
            sink.then_remove(local_environment)

        return sink

    def make_gather_bindings(
        self, gathers: Sequence[WDL.Tree.Gather], undefined: WDL.Value.Base
    ) -> WDLBindings:
        """
        Given a collection of Gathers, create bindings from every identifier
        gathered, to the given "undefined" placeholder (which would be Null for
        a single execution of the body, or an empty array for a completely
        unexecuted scatter).

        These bindings can be overlaid with bindings from the actual execution,
        so that references to names defined in unexecuted code get a proper
        default undefined value, and not a KeyError at runtime.

        The information to do this comes from MiniWDL's "gathers" system:
        <https://miniwdl.readthedocs.io/en/latest/WDL.html#WDL.Tree.WorkflowSection.gathers>

        TODO: This approach will scale O(n^2) when run on n nested
        conditionals, because generating these bindings for the outer
        conditional will visit all the bindings from the inner ones.
        """

        # We can just directly compose our bindings.
        new_bindings: WDLBindings = WDL.Env.Bindings()

        for gather_node in gathers:
            bindings_source = gather_node.final_referee
            # Since there's no namespacing to be done at intermediate Gather
            # nodes (we can't refer via a gather referee chain to the inside of
            # a Call), we can just jump to the end here.
            bindings_source = gather_node.final_referee
            if isinstance(bindings_source, WDL.Tree.Decl):
                # Bind the decl's name
                new_bindings = new_bindings.bind(bindings_source.name, undefined)
            elif isinstance(bindings_source, WDL.Tree.Call):
                # Bind each of the call's outputs, namespaced with the call.
                # The call already has a bindings for these to expressions.
                for call_binding in bindings_source.effective_outputs:
                    # TODO: We could try and map here instead
                    new_bindings = new_bindings.bind(call_binding.name, undefined)
            else:
                # Either something unrecognized or final_referee lied and gave us a Gather.
                raise TypeError(
                    f"Cannot generate bindings for a gather over a {type(bindings_source)}"
                )

        return new_bindings


class WDLScatterJob(WDLSectionJob):
    """
    Job that evaluates a scatter in a WDL workflow. Runs the body for each
    value in an array, and makes arrays of the new bindings created in each
    instance of the body. If an instance of the body doesn't create a binding,
    it gets a null value in the corresponding array.
    """

    def __init__(
        self,
        scatter: WDL.Tree.Scatter,
        prev_node_results: Sequence[Promised[WDLBindings]],
        wdl_options: WDLContext,
        **kwargs: Any,
    ) -> None:
        """
        Create a subtree that will run a WDL scatter. The scatter itself and the contents live in the given namespace.
        """
        super().__init__(
            **kwargs,
            unitName=scatter.workflow_node_id,
            displayName=scatter.workflow_node_id,
            wdl_options=wdl_options,
        )

        # Because we need to return the return value of the workflow, we need
        # to return a Toil promise for the last/sink job in the workflow's
        # graph. But we can't save either a job that takes promises, or a
        # promise, in ourselves, because of the way that Toil resolves promises
        # at deserialization. So we need to do the actual building-out of the
        # workflow in run().

        logger.info("Preparing to run scatter on %s", scatter.variable)

        self._scatter = scatter
        self._prev_node_results = prev_node_results

    @report_wdl_errors("run scatter")
    def run(self, file_store: AbstractFileStore) -> Promised[WDLBindings]:
        """
        Run the scatter.
        """
        super().run(file_store)

        logger.info("Running scatter on %s", self._scatter.variable)

        # Combine the bindings we get from previous jobs.
        # For a task we only see the inside-the-task namespace.
        bindings = combine_bindings(unwrap_all(self._prev_node_results))
        # Set up the WDL standard library
        standard_library = ToilWDLStdLibBase(file_store, self._wdl_options)

        # Get what to scatter over
        try:
            scatter_value = evaluate_named_expression(
                self._scatter,
                self._scatter.variable,
                None,
                self._scatter.expr,
                bindings,
                standard_library,
            )
        finally:
            # Report all files are downloaded now that all expressions are evaluated.
            self.files_downloaded_hook(
                [(p, p) for p in standard_library.get_local_paths()]
            )

        # Set the exprs of the WDL values to WDL.Expr.Null to reduce the memory footprint. This got set from evaluate_named_expression
        # because any evaluation on an expression will mutate child values of the result values of the expression, and we had not
        # processed it yet by this point as the bindings from input environment and WDLWorkflowJob do not get processing and postprocessing
        # ran respectively
        bindings = self.remove_expr_from_bindings(bindings)

        if not isinstance(scatter_value, WDL.Value.Array):
            raise RuntimeError(
                "The returned value from a scatter is not an Array type."
            )

        scatter_jobs = []
        for subscript, item in enumerate(scatter_value.value):
            # Make an instantiation of our subgraph for each possible value of
            # the variable. Make sure the variable is bound only for the
            # duration of the body.
            local_bindings: WDLBindings = WDL.Env.Bindings()
            local_bindings = local_bindings.bind(self._scatter.variable, item)
            # Remove expr from new scatter binding
            local_bindings = self.remove_expr_from_bindings(local_bindings)
            # TODO: We need to turn values() into a list because MyPy seems to
            # think a dict_values isn't a Sequence. This is a waste of time to
            # appease MyPy but probably better than a cast?
            scatter_jobs.append(
                self.create_subgraph(
                    self._scatter.body,
                    list(self._scatter.gathers.values()),
                    bindings,
                    local_bindings,
                    subscript=subscript,
                )
            )

        if len(scatter_jobs) == 0:
            # No scattering is needed. We just need to bind all the names.

            logger.info("No scattering is needed. Binding all scatter results to [].")

            # Define the value that should be seen for a name bound in the scatter
            # if nothing in the scatter actually runs. This should be some kind of
            # empty array.
            empty_array = WDL.Value.Array(WDL.Type.Any(optional=True, null=True), [])
            return self.make_gather_bindings(
                list(self._scatter.gathers.values()), empty_array
            )

        # Otherwise we actually have some scatter jobs.

        # Make a job at the end to aggregate.
        # Turn all the bindings created inside the scatter bodies into arrays
        # of maybe-optional values. Each body execution will define names it
        # doesn't make as nulls, so we don't have to worry about
        # totally-missing names.
        gather_job = WDLArrayBindingsJob(
            [j.rv() for j in scatter_jobs], bindings, wdl_options=self._wdl_options
        )
        self.addChild(gather_job)
        for j in scatter_jobs:
            j.addFollowOn(gather_job)
        self.defer_postprocessing(gather_job)
        return gather_job.rv()


class WDLArrayBindingsJob(WDLBaseJob):
    """
    Job that takes all new bindings created in an array of input environments,
    relative to a base environment, and produces bindings where each new
    binding name is bound to an array of the values in all the input
    environments.

    Useful for producing the results of a scatter.
    """

    def __init__(
        self,
        input_bindings: Sequence[Promised[WDLBindings]],
        base_bindings: WDLBindings,
        **kwargs: Any,
    ) -> None:
        """
        Make a new job to array-ify the given input bindings.

        :param input_bindings: bindings visible to each evaluated iteration.
        :param base_bindings: bindings visible to *all* evaluated iterations,
               which should be constant across all of them and not made into
               arrays but instead passed through unchanged.
        """
        super().__init__(**kwargs)

        self._input_bindings = input_bindings
        self._base_bindings = base_bindings

    @report_wdl_errors("create array bindings")
    def run(self, file_store: AbstractFileStore) -> WDLBindings:
        """
        Actually produce the array-ified bindings now that promised values are available.
        """
        super().run(file_store)

        # Subtract base bindings to get just the new bindings created in each input
        new_bindings = [
            env.subtract(self._base_bindings)
            for env in unwrap_all(self._input_bindings)
        ]
        # Make a set of all the new names.
        # TODO: They ought to maybe have types? Spec just says "any scalar
        # outputs of these tasks is now an array", with no hint on what to do
        # if some tasks output nothing, some tasks output things of
        # incompatible types, etc.
        new_names = {b.name for env in new_bindings for b in env}

        result = self._base_bindings
        for name in new_names:
            # Determine the set of all types bound to the name, or None if a result is null.
            # Problem: the WDL type types are not hashable, so we need to do bad N^2 deduplication
            observed_types = []
            for env in new_bindings:
                binding_type = (
                    env.resolve(name).type if env.has_binding(name) else WDL.Type.Any()
                )
                if binding_type not in observed_types:
                    observed_types.append(binding_type)
            # Get the supertype of those types
            supertype: WDL.Type.Base = get_supertype(observed_types)
            # Bind an array of the values
            # TODO: We should be able to assume the binding is always there if this is a scatter, because we create and underlay bindings based on the gathers.
            result = result.bind(
                name,
                WDL.Value.Array(
                    supertype,
                    [
                        env.resolve(name) if env.has_binding(name) else WDL.Value.Null()
                        for env in new_bindings
                    ],
                ),
            )

        # Base bindings are already included so return the result
        return self.postprocess(result)


class WDLConditionalJob(WDLSectionJob):
    """
    Job that evaluates a conditional in a WDL workflow.
    """

    def __init__(
        self,
        conditional: WDL.Tree.Conditional,
        prev_node_results: Sequence[Promised[WDLBindings]],
        wdl_options: WDLContext,
        **kwargs: Any,
    ) -> None:
        """
        Create a subtree that will run a WDL conditional. The conditional itself and its contents live in the given namespace.
        """
        super().__init__(
            **kwargs,
            unitName=conditional.workflow_node_id,
            displayName=conditional.workflow_node_id,
            wdl_options=wdl_options,
        )

        # Once again we need to ship the whole body template to be instantiated
        # into Toil jobs only if it will actually run.

        logger.info("Preparing to run conditional on %s", conditional.expr)

        self._conditional = conditional
        self._prev_node_results = prev_node_results

    @report_wdl_errors("run conditional")
    def run(self, file_store: AbstractFileStore) -> Promised[WDLBindings]:
        """
        Run the conditional.
        """
        super().run(file_store)

        logger.info(
            "Checking condition for %s: %s",
            self._conditional.workflow_node_id,
            self._conditional.expr,
        )

        # Combine the bindings we get from previous jobs.
        # For a task we only see the insode-the-task namespace.
        bindings = combine_bindings(unwrap_all(self._prev_node_results))
        # Set up the WDL standard library
        standard_library = ToilWDLStdLibBase(file_store, self._wdl_options)

        # Get the expression value. Fake a name.
        try:
            expr_value = evaluate_named_expression(
                self._conditional,
                "<conditional expression>",
                WDL.Type.Boolean(),
                self._conditional.expr,
                bindings,
                standard_library,
            )
        finally:
            # Report all files are downloaded now that all expressions are evaluated.
            self.files_downloaded_hook(
                [(p, p) for p in standard_library.get_local_paths()]
            )

        if expr_value.value:
            # Evaluated to true!
            logger.info("Condition is true")
            # Run the body and return its effects
            body_job = self.create_subgraph(
                self._conditional.body,
                list(self._conditional.gathers.values()),
                bindings,
            )
            self.defer_postprocessing(body_job)
            return body_job.rv()
        else:
            logger.info("Condition is false")
            # Return the input bindings and null bindings for all our gathers.
            # Should not collide at all.
            gather_bindings = self.make_gather_bindings(
                list(self._conditional.gathers.values()), WDL.Value.Null()
            )
            return self.postprocess(combine_bindings([bindings, gather_bindings]))


class WDLWorkflowJob(WDLSectionJob):
    """
    Job that evaluates an entire WDL workflow.
    """

    def __init__(
        self,
        workflow: WDL.Tree.Workflow,
        prev_node_results: Sequence[Promised[WDLBindings]],
        enclosing_bindings: WDLBindings,
        workflow_id: list[str],
        wdl_options: WDLContext,
        **kwargs: Any,
    ) -> None:
        """
        Create a subtree that will run a WDL workflow. The job returns the
        return value of the workflow.

        :param prev_node_results: Bindings fed into the workflow call as inputs.

        :param enclosing_bindings: Bindings in the enclosing section,
            containing files not to clean up. Files that are passed as inputs
            but not uses as outputs or present in the enclosing section
            bindings will be deleted after the workflow call completes.

        :param namespace: the namespace that the workflow's *contents* will be
               in. Caller has already added the workflow's own name.
        """
        super().__init__(wdl_options=wdl_options, **kwargs)

        # Because we need to return the return value of the workflow, we need
        # to return a Toil promise for the last/sink job in the workflow's
        # graph. But we can't save either a job that takes promises, or a
        # promise, in ourselves, because of the way that Toil resolves promises
        # at deserialization. So we need to do the actual building-out of the
        # workflow in run().

        logger.debug("Preparing to run workflow %s", workflow.name)

        self._workflow = workflow
        self._prev_node_results = prev_node_results
        self._enclosing_bindings = enclosing_bindings
        self._workflow_id = workflow_id

    @report_wdl_errors("run workflow")
    def run(self, file_store: AbstractFileStore) -> Promised[WDLBindings]:
        """
        Run the workflow. Return the result of the workflow.
        """
        super().run(file_store)

        logger.info(
            "Running workflow %s (%s) called as %s",
            self._workflow.name,
            self._workflow_id,
            self._wdl_options["namespace"],
        )

        # Set up the WDL standard library
        standard_library = ToilWDLStdLibWorkflow(file_store, self._wdl_options)

        # Combine the bindings we get from previous jobs.
        bindings = combine_bindings(unwrap_all(self._prev_node_results))

        # At this point we have what MiniWDL would call the "inputs" to the
        # call (i.e. what you would put in a JSON file, without any defaulted
        # or calculated inputs filled in).
        cached_result, cache_key = poll_execution_cache(self._workflow, bindings)
        if cached_result is not None:
            return self.postprocess(
                virtualize_inodes(
                    cached_result, standard_library, enforce_existence=False
                )
            )

        if self._workflow.inputs:
            try:
                bindings = evaluate_decls_to_bindings(
                    self._workflow.inputs,
                    bindings,
                    standard_library,
                    include_previous=True,
                    expressions_are_defaults=True,
                )
            finally:
                # Report all files are downloaded now that all expressions are evaluated.
                self.files_downloaded_hook(
                    [(p, p) for p in standard_library.get_local_paths()]
                )

        bindings = virtualize_inodes(
            bindings, standard_library, enforce_existence=False
        )
        # Make jobs to run all the parts of the workflow
        sink = self.create_subgraph(self._workflow.body, [], bindings)

        # To support the all call outputs feature and cleanup of files created
        # in input: blocks, run an outputs job even if we have a declared but
        # empty outputs section.
        outputs_job = WDLOutputsJob(
            self._workflow,
            sink.rv(),
            self._enclosing_bindings,
            wdl_options=self._wdl_options,
            cache_key=cache_key,
            input_bindings=bindings,
            local=True,
        )
        sink.addFollowOn(outputs_job)
        # Caller is responsible for making sure namespaces are applied
        self.defer_postprocessing(outputs_job)
        return outputs_job.rv()


class WDLOutputsJob(WDLBaseJob):
    """
    Job which evaluates an outputs section for a workflow.

    Returns an environment with just the outputs bound, in no namespace.
    """

    def __init__(
        self,
        workflow: WDL.Tree.Workflow,
        bindings: Promised[WDLBindings],
        enclosing_bindings: WDLBindings,
        wdl_options: WDLContext,
        cache_key: str | None = None,
        input_bindings: Promised[WDLBindings] | None = None,
        **kwargs: Any,
    ):
        """
        Make a new WDLWorkflowOutputsJob for the given workflow, with the given set of bindings after its body runs.

        :param bindings: Bindings after execution of the workflow body.

        :param enclosing_bindings: Bindings outside the workflow call, with
            files that should not be cleaned up at the end of the workflow.

        :param cache_key: If set and storing into the call cache is on, will
               cache the workflow execution result under the given key in a
               MiniWDL-compatible way.

        :param input_bindings: The workflow call's input bindings, matching
               what cache_key was derived from. Required if cache_key is set.
        """
        super().__init__(wdl_options=wdl_options, **kwargs)

        self._bindings = bindings
        self._enclosing_bindings = enclosing_bindings
        self._workflow = workflow
        self._cache_key = cache_key
        self._input_bindings = input_bindings

    @report_wdl_errors("evaluate outputs")
    def run(self, file_store: AbstractFileStore) -> WDLBindings:
        """
        Make bindings for the outputs.
        """
        super().run(file_store)

        # Evaluate all output expressions in the normal, non-task-outputs library context
        standard_library = ToilWDLStdLibBase(file_store, self._wdl_options)

        try:
            if self._workflow.outputs is not None:
                # Output section is declared and is nonempty, so evaluate normally.
                # Don't drop nonexistent files here; we do that later.
                output_bindings = evaluate_decls_to_bindings(
                    self._workflow.outputs, unwrap(self._bindings), standard_library
                )
            else:
                # If no output section is present, start with an empty bindings
                output_bindings = WDL.Env.Bindings()

            if self._workflow.outputs is None or self._wdl_options.get(
                "all_call_outputs", False
            ):
                # The output section is not declared, or we want to keep task
                # outputs anyway on top of an already-evaluated output section.

                # Get all task outputs and return that
                # First get all task output names
                output_set = set()
                # We need to recurse down through scatters and conditionals to find all the task names.
                # The output variable names won't involve the scatters or conditionals as components.
                stack = list(self._workflow.body)
                while stack != []:
                    node = stack.pop()
                    if isinstance(node, WDL.Tree.Call):
                        # For calls, promote all output names to workflow output names
                        # TODO: Does effective_outputs already have the right
                        # stuff for calls to workflows that themselves lack
                        # output sections? If so, can't we just use that for
                        # *this* workflow?
                        for type_binding in node.effective_outputs:
                            output_set.add(type_binding.name)
                    elif isinstance(node, WDL.Tree.Scatter) or isinstance(
                        node, WDL.Tree.Conditional
                    ):
                        # For scatters and conditionals, recurse looking for calls.
                        for subnode in node.body:
                            stack.append(subnode)
                # Collect all bindings that are task outputs
                for binding in unwrap(self._bindings):
                    if binding.name in output_set:
                        # The bindings will already be namespaced with the task namespaces
                        output_bindings = output_bindings.bind(
                            binding.name, binding.value
                        )
        finally:
            # We don't actually know when all our files are downloaded since
            # anything we evaluate might devirtualize inside any expression.
            # But we definitely know they're done being downloaded if we throw
            # an error or if we finish, so hook in now and let the debugging
            # logic stop the worker before any error does.
            #
            # Make sure to feed in all the paths we devirtualized as if they
            # were mounted into a container at their actual paths.
            self.files_downloaded_hook(
                [(p, p) for p in standard_library.get_local_paths()]
            )

        # Null nonexistent optional values and error on the rest
        output_bindings = drop_missing_files(
            output_bindings, standard_library=standard_library
        )

        # TODO: Unify the rest of this with task output management somehow

        # Upload any files in the outputs if not uploaded already.
        # We need this because it's possible to create new files in a workflow
        # outputs section.
        output_bindings = virtualize_inodes(output_bindings, standard_library)

        if self._cache_key is not None:
            assert self._input_bindings is not None
            output_bindings = fill_execution_cache(
                self._cache_key,
                output_bindings,
                file_store,
                self._wdl_options,
                unwrap(self._input_bindings),
            )

        # Let Files that are not output or available outside the call go out of
        # scope.
        delete_dead_files(
            unwrap(self._bindings),
            [output_bindings, self._enclosing_bindings],
            file_store,
        )

        return self.postprocess(output_bindings)


class WDLStartJob(WDLSectionJob):
    """
    Job that evaluates an entire WDL workflow, and returns the workflow outputs
    namespaced with the workflow name. Inputs may or may not be namespaced with
    the workflow name; both forms are accepted.
    """

    def __init__(
        self,
        target: WDL.Tree.Workflow | WDL.Tree.Task,
        inputs: Promised[WDLBindings],
        wdl_options: WDLContext,
        **kwargs: Any,
    ) -> None:
        """
        Create a subtree to run the workflow and namespace the outputs.
        """

        # The root workflow names the root namespace and task path.
        super().__init__(wdl_options=wdl_options, **kwargs)
        self._target = target
        self._inputs = inputs

    @report_wdl_errors("run root job")
    def run(self, file_store: AbstractFileStore) -> Promised[WDLBindings]:
        """
        Actually build the subgraph.
        """
        inputs = unwrap(self._inputs)
        super().run(file_store)
        if isinstance(self._target, WDL.Tree.Workflow):
            # Create a workflow job. We rely in this to handle entering the input
            # namespace if needed, or handling free-floating inputs.
            # Pass top-level inputs as enclosing section inputs to avoid
            # bothering to separately delete them.
            job: WDLBaseJob = WDLWorkflowJob(
                self._target,
                [inputs],
                inputs,
                [self._target.name],
                wdl_options=self._wdl_options,
                local=True,
            )
        else:
            # There is no workflow. Create a task job.
            # Pass top-level inputs as enclosing section inputs to avoid
            # bothering to separately delete them.
            job = WDLTaskWrapperJob(
                self._target,
                [inputs],
                inputs,
                [self._target.name],
                wdl_options=self._wdl_options,
                local=True,
            )
        # Run the task or workflow
        job.then_namespace(self._wdl_options["namespace"])
        self.addChild(job)
        self.defer_postprocessing(job)
        return job.rv()


class WDLInstallImportsJob(Job):
    def __init__(
        self,
        task_path: str,
        inputs: WDLBindings,
        import_data: Promised[tuple[dict[str, FileID], dict[str, FileMetadata]]],
        **kwargs: Any,
    ) -> None:
        """
        Job to take the inputs from the WDL workflow and a mapping of filenames to imported URIs
        to convert all file locations to URIs in each binding.

        This class is only used when runImportsOnWorkers is enabled.
        """
        super().__init__(local=True, **kwargs)
        self._import_data = import_data
        self._inputs = inputs
        self._task_path = task_path

    def run(self, file_store: AbstractFileStore) -> Promised[WDLBindings]:
        """
        Convert the filenames in the workflow inputs ito the URIs
        :return: Promise of transformed workflow inputs
        """
        candidate_to_fileid = unwrap(self._import_data)[0]
        file_to_metadata = unwrap(self._import_data)[1]
        return virtualize_inodes_in_bindings(
            self._inputs, candidate_to_fileid, file_to_metadata, self._task_path
        )


class WDLImportWrapper(WDLSectionJob):
    """
    Job to organize importing files on workers instead of the leader. Responsible for extracting filenames and metadata,
    calling ImportsJob, applying imports to input bindings, and scheduling the start workflow job

    This class is only used when runImportsOnWorkers is enabled.
    """

    def __init__(
        self,
        target: WDL.Tree.Workflow | WDL.Tree.Task,
        inputs: WDLBindings,
        wdl_options: WDLContext,
        inputs_search_path: list[str],
        import_remote_files: bool,
        import_workers_batchsize: int,
        import_workers_disk: int,
        **kwargs: Any,
    ):
        """
        Job to take the inputs from the WDL workflow and import them on a worker instead of a leader. Assumes all local and cloud files are accessible.

        This class is only used when runImportsOnWorkers is enabled.
        """
        super().__init__(local=True, wdl_options=wdl_options, **kwargs)
        self._inputs = inputs
        self._target = target
        self._inputs_search_path = inputs_search_path
        self._import_remote_files = import_remote_files
        self._import_workers_batchsize = import_workers_batchsize
        self._import_workers_disk = import_workers_disk

    def run(self, file_store: AbstractFileStore) -> Promised[WDLBindings]:
        filenames = extract_inode_values(self._inputs)
        file_to_metadata = get_file_sizes(
            filenames,
            self._inputs_search_path,
            include_remote_files=self._import_remote_files,
            execution_dir=self._wdl_options.get("execution_dir"),
        )
        imports_job = ImportsJob(
            file_to_metadata, self._import_workers_batchsize, self._import_workers_disk
        )
        self.addChild(imports_job)
        install_imports_job = WDLInstallImportsJob(
            self._target.name, self._inputs, imports_job.rv()
        )
        self.addChild(install_imports_job)
        imports_job.addFollowOn(install_imports_job)

        start_job = WDLStartJob(
            self._target, install_imports_job.rv(), wdl_options=self._wdl_options
        )
        self.addChild(start_job)
        install_imports_job.addFollowOn(start_job)

        return start_job.rv()


def make_root_job(
    target: WDL.Tree.Workflow | WDL.Tree.Task,
    inputs: WDLBindings,
    inputs_search_path: list[str],
    toil: Toil,
    wdl_options: WDLContext,
    options: Namespace,
) -> WDLSectionJob:
    if options.run_imports_on_workers:
        root_job: WDLSectionJob = WDLImportWrapper(
            target,
            inputs,
            wdl_options=wdl_options,
            inputs_search_path=inputs_search_path,
            import_remote_files=options.reference_inputs,
            import_workers_batchsize=options.import_workers_batchsize,
            import_workers_disk=options.import_workers_disk,
        )
    else:
        # Run WDL imports on leader
        # Import any files in the bindings
        imported_inputs = convert_remote_files(
            inputs,
            toil._jobStore,
            target.name,
            inputs_search_path,
            import_remote_files=options.reference_inputs,
        )
        # Run the workflow and get its outputs namespaced with the workflow name.
        root_job = WDLStartJob(target, imported_inputs, wdl_options=wdl_options)
    return root_job


@report_wdl_errors("run workflow", exit=True)
def main() -> None:
    """
    A Toil workflow to interpret WDL input files.
    """
    args = sys.argv[1:]

    parser = ArgParser(description="Runs WDL files with toil.")
    addOptions(parser, jobstore_as_flag=True, wdl=True)

    options = parser.parse_args(args)

    # As soon as practicable, set up logging.
    # TODO: the Toil context manager will do this again.
    set_logging_from_options(options)

    if options.runDir is not None:
        # Apply the --runDir defaults before we fill in a None jobStore below.
        options.runDir, options.jobStore, options.workDir, options.coordination_dir = (
            derive_run_dir_defaults(
                options.runDir,
                options.jobStore,
                options.workDir,
                options.coordination_dir,
            )
        )

    # Make sure we have a jobStore
    if options.jobStore is None:
        jobstore = mkdtemp(prefix="toil-wdl-", dir=os.getcwd())
        os.rmdir(jobstore)
        options.jobStore = generate_default_job_store(
            options.batchSystem, options.provisioner, jobstore, decoration="wdl"
        )

    try:
        # Make sure we have a jobStore
        if options.jobStore is None:
            # TODO: Move cwltoil's generate_default_job_store where we can use it
            options.jobStore = os.path.join(mkdtemp(), "tree")

        # Having an nargs=? option can put a None in our inputs list, so drop that.
        input_sources = [x for x in options.inputs_uri if x is not None]
        if len(input_sources) > 1:
            raise InconsistentConfigurationError(
                f"Workflow inputs cannot be specified with both the -i/--input/--inputs flag "
                f"and as a positional argument at the same time. Cannot use both "
                f'"{input_sources[0]}" and "{input_sources[1]}".'
            )

        # Make sure we have an output directory (or URL prefix) and we don't need
        # to ever worry about a None, and MyPy knows it.
        # If we don't have a directory assigned, make one in the current directory.
        output_directory: str = (
            options.output_directory
            if options.output_directory
            else mkdtemp(prefix="wdl-out-", dir=os.getcwd())
        )


        wdl_uri, trs_spec = resolve_workflow(
            options.wdl_uri, supported_languages={"WDL"}
        )

        with Toil(
            options, workflow_name=trs_spec or wdl_uri, trs_spec=trs_spec
        ) as toil:
            # TODO: Move all the input parsing outside the Toil context
            # manager to avoid leaving a job store behind if the workflow
            # can't start.

            # Both start and restart need us to have the workflow and the
            # wdl_options WDLContext.

            # MiniWDL load code internally uses asyncio.get_event_loop()
            # which might not get an event loop if somebody has ever called
            # set_event_loop. So we need to make sure an event loop is
            # available.
            asyncio.set_event_loop(asyncio.new_event_loop())

            # Load the WDL document.
            document: WDL.Tree.Document = WDL.load(
                wdl_uri, read_source=toil_read_source, check_quant=options.quant_check
            )

            # See if we're going to run a workflow or a task
            target: WDL.Tree.Workflow | WDL.Tree.Task
            if document.workflow:
                target = document.workflow
            elif len(document.tasks) == 1:
                target = document.tasks[0]
            elif len(document.tasks) > 1:
                raise WDL.Error.InputError(
                    "Multiple tasks found with no workflow! Either add a workflow or keep one task."
                )
            else:
                raise WDL.Error.InputError("WDL document is empty!")

            if "croo_out_def" in target.meta:
                # This workflow or task wants to have its outputs
                # "organized" by the Cromwell Output Organizer:
                # <https://github.com/ENCODE-DCC/croo>.
                #
                # TODO: We don't support generating anything that CROO can read.
                logger.warning(
                    "This WDL expects to be used with the Cromwell Output Organizer (croo) <https://github.com/ENCODE-DCC/croo>. Toil cannot yet produce the outputs that croo requires. You will not be able to use croo on the output of this Toil run!"
                )

                # But we can assume that we need to preserve individual
                # task outputs since the point of CROO is fetching those
                # from Cromwell's output directories.
                #
                # This isn't quite WDL spec compliant but it will rescue
                # runs of the popular
                # <https://github.com/ENCODE-DCC/atac-seq-pipeline>
                if options.all_call_outputs is None:
                    logger.warning(
                        "Inferring --allCallOutputs=True to preserve probable actual outputs of a croo WDL file."
                    )
                    options.all_call_outputs = True

            # This mutates document to add linting information, but doesn't print any lint errors itself
            # or stop the workflow
            WDL.Lint.lint(document)

            # We use a mutable variable and a generic file pointer to capture information about lint warnings
            # Both will be populated inside outline()
            lint_warnings_counter = [0]
            lint_warnings_io = io.StringIO()
            outline(
                document,
                0,
                file=lint_warnings_io,
                show_called=(document.workflow is not None),
                shown=lint_warnings_counter,
            )  # type: ignore[no-untyped-call]

            if getattr(WDL.Lint, "_shellcheck_available", None) is False:
                logger.info(
                    "Suggestion: install shellcheck (www.shellcheck.net) to check task commands"
                )

            if lint_warnings_counter[0]:
                logger.warning(
                    "Workflow lint warnings:\n%s", lint_warnings_io.getvalue().rstrip()
                )
                if options.strict:
                    logger.critical(f"Workflow did not pass linting in strict mode")
                    # MiniWDL uses exit code 2 to indicate linting errors, so replicate that behavior
                    sys.exit(2)

            # Get the execution directory
            execution_dir = os.getcwd()

            # Configure workflow interpreter options.
            # TODO: Would be nice to somehow be able to change some of these on
            # restart. For now we assume we are computing the same values.
            wdl_options: WDLContext = {
                "execution_dir": execution_dir,
                "source_dir": urljoin(target.pos.abspath, "."),
                "container": options.container,
                "task_path": target.name,
                "namespace": target.name,
                "all_call_outputs": options.all_call_outputs,
            }

            if toil.config.runDir is not None:
                wdl_options["run_dir"] = toil.config.runDir

            assert wdl_options.get("container") is not None

            if options.restart:
                output_bindings = toil.restart()
            else:
                # If our input really comes from a URI or path, remember it.
                input_source_uri = None
                # Also remember where we need to report JSON parse errors as
                # coming from if there's no actual URI/path.
                input_source_name = "empty input"

                if input_sources:
                    input_source = input_sources[0]
                    # Load the inputs. Use the same loading mechanism, which means we
                    # have to break into async temporarily.
                    if input_source[0] == "{":
                        input_json = input_source
                        input_source_name = "inline JSON"
                    elif input_source == "-":
                        input_json = sys.stdin.read()
                        input_source_name = "standard input"
                    else:
                        input_source_uri = input_source
                        input_source_name = input_source_uri
                        input_json = asyncio.run(
                            toil_read_source(input_source_uri, [], None)
                        ).source_text
                    try:
                        inputs = json.loads(input_json)
                    except json.JSONDecodeError as e:
                        # Complain about the JSON document.

                        # We need the absolute path or URL to raise the error
                        if input_source_uri is not None:
                            # If this is a local fike, use that as the abspath.
                            # Otherwise just pass through a URL.
                            inputs_abspath = (
                                input_source_uri
                                if not os.path.exists(input_source_uri)
                                else os.path.abspath(input_source_uri)
                            )
                        else:
                            # There's no local file and no URL.
                            inputs_abspath = input_source_name

                        raise WDL.Error.ValidationError(
                            WDL.Error.SourcePosition(
                                input_source_name,
                                inputs_abspath,
                                e.lineno,
                                e.colno,
                                e.lineno,
                                e.colno + 1,
                            ),
                            "Cannot parse input JSON: " + e.msg,
                        ) from e
                else:
                    inputs = {}

                # Parse out the available and required inputs. Each key in the
                # JSON ought to start with the workflow's name and then a .
                # TODO: WDL's Bindings[] isn't variant in the right way, so we
                # have to cast from more specific to less specific ones here.
                # The miniwld values_from_json function can evaluate
                # expressions in the inputs or something.
                WDLTypeDeclBindings = Union[
                    WDL.Env.Bindings[WDL.Tree.Decl], WDL.Env.Bindings[WDL.Type.Base]
                ]
                input_bindings = WDL.values_from_json(
                    inputs,
                    cast(WDLTypeDeclBindings, target.available_inputs),
                    cast(Optional[WDLTypeDeclBindings], target.required_inputs),
                    target.name,
                )
                # Reject hint overrides that can't apply before running anything.
                if isinstance(target, WDL.Tree.Workflow):
                    WDL.runtime.workflow._validate_workflow_hint_overrides(
                        target, input_bindings
                    )
                else:
                    WDL.runtime.task._validate_hint_override_names(
                        target.hints,
                        [b.name for b in input_bindings.enter_namespace("hints")],
                    )

                # Determine where to look for files referenced in the inputs, in addition to here.
                inputs_search_path = []
                if input_source_uri:
                    inputs_search_path.append(input_source_uri)

                    match = re.match(
                        r"https://raw\.githubusercontent\.com/[^/]*/[^/]*/(refs/heads/)?[^/]*/",
                        input_source_uri,
                    )
                    if match:
                        # Special magic for Github repos to make e.g.
                        # https://raw.githubusercontent.com/vgteam/vg_wdl/44a03d9664db3f6d041a2f4a69bbc4f65c79533f/params/giraffe.json
                        # or
                        # https://raw.githubusercontent.com/vgteam/vg_wdl/refs/heads/giraffedv/params/giraffe.json
                        # work when it references things relative to repo root.
                        logger.info(
                            "Inputs appear to come from a Github repository; adding repository root to file search path"
                        )
                        inputs_search_path.append(match.group(0))

                # TODO: Automatically set a good MINIWDL__SINGULARITY__IMAGE_CACHE ?

                # Run the workflow and get its outputs namespaced with the workflow name.
                root_job = make_root_job(
                    target,
                    input_bindings,
                    inputs_search_path,
                    toil,
                    wdl_options,
                    options,
                )
                output_bindings = toil.start(root_job)
            if not isinstance(output_bindings, WDL.Env.Bindings):
                raise RuntimeError("The output of the WDL job is not a binding.")

            devirtualized_to_virtualized: dict[str, str] = dict()
            virtualized_to_devirtualized: dict[str, str] = dict()

            # Fetch all the output files and directories
            def devirtualize_output(inode: AnyINode) -> AnyINode:
                """
                'devirtualize' a file/directory using the Toil object.

                :returns: its local path.
                """
                # Make sure the output directory exists if we have output files
                # that might need to use it.
                reference = get_inode_virtualized_value(inode) or inode.value
                os.makedirs(output_directory, exist_ok=True)
                new_value = ToilWDLStdLibBase.devirtualize_to(
                    reference,
                    output_directory,
                    toil,
                    wdl_options,
                    devirtualized_to_virtualized,
                    virtualized_to_devirtualized,
                    export=True,
                )
                return set_inode_value(inode, new_value)

            # Make all the files local files
            output_bindings = map_over_inodes_in_bindings(
                output_bindings, devirtualize_output
            )

            # Report the result in the right format
            outputs = WDL.values_to_json(output_bindings)
            if options.output_dialect == "miniwdl":
                outputs = {"dir": output_directory, "outputs": outputs}
            if options.output_file is None:
                # Send outputs to standard out
                print(json.dumps(outputs))
            else:
                # Export output to path or URL.
                # So we need to import and then export.
                fd, filename = mkstemp()
                with open(fd, "w") as handle:
                    # Populate the file
                    handle.write(json.dumps(outputs))
                    handle.write("\n")
                # Import it. Don't link because the temp file will go away.
                file_id = toil.import_file(filename, symlink=False)
                # Delete the temp file
                os.remove(filename)
                # Export it into place
                toil.export_file(file_id, options.output_file)
    except FailedJobsException as e:
        logger.error("WDL job failed: %s", e)
        sys.exit(e.exit_code)
    except InconsistentConfigurationError as e:
        logging.error(e)
        sys.exit(1)


if __name__ == "__main__":
    main()
