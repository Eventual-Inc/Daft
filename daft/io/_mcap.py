from __future__ import annotations

import logging
import pathlib
import warnings
from collections.abc import Callable
from typing import TYPE_CHECKING, Literal

from daft import context, runners
from daft.api_annotations import PublicAPI
from daft.daft import IOConfig, McapSourceConfig, StorageConfig, io_glob
from daft.datatype import DataType
from daft.expressions import col
from daft.io.source import DataSource, DataSourceTask
from daft.logical.schema import Schema

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Iterator

    from daft import DataFrame
    from daft.io.pushdowns import Pushdowns


logger = logging.getLogger(__name__)


def _glob_pattern(path: str) -> str:
    """Expand directory inputs to ``**/*.mcap``; leave files and explicit globs alone."""
    if any(character in path for character in "*?[") or path.lower().endswith(".mcap"):
        return path
    return f"{path.rstrip('/')}/**/*.mcap"


def _topic_start_time_resolver(
    file_path: str,
    start_time: int | None,
    end_time: int | None,
    topics: list[str] | None,
    resolver: Callable[[str], dict[str, int]],
) -> Iterator[tuple[int | None, list[str] | None]]:
    """Yield scan specs for the ``topic_start_time_resolver`` API.

    The callback was introduced for external video keyframe discovery in
    https://github.com/Eventual-Inc/Daft/pull/5886. Because topics like video
    packets need keyframe packets that may be located before a global start_time,
    having a custom resolver allows for precise control.
    """
    try:
        topic_start_times = resolver(file_path)
    except Exception:
        logger.warning(
            "Failed to resolve MCAP topic start times for %s; using source-wide constraints",
            file_path,
            exc_info=True,
        )
        topic_start_times = None

    if not topic_start_times:
        yield start_time, topics
        return

    resolved_topics = list(topic_start_times) if topics is None else topics
    for topic in resolved_topics:
        topic_start_time = start_time
        if (resolved_start_time := topic_start_times.get(topic)) is not None:
            topic_start_time = (
                resolved_start_time if topic_start_time is None else max(topic_start_time, resolved_start_time)
            )

        if end_time is not None and topic_start_time is not None and topic_start_time >= end_time:
            continue

        yield topic_start_time, [topic]


class MCAPSource(DataSource):
    def __init__(
        self,
        file_path: str | pathlib.Path,
        start_time: int | None = None,
        end_time: int | None = None,
        topics: list[str] | None = None,
        batch_size: int = 1000,
        io_config: IOConfig | None = None,
        topic_start_time_resolver: Callable[[str], dict[str, int]] | None = None,
        storage_config: StorageConfig | None = None,
    ) -> None:
        if batch_size <= 0:
            raise ValueError(f"batch_size must be positive, got {batch_size}")

        self._start_time = start_time
        self._end_time = end_time
        self._topics = topics
        self._batch_size = batch_size
        self._topic_start_time_resolver = topic_start_time_resolver
        self._file_path = str(file_path)
        self._io_config = io_config
        self._storage_config = storage_config or StorageConfig(True, io_config)
        self._schema = self._infer_schema()

    @property
    def name(self) -> str:
        return "MCAP"

    @property
    def schema(self) -> Schema:
        return self._schema

    def display_name(self) -> str:
        return (
            f"MCAP({self._file_path}, start_time={self._start_time}, end_time={self._end_time}, topics={self._topics})"
        )

    def multiline_display(self) -> list[str]:
        return [
            self.display_name(),
            f"Schema = {self._schema}",
        ]

    @staticmethod
    def _infer_schema() -> Schema:
        return Schema.from_field_name_and_types(
            [
                ("source_path", DataType.string()),
                ("topic", DataType.string()),
                ("log_time", DataType.uint64()),
                ("publish_time", DataType.uint64()),
                ("sequence", DataType.uint32()),
                ("data", DataType.binary()),
            ]
        )

    def _make_task(
        self,
        file_path: str,
        file_size: int | None,
        pushdowns: Pushdowns,
        *,
        start_time: int | None,
        topics: list[str] | None,
    ) -> DataSourceTask:
        """Create a native MCAP scan task."""
        return DataSourceTask.mcap(
            path=file_path,
            schema=self._schema,
            mcap_config=McapSourceConfig(
                batch_size=self._batch_size,
                start_time=start_time,
                end_time=self._end_time,
                topics=topics,
            ),
            pushdowns=pushdowns,
            size_bytes=file_size,
            storage_config=self._storage_config,
        )

    async def get_tasks(self, pushdowns: Pushdowns) -> AsyncIterator[DataSourceTask]:
        pattern = _glob_pattern(self._file_path)

        file_infos = [
            file_info for file_info in io_glob(pattern, io_config=self._io_config) if file_info["type"] == "File"
        ]
        if not file_infos:
            raise FileNotFoundError(f"No files found at {self._file_path}")

        for file_info in file_infos:
            if self._topic_start_time_resolver is None:
                yield self._make_task(
                    file_info["path"],
                    file_info["size"],
                    pushdowns,
                    start_time=self._start_time,
                    topics=self._topics,
                )
                continue

            for start_time, topics in _topic_start_time_resolver(
                file_info["path"],
                self._start_time,
                self._end_time,
                self._topics,
                self._topic_start_time_resolver,
            ):
                yield self._make_task(
                    file_info["path"],
                    file_info["size"],
                    pushdowns,
                    start_time=start_time,
                    topics=topics,
                )


@PublicAPI
def inspect_mcap(
    path: str,
    io_config: IOConfig | None = None,
    start_time: int | None = None,
    end_time: int | None = None,
    topics: list[str] | None = None,
) -> DataFrame:
    """Summarize MCAP messages by file and topic without decoding their payloads.

    Args:
        path: MCAP file, directory, or glob.
        io_config: Configuration for storage credentials and native I/O.
        start_time: Inclusive lower bound for message log time.
        end_time: Exclusive upper bound for message log time.
        topics: Topic names to include.

    Returns:
        A DataFrame with one row per file and topic, containing `file_path`,
        `topic`, `message_count`, and the first and last log and publish times.
    """
    messages = read_mcap(path, io_config=io_config, start_time=start_time, end_time=end_time, topics=topics).select(
        col("source_path").alias("file_path"), "topic", "log_time", "publish_time"
    )
    return messages.groupby("file_path", "topic").agg(
        col("log_time").count().alias("message_count"),
        col("log_time").min().alias("first_log_time"),
        col("log_time").max().alias("last_log_time"),
        col("publish_time").min().alias("first_publish_time"),
        col("publish_time").max().alias("last_publish_time"),
    )


@PublicAPI
def read_mcap(
    path: str,
    io_config: IOConfig | None = None,
    start_time: int | None = None,
    end_time: int | None = None,
    topics: list[str] | None = None,
    batch_size: int = 1000,
    topic_start_time_resolver: Callable[[str], dict[str, int]] | None = None,
    output_format: Literal["raw", "raw_legacy"] = "raw",
    _multithreaded_io: bool | None = None,
) -> DataFrame:
    """Read raw messages from one or more MCAP files.

    Args:
        path: MCAP file or directory path.
        io_config: Configuration for storage credentials and native I/O.
        start_time: Inclusive non-negative lower bound for `message.log_time`.
        end_time: Exclusive non-negative upper bound for `message.log_time`.
        topics: Topic names to include.
        batch_size: Number of messages decoded per native record batch.
        topic_start_time_resolver: Optional per-file callback
            returning non-negative topic start times. Each result fans out into
            one native task per topic, using `max(start_time, resolved_start_time)`.
        output_format: Column types to emit. The `"raw_legacy"` choice is deprecated
            and will be removed in v0.9.0. Use `"raw"` instead.
            - `"raw"` (default): The default output types.
            - `"raw_legacy"`: `log_time` and `publish_time` are int64,
              `sequence` is int32, and `data` is string.

    Warning:
        Times returned by `topic_start_time_resolver` must be between 0 and
        `2**64 - 1` to match the internal MCAP timestamp format. Negative time values raise `OverflowError`.

    Returns:
        A DataFrame with columns:
        - `source_path` (str): The path to the MCAP file
        - `topic` (str): The topic of the message
        - `log_time` (uint64, or int64 when `output_format="raw_legacy"`): Message log time
        - `publish_time` (uint64, or int64 when `output_format="raw_legacy"`): Message publish time
        - `sequence` (uint32, or int32 when `output_format="raw_legacy"`): Message sequence number
        - `data` (binary, or string when `output_format="raw_legacy"`): Message payload
    """
    if output_format not in ("raw", "raw_legacy"):
        raise ValueError(f"Invalid output_format {output_format!r}. Expected 'raw' or 'raw_legacy'.")

    if output_format == "raw_legacy":
        warnings.warn(
            "`output_format='raw_legacy'` is deprecated and will be removed in v0.9.0. Update your script to use the currently emitted column types. See `daft.io.read_mcap` documentation for more details.",
            DeprecationWarning,
            stacklevel=2,
        )

    io_config = context.get_context().daft_planning_config.default_io_config if io_config is None else io_config
    multithreaded_io = (
        (runners.get_or_create_runner().name != "ray") if _multithreaded_io is None else _multithreaded_io
    )
    storage_config = StorageConfig(multithreaded_io, io_config)

    df = MCAPSource(
        file_path=path,
        start_time=start_time,
        end_time=end_time,
        topics=topics,
        batch_size=batch_size,
        io_config=io_config,
        topic_start_time_resolver=topic_start_time_resolver,
        storage_config=storage_config,
    ).read()

    if output_format == "raw_legacy":
        df = df.with_columns(
            {
                "log_time": col("log_time").cast(DataType.int64()),
                "publish_time": col("publish_time").cast(DataType.int64()),
                "sequence": col("sequence").cast(DataType.int32()),
                "data": col("data").cast(DataType.string()),
            }
        )

    return df
