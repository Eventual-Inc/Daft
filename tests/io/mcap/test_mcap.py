from __future__ import annotations

import asyncio
import io
import os
import pickle
import threading
import warnings
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from mcap.writer import CompressionType, IndexType
from mcap.writer import Writer as MCAPWriter
from mcap_ros2.writer import Writer

import daft
from daft import DataType
from daft.daft import McapSourceConfig
from daft.filesystem import _resolve_paths_and_filesystem
from daft.io import IOConfig, S3Config
from daft.io._mcap import MCAPSource, _glob_pattern
from daft.io.pushdowns import Pushdowns
from daft.io.source import DataSourceTask

HAS_S3 = bool(
    os.environ.get("AWS_ACCESS_KEY_ID")
    and os.environ.get("AWS_SECRET_ACCESS_KEY")
    and os.environ.get("S3_ENDPOINT_URL")
)


def _make_counting_range_handler(contents: bytes):
    class CountingRangeHandler(BaseHTTPRequestHandler):
        bytes_served = 0
        get_requests = 0

        def log_message(self, format, *args):
            pass

        def do_HEAD(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(contents)))
            self.send_header("Accept-Ranges", "bytes")
            self.end_headers()

        def do_GET(self):
            header = self.headers.get("Range")
            if header is None:
                start, end, status = 0, len(contents) - 1, 200
            else:
                start_text, end_text = header.removeprefix("bytes=").split("-", 1)
                start = int(start_text)
                end = min(int(end_text) if end_text else len(contents) - 1, len(contents) - 1)
                status = 206
            body = contents[start : end + 1]
            type(self).bytes_served += len(body)
            type(self).get_requests += 1
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Accept-Ranges", "bytes")
            if status == 206:
                self.send_header("Content-Range", f"bytes {start}-{end}/{len(contents)}")
            self.end_headers()
            self.wfile.write(body)

    return CountingRangeHandler


def _get_s3_io_config() -> IOConfig:
    return IOConfig(
        s3=S3Config(
            endpoint_url=os.environ["S3_ENDPOINT_URL"],
            force_virtual_addressing=True,
            key_id=os.environ["AWS_ACCESS_KEY_ID"],
            access_key=os.environ["AWS_SECRET_ACCESS_KEY"],
            verify_ssl=True,
            region_name=os.environ.get("AWS_REGION", "cn-beijing"),
        )
    )


def mcap_bytes(times=(1, 2, 3), *, index_types=IndexType.ALL, payload=b"PAYLOAD-ORIGINAL", **options):
    output = io.BytesIO()
    compression = options.pop("compression", CompressionType.NONE)
    writer = MCAPWriter(output, compression=compression, index_types=index_types, **options)
    writer.start()
    channel = writer.register_channel(topic="/a", message_encoding="raw", schema_id=0)
    for sequence, time in enumerate(times):
        writer.add_message(channel, time, payload, time, sequence)
    writer.finish()
    return output.getvalue()


def test_inspect_mcap_groups_by_file_and_topic(tmp_path):
    for name, log_times in (("first", (1, 2)), ("second", (3,))):
        with (tmp_path / f"{name}.mcap").open("wb") as stream:
            writer = MCAPWriter(stream)
            writer.start()
            for topic in ("/imu", "/camera"):
                channel = writer.register_channel(topic=topic, message_encoding="raw", schema_id=0)
                for time in log_times:
                    writer.add_message(channel, time, b"\xff", time + 10)
            writer.finish()

    result = daft.inspect_mcap(str(tmp_path)).to_pylist()
    by_group = {(os.path.basename(row["file_path"]), row["topic"]): row for row in result}
    assert len(result) == 4
    for name, count, first, last in (("first.mcap", 2, 1, 2), ("second.mcap", 1, 3, 3)):
        for topic in ("/imu", "/camera"):
            row = by_group[name, topic]
            assert row["message_count"] == count
            assert (row["first_log_time"], row["last_log_time"]) == (first, last)
            assert (row["first_publish_time"], row["last_publish_time"]) == (first + 10, last + 10)

    selection = daft.inspect_mcap(str(tmp_path), topics=["/imu"], start_time=2, end_time=3)
    assert [(row["topic"], row["first_log_time"], row["message_count"]) for row in selection.to_pylist()] == [
        ("/imu", 2, 1)
    ]
    empty = daft.inspect_mcap(str(tmp_path), topics=["/missing"])
    assert empty.to_pylist() == []
    assert empty.schema() == selection.schema()


@pytest.fixture(scope="function")
def mcap_dataset_path(tmp_path_factory):
    tmp_dir = tmp_path_factory.mktemp("mcap")
    file_path = tmp_dir / "test.mcap"

    with open(file_path, "wb") as f:
        writer = Writer(f)
        schema = writer.register_msgdef(datatype="std_msgs/msg/String", msgdef_text="string data")

        for i in range(100):
            writer.write_message(
                topic="/test_topic",
                schema=schema,
                message={"data": f"Chatter #{i}", "antother": f"Another field {i}"},
                log_time=i * 100,
                publish_time=i * 100,
                sequence=i,
            )
        writer.finish()

    yield file_path


@pytest.fixture(scope="function")
def raw_bytes_mcap_dataset_path(tmp_path_factory):
    tmp_dir = tmp_path_factory.mktemp("mcap")
    file_path = tmp_dir / "special.mcap"

    with open(file_path, "wb") as f:
        writer = MCAPWriter(f)
        writer.start()
        schema_id = writer.register_schema(name="", encoding="", data=b"")
        channel_id_1 = writer.register_channel(
            topic="/robot0/sensor/camera0/compressed",
            message_encoding="",
            schema_id=schema_id,
        )
        channel_id_2 = writer.register_channel(
            topic="/robot0/sensor/imu",
            message_encoding="",
            schema_id=schema_id,
        )

        for i in range(2000):
            payload = bytes(j % 256 for j in range(i % 4096))
            writer.add_message(
                channel_id=channel_id_1,
                log_time=i * 1_000_000,
                publish_time=i * 1_000_000,
                sequence=i,
                data=payload,
            )
            writer.add_message(
                channel_id=channel_id_2,
                log_time=i * 1_000_000 + 1,
                publish_time=i * 1_000_000 + 1,
                sequence=i,
                data=b"\x00\x01\x02\x03\x04\x05\x06\x07",
            )

        writer.finish()

    yield file_path


@pytest.fixture(scope="function")
def data_from_s3():
    s3_file_path = "s3://kamui/las/mcap/test.mcap"
    io_config = _get_s3_io_config()
    [file_path], fs = _resolve_paths_and_filesystem(s3_file_path, io_config)
    with fs.open_output_stream(file_path) as f:
        writer = Writer(f)
        schema = writer.register_msgdef(datatype="std_msgs/msg/String", msgdef_text="string data")

        for i in range(100):
            writer.write_message(
                topic="/test_topic",
                schema=schema,
                message={"data": f"Chatter #{i}", "antother": f"Another field {i}"},
                log_time=i * 100,
                publish_time=i * 100,
                sequence=i,
            )
        writer.finish()

    yield s3_file_path


def test_mcap_read(mcap_dataset_path):
    df = daft.read_mcap(
        mcap_dataset_path,
        start_time=0,
        end_time=100000,
        topics=["/test_topic"],
    )
    pdf = df.to_pandas()

    assert len(pdf) == 100
    assert "topic" in pdf.columns
    assert "data" in pdf.columns
    assert pdf["source_path"].unique().tolist() == [mcap_dataset_path.as_uri()]
    assert all(isinstance(value, bytes) for value in pdf["data"])
    assert pdf["publish_time"].between(0, 9900).all()


def test_mcap_read_huggingface():
    """Read a public MCAP file from Hugging Face via hf://."""
    # Public gameplay MCAP from https://huggingface.co/datasets/open-world-agents/D2E-480p (~1.4 MiB).
    HF_MCAP_PATH = "hf://datasets/open-world-agents/D2E-480p/PEAK/recording_20250901_122320__8bd56fb0_split_02.mcap"

    df = daft.read_mcap(HF_MCAP_PATH, topics=["mouse"]).limit(10)
    pdf = df.to_pandas()

    assert len(pdf) == 10
    assert set(pdf.columns) == {"source_path", "topic", "log_time", "publish_time", "sequence", "data"}
    assert (pdf["topic"] == "mouse").all()
    assert pdf["log_time"].is_monotonic_increasing


@pytest.mark.skipif(not HAS_S3, reason="S3 Env not set, skip S3 tests")
def test_mcap_read_s3(data_from_s3):
    io_config = _get_s3_io_config()
    df = daft.read_mcap(
        data_from_s3,
        start_time=0,
        end_time=100000,
        topics=["/test_topic"],
        io_config=io_config,
    )
    df = df.collect()

    pdf = df.to_pandas()

    assert len(pdf) == 100
    assert pdf["sequence"].nunique() == 100
    assert all(isinstance(value, bytes) for value in pdf["data"])


@pytest.mark.parametrize("compression", [CompressionType.NONE, CompressionType.LZ4, CompressionType.ZSTD])
def test_mcap_native_reader_compression(tmp_path, compression):
    path = tmp_path / f"{compression.name.lower()}.mcap"
    with path.open("wb") as output:
        writer = MCAPWriter(output, compression=compression)
        writer.start()
        schema_id = writer.register_schema(name="", encoding="", data=b"")
        channel_id = writer.register_channel(topic="/state", message_encoding="", schema_id=schema_id)
        writer.add_message(channel_id, log_time=1, publish_time=2, sequence=3, data=b"raw-payload")
        writer.finish()

    assert daft.read_mcap(path).select("data").to_pydict() == {"data": [b"raw-payload"]}


def test_mcap_native_reader_unindexed_fallback(tmp_path):
    path = tmp_path / "unindexed.mcap"
    with path.open("wb") as output:
        writer = MCAPWriter(output, index_types=IndexType.NONE)
        writer.start()
        schema_id = writer.register_schema(name="", encoding="", data=b"")
        channel_id = writer.register_channel(topic="/state", message_encoding="", schema_id=schema_id)
        for sequence in range(3):
            writer.add_message(
                channel_id,
                log_time=sequence,
                publish_time=sequence,
                sequence=sequence,
                data=bytes([sequence]),
            )
        writer.finish()

    assert daft.read_mcap(path).select("sequence", "data").to_pydict() == {
        "sequence": [0, 1, 2],
        "data": [b"\x00", b"\x01", b"\x02"],
    }
    assert daft.read_mcap(path, topics=["/state"], start_time=1, end_time=3).select("sequence").to_pydict() == {
        "sequence": [1, 2]
    }


def test_mcap_explicit_time_filter_coalesces_remote_ranges(tmp_path):
    path = tmp_path / "chunked.mcap"
    with path.open("wb") as output:
        writer = MCAPWriter(output, chunk_size=64 * 1024, compression=CompressionType.NONE)
        writer.start()
        schema_id = writer.register_schema(name="", encoding="", data=b"")
        channel_id = writer.register_channel(topic="/camera", message_encoding="", schema_id=schema_id)
        payload = b"x" * (60 * 1024)
        for sequence in range(64):
            writer.add_message(
                channel_id=channel_id,
                log_time=sequence,
                publish_time=sequence,
                sequence=sequence,
                data=payload,
            )
        writer.finish()
    contents = path.read_bytes()
    CountingRangeHandler = _make_counting_range_handler(contents)
    server = ThreadingHTTPServer(("127.0.0.1", 0), CountingRangeHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f"http://127.0.0.1:{server.server_port}/chunked.mcap"
        result = daft.read_mcap(url, start_time=32, end_time=37, topics=["/camera"]).select("log_time").to_pydict()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

    assert result == {"log_time": [32, 33, 34, 35, 36]}
    assert CountingRangeHandler.bytes_served * 2 < len(contents)
    assert CountingRangeHandler.get_requests <= 6


def test_mcap_small_remote_filter_uses_one_body_request(tmp_path):
    path = tmp_path / "small.mcap"
    with path.open("wb") as output:
        writer = MCAPWriter(output, compression=CompressionType.NONE)
        writer.start()
        schema_id = writer.register_schema(name="", encoding="", data=b"")
        channel_id = writer.register_channel(topic="/state", message_encoding="", schema_id=schema_id)
        for sequence in range(3):
            writer.add_message(
                channel_id,
                log_time=sequence,
                publish_time=sequence,
                sequence=sequence,
                data=bytes([sequence]),
            )
        writer.finish()
    contents = path.read_bytes()
    assert len(contents) < 64 * 1024

    CountingRangeHandler = _make_counting_range_handler(contents)
    server = ThreadingHTTPServer(("127.0.0.1", 0), CountingRangeHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f"http://127.0.0.1:{server.server_port}/small.mcap"
        result = daft.read_mcap(url, topics=["/state"]).select("sequence").to_pydict()
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)

    assert result == {"sequence": [0, 1, 2]}
    assert CountingRangeHandler.get_requests == 1
    assert CountingRangeHandler.bytes_served == len(contents)


def test_mcap_batch_size_must_be_positive(raw_bytes_mcap_dataset_path):
    with pytest.raises(ValueError, match="batch_size must be positive"):
        daft.read_mcap(raw_bytes_mcap_dataset_path, batch_size=0)


def test_mcap_source_emits_native_task(raw_bytes_mcap_dataset_path):
    source = MCAPSource(raw_bytes_mcap_dataset_path)

    async def get_first_task():
        return await anext(source.get_tasks(Pushdowns.empty()))

    task = asyncio.run(get_first_task())
    assert isinstance(task, DataSourceTask)
    assert task.schema == source.schema


def test_mcap_source_config_pickle_round_trip():
    config = McapSourceConfig(
        batch_size=64,
        start_time=10,
        end_time=20,
        topics=["/camera", "/imu"],
    )
    restored = pickle.loads(pickle.dumps(config))

    assert restored.batch_size == 64
    assert restored.start_time == 10
    assert restored.end_time == 20
    assert restored.topics == ["/camera", "/imu"]


def test_mcap_residual_filter_projection_limit_and_repeated_collection(raw_bytes_mcap_dataset_path):
    df = daft.read_mcap(raw_bytes_mcap_dataset_path, batch_size=3)
    query = (
        df.where((daft.col("topic") == "/robot0/sensor/camera0/compressed") & (daft.col("sequence") >= 1995))
        .select("sequence")
        .limit(3)
    )

    expected = {"sequence": [1995, 1996, 1997]}
    assert query.to_pydict() == expected
    assert query.to_pydict() == expected


@pytest.mark.parametrize(
    "kwargs",
    [
        {"topics": []},
        {"start_time": 10, "end_time": 10},
        {"start_time": 11, "end_time": 10},
    ],
)
def test_mcap_empty_native_constraints(raw_bytes_mcap_dataset_path, kwargs):
    assert len(daft.read_mcap(raw_bytes_mcap_dataset_path, **kwargs).collect()) == 0


def test_mcap_per_file_keyframe_scanner(tmp_path_factory):
    tmp_dir = tmp_path_factory.mktemp("mcap")
    dir_path = tmp_dir / "multi"
    dir_path.mkdir()

    file0 = dir_path / "a.mcap"
    file1 = dir_path / "b.mcap"
    topic0 = "/robot0/sensor/camera0/compressed"
    topic1 = "/robot0/sensor/camera1/compressed"

    for path, topic in [(file0, topic0), (file1, topic1)]:
        with open(path, "wb") as f:
            writer = MCAPWriter(f)
            writer.start()
            schema_id = writer.register_schema(name="", encoding="", data=b"")
            channel_id = writer.register_channel(topic=topic, message_encoding="", schema_id=schema_id)
            for i in range(20):
                writer.add_message(
                    channel_id=channel_id,
                    log_time=i * 100,
                    publish_time=i * 100,
                    sequence=i,
                    data=b"\x00\x00\x00\x01\x67",
                )
            writer.finish()

    def scan_for_keyframes(mcap_path: str) -> dict[str, int]:
        if mcap_path.endswith("a.mcap"):
            return {topic0: 500}
        if mcap_path.endswith("b.mcap"):
            return {topic1: 1000}
        return {}

    df = daft.read_mcap(
        str(dir_path),
        topic_start_time_resolver=scan_for_keyframes,
    ).collect()

    pdf = df.to_pandas()
    assert pdf[pdf["topic"] == topic0]["log_time"].min() >= 500
    assert pdf[pdf["topic"] == topic1]["log_time"].min() >= 1000


def test_mcap_output_format(tmp_path):
    path = tmp_path / "legacy.mcap"
    with path.open("wb") as output:
        writer = MCAPWriter(output)
        writer.start()
        schema_id = writer.register_schema(name="", encoding="", data=b"")
        channel_id = writer.register_channel(topic="/state", message_encoding="", schema_id=schema_id)
        writer.add_message(channel_id, log_time=1, publish_time=2, sequence=3, data=b"payload")
        writer.finish()

    with pytest.warns(DeprecationWarning, match="raw_legacy"):
        legacy_df = daft.read_mcap(path, output_format="raw_legacy")
    assert legacy_df.schema()["log_time"].dtype == DataType.int64()
    assert legacy_df.schema()["publish_time"].dtype == DataType.int64()
    assert legacy_df.schema()["sequence"].dtype == DataType.int32()
    assert legacy_df.schema()["data"].dtype == DataType.string()
    assert legacy_df.select("log_time", "publish_time", "sequence", "data").to_pydict() == {
        "log_time": [1],
        "publish_time": [2],
        "sequence": [3],
        "data": ["payload"],
    }

    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        raw_frames = (daft.read_mcap(path), daft.read_mcap(path, output_format="raw"))

    for df in raw_frames:
        assert df.schema()["log_time"].dtype == DataType.uint64()
        assert df.schema()["publish_time"].dtype == DataType.uint64()
        assert df.schema()["sequence"].dtype == DataType.uint32()
        assert df.schema()["data"].dtype == DataType.binary()
        assert df.select("log_time", "publish_time", "sequence", "data").to_pydict() == {
            "log_time": [1],
            "publish_time": [2],
            "sequence": [3],
            "data": [b"payload"],
        }

    with pytest.raises(ValueError, match="output_format"):
        daft.read_mcap(path, output_format="decoded")


def test_glob_pattern_expands_directories_only():
    assert _glob_pattern("/recordings") == "/recordings/**/*.mcap"
    assert _glob_pattern("/recordings/") == "/recordings/**/*.mcap"
    assert _glob_pattern("/recordings/file.mcap") == "/recordings/file.mcap"
    assert _glob_pattern("/recordings/*.mcap") == "/recordings/*.mcap"
    assert _glob_pattern("/recordings/**/*.mcap") == "/recordings/**/*.mcap"


@pytest.mark.parametrize("top_level_file", [False, True])
@pytest.mark.parametrize("trailing_slash", [False, True])
def test_directory_keeps_recursive_discovery(tmp_path, top_level_file, trailing_slash):
    if top_level_file:
        (tmp_path / "a.mcap").write_bytes(mcap_bytes((1, 2, 3)))
    nested = tmp_path / "nested"
    nested.mkdir()
    (nested / "b.mcap").write_bytes(mcap_bytes((4, 5)))
    expected = daft.read_mcap(str(tmp_path / "**" / "*.mcap")).sort("log_time").select("log_time").to_pydict()
    assert expected == {"log_time": [1, 2, 3, 4, 5] if top_level_file else [4, 5]}
    path = str(tmp_path) + ("/" if trailing_slash else "")
    assert daft.read_mcap(path).sort("log_time").select("log_time").to_pydict() == expected


def test_discovery_preserves_exact_file_and_explicit_glob(tmp_path):
    path = tmp_path / "recording.mcap"
    path.write_bytes(mcap_bytes())
    assert daft.read_mcap(path).count_rows() == 3
    (tmp_path / "nested").mkdir()
    (tmp_path / "nested" / "b.mcap").write_bytes(mcap_bytes())
    assert daft.read_mcap(str(tmp_path / "*.mcap")).count_rows() == 3


def test_nanosecond_where_matches_explicit_time_bound(tmp_path):
    start = 1609459200000000000
    path = tmp_path / "time.mcap"
    path.write_bytes(mcap_bytes(range(start, start + 5)))
    expected = daft.read_mcap(path, end_time=start + 2).select("sequence").to_pydict()
    assert expected == {"sequence": [0, 1]}
    # Native log_time is uint64; cast the bound so Python ints are not inferred as int64.
    bound = daft.lit(start + 2).cast(DataType.uint64())
    assert daft.read_mcap(path).where(daft.col("log_time") < bound).select("sequence").to_pydict() == expected


def test_timestamp_pushdown_preserves_residual_semantics(tmp_path):
    start = 1609459200000000000
    path = tmp_path / "time.mcap"
    path.write_bytes(mcap_bytes(range(start, start + 5)))
    df = daft.read_mcap(path)
    # Native log_time is uint64; cast the bound so Python ints are not inferred as int64.
    bound = daft.lit(start + 2).cast(DataType.uint64())
    predicate = daft.col("log_time") >= bound
    pushed = df.where(predicate).select("sequence").to_pydict()
    # /absent does not occur in the fixture; OR prevents constraint extraction.
    residual = df.where(predicate | (daft.col("topic") == "/absent")).select("sequence").to_pydict()
    assert pushed == residual
    assert pushed == {"sequence": [2, 3, 4]}


def test_http_without_byte_range_support():
    contents = mcap_bytes(reversed(range(1000)), payload=b"x" * 100)
    assert len(contents) > 64 * 1024

    class FullResponseHandler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_HEAD(self):
            self.send_response(200)
            self.send_header("Content-Length", str(len(contents)))
            self.end_headers()

        def do_GET(self):
            self.do_HEAD()
            self.wfile.write(contents)

    server = ThreadingHTTPServer(("127.0.0.1", 0), FullResponseHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = f"http://127.0.0.1:{server.server_port}/test.mcap"
        assert daft.read_mcap(url).count_rows() == 1000
        assert daft.read_mcap(url).limit(3).select("log_time").to_pydict() == {"log_time": [0, 1, 2]}
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
