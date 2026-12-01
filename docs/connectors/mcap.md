# Reading MCAP Files

[MCAP](https://mcap.dev/) is an open-source container file format for multimodal log data, commonly used in robotics and autonomous systems. Daft can read MCAP files using [`daft.read_mcap()`][daft.io.read_mcap].

## Inspect Topics

Use [`daft.inspect_mcap()`][daft.io.inspect_mcap] to count messages and see
their log and publish time bounds by file and topic. It uses the same native
scan as `read_mcap` and projects only the columns needed for the summary.

```python
import daft

daft.inspect_mcap("/recordings/*.mcap", topics=["/imu/data"]).show()
```

### Replay a Time Window

Use the first logged message as the time origin for a topic. For example,
replay `/imu/data` from minute 10 up to minute 11 in a single recording:

```python
import daft

path = "/recordings/session.mcap"
topics = ["/imu/data"]
minute_ns = 60 * 10**9

for row in daft.inspect_mcap(path, topics=topics).to_pylist():
    start = row["first_log_time"] + 10 * minute_ns
    if start <= row["last_log_time"]:
        daft.read_mcap(
            row["file_path"],
            topics=topics,
            start_time=start,
            end_time=start + minute_ns,
        ).show()
```

## Basic Usage

=== "Local File"

    ```python
    import daft

    df = daft.read_mcap("/path/to/recording.mcap")
    df.show()
    ```

=== "Remote File (S3)"

    ```python
    import daft
    from daft.io import IOConfig, S3Config

    io_config = IOConfig(s3=S3Config(region_name="us-west-2"))
    df = daft.read_mcap("s3://bucket/recordings/data.mcap", io_config=io_config)
    df.show()
    ```

=== "Remote File (HTTP/HTTPS)"

    ```python
    import daft

    df = daft.read_mcap("https://example.com/recordings/session.mcap")
    df.show()
    ```

=== "Directory of Files"

    ```python
    import daft

    # Read all MCAP files in a directory
    df = daft.read_mcap("/recordings/")
    df.show()
    ```

## Output Schema

`output_format` controls the column types returned by `read_mcap`. The default, `output_format="raw"`, returns:

| Column | Type | Description |
|--------|------|-------------|
| `source_path` | `string` | Path of the MCAP file containing the message |
| `topic` | `string` | The topic name the message was published on |
| `log_time` | `uint64` | Timestamp when the message was logged (nanoseconds) |
| `publish_time` | `uint64` | Timestamp when the message was published (nanoseconds) |
| `sequence` | `uint32` | Sequence number of the message |
| `data` | `binary` | Raw message payload |

`output_format="raw_legacy"` matches the legacy (before v0.9.0) implementation:

| Column | Type | Description |
|--------|------|-------------|
| `source_path` | `string` | Path of the MCAP file containing the message |
| `topic` | `string` | The topic name the message was published on |
| `log_time` | `int64` | Timestamp when the message was logged (nanoseconds) |
| `publish_time` | `int64` | Timestamp when the message was published (nanoseconds) |
| `sequence` | `int32` | Sequence number of the message |
| `data` | `string` | Message payload |

!!! warning "Deprecated `output_format='raw_legacy'`"

    `output_format="raw_legacy"` is deprecated and will be removed in v0.9.0. Update your script to use the currently emitted column types.

## Filtering Options

### Time Range

Filter messages by time range. The time unit matches the MCAP `log_time` field (typically nanoseconds):

```python
df = daft.read_mcap(
    "/path/to/recording.mcap",
    start_time=1609459200000000000,  # 2021-01-01 UTC in nanoseconds
    end_time=1609545600000000000,    # 2021-01-02 UTC in nanoseconds
)
df.show()
```

!!! warning "Unsigned timestamp bounds"

    Ensure that `start_time`, `end_time`, and times returned by `topic_start_time_resolver` must be between
    `0` and `2**64 - 1` to match the internal MCAP timestamp format. Negative time values raise `OverflowError`.

### Topic Filtering

Read only specific topics:

```python
df = daft.read_mcap(
    "/path/to/recording.mcap",
    topics=["/camera/image", "/lidar/points"],
)
df.show()
```

### Batch Size

Control memory usage by adjusting the batch size:

```python
df = daft.read_mcap(
    "/path/to/recording.mcap",
    batch_size=500,  # Number of messages per batch (default: 1000)
)
```

## Advanced: Topic Start Time Resolver

For advanced use cases, you can provide a callable that computes per-file, per-topic start times. This is useful for resuming reads from specific positions:

```python
def get_topic_start_times(file_path: str) -> dict[str, int]:
    """Return a mapping of topic names to start times."""
    # Your logic to determine start times per topic
    return {
        "/camera/image": 1609459200000000000,
        "/lidar/points": 1609459200500000000,
    }

df = daft.read_mcap(
    "/path/to/recording.mcap",
    topic_start_time_resolver=get_topic_start_times,
)
```

When a resolver is provided:
- One scan task is created per (file, topic) combination
- The task's start_time is set to `max(start_time, resolver(file)[topic])`

## Use Cases

### Robotics Data Processing

```python
import daft
from daft import col

# Read sensor data
df = daft.read_mcap("/recordings/*.mcap", topics=["/imu/data"])

# Filter and process
recent_data = df.where(col("log_time") > 1609459200000000000)
recent_data.show()
```

### Multi-Topic Analysis

```python
import daft
from daft import col

# Read multiple topics
df = daft.read_mcap(
    "/recordings/session.mcap",
    topics=["/camera/image", "/gps/fix", "/vehicle/speed"],
)

# Group by topic
topic_counts = df.groupby("topic").count()
topic_counts.show()
```
