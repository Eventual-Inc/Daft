# Daft Transpilation Catalog

Generated from daft-src/src (56 top crates + 22 common = 77 subprojects). Core data plane (daft-core/schema/dsl/recordbatch/micropartition/csv/io/functions-utf8) is fully transpiled & stress-tested; other crates have per-crate shim .so probe + catalog entry (incremental deep transpilation).
Total pub struct/enum/trait mentions: 1330

## common cargo=False pub_types=123
AsciiTreeDisplay, AzureConfig, BBox, CheckpointConfig, CheckpointId, CheckpointIdMap, CheckpointSettings, CheckpointStoreConfig, ConcreteTreeNode, Config, CosConfig, Counter, CowImage, DaftError, DaftEventLogConfig, DaftExecutionConfig, DaftPlanningConfig, DefaultSnapshot, DisplayAs, DisplayLevel, DynTreeNode, ExplodeSnapshot, FileFormat, FilterSnapshot, FloatWrapper, FromPyArrow, GCSConfig, Gauge, GooseFSConfig, GravitinoConfig, HTMLValue, HTTPConfig, HdfsConfig, HuggingFaceConfig, IOConfig, Image, IntoPyArrow, IoBackendKind, JoinSet, JoinSnapshot, KeyFilteringSettings, MermaidDisplay, MermaidDisplayOptions, MermaidDisplayVisitor, Meter, MetricsCollector, NdArray, NodeCategory, NodeInfo, NodeType, NoopMetricsCollector, NumpyArray, ObfuscatedString, OperatorCounter, OperatorMetrics, OperatorMetricsIntoIter, OrderedJoinSet, OrderingAwareJoinSet, Partition, PartitionCacheEntry, PartitionMetadata, PartitionSet, PartitionSetCache, PoolType, PyCheckpointConfig, PyCheckpointStoreConfig, PyDaftEventLogConfig, PyDaftExecutionConfig, PyDaftPlanningConfig, PyKeyFilteringSettings, PyObjectWrapper, PyOperatorMetrics, PyS3CredentialsProvider, QueryEndState, ResourceRequest, Runtime, RuntimeTask, S3Config, S3Credentials, S3CredentialsProvider, S3CredentialsProviderWrapper, SourceSnapshot, StageCheckpointKeysSnapshot, Stat, StatSnapshot, StatSnapshotImpl, StatType, Stats, StrValue, SubgraphOptions, SwappableLogger, SystemInfo, TableBuildOptions, TableColumnOptions, TaskExternalIo, ToPyArrow, TosConfig, Transformed, TransformedResult, TreeDisplay, TreeNode, TreeNodeIterator, TreeNodeRecursion, TreeNodeRewriter, TreeNodeVisitor, UdfSnapshot, UnityConfig, UpDownCounter, WriteMode, WriteSnapshot

## daft-ai cargo=True pub_types=2
Provider, PyProviderWrapper

## daft-algebra cargo=True pub_types=0
(none)

## daft-avro cargo=True pub_types=4
AvroCompression, AvroError, AvroSourceConfig, AvroWriteOptions

## daft-catalog cargo=True pub_types=21
BindMode, Bindings, Catalog, CatalogError, Function, Identifier, LookupMode, MemoryCatalog, MemoryTable, PyCatalog, PyCatalogWrapper, PyFunctionWrapper, PyIdentifier, PyTable, PyTableSource, PyTableWrapper, Table, TableSource, View

## daft-checkpoint cargo=True pub_types=13
BlobStoreCheckpointedKeysScanOperator, Checkpoint, CheckpointError, CheckpointStatus, CheckpointStore, FileFormat, FileMetadata, PyCheckpoint, PyCheckpointFileFormat, PyCheckpointStatus, PyCheckpointStore, PyFileMetadata, S3CheckpointStore

## daft-cli cargo=True pub_types=0
(none)

## daft-compression cargo=True pub_types=1
CompressionCodec

## daft-context cargo=True pub_types=36
Config, DaftContext, DashboardSubscriber, DebugSubscriber, Event, EventHeader, ExecEndEvent, ExecStartEvent, InMemoryScanSource, OperatorEndEvent, OperatorMeta, OperatorStartEvent, OptimizationCompleteEvent, OptimizationStartEvent, PhysicalScanSource, ProcessStatsEvent, PyDaftContext, PyQueryMetadata, PyQueryResult, PySubscriberWrapper, QueryEndEvent, QueryHeartbeatEvent, QueryMetadata, QueryResult, QueryStartEvent, StatsEvent, Subscriber, TaskEndEvent, TaskInfo, TaskOutcome, TaskScheduledEvent, TaskSource, TaskStartEvent, TaskStatsSnapshot, TaskStatsUpdateEvent, TaskSubmitEvent

## daft-core cargo=True pub_types=113
ArrayWrapper, ArrowBitmapGrowable, ArrowGrowable, ArrowNullGrowable, AsArrow, AsImageObj, AsofJoinStrategy, BooleanIter, Broadcastable, CountMode, DaftApproxCountDistinctAggable, DaftApproxSketchAggable, DaftArrayType, DaftArrowBackedType, DaftAtan2, DaftBetween, DaftBoolAggable, DaftCompare, DaftCompareAggable, DaftConcatAggable, DaftCountAggable, DaftDataType, DaftFloatType, DaftHllMergeAggable, DaftHllSketchAggable, DaftImageryType, DaftIntegerType, DaftIsIn, DaftIsInf, DaftIsNan, DaftIsNull, DaftListAggable, DaftListLikeType, DaftLogical, DaftLogicalType, DaftMeanAggable, DaftMediaType, DaftMergeSketchAggable, DaftMinHash, DaftNotNan, DaftNotNull, DaftNumericType, DaftPercentileAggable, DaftPhysicalType, DaftPrimitiveType, DaftProductAggable, DaftSetAggable, DaftSkewAggable, DaftStddevAggable, DaftSumAggable, DaftVarianceAggable, DataArray, FileArrayIter, FileReference, FileType, FixedSizeListArray, FixedSizeListArrayIter, FixedSizeListGrowable, FromArrow, FromLiteral, FullNull, GenericArrayIter, Growable, GrowableArray, IdentityHasher, ImageArraySidecarData, IndexHash, InferDataType, IntervalValue, IntervalValueBuilder, IntoSeries, IterSer, JoinSide, JoinStrategy, JoinType, ListArray, ListArrayIter, ListGrowable, LitError, Literal, LiteralDeserializer, LogicalArrayImpl, LogicalGrowable, MapGrowable, MediaTypeAudio, MediaTypeHdf5, MediaTypeImage, MediaTypeUnknown, MediaTypeVideo, NumericNative, Operator, OwnedLiteralDeserializer, PrimitiveIter, PrimitiveOwnedIter, PySeries, PySeriesIterator, PythonArray, PythonBuffer, PythonGrowable, PythonType, Series, SeriesLike, Stats, StringEnumAccess, StructArray, StructEnumAccess, StructGrowable, TrigonometricFunction, UnionArray, UnionGrowable, UnitOnlyVariantAccess, UuidArrayIter, VariantAccess

## daft-csv cargo=True pub_types=11
CsvBuffer, CsvBufferPool, CsvConvertOptions, CsvParseOptions, CsvReadOptions, CsvReadStats, CsvSlab, Error, FileSlab, FileSlabPool, FileSlabState

## daft-dashboard cargo=True pub_types=34
ConnectionHandle, Event, EventLogStarted, ExecEmitStatsArgsRecv, ExecEmitStatsArgsSend, ExecEndArgs, ExecStartArgs, ExecutionEnded, ExecutionStarted, FinalizeArgs, InMemoryScanSourceArgs, MetricValue, OperatorEnded, OperatorStarted, OptimizationEnded, OptimizationStarted, PhysicalScanSourceArgs, PlanEndArgs, PlanStartArgs, ProcessStats, QueryEnded, QueryHeartbeatArgs, QueryStarted, ServerOptions, StartQueryArgs, Stats, TaskEndArgs, TaskOutcomeArgs, TaskScheduledArgs, TaskSourceArgs, TaskStatsEntry, TaskSubmitArgs, TaskTotals, TasksStatsUpdateArgs

## daft-decoding cargo=True pub_types=1
ByteRecordGeneric

## daft-distributed cargo=True pub_types=31
BaseCounters, BroadcastJoinStats, CapturedEvent, CapturedEventKind, CapturedRun, DashboardStatisticsSubscriber, DefaultRuntimeStats, ExplodeStats, FilterStats, GlobScanSourceNode, IntoBatchesStats, LocalSwordfishTaskResultHandle, LocalSwordfishWorker, LocalSwordfishWorkerManager, MockNode, MockPartition, MockTask, MockTaskBuilder, MockTaskFailure, MockTaskPriority, MockTaskResultHandle, MockWorker, MockWorkerManager, RuntimeNodeManager, RuntimeStats, SourceStats, StatisticsManager, StatisticsSubscriber, TestEventCollectorGuard, UdfStats, WriteStats

## daft-dsl cargo=True pub_types=51
AggExpr, AggFn, AggFnHandle, ApproxPercentileInput, ApproxPercentileParams, AsyncScalarUDF, BatchPyFn, BoundColumn, BoundExpr, BuiltinScalarFn, BuiltinScalarFnVariant, Column, DynamicScalarFunction, EvalContext, Expr, FunctionArg, FunctionArgKey, FunctionArgs, FunctionEvaluator, FunctionExpr, FunctionModule, FunctionRegistry, HashableVecPercentiles, MapExpr, OnError, PartitioningExpr, PlanRef, PyAggFn, PyExpr, PyScalarFn, PyWindowBoundary, ResolvedColumn, RowWisePyFn, RuntimePyObject, ScalarFn, ScalarFunctionFactory, ScalarUDF, SketchExpr, SketchType, StructExpr, Subquery, SubqueryPlan, UDFProperties, UnaryArg, UnresolvedColumn, VLLMExpr, WindowBoundary, WindowExpr, WindowFrame, WindowSpec, WrappedUDFClass

## daft-ext cargo=True pub_types=14
ArrowArray, ArrowArrayStream, ArrowData, ArrowSchema, DaftAggregateFunction, DaftError, DaftExtension, DaftScalarFunction, DaftSession, FFI_AggregateFunction, FFI_Module, FFI_ScalarFunction, FFI_SessionContext, SessionContext

## daft-ext-internal cargo=True pub_types=3
AggregateFunctionHandle, ModuleHandle, ScalarFunctionHandle

## daft-ext-macros cargo=True pub_types=2
ReturnTypeMapping, TypeMapping

## daft-file cargo=True pub_types=10
AudioFile, DaftFile, File, FileExists, FilePath, GuessMimeType, Hdf5File, ImageFile, Size, VideoFile

## daft-functions cargo=True pub_types=54
Abs, Atan2, Bin, BitwiseHammingDistanceFunction, Cbrt, Ceil, Clip, Coalesce, ConcatWs, Conv, CosineDistanceFunction, CosineSimilarityFunction, DistanceFunctions, DotProductFunction, Error, EuclideanDistanceFunction, EulersNumber, ExtractDayUuid7, ExtractHourUuid7, ExtractMinuteUuid7, ExtractMonthUuid7, Factorial, FillNan, FloatFunctions, Floor, Hypot, IsInf, IsNan, JaccardSimilarityFunction, Length, Log, MinHashFunction, MiscFunctions, MonotonicallyIncreasingId, Negate, NotNan, NumericFunctions, PearsonCorrelationFunction, Pi, Pmod, Pow, Power, PyScalarFunction, RandomFunctions, RandomIntFunction, Round, Sign, SimHashFunction, SimilarityFunctions, Slice, Sqrt, TryDivide, Uuid, UuidV7

## daft-functions-binary cargo=True pub_types=8
BinaryArrayExtension, BinaryDecode, BinaryEncode, BinaryFunctions, BinaryTryDecode, BinaryTryEncode, Codec, CodecKind

## daft-functions-json cargo=True pub_types=5
Jq, JsonArrayLength, JsonFunctions, JsonObjectKeys, JsonTuple

## daft-functions-list cargo=True pub_types=26
Explode, Flatten, ListAppend, ListArrayAggExtension, ListArrayExtension, ListBoolAnd, ListBoolOr, ListChunk, ListContains, ListCount, ListCountDistinct, ListDistinct, ListFill, ListFilter, ListFunctions, ListGet, ListJoin, ListMap, ListMax, ListMean, ListMin, ListSeq, ListSort, ListSum, ListValueCounts, SeriesListExtension

## daft-functions-serde cargo=True pub_types=8
Deserialize, DeserializeArgs, Format, SerdeFunctions, Serialize, SerializeArgs, TryDeserialize, TrySerialize

## daft-functions-temporal cargo=True pub_types=27
AddMonths, ConvertTimeZone, CurrentDate, CurrentTimestamp, CurrentTimezone, DateAdd, DateDiff, DateFromUnixDate, DateSub, FromUnixtime, FromUtcTimestamp, LastDay, MakeDate, MakeTimestamp, MakeTimestampLtz, MonthsBetween, NextDay, ReplaceTimeZone, TemporalFunctions, Time, TimestampMicros, TimestampMillis, TimestampSeconds, ToString, ToUtcTimestamp, Truncate, UnixTimestamp

## daft-functions-tokenize cargo=True pub_types=5
DaftBPE, Error, TokenizeDecodeFunction, TokenizeEncodeFunction, TokenizeFunctions

## daft-functions-uri cargo=True pub_types=6
UriFunctions, UrlDownload, UrlDownloadArgs, UrlParse, UrlParseArgs, UrlUpload

## daft-functions-utf8 cargo=True pub_types=46
Ascii, Capitalize, Chr, Contains, CountMatches, DamerauLevenshteinDistance, EndsWith, Find, HammingDistance, ILike, JaroSimilarity, JaroWinklerSimilarity, LPad, LStrip, Left, LengthBytes, LevenshteinDistance, Like, Lower, Normalize, PadPlacement, RPad, RStrip, RegexpCount, RegexpExtract, RegexpExtractAll, RegexpMatch, RegexpReplace, RegexpSplit, Repeat, Replace, Reverse, Right, Soundex, Space, Split, SplitPart, StartsWith, Strip, Substr, SubstringIndex, ToDate, ToDatetime, Translate, Upper, Utf8Functions

## daft-geo cargo=True pub_types=2
GreatCircleDistance, SpatialFunctions

## daft-groupby cargo=True pub_types=2
IntoGroups, IntoUniqueIdxs

## daft-hash cargo=True pub_types=5
HashFunctionKind, MurBuildHasher, Sha1Hasher, XxHash32BuildHasher, XxHash32Hasher

## daft-image cargo=True pub_types=15
CountingWriter, DecodeImageFile, HashMethod, ImageAttribute, ImageBufferIter, ImageCrop, ImageDecode, ImageEncode, ImageFileMetadata, ImageFunctions, ImageHash, ImageOps, ImageResize, ImageToMode, ImageToTensor

## daft-io cargo=True pub_types=34
AzureBlobSource, CompletedPart, CountingReader, Error, ExponentialBackoff, FileMetadata, FileType, GCSSource, GetRange, GetResult, GlobFragment, GlobState, GravitinoSource, HFSource, HttpSource, IOClient, IOStatsByteStreamContextHandle, IOStatsContext, InvalidGetRange, LSResult, LocalFile, LocalSource, MultipartBuffer, MultipartUploadInfo, MultipartWriter, ObjectPath, ObjectSource, OpenDALMultipartWriter, RetryError, S3LikeSource, S3MultipartWriter, SourceType, StreamingRetryParams, UnitySource

## daft-json cargo=True pub_types=6
Error, JsonConvertOptions, JsonParseOptions, JsonReadOptions, JsonReadStats, Value

## daft-local-execution cargo=True pub_types=75
AggregateSink, AsofJoinOperator, AsyncUdfSink, AsyncUdfState, BatchManager, BatchingState, BatchingStrategy, BlockingSinkNode, BuilderContext, CheckpointTerminusNode, ConcatNode, CrossJoinOperator, DedupSink, DefaultRuntimeStats, DistributedLimitSink, DynBatchingState, DynBatchingStrategy, Error, ExecutionEngineResult, ExplodeOperator, ExplodeStats, FilterOperator, FilterStats, GatherSink, GlobScanSource, GroupedAggregateSink, HashJoinOperator, InMemorySource, IntermediateNode, IntoBatchesOperator, IntoPartitionsSink, JoinNode, LatencyConstrainedBatchingState, LatencyConstrainedBatchingStrategy, LimitSink, MonotonicallyIncreasingIdSink, MorselSizeRequirement, NativeExecutor, PipelineMessage, PivotSink, ProcessStatsCollector, ProgressBarColor, ProjectOperator, PyNativeExecutor, PyResultReceiver, RepartitionSink, RowBasedBuffer, RuntimeStats, RuntimeStatsManager, RuntimeStatsManagerHandle, SampleSink, ScanTaskSource, ShuffleReadSource, SinglePartitionWindowState, SortMergeJoinOperator, SortSink, Source, StageCheckpointKeysOperator, StageCheckpointKeysStats, StaticBatchingStrategy, StatsManagerMessage, StreamingSinkFinalizeOutput, StreamingSinkNode, StreamingSinkOutput, TopNSink, TqdmProgressBarManager, UnpivotOperator, WindowBaseState, WindowOrderByOnlySink, WindowPartitionAndDynamicFrameSink, WindowPartitionAndOrderBySink, WindowPartitionOnlySink, WindowSinkParams, WriteFormat

## daft-local-plan cargo=True pub_types=52
AsofJoin, CatalogWrite, CommitWrite, Concat, CrossJoin, DataSink, Dedup, DistributedActorPoolProject, DistributedLimit, ExecutionStats, Explode, Filter, FlightShuffleReadInput, GatherWrite, GlobScan, HashAggregate, HashJoin, InMemoryScan, Input, IntoBatches, IntoPartitions, LanceWrite, Limit, LocalNodeContext, LocalPhysicalPlan, MonotonicallyIncreasingId, PhysicalScan, PhysicalWrite, Pivot, PlaceholderScan, Project, PyExecutionStats, PyInput, PyLocalPhysicalPlan, RepartitionWrite, Sample, SamplingMethod, ShuffleBackend, ShuffleRead, ShuffleReadBackend, Sort, SortMergeJoin, StageCheckpointKeys, TopN, UDFProject, UnGroupedAggregate, Unpivot, VLLMProject, WindowOrderByOnly, WindowPartitionAndDynamicFrame, WindowPartitionAndOrderBy, WindowPartitionOnly

## daft-logical-plan cargo=True pub_types=120
Aggregate, AlwaysSame, ApproxStats, AsofJoin, CatalogInfo, CatalogType, ClusteringSpec, Concat, CsvFormatOption, CsvScanBuilder, DataSinkInfo, DeltaLakeCatalogInfo, DetectMonotonicId, Distinct, DropIntoBatches, DropRepartition, EliminateCrossJoin, EliminateOffsets, EliminateSubqueryAliasRule, EnrichWithStats, Except, Explode, ExprResolver, ExprResolverBuilder, ExtractWindowFunction, Filter, FilterNullJoinKey, FormatSinkOption, GlobScanInfo, HashClusteringConfig, HashRepartitionConfig, IcebergCatalogInfo, InMemoryInfo, Intersect, IntoBatches, IntoGlobPath, IntoPartitions, Join, JoinKeySet, JoinOptions, JoinPredicate, JsonFormatOption, JsonScanBuilder, JsonVisitor, KeyFilteringConfig, LanceCatalogInfo, LiftProjectFromAgg, Limit, LogicalPlan, LogicalPlanBuilder, LogicalPlanTracker, MaterializeScans, MonotonicallyIncreasingId, Offset, Optimizer, OptimizerBuilder, OptimizerConfig, OptimizerRule, OptimizerRuleInBatch, OutputFileInfo, ParquetFormatOption, ParquetScanBuilder, Pivot, PlaceHolderInfo, PlanStats, Project, PushDownAggregation, PushDownAntiSemiJoin, PushDownFilter, PushDownJoinPredicate, PushDownLimit, PushDownProjection, PushDownShard, PyFormatSinkOption, PyKeyFilteringConfig, PyLogicalPlanBuilder, RandomClusteringConfig, RandomShuffleConfig, RangeClusteringConfig, RangeRepartitionConfig, ReorderJoins, Repartition, RepartitionSpec, RewriteCheckpointSource, RewriteCountDistinct, RewriteOffset, RuleBatch, RuleExecutionStrategy, Sample, SetQuantifier, Shard, ShardScans, Shuffle, SimplifyExpressionsRule, SimplifyNullFilteredJoin, Sink, SinkInfo, Sort, Source, SourceInfo, SplitExplodeFromProject, SplitGranularProjection, SplitUDFs, SplitUDFsFromFilters, SplitVLLM, StageCheckpointKeys, StatsState, SubqueryAlias, TopN, UDFProject, Union, UnionFind, UnionStrategy, UnknownClusteringConfig, UnnestPredicateSubquery, UnnestScalarSubquery, Unpivot, VLLMProject, Window

## daft-mcap cargo=True pub_types=3
McapConvertOptions, McapReadOptions, McapReader

## daft-micropartition cargo=True pub_types=6
Error, InMemoryPartitionSetCache, MicroPartition, MicroPartitionSet, PyMicroPartition, PyMicroPartitionSet

## daft-minhash cargo=True pub_types=1
WindowedWordsExt

## daft-parquet cargo=True pub_types=12
DaftParquetMetadata, DaftRowGroupMetaData, Error, FieldIdMapping, MappedField, ParquetBulkReadOptions, ParquetReadOptions, ParquetSchemaInferenceOptions, ParquetSource, PerFileOptions, StringEncoding

## daft-partition-refs cargo=True pub_types=5
FlightPartitionRef, FlightPartitions, PyFlightPartitionRef, PyFlightPartitions, RayPartitionRef

## daft-recordbatch cargo=True pub_types=31
Column, CountDistinctWindowState, CountWindowState, FileInfo, FileInfos, FirstValueWindowState, GrowableRecordBatch, IndicesMapper, IntProbeTable, LastValueWindowState, MeanWindowState, MinMaxWindowState, Preview, PreviewAlign, PreviewColumn, PreviewFormat, PreviewOptions, ProbeContent, ProbeExists, ProbeIndices, ProbeState, ProbeTable, ProbeTableBuilder, Probeable, ProbeableBuilder, PyRecordBatch, RecordBatch, ScalarColumn, SumWindowState, WindowAggStateOps

## daft-runners cargo=True pub_types=4
NativeRunner, RayRunner, Runner, RunnerConfig

## daft-scan cargo=True pub_types=51
AnonymousScanOperator, ChunkSpec, ClusteringKeys, ColumnStatistics, CsvSourceConfig, DataSource, DataSourceTask, DataSourceTaskStatistics, DatabaseSourceConfig, DummyScanOperator, Error, FileFormatConfig, GlobScanOperator, JsonSourceConfig, McapSourceConfig, ParquetSourceConfig, PartitionField, PartitionTransform, PhysicalScanInfo, Precision, PredicateGroups, Pushdowns, PyClusteringKeys, PyDataSource, PyDataSourceTask, PyDataSourceTaskWrapper, PyDataSourceWrapper, PyFileFormatConfig, PyPartitionField, PyPartitionTransform, PyPushdowns, PyScanTask, PythonScanOperatorBridge, PythonTablesFactoryArgs, ReadOptions, ScanOperator, ScanOperatorHandle, ScanOperatorRef, ScanSource, ScanSourceKind, ScanState, ScanTask, Sharder, ShardingStrategy, ShimSourceTask, SourceConfig, Statistics, StorageConfig, SupportsPushdownFilters, TextSourceConfig, WarcSourceConfig

## daft-schema cargo=True pub_types=15
DataType, Field, FieldID, ImageFormat, ImageMode, ImageProperty, MediaType, ParsedTimezone, PyDataType, PyField, PySchema, PyTimeUnit, Schema, TimeUnit, UnionMode

## daft-session cargo=True pub_types=4
IdentifierMode, PySession, ScalarFunction, Session

## daft-shuffles cargo=True pub_types=8
FlightClientManager, FlightDataStreamReader, FlightRecordBatchStreamToDaftRecordBatchStream, FlightServerConnectionHandle, InProgressShuffleCache, PartitionCache, ShuffleFlightClient, ShuffleFlightServer

## daft-sketch cargo=True pub_types=0
(none)

## daft-sql cargo=True pub_types=68
AzureConfigFunction, CreateTable, DeprecatedSQLFunction, GCSConfigFunction, HTTPConfigFunction, MapGet, MapKeys, PlannerError, S3ConfigFunction, SQLAddMonths, SQLCoalesce, SQLConcat, SQLConvertTimezone, SQLCurrentDate, SQLCurrentTimestamp, SQLCurrentTimezone, SQLDateAdd, SQLDateDiff, SQLDateFromUnixDate, SQLDatePart, SQLDateSub, SQLDateTrunc, SQLDenseRank, SQLElement, SQLFromUnixtime, SQLFromUtcTimestamp, SQLFunction, SQLFunctionStub, SQLFunctions, SQLImageCrop, SQLImageDecode, SQLImageEncode, SQLImageResize, SQLImageToMode, SQLLag, SQLLastDay, SQLLead, SQLLiteral, SQLMakeDate, SQLMakeTimestamp, SQLMakeTimestampLtz, SQLModule, SQLModuleAggs, SQLModuleConfig, SQLModuleMap, SQLModulePartitioning, SQLModulePython, SQLModuleSketch, SQLModuleStructs, SQLModuleTemporal, SQLModuleWindow, SQLMonthsBetween, SQLNextDay, SQLPlanner, SQLRank, SQLRowNumber, SQLTableFunctions, SQLTimestampMicros, SQLTimestampMillis, SQLTimestampSeconds, SQLToUtcTimestamp, SQLTrunc, Set, ShowTables, Statement, StructGet, TosConfigFunction, Use

## daft-stats cargo=True pub_types=7
ColumnRangeStatistics, Error, PartitionSpec, TableMetadata, TableStatistics, TruthValue

## daft-text cargo=True pub_types=2
TextConvertOptions, TextReadOptions

## daft-warc cargo=True pub_types=3
Error, WarcConvertOptions, WarcType

## daft-writers cargo=True pub_types=20
AsyncFileWriter, BatchFileWriter, CatalogWriterFactory, DataSinkWriter, DataSinkWriterFactory, DummyWriter, DummyWriterFactory, FailingWriter, FailingWriterFactory, IPCWriter, IPCWriterFactory, LanceWriter, LanceWriterFactory, NativeAvroWriter, PhysicalWriterFactory, PyArrowWriter, TargetBatchWriter, TargetBatchWriterFactory, WriteResult, WriterFactory

## hyperloglog cargo=True pub_types=1
HyperLogLog

## arrow-ffi cargo=True pub_types=3
FromPyArrow, IntoPyArrow, ToPyArrow

## checkpoint-config cargo=True pub_types=9
CheckpointConfig, CheckpointId, CheckpointIdMap, CheckpointSettings, CheckpointStoreConfig, KeyFilteringSettings, PyCheckpointConfig, PyCheckpointStoreConfig, PyKeyFilteringSettings

## daft-config cargo=True pub_types=6
DaftEventLogConfig, DaftExecutionConfig, DaftPlanningConfig, PyDaftEventLogConfig, PyDaftExecutionConfig, PyDaftPlanningConfig

## display cargo=True pub_types=12
AsciiTreeDisplay, DisplayAs, DisplayLevel, HTMLValue, MermaidDisplay, MermaidDisplayOptions, MermaidDisplayVisitor, StrValue, SubgraphOptions, TableBuildOptions, TableColumnOptions, TreeDisplay

## error cargo=True pub_types=1
DaftError

## file-formats cargo=True pub_types=2
FileFormat, WriteMode

## hashable-float-wrapper cargo=True pub_types=1
FloatWrapper

## image cargo=True pub_types=3
BBox, CowImage, Image

## io-config cargo=True pub_types=31
AzureConfig, CosConfig, GCSConfig, GooseFSConfig, GravitinoConfig, HTTPConfig, HdfsConfig, HuggingFaceConfig, IOConfig, IoBackendKind, ObfuscatedString, PyS3CredentialsProvider, S3Config, S3Credentials, S3CredentialsProvider, S3CredentialsProviderWrapper, TosConfig, UnityConfig

## logging cargo=True pub_types=1
SwappableLogger

## macros cargo=True pub_types=0
(none)

## metrics cargo=True pub_types=28
Counter, DefaultSnapshot, ExplodeSnapshot, FilterSnapshot, Gauge, JoinSnapshot, Meter, MetricsCollector, NodeCategory, NodeInfo, NodeType, NoopMetricsCollector, OperatorCounter, OperatorMetrics, OperatorMetricsIntoIter, PyOperatorMetrics, QueryEndState, SourceSnapshot, StageCheckpointKeysSnapshot, Stat, StatSnapshot, StatSnapshotImpl, StatType, Stats, TaskExternalIo, UdfSnapshot, UpDownCounter, WriteSnapshot

## ndarray cargo=True pub_types=2
NdArray, NumpyArray

## partitioning cargo=True pub_types=5
Partition, PartitionCacheEntry, PartitionMetadata, PartitionSet, PartitionSetCache

## pattern cargo=True pub_types=0
(none)

## py-serde cargo=True pub_types=1
PyObjectWrapper

## resource-request cargo=True pub_types=1
ResourceRequest

## runtime cargo=True pub_types=6
JoinSet, OrderedJoinSet, OrderingAwareJoinSet, PoolType, Runtime, RuntimeTask

## system-info cargo=True pub_types=1
SystemInfo

## tracing cargo=True pub_types=1
Config

## treenode cargo=True pub_types=9
ConcreteTreeNode, DynTreeNode, Transformed, TransformedResult, TreeNode, TreeNodeIterator, TreeNodeRecursion, TreeNodeRewriter, TreeNodeVisitor

## version cargo=True pub_types=0
(none)
