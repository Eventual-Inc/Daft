use std::{collections::HashMap, sync::Arc};

use common_metrics::{
    Meter,
    ops::{NodeCategory, NodeType},
};
use common_partitioning::PartitionRef;
use daft_local_plan::{LocalNodeContext, LocalPhysicalPlan};
use daft_logical_plan::{InMemoryInfo, stats::StatsState};
use futures::{StreamExt, stream};

use super::{
    PipelineNodeContext, PipelineNodeImpl, clustering::BoundClusteringSpec,
    scan_source::SourceStats,
};
use crate::{
    pipeline_node::{
        ClusteringStrategy, DistributedPipelineNode, NodeID, PipelineNodeConfig, TaskBuilderStream,
    },
    plan::{PlanConfig, PlanExecutionContext},
    scheduling::task::SwordfishTaskBuilder,
    statistics::stats::RuntimeStatsRef,
};

pub(crate) struct InMemorySourceNode {
    config: PipelineNodeConfig,
    context: PipelineNodeContext,
    info: InMemoryInfo,
    input_psets: Arc<HashMap<String, Vec<PartitionRef>>>,
}

impl InMemorySourceNode {
    const NODE_NAME: &'static str = "InMemorySource";

    pub fn new(
        node_id: NodeID,
        plan_config: &PlanConfig,
        info: InMemoryInfo,
        input_psets: Arc<HashMap<String, Vec<PartitionRef>>>,
    ) -> Self {
        let context = PipelineNodeContext::new(
            plan_config.query_idx,
            plan_config.query_id.clone(),
            node_id,
            Arc::from(Self::NODE_NAME),
            NodeType::InMemoryScan,
            NodeCategory::Source,
        );

        // Plan introspection translates without populated partition sets.
        let num_partitions = input_psets
            .get(&info.cache_key)
            .map_or(info.num_partitions, Vec::len);

        let config = PipelineNodeConfig::new(
            info.source_schema.clone(),
            plan_config.config.clone(),
            ClusteringStrategy::Explicit(BoundClusteringSpec::unknown(num_partitions)),
        );
        Self {
            config,
            context,
            info,
            input_psets,
        }
    }

    fn make_in_memory_source_task(
        self: &Arc<Self>,
        partition_ref: PartitionRef,
    ) -> SwordfishTaskBuilder {
        let in_memory_scan = LocalPhysicalPlan::in_memory_scan(
            self.node_id(),
            self.info.source_schema.clone(),
            partition_ref.size_bytes(),
            StatsState::NotMaterialized,
            LocalNodeContext::new(Some(self.node_id() as usize)),
        );

        SwordfishTaskBuilder::new(in_memory_scan, self.as_ref(), self.node_id())
            .with_psets(self.node_id(), vec![partition_ref])
    }
}

impl PipelineNodeImpl for InMemorySourceNode {
    fn context(&self) -> &PipelineNodeContext {
        &self.context
    }

    fn config(&self) -> &PipelineNodeConfig {
        &self.config
    }

    fn children(&self) -> Vec<DistributedPipelineNode> {
        vec![]
    }

    fn multiline_display(&self, _verbose: bool) -> Vec<String> {
        let mut res = vec![];
        res.push("InMemorySource:".to_string());
        res.push(format!(
            "Schema = {}",
            self.info.source_schema.short_string()
        ));
        res.push(format!("Size bytes = {}", self.info.size_bytes));
        res
    }

    fn produce_tasks(
        self: Arc<Self>,
        _plan_context: &mut PlanExecutionContext,
    ) -> TaskBuilderStream {
        let partition_refs = self
            .input_psets
            .get(&self.info.cache_key)
            .expect("InMemorySourceNode::produce_tasks: Expected in-memory input is not available in partition set")
            .clone();

        let slf = self.clone();
        let builders_iter = partition_refs
            .into_iter()
            .map(move |partition_ref| slf.make_in_memory_source_task(partition_ref));

        TaskBuilderStream::new(stream::iter(builders_iter).boxed())
    }

    fn make_runtime_stats(&self, meter: &Meter) -> RuntimeStatsRef {
        Arc::new(SourceStats::new(meter, self.context()))
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::HashMap, sync::Arc};

    use common_metrics::Meter;
    use common_partitioning::PartitionRef;
    use daft_logical_plan::InMemoryInfo;

    use super::InMemorySourceNode;
    use crate::pipeline_node::{
        DistributedPipelineNode,
        test_helpers::{make_partition, test_plan_config, test_schema},
    };

    fn info(num_partitions: usize) -> InMemoryInfo {
        InMemoryInfo {
            source_schema: test_schema(),
            cache_key: "selected".to_string(),
            cache_entry: None,
            num_partitions,
            size_bytes: 0,
            num_rows: 0,
            clustering_spec: None,
            source_stage_id: None,
        }
    }

    #[test]
    fn source_partition_count_uses_only_its_cache_entry() {
        let meter = Meter::test_scope("in_memory_source_partition_count");
        let selected = vec![
            make_partition(&[1]) as PartitionRef,
            make_partition(&[2]) as PartitionRef,
        ];
        let unrelated = (0..7)
            .map(|value| make_partition(&[value]) as PartitionRef)
            .collect();
        let psets = HashMap::from([
            ("selected".to_string(), selected),
            ("unrelated".to_string(), unrelated),
        ]);
        let source = InMemorySourceNode::new(0, &test_plan_config(), info(5), Arc::new(psets));
        let node = DistributedPipelineNode::new(Arc::new(source), &meter);

        assert_eq!(node.num_partitions(), 2);
    }

    #[test]
    fn source_partition_count_uses_plan_metadata_without_cache_entry() {
        let meter = Meter::test_scope("in_memory_source_partition_count_fallback");
        let source =
            InMemorySourceNode::new(0, &test_plan_config(), info(5), Arc::new(HashMap::new()));
        let node = DistributedPipelineNode::new(Arc::new(source), &meter);

        assert_eq!(node.num_partitions(), 5);
    }
}
