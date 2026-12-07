// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

use std::fmt;
use std::sync::Arc;

use datafusion::error::{DataFusionError, Result};
use datafusion::execution::context::TaskContext;
use datafusion::execution::SendableRecordBatchStream;
use futures::future::BoxFuture;
use futures::FutureExt;

use std::pin::Pin;
use std::task::{Context, Poll};

use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, MetricBuilder, MetricCategory, MetricType,
    MetricsSet, Time,
};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, Partitioning, PlanProperties,
    RecordBatchStream,
};
use futures::stream::{Stream, StreamExt};
use tracing::Instrument;

use crate::physical_plan::exec::index::IndexScanExec;
use crate::physical_plan::exec::sequential_union::SequentialUnionExec;
use crate::physical_plan::fetcher::RecordFetcher;
use crate::physical_plan::joins::try_create_index_lookup_join;
use crate::types::{IndexFilter, IndexFilters, UnionMode};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::limit::LocalLimitExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};
use datafusion::physical_plan::union::UnionExec;
use datafusion::physical_plan::PhysicalExpr;

/// Physical plan node for fetching records from a [`RecordFetcher`] using
/// row IDs produced by one or more index scans.
///
/// This operator takes one or more [`IndexFilter`]s, builds an input plan
/// to produce row IDs (by scanning and joining index results), and then uses
/// a [`RecordFetcher`] to retrieve the actual data for those row IDs.
#[derive(Debug)]
pub struct RecordFetchExec {
    indexes: Arc<IndexFilters>,
    limit: Option<usize>,
    plan_properties: Arc<PlanProperties>,
    record_fetcher: Arc<dyn RecordFetcher>,
    /// The input plan that produces the row IDs.
    input: Arc<dyn ExecutionPlan>,
    metrics: ExecutionPlanMetricsSet,
    schema: SchemaRef,
    /// Controls how union operations are executed for OR conditions.
    union_mode: UnionMode,
}

impl RecordFetchExec {
    /// Create a new `RecordFetchExec` plan.
    ///
    /// # Arguments
    /// * `indexes` - Index filters to use for scanning
    /// * `limit` - Optional limit on the number of rows
    /// * `record_fetcher` - The fetcher to retrieve records by row ID
    /// * `schema` - Output schema
    /// * `union_mode` - Controls whether OR conditions use parallel or sequential union
    ///
    /// # Errors
    /// Returns an error if `indexes` is empty, contains more than one root filter,
    /// if the input scan plan cannot be built, or if `schema` fields do not match
    /// [`RecordFetcher::schema`].
    #[tracing::instrument(
        level = "debug",
        skip_all,
        fields(
            index_filter = %indexes.iter().map(ToString::to_string).collect::<Vec<_>>().join(", "),
            limit = ?limit,
            union_mode = ?union_mode,
        )
    )]
    pub fn try_new(
        indexes: Vec<IndexFilter>,
        limit: Option<usize>,
        record_fetcher: Arc<dyn RecordFetcher>,
        schema: SchemaRef,
        union_mode: UnionMode,
    ) -> Result<Self> {
        if indexes.is_empty() {
            return Err(DataFusionError::Plan(
                "RecordFetchExec requires at least one index".to_string(),
            ));
        }

        if indexes.len() > 1 {
            return Err(DataFusionError::Internal(
                "RecordFetchExec expects a single root IndexFilter".to_string(),
            ));
        }

        let fetcher_schema = record_fetcher.schema();
        if schema.fields() != fetcher_schema.fields() {
            return Err(DataFusionError::Plan(format!(
                "RecordFetchExec schema does not match RecordFetcher::schema(): expected {schema:?}, fetcher returned {fetcher_schema:?}"
            )));
        }

        let input = match indexes.first() {
            Some(index_filter) => Self::build_scan_exec(index_filter, limit, union_mode)?,
            None => {
                return Err(DataFusionError::Plan(
                    "RecordFetchExec requires at least one index".to_string(),
                ));
            }
        };
        let eq_properties = EquivalenceProperties::new(schema.clone());
        let plan_properties = Arc::new(PlanProperties::new(
            eq_properties,
            Partitioning::UnknownPartitioning(1),
            input.properties().emission_type,
            input.properties().boundedness,
        ));

        Ok(Self {
            indexes: indexes.into(),
            limit,
            plan_properties,
            record_fetcher,
            input,
            metrics: ExecutionPlanMetricsSet::new(),
            schema,
            union_mode,
        })
    }

    /// Builds the input execution plan that produces primary key values based on the `IndexFilter` structure.
    ///
    /// This method is the core of the index-based execution plan generation. It recursively
    /// processes the [`IndexFilter`] tree to create an optimized physical plan that efficiently
    /// produces primary key values matching the query filters.
    ///
    /// # Plan Generation Strategy
    ///
    /// The method generates different execution plans based on the [`IndexFilter`] variant:
    ///
    /// ## [`IndexFilter::Single`] - Direct Index Scan
    /// Creates a single [`IndexScanExec`] that directly scans the specified index with the given filter.
    /// This is the most efficient case with minimal overhead.
    ///
    /// ```text
    /// IndexScanExec(index, filter)
    /// ```
    ///
    /// ## [`IndexFilter::And`] - Index Intersection via Joins
    /// Builds a left-deep tree of joins to intersect primary key values from multiple indexes.
    /// Arms are ordered by estimated row count (from [`crate::physical_plan::Index::statistics`]), smallest first, so
    /// the most selective arm is the hash join build side. Arms with an unknown estimate go last,
    /// and ties keep query order.
    /// The joins are performed on all primary key columns to find rows that satisfy ALL conditions.
    /// Uses [`crate::physical_plan::joins::try_create_index_lookup_join`] which selects between
    /// `HashJoin` and `SortMergeJoin` based on input ordering.
    ///
    /// ```text
    /// Projection(PK columns)
    /// └── HashJoin/SortMergeJoin(
    ///       Projection(PK columns)
    ///       └── HashJoin/SortMergeJoin(
    ///             IndexScanExec(index1, filter1),
    ///             IndexScanExec(index2, filter2)
    ///           ),
    ///       IndexScanExec(index3, filter3)
    ///     )
    /// ```
    ///
    /// ## [`IndexFilter::Or`] - Union with Deduplication
    /// Creates a [`UnionExec`](datafusion::physical_plan::union::UnionExec) of all index scans followed by an [`AggregateExec`] that groups by
    /// all primary key columns to automatically deduplicate overlapping results.
    ///
    /// ```text
    /// AggregateExec(GROUP BY PK columns,
    ///   CoalescePartitionsExec(      // Parallel mode only
    ///     UnionExec(
    ///       IndexScanExec(index1, filter1),
    ///       IndexScanExec(index2, filter2),
    ///       IndexScanExec(index3, filter3)
    ///     )
    ///   )
    /// )
    /// ```
    ///
    /// In [`UnionMode::Sequential`] the `UnionExec` and `CoalescePartitionsExec` are replaced
    /// by a single `SequentialUnionExec`.
    ///
    /// # Arguments
    /// * `index_filter` - The [`IndexFilter`] tree specifying which indexes to scan and how to combine them
    /// * `limit` - Optional limit on the number of rows to return, passed through to individual index scans
    /// * `union_mode` - Controls whether OR conditions use parallel or sequential union
    ///
    /// # Returns
    /// An [`Arc<dyn ExecutionPlan>`] that produces a stream of primary key values matching the filter criteria.
    /// The output schema contains all columns from the index schema (the composite primary key).
    ///
    /// # Errors
    /// Returns [`DataFusionError::Plan`] if:
    /// - An [`IndexFilter::And`] contains no sub-filters
    /// - Any recursive call to build sub-plans fails
    /// - Index scan creation fails due to invalid filter expressions
    fn build_scan_exec(
        index_filter: &IndexFilter,
        limit: Option<usize>,
        union_mode: UnionMode,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        match index_filter {
            IndexFilter::Single { index, filter } => {
                let schema = index.index_schema();
                let exec =
                    IndexScanExec::try_new(index.clone(), vec![filter.clone()], limit, schema)?;
                Ok(Arc::new(exec))
            }
            IndexFilter::And(filters) => {
                let plans = filters
                    .iter()
                    .map(|f| Self::build_scan_exec(f, None, union_mode))
                    .collect::<Result<Vec<_>>>()?;

                if plans.is_empty() {
                    return Err(DataFusionError::Plan(
                        "IndexFilter::And requires at least one sub-filter".to_string(),
                    ));
                }

                // Taken in query order, before reordering, to keep the output schema stable.
                let pk_schema = plans[0].schema();

                // Most selective arm first: the left side is the hash join build side.
                let context = StatisticsContext::new();
                let mut estimated = plans
                    .into_iter()
                    .map(|plan| {
                        let num_rows = context
                            .compute(plan.as_ref(), &StatisticsArgs::new())?
                            .num_rows;
                        Ok((plan, num_rows))
                    })
                    .collect::<Result<Vec<_>>>()?;
                // Stable sort: ties and unknown estimates keep query order.
                estimated.sort_by_key(|(_, num_rows)| match num_rows.get_value() {
                    Some(n) => (false, *n),
                    None => (true, 0),
                });
                tracing::debug!(
                    estimates = ?estimated.iter().map(|(_, n)| n).collect::<Vec<_>>(),
                    "ordered AND arms by estimated row count"
                );

                let mut plans = estimated.into_iter().map(|(plan, _)| plan);
                let mut left = plans.next().expect("checked non-empty above");
                for right in plans {
                    let joined = try_create_index_lookup_join(left, right)?;
                    left = Self::project_to_pk_schema(joined, &pk_schema)?;
                }

                Ok(if let Some(limit) = limit {
                    Arc::new(LocalLimitExec::new(left, limit))
                } else {
                    left
                })
            }
            IndexFilter::Or(filters) => {
                let original_plans = filters
                    .iter()
                    .map(|f| Self::build_scan_exec(f, limit, union_mode))
                    .collect::<Result<Vec<_>>>()?;

                if original_plans.is_empty() {
                    return Ok(Arc::new(EmptyExec::new(Arc::new(Schema::empty()))));
                }

                // Derive canonical PK schema from the first plan
                let canonical_schema = original_plans[0].schema();

                // Normalize all plans to the canonical schema
                let normalized_plans: Vec<Arc<dyn ExecutionPlan>> = original_plans
                    .into_iter()
                    .map(|plan| Self::project_to_pk_schema(plan, &canonical_schema))
                    .collect::<Result<Vec<_>>>()?;

                // Create union based on mode
                let union_input: Arc<dyn ExecutionPlan> = match union_mode {
                    // The union exposes one partition per arm, but the aggregate
                    // only reads partition 0: coalesce so every arm is consumed
                    // even without the EnforceDistribution optimizer rule.
                    UnionMode::Parallel => Arc::new(CoalescePartitionsExec::new(
                        UnionExec::try_new(normalized_plans)?,
                    )),
                    UnionMode::Sequential => {
                        Arc::new(SequentialUnionExec::try_new(normalized_plans)?)
                    }
                };

                // Create aggregate to deduplicate by ALL primary key columns
                let group_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = canonical_schema
                    .fields()
                    .iter()
                    .enumerate()
                    .map(|(i, field)| {
                        (
                            Arc::new(Column::new(field.name(), i)) as Arc<dyn PhysicalExpr>,
                            field.name().clone(),
                        )
                    })
                    .collect();

                let group_by = PhysicalGroupBy::new_single(group_exprs);

                let agg_exec = AggregateExec::try_new(
                    AggregateMode::Single,
                    group_by,
                    vec![],
                    vec![],
                    union_input,
                    canonical_schema,
                )?;

                let res: Arc<dyn ExecutionPlan> = Arc::new(agg_exec);

                Ok(if let Some(limit) = limit {
                    Arc::new(LocalLimitExec::new(res, limit))
                } else {
                    res
                })
            }
        }
    }

    /// Projects a plan's output down to the primary key schema columns.
    ///
    /// After a join, the output may contain duplicate columns from both sides
    /// (e.g., `(a_left, b_left, a_right, b_right)`). This projects to just the
    /// first occurrence of each PK column.
    fn project_to_pk_schema(
        plan: Arc<dyn ExecutionPlan>,
        pk_schema: &SchemaRef,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan_schema = plan.schema();

        // Short-circuit if schemas already match
        if plan_schema.fields().len() == pk_schema.fields().len()
            && pk_schema
                .fields()
                .iter()
                .enumerate()
                .all(|(i, f)| plan_schema.field(i) == f.as_ref())
        {
            return Ok(plan);
        }

        // Build projection selecting first occurrence of each PK column
        let exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = pk_schema
            .fields()
            .iter()
            .map(|field| {
                let idx = plan_schema
                    .fields()
                    .iter()
                    .position(|f| f.name() == field.name())
                    .ok_or_else(|| {
                        DataFusionError::Plan(format!(
                            "Primary key column '{}' not found in plan schema: {:?}",
                            field.name(),
                            plan_schema
                        ))
                    })?;
                Ok((
                    Arc::new(Column::new(field.name(), idx)) as Arc<dyn PhysicalExpr>,
                    field.name().clone(),
                ))
            })
            .collect::<Result<Vec<_>>>()?;

        Ok(Arc::new(ProjectionExec::try_new(exprs, plan)?))
    }
}

impl DisplayAs for RecordFetchExec {
    fn fmt_as(&self, t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        match t {
            DisplayFormatType::Default
            | DisplayFormatType::Verbose
            | DisplayFormatType::TreeRender => {
                let index_names: Vec<_> = self
                    .indexes
                    .iter()
                    .map(std::string::ToString::to_string)
                    .collect();
                write!(
                    f,
                    "RecordFetchExec: indexes=[{}], limit={:?}",
                    index_names.join(", "),
                    self.limit
                )
            }
        }
    }
}

impl ExecutionPlan for RecordFetchExec {
    /// Return a reference to the name of this execution plan.
    fn name(&self) -> &'static str {
        "RecordFetchExec"
    }

    /// Get the schema of this execution plan
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }

    /// Get the properties for this execution plan
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.plan_properties
    }

    /// Returns the children of this [`ExecutionPlan`].
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn required_input_distribution(&self) -> Vec<Distribution> {
        // RecordFetchExec requires a single partition input because it merges
        // results from multiple index scans.
        vec![Distribution::SinglePartition]
    }

    /// Create a new [`ExecutionPlan`] with new children.
    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.len() != 1 {
            return Err(DataFusionError::Internal(
                "RecordFetchExec should have exactly one child".to_string(),
            ));
        }
        Ok(Arc::new(RecordFetchExec {
            indexes: self.indexes.clone(),
            limit: self.limit,
            plan_properties: self.plan_properties.clone(),
            record_fetcher: self.record_fetcher.clone(),
            input: children[0].clone(),
            metrics: self.metrics.clone(),
            schema: self.schema.clone(),
            union_mode: self.union_mode,
        }))
    }

    /// Executes this plan and returns a stream of `RecordBatch`es.
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!(
                "RecordFetchExec executed with partition {partition} but expected 0"
            )));
        }

        let input_stream = self.input.execute(0, context)?;
        let baseline_metrics = BaselineMetrics::new(&self.metrics, partition);
        let fetch_metrics = FetchMetrics::new(&self.metrics, partition);

        Ok(Box::pin(
            RecordFetchStream::new(input_stream, self.record_fetcher.clone(), baseline_metrics)
                .with_fetch_metrics(fetch_metrics),
        ))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
}

/// Metrics recorded around [`RecordFetcher::fetch`] calls.
#[derive(Debug, Default)]
struct FetchMetrics {
    /// Number of [`RecordFetcher::fetch`] calls.
    fetch_calls: Count,
    /// Primary key rows received from the index input and passed to the fetcher.
    input_rows: Count,
    /// Wall-clock time spent awaiting [`RecordFetcher::fetch`].
    fetch_time: Time,
}

impl FetchMetrics {
    fn new(metrics: &ExecutionPlanMetricsSet, partition: usize) -> Self {
        Self {
            fetch_calls: MetricBuilder::new(metrics)
                .with_category(MetricCategory::Rows)
                .with_type(MetricType::Summary)
                .counter("fetch_calls", partition),
            input_rows: MetricBuilder::new(metrics)
                .with_category(MetricCategory::Rows)
                .counter("input_rows", partition),
            fetch_time: MetricBuilder::new(metrics)
                .with_type(MetricType::Summary)
                .subset_time("fetch_time", partition),
        }
    }
}

/// A stream that fetches records using row IDs from an input stream.
pub struct RecordFetchStream {
    /// The schema of the output data.
    schema: SchemaRef,
    /// Execution metrics.
    baseline_metrics: BaselineMetrics,
    /// Fetch-specific metrics.
    fetch_metrics: FetchMetrics,
    /// The state of the stream.
    state: FetchState,
}

/// A future that resolves to a fetched `RecordBatch` and the reclaimed
/// input stream and fetcher.
type FetchFuture = BoxFuture<
    'static,
    Result<(
        SendableRecordBatchStream,
        Arc<dyn RecordFetcher>,
        RecordBatch,
    )>,
>;

/// The state of the `RecordFetchStream`.
enum FetchState {
    /// Reading from the input stream.
    ReadingInput {
        input: SendableRecordBatchStream,
        fetcher: Arc<dyn RecordFetcher>,
    },
    /// Fetching a batch of records. The future returns the input stream and
    /// fetcher so they can be reclaimed.
    Fetching(FetchFuture),
    /// An error occurred.
    Error,
}

impl RecordFetchStream {
    /// Create a new `RecordFetchStream`.
    #[tracing::instrument(level = "debug", skip_all)]
    pub fn new(
        input: SendableRecordBatchStream,
        fetcher: Arc<dyn RecordFetcher>,
        baseline_metrics: BaselineMetrics,
    ) -> Self {
        let schema = fetcher.schema();
        let state = FetchState::ReadingInput { input, fetcher };
        Self {
            schema,
            baseline_metrics,
            fetch_metrics: FetchMetrics::default(),
            state,
        }
    }

    /// Records fetch calls, keys and timings into `fetch_metrics`.
    fn with_fetch_metrics(mut self, fetch_metrics: FetchMetrics) -> Self {
        self.fetch_metrics = fetch_metrics;
        self
    }
}

impl Stream for RecordFetchStream {
    type Item = Result<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            match std::mem::replace(&mut self.state, FetchState::Error) {
                FetchState::ReadingInput { mut input, fetcher } => {
                    match input.poll_next_unpin(cx) {
                        Poll::Ready(Some(Ok(batch))) if batch.num_rows() > 0 => {
                            // Start async fetch for non-empty batch
                            let keys = batch.num_rows();
                            self.fetch_metrics.fetch_calls.add(1);
                            self.fetch_metrics.input_rows.add(keys);
                            let span = tracing::debug_span!(
                                "record_fetch",
                                keys,
                                fetched_rows = tracing::field::Empty,
                            );
                            let fut = {
                                let fetcher = fetcher.clone();
                                let fetch_time = self.fetch_metrics.fetch_time.clone();
                                async move {
                                    let timer = fetch_time.timer();
                                    let result = fetcher.fetch(batch).await;
                                    timer.done();
                                    result.map(|batch| {
                                        tracing::Span::current()
                                            .record("fetched_rows", batch.num_rows());
                                        (input, fetcher, batch)
                                    })
                                }
                                .instrument(span)
                                .boxed()
                            };
                            self.state = FetchState::Fetching(fut);
                        }
                        Poll::Ready(Some(Ok(_))) => {
                            // Empty batch - continue reading
                            self.state = FetchState::ReadingInput { input, fetcher };
                        }
                        Poll::Ready(Some(Err(e))) => {
                            return self.baseline_metrics.record_poll(Poll::Ready(Some(Err(e))));
                        }
                        Poll::Ready(None) => {
                            return self.baseline_metrics.record_poll(Poll::Ready(None));
                        }
                        Poll::Pending => {
                            self.state = FetchState::ReadingInput { input, fetcher };
                            return self.baseline_metrics.record_poll(Poll::Pending);
                        }
                    }
                }
                FetchState::Fetching(mut fut) => {
                    match fut.as_mut().poll(cx) {
                        Poll::Ready(Ok((input, fetcher, batch))) if batch.num_rows() > 0 => {
                            // Yield non-empty batch and prepare for next input
                            self.state = FetchState::ReadingInput { input, fetcher };
                            return self
                                .baseline_metrics
                                .record_poll(Poll::Ready(Some(Ok(batch))));
                        }
                        Poll::Ready(Ok((input, fetcher, _))) => {
                            // Empty batch - continue reading
                            self.state = FetchState::ReadingInput { input, fetcher };
                        }
                        Poll::Ready(Err(e)) => {
                            return self.baseline_metrics.record_poll(Poll::Ready(Some(Err(e))));
                        }
                        Poll::Pending => {
                            self.state = FetchState::Fetching(fut);
                            return self.baseline_metrics.record_poll(Poll::Pending);
                        }
                    }
                }
                FetchState::Error => {
                    return self.baseline_metrics.record_poll(Poll::Ready(None));
                }
            }
        }
    }
}

impl fmt::Debug for RecordFetchStream {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.debug_struct("RecordFetchStream")
            .field("schema", &self.schema)
            .field("baseline_metrics", &self.baseline_metrics)
            .finish_non_exhaustive()
    }
}

impl RecordBatchStream for RecordFetchStream {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::physical_plan::create_index_schema;
    use crate::physical_plan::Index;
    use async_trait::async_trait;
    use datafusion::arrow::array::StringArray;
    use datafusion::arrow::array::UInt64Array;
    use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion::arrow::record_batch::RecordBatch;
    use datafusion::common::stats::Precision;
    use datafusion::common::Statistics;
    use datafusion::logical_expr::Expr;
    use datafusion::logical_expr::{col, lit};
    use datafusion::physical_plan::aggregates::GroupClusteringMode;
    use datafusion::physical_plan::joins::HashJoinExec;
    use datafusion::physical_plan::memory::MemoryStream;
    use datafusion::prelude::SessionContext;
    use std::any::Any;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Mutex;
    use std::time::Duration;

    const PK_COL: &str = "id";

    // --- Mock Index ---
    #[derive(Debug)]
    struct MockIndex {
        schema: SchemaRef,
        scan_called: Mutex<bool>,
        batches: Vec<RecordBatch>,
        ordered: bool,
        num_rows: Precision<usize>,
    }

    impl MockIndex {
        fn new(batches: Vec<RecordBatch>) -> Self {
            Self {
                schema: create_index_schema([Field::new(PK_COL, DataType::UInt64, false)]),
                scan_called: Mutex::new(false),
                batches,
                ordered: false,
                num_rows: Precision::Absent,
            }
        }

        fn with_num_rows(mut self, num_rows: Precision<usize>) -> Self {
            self.num_rows = num_rows;
            self
        }

        fn ordered(mut self) -> Self {
            self.ordered = true;
            self
        }
    }

    impl Index for MockIndex {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &'static str {
            "mock_index"
        }

        fn index_schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        fn table_name(&self) -> &'static str {
            "mock_table"
        }

        fn is_ordered(&self) -> bool {
            self.ordered
        }

        fn column_name(&self) -> &'static str {
            "mock_column"
        }

        fn scan(
            &self,
            _filters: &[Expr],
            _limit: Option<usize>,
        ) -> Result<SendableRecordBatchStream> {
            *self.scan_called.lock().unwrap() = true;
            let stream = MemoryStream::try_new(self.batches.clone(), self.schema.clone(), None)?;
            Ok(Box::pin(stream))
        }

        fn statistics(&self, _filters: &[Expr]) -> Statistics {
            Statistics::new_unknown(&self.schema).with_num_rows(self.num_rows)
        }
    }

    // --- Mock Record Fetcher ---
    #[derive(Debug, Clone)]
    struct MockRecordFetcher {
        schema: SchemaRef,
    }

    impl MockRecordFetcher {
        fn new() -> Self {
            Self {
                schema: Arc::new(Schema::new(vec![
                    Field::new(PK_COL, DataType::UInt64, false),
                    Field::new("name", DataType::Utf8, false),
                ])),
            }
        }

        fn with_data(self) -> MockFetcherWithData {
            MockFetcherWithData {
                schema: self.schema,
                rows: AtomicUsize::new(0),
                calls: AtomicUsize::new(0),
            }
        }
    }

    #[derive(Debug)]
    struct MockFetcherWithData {
        schema: SchemaRef,
        rows: AtomicUsize,
        calls: AtomicUsize,
    }

    impl MockFetcherWithData {
        fn rows_fetched(&self) -> usize {
            self.rows.load(Ordering::SeqCst)
        }

        fn fetch_calls(&self) -> usize {
            self.calls.load(Ordering::SeqCst)
        }
    }

    #[async_trait]
    impl RecordFetcher for MockFetcherWithData {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        async fn fetch(&self, index_batch: RecordBatch) -> Result<RecordBatch> {
            self.rows
                .fetch_add(index_batch.num_rows(), Ordering::SeqCst);
            self.calls.fetch_add(1, Ordering::SeqCst);

            let row_ids = index_batch
                .column_by_name(PK_COL)
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();

            let names: Vec<_> = row_ids
                .values()
                .iter()
                .map(|id| format!("name_{id}"))
                .collect();

            Ok(RecordBatch::try_new(
                self.schema.clone(),
                vec![
                    Arc::new(row_ids.clone()),
                    Arc::new(StringArray::from(names)),
                ],
            )?)
        }
    }

    #[async_trait]
    impl RecordFetcher for MockRecordFetcher {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        async fn fetch(&self, _index_batch: RecordBatch) -> Result<RecordBatch> {
            unimplemented!("MockRecordFetcher::fetch should not be called in these tests")
        }
    }

    // --- Slow Record Fetcher ---
    #[derive(Debug)]
    struct SlowRecordFetcher {
        schema: SchemaRef,
        names: Vec<String>,
    }

    impl SlowRecordFetcher {
        fn new(names: Vec<String>) -> Self {
            Self {
                schema: Arc::new(Schema::new(vec![
                    Field::new(PK_COL, DataType::UInt64, false),
                    Field::new("name", DataType::Utf8, false),
                ])),
                names,
            }
        }
    }

    #[async_trait]
    impl RecordFetcher for SlowRecordFetcher {
        fn schema(&self) -> SchemaRef {
            self.schema.clone()
        }

        async fn fetch(&self, index_batch: RecordBatch) -> Result<RecordBatch> {
            // Simulate a delay
            tokio::time::sleep(Duration::from_millis(20)).await;

            let row_ids = index_batch
                .column_by_name(PK_COL)
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();

            // add a delay between each row
            let mut names = Vec::with_capacity(row_ids.len());
            for id in row_ids.values() {
                // simulate an await point
                tokio::time::sleep(Duration::from_millis(20)).await;
                let idx = usize::try_from(*id).map_err(|e| {
                    DataFusionError::Internal(format!("row id {id} out of range: {e}"))
                })?;
                names.push(self.names[idx].clone());
            }

            Ok(RecordBatch::try_new(
                self.schema.clone(),
                vec![
                    Arc::new(row_ids.clone()),
                    Arc::new(StringArray::from(names)),
                ],
            )?)
        }
    }

    #[tokio::test]
    async fn test_record_fetch_exec_slow_input() {
        let session_ctx = SessionContext::new();
        let _task_ctx = session_ctx.task_ctx();
        let schema = Arc::new(Schema::new(vec![Field::new(
            PK_COL,
            DataType::UInt64,
            false,
        )]));

        // create a memoryStream of 5 rows
        let input_stream = MemoryStream::try_new(
            vec![RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(UInt64Array::from(vec![0, 1, 2, 3, 4]))],
            )
            .expect("Failed to create RecordBatch")],
            schema.clone(),
            None,
        )
        .expect("Failed to create MemoryStream");

        let fetcher = Arc::new(SlowRecordFetcher::new(vec![
            "name_0".to_string(),
            "name_1".to_string(),
            "name_2".to_string(),
            "name_3".to_string(),
            "name_4".to_string(),
        ]));
        let metrics = ExecutionPlanMetricsSet::new();
        let baseline_metrics = BaselineMetrics::new(&metrics, 0);

        let mut stream = RecordFetchStream::new(Box::pin(input_stream), fetcher, baseline_metrics);

        let mut total_rows = 0;
        while let Some(batch_result) = stream.next().await {
            let batch = batch_result.unwrap();
            total_rows += batch.num_rows();
        }

        assert_eq!(total_rows, 5, "Should have fetched all 5 rows");
    }

    #[tokio::test]
    async fn test_record_fetch_exec_slow_and_multiple() {
        let session_ctx = SessionContext::new();
        let _task_ctx = session_ctx.task_ctx();
        let schema = Arc::new(Schema::new(vec![Field::new(
            PK_COL,
            DataType::UInt64,
            false,
        )]));

        // create a memoryStream of 5 rows
        let input_stream = MemoryStream::try_new(
            vec![
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(UInt64Array::from(vec![0, 1, 2]))],
                )
                .expect("Failed to create RecordBatch"),
                RecordBatch::try_new(
                    schema.clone(),
                    vec![Arc::new(UInt64Array::from(vec![3, 4]))],
                )
                .expect("Failed to create RecordBatch"),
            ],
            schema.clone(),
            None,
        )
        .expect("Failed to create MemoryStream");

        let fetcher = Arc::new(SlowRecordFetcher::new(vec![
            "name_0".to_string(),
            "name_1".to_string(),
            "name_2".to_string(),
            "name_3".to_string(),
            "name_4".to_string(),
        ]));
        let metrics = ExecutionPlanMetricsSet::new();
        let baseline_metrics = BaselineMetrics::new(&metrics, 0);

        let mut stream = RecordFetchStream::new(Box::pin(input_stream), fetcher, baseline_metrics);

        let mut total_rows = 0;
        while let Some(batch_result) = stream.next().await {
            let batch = batch_result.unwrap();
            total_rows += batch.num_rows();
        }

        assert_eq!(total_rows, 5, "Should have fetched all 5 rows");
    }

    #[tokio::test]
    async fn test_record_fetch_exec_multiple_recordbatch() {
        let session_ctx = SessionContext::new();
        let _task_ctx = session_ctx.task_ctx();
        let schema = Arc::new(Schema::new(vec![Field::new(
            PK_COL,
            DataType::UInt64,
            false,
        )]));

        // create a memoryStream of 5 recordBatch
        let input_stream = MemoryStream::try_new(
            vec![
                RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vec![0]))])
                    .expect("Failed to create RecordBatch"),
                RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vec![1]))])
                    .expect("Failed to create RecordBatch"),
                RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vec![2]))])
                    .expect("Failed to create RecordBatch"),
                RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vec![3]))])
                    .expect("Failed to create RecordBatch"),
                RecordBatch::try_new(schema.clone(), vec![Arc::new(UInt64Array::from(vec![4]))])
                    .expect("Failed to create RecordBatch"),
            ],
            schema.clone(),
            None,
        )
        .expect("Failed to create MemoryStream");

        let fetcher = Arc::new(SlowRecordFetcher::new(vec![
            "name_0".to_string(),
            "name_1".to_string(),
            "name_2".to_string(),
            "name_3".to_string(),
            "name_4".to_string(),
        ]));
        let metrics = ExecutionPlanMetricsSet::new();
        let baseline_metrics = BaselineMetrics::new(&metrics, 0);

        let mut stream = RecordFetchStream::new(Box::pin(input_stream), fetcher, baseline_metrics);

        let mut total_rows = 0;
        while let Some(batch_result) = stream.next().await {
            let batch = batch_result.unwrap();
            total_rows += batch.num_rows();
        }

        assert_eq!(total_rows, 5, "Should have fetched all 5 rows");
    }

    // --- Tests ---

    #[tokio::test]
    async fn test_record_fetch_stream_eager_with_empty_batches() -> Result<()> {
        // This test ensures that the stream is "eager" and will skip over empty
        // input batches to find the next valid one within a single poll cycle.

        // 1. Setup input stream with an empty batch in the middle
        let schema = Arc::new(Schema::new(vec![Field::new(
            PK_COL,
            DataType::UInt64,
            false,
        )]));
        let batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![1, 2]))],
        )?;
        let empty_batch = RecordBatch::new_empty(schema.clone());
        let batch2 = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(UInt64Array::from(vec![3, 4]))],
        )?;
        let input_stream = MemoryStream::try_new(vec![batch1, empty_batch, batch2], schema, None)?;

        // 2. Setup fetcher and stream
        let names = (0..5).map(|i| format!("name_{i}")).collect();
        let fetcher = Arc::new(SlowRecordFetcher::new(names));
        let metrics = ExecutionPlanMetricsSet::new();
        let baseline_metrics = BaselineMetrics::new(&metrics, 0);
        let stream =
            RecordFetchStream::new(Box::pin(input_stream), fetcher.clone(), baseline_metrics);

        // 3. Collect results
        let results = datafusion::physical_plan::common::collect(Box::pin(stream)).await?;

        // 4. Assert results
        let expected_batch1 = RecordBatch::try_new(
            fetcher.schema(),
            vec![
                Arc::new(UInt64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec!["name_1", "name_2"])),
            ],
        )?;
        let expected_batch2 = RecordBatch::try_new(
            fetcher.schema(),
            vec![
                Arc::new(UInt64Array::from(vec![3, 4])),
                Arc::new(StringArray::from(vec!["name_3", "name_4"])),
            ],
        )?;

        assert_eq!(
            results.len(),
            2,
            "Should have produced two non-empty batches"
        );
        assert_eq!(results[0], expected_batch1);
        assert_eq!(results[1], expected_batch2);

        Ok(())
    }

    #[tokio::test]
    async fn test_record_fetch_exec_no_indexes() {
        let fetcher = Arc::new(MockRecordFetcher::new());
        let err = RecordFetchExec::try_new(
            vec![],
            None,
            fetcher,
            Arc::new(Schema::empty()),
            UnionMode::Parallel,
        )
        .unwrap_err();
        assert!(
            matches!(err, DataFusionError::Plan(ref msg) if msg == "RecordFetchExec requires at least one index"),
            "Unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn test_record_fetch_exec_schema_mismatch() -> Result<()> {
        let index = Arc::new(MockIndex::new(vec![]));
        let indexes: Vec<IndexFilter> = vec![IndexFilter::Single {
            index: index as Arc<dyn Index>,
            filter: col("a").eq(lit(1)),
        }];

        let fetcher = Arc::new(MockRecordFetcher::new());
        let err = RecordFetchExec::try_new(
            indexes,
            None,
            fetcher,
            Arc::new(Schema::empty()),
            UnionMode::Parallel,
        )
        .unwrap_err();
        assert!(
            matches!(err, DataFusionError::Plan(ref msg) if msg.contains("does not match RecordFetcher::schema()")),
            "Unexpected error: {err:?}"
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_record_fetch_exec_single_index() -> Result<()> {
        let index_batch = RecordBatch::try_from_iter(vec![(
            PK_COL,
            Arc::new(UInt64Array::from(vec![1, 3])) as _,
        )])?;
        let index = Arc::new(MockIndex::new(vec![index_batch]));
        let indexes: Vec<IndexFilter> = vec![IndexFilter::Single {
            index: index.clone() as Arc<dyn Index>,
            filter: col("a").eq(lit(1)),
        }];

        let fetcher = Arc::new(MockRecordFetcher::new());
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(indexes, None, fetcher, schema, UnionMode::Parallel)?;

        // The input plan should be just the IndexScanExec
        assert_eq!(exec.input.name(), "IndexScanExec");
        Ok(())
    }

    #[tokio::test]
    async fn test_record_fetch_exec_multiple_indexes() -> Result<()> {
        // Create two indexes that return different row IDs
        let index1_batch = RecordBatch::try_from_iter(vec![(
            PK_COL,
            Arc::new(UInt64Array::from(vec![1, 3])) as _,
        )])?;
        let index1 = Arc::new(MockIndex::new(vec![index1_batch]));

        let index2_batch = RecordBatch::try_from_iter(vec![(
            PK_COL,
            Arc::new(UInt64Array::from(vec![3, 5])) as _,
        )])?;
        let index2 = Arc::new(MockIndex::new(vec![index2_batch]));

        let indexes = vec![IndexFilter::And(vec![
            IndexFilter::Single {
                index: index1,
                filter: col("a").eq(lit(1)),
            },
            IndexFilter::Single {
                index: index2,
                filter: col("a").eq(lit(1)),
            },
        ])];

        let fetcher = Arc::new(MockRecordFetcher::new());
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(indexes, None, fetcher, schema, UnionMode::Parallel)?;

        // The input plan should be a ProjectionExec wrapping a HashJoinExec
        assert_eq!(exec.input.name(), "ProjectionExec");
        let projection = exec.input.downcast_ref::<ProjectionExec>().unwrap();
        assert_eq!(projection.children()[0].name(), "HashJoinExec");
        Ok(())
    }

    #[tokio::test]
    async fn test_record_fetch_exec_five_indexes() -> Result<()> {
        fn count_joins(plan: &Arc<dyn ExecutionPlan>) -> usize {
            if let Some(join_exec) = plan.downcast_ref::<HashJoinExec>() {
                1 + count_joins(join_exec.children()[0]) + count_joins(join_exec.children()[1])
            } else {
                plan.children().iter().map(|c| count_joins(c)).sum()
            }
        }

        let mut indexes_vec = Vec::new();
        for i in 0..5 {
            let batch = RecordBatch::try_from_iter(vec![(
                PK_COL,
                Arc::new(UInt64Array::from(vec![i, i + 1, i + 2])) as _,
            )])?;
            indexes_vec.push(IndexFilter::Single {
                index: Arc::new(MockIndex::new(vec![batch])) as Arc<dyn Index>,
                filter: col("a").eq(lit(1)),
            });
        }

        let indexes = vec![IndexFilter::And(indexes_vec)];
        let fetcher = Arc::new(MockRecordFetcher::new());
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(indexes, None, fetcher, schema, UnionMode::Parallel)?;

        // The input plan should be a ProjectionExec at the top
        assert_eq!(exec.input.name(), "ProjectionExec");

        let join_count = count_joins(&exec.input);
        assert_eq!(join_count, 4, "Expected 4 joins for 5 indexes");

        Ok(())
    }

    /// Builds an AND of single-column mock indexes, one per estimate, in query order.
    /// Arm `i` filters on `a = i` so leaves can be identified in the plan.
    fn and_with_estimates(estimates: Vec<Precision<usize>>) -> Result<Vec<IndexFilter>> {
        let arms = estimates
            .into_iter()
            .enumerate()
            .map(|(i, num_rows)| {
                let batch = RecordBatch::try_from_iter(vec![(
                    PK_COL,
                    Arc::new(UInt64Array::from(vec![1, 2, 3])) as _,
                )])?;
                Ok(IndexFilter::Single {
                    index: Arc::new(MockIndex::new(vec![batch]).with_num_rows(num_rows))
                        as Arc<dyn Index>,
                    filter: col("a").eq(lit(i32::try_from(i).unwrap())),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(vec![IndexFilter::And(arms)])
    }

    /// Returns the arm numbers (`a = N`) of the `IndexScanExec` leaves, left to right.
    fn leaf_arms(plan: &Arc<dyn ExecutionPlan>) -> Vec<usize> {
        if plan.downcast_ref::<IndexScanExec>().is_some() {
            let line = datafusion::physical_plan::displayable(plan.as_ref())
                .one_line()
                .to_string();
            let arm = line
                .split("a = Int32(")
                .nth(1)
                .and_then(|rest| rest.split(')').next())
                .and_then(|n| n.parse().ok())
                .unwrap_or_else(|| panic!("unexpected scan display: {line}"));
            return vec![arm];
        }
        plan.children().into_iter().flat_map(leaf_arms).collect()
    }

    #[tokio::test]
    async fn test_and_orders_arms_by_estimated_rows() -> Result<()> {
        let indexes = and_with_estimates(vec![
            Precision::Inexact(1000),
            Precision::Exact(10),
            Precision::Absent,
        ])?;
        let fetcher = Arc::new(MockRecordFetcher::new().with_data());
        let schema = fetcher.schema();
        let exec =
            RecordFetchExec::try_new(indexes, None, fetcher.clone(), schema, UnionMode::Parallel)?;

        // Smallest estimate first, then 1000, then the unknown arm.
        assert_eq!(leaf_arms(&exec.input), vec![1, 0, 2]);

        // Results are unchanged by the reordering.
        let task_ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, task_ctx)?;
        let mut returned = 0;
        while let Some(batch) = stream.next().await {
            returned += batch?.num_rows();
        }
        assert_eq!(returned, 3);
        assert_eq!(fetcher.rows_fetched(), 3);
        Ok(())
    }

    #[tokio::test]
    async fn test_and_keeps_query_order_when_all_unknown() -> Result<()> {
        let indexes = and_with_estimates(vec![Precision::Absent; 3])?;
        let fetcher = Arc::new(MockRecordFetcher::new());
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(indexes, None, fetcher, schema, UnionMode::Parallel)?;

        assert_eq!(leaf_arms(&exec.input), vec![0, 1, 2]);
        Ok(())
    }

    /// A nested AND is ordered by the statistics of its join plan, not by its index.
    #[tokio::test]
    async fn test_and_orders_nested_and_by_plan_statistics() -> Result<()> {
        let Some(IndexFilter::And(arms)) = and_with_estimates(vec![
            Precision::Exact(1000),
            Precision::Exact(10),
            Precision::Exact(20),
        ])?
        .pop() else {
            unreachable!()
        };
        // Query order: a=0 (1000 rows), then the nested join of a=1 (10) and a=2 (20).
        let indexes = vec![IndexFilter::And(vec![
            arms[0].clone(),
            IndexFilter::And(vec![arms[2].clone(), arms[1].clone()]),
        ])];
        let fetcher = Arc::new(MockRecordFetcher::new());
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(indexes, None, fetcher, schema, UnionMode::Parallel)?;

        // The nested join (at most 20 rows) comes first, itself ordered 10 before 20.
        assert_eq!(leaf_arms(&exec.input), vec![1, 2, 0]);
        Ok(())
    }

    #[tokio::test]
    async fn test_record_fetch_exec_execute() -> Result<()> {
        // 1. Setup mocks
        let index_batch = RecordBatch::try_from_iter(vec![(
            PK_COL,
            Arc::new(UInt64Array::from(vec![1, 3, 5])) as _,
        )])?;
        let index = Arc::new(MockIndex::new(vec![index_batch]));
        let indexes = vec![IndexFilter::Single {
            index: index.clone() as Arc<dyn Index>,
            filter: col("a").eq(lit(1)),
        }];

        let fetcher = Arc::new(MockRecordFetcher::new().with_data());
        let schema = fetcher.schema();

        // 2. Create exec plan
        let exec =
            RecordFetchExec::try_new(indexes, None, fetcher, schema.clone(), UnionMode::Parallel)?;

        // 3. Execute and collect results
        let task_ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, task_ctx)?;
        let mut results = Vec::new();
        while let Some(batch) = stream.next().await {
            results.push(batch?);
        }

        // 4. Assert results
        let expected_names = vec!["name_1", "name_3", "name_5"];
        let expected_batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![1, 3, 5])),
                Arc::new(StringArray::from(expected_names)),
            ],
        )?;

        assert_eq!(results.len(), 1);
        assert_eq!(results[0], expected_batch);

        Ok(())
    }

    #[tokio::test]
    async fn test_record_fetch_exec_execute_empty_input() -> Result<()> {
        // 1. Setup mocks with no batches
        let index = Arc::new(MockIndex::new(vec![]));
        let indexes = vec![IndexFilter::Single {
            index: index.clone() as Arc<dyn Index>,
            filter: col("a").eq(lit(1)),
        }];
        let fetcher = Arc::new(MockRecordFetcher::new().with_data());

        // 2. Create exec plan
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(indexes, None, fetcher, schema, UnionMode::Parallel)?;

        // 3. Execute and collect results
        let task_ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, task_ctx)?;
        let mut results = Vec::new();
        while let Some(batch) = stream.next().await {
            results.push(batch?);
        }

        // 4. Assert results are empty
        assert_eq!(results, Vec::<RecordBatch>::new());

        Ok(())
    }

    #[tokio::test]
    async fn test_record_fetch_exec_execute_multiple_batches() -> Result<()> {
        // 1. Setup mocks with multiple batches
        let batch1 = RecordBatch::try_from_iter(vec![(
            PK_COL,
            Arc::new(UInt64Array::from(vec![1, 3])) as _,
        )])?;
        let batch2 = RecordBatch::try_from_iter(vec![(
            PK_COL,
            Arc::new(UInt64Array::from(vec![5, 7])) as _,
        )])?;
        let index = Arc::new(MockIndex::new(vec![batch1, batch2]));
        let indexes = vec![IndexFilter::Single {
            index: index.clone() as Arc<dyn Index>,
            filter: col("a").eq(lit(1)),
        }];
        let fetcher = Arc::new(MockRecordFetcher::new().with_data());
        let schema = fetcher.schema();

        // 2. Create exec plan
        let exec =
            RecordFetchExec::try_new(indexes, None, fetcher, schema.clone(), UnionMode::Parallel)?;

        // 3. Execute and collect results
        let task_ctx = Arc::new(TaskContext::default());
        let results =
            datafusion::physical_plan::common::collect(exec.execute(0, task_ctx)?).await?;

        // 4. Assert results
        let expected_batch1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![1, 3])),
                Arc::new(StringArray::from(vec!["name_1", "name_3"])),
            ],
        )?;
        let expected_batch2 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(UInt64Array::from(vec![5, 7])),
                Arc::new(StringArray::from(vec!["name_5", "name_7"])),
            ],
        )?;

        assert_eq!(results.len(), 2);
        assert_eq!(results[0], expected_batch1);
        assert_eq!(results[1], expected_batch2);

        Ok(())
    }

    #[tokio::test]
    async fn test_record_fetch_exec_metrics() -> Result<()> {
        let batch1 = RecordBatch::try_from_iter(vec![(
            PK_COL,
            Arc::new(UInt64Array::from(vec![1, 3])) as _,
        )])?;
        let batch2 = RecordBatch::try_from_iter(vec![(
            PK_COL,
            Arc::new(UInt64Array::from(vec![5, 7, 9])) as _,
        )])?;
        let indexes = vec![IndexFilter::Single {
            index: Arc::new(MockIndex::new(vec![batch1, batch2])),
            filter: col("a").eq(lit(1)),
        }];
        let fetcher = Arc::new(MockRecordFetcher::new().with_data());
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(indexes, None, fetcher, schema, UnionMode::Parallel)?;

        let task_ctx = Arc::new(TaskContext::default());
        datafusion::physical_plan::common::collect(exec.execute(0, task_ctx)?).await?;

        let count = |metrics: &MetricsSet, name: &str| {
            metrics
                .sum_by_name(name)
                .unwrap_or_else(|| panic!("missing metric {name}"))
                .as_usize()
        };

        let fetch = exec.metrics().expect("RecordFetchExec metrics");
        assert_eq!(fetch.output_rows(), Some(5));
        assert_eq!(count(&fetch, "fetch_calls"), 2);
        assert_eq!(count(&fetch, "input_rows"), 5);
        // An unrecorded `Time` aggregates to 1ns, and each recorded span adds at
        // least 1ns, so `> 1` proves the timers were actually fed.
        assert!(count(&fetch, "fetch_time") > 1);

        let scan = exec.input.metrics().expect("IndexScanExec metrics");
        assert_eq!(exec.input.name(), "IndexScanExec");
        assert_eq!(scan.output_rows(), Some(5));
        assert!(scan.elapsed_compute().is_some_and(|t| t > 1));

        Ok(())
    }

    #[tokio::test]
    async fn test_record_fetch_exec_fetcher_error() -> Result<()> {
        // 1. Setup mocks
        #[derive(Debug)]
        struct ErrorFetcher;
        #[async_trait]
        impl RecordFetcher for ErrorFetcher {
            fn schema(&self) -> SchemaRef {
                Arc::new(Schema::empty())
            }
            async fn fetch(&self, _index_batch: RecordBatch) -> Result<RecordBatch> {
                Err(DataFusionError::Execution("fetcher error".to_string()))
            }
        }

        let index_batch =
            RecordBatch::try_from_iter(vec![(PK_COL, Arc::new(UInt64Array::from(vec![1])) as _)])?;
        let index = Arc::new(MockIndex::new(vec![index_batch]));
        let indexes = vec![IndexFilter::Single {
            index: index.clone() as Arc<dyn Index>,
            filter: col("a").eq(lit(1)),
        }];
        let fetcher = Arc::new(ErrorFetcher);

        // 2. Create exec plan
        let exec = RecordFetchExec::try_new(
            indexes,
            None,
            fetcher,
            Arc::new(Schema::empty()),
            UnionMode::Parallel,
        )?;

        // 3. Execute and expect an error
        let task_ctx = Arc::new(TaskContext::default());
        let result = datafusion::physical_plan::common::collect(exec.execute(0, task_ctx)?).await;

        assert!(result.is_err());
        assert!(matches!(result.unwrap_err(), DataFusionError::Execution(_)));

        Ok(())
    }

    fn limit_index_batches(idx: Vec<Vec<u64>>) -> Result<Vec<IndexFilter>> {
        let res = idx
            .into_iter()
            .map(|idx| {
                RecordBatch::try_from_iter(vec![(PK_COL, Arc::new(UInt64Array::from(idx)) as _)])
            })
            .collect::<std::result::Result<Vec<_>, _>>()?
            .into_iter()
            .map(|idx| IndexFilter::Single {
                index: Arc::new(MockIndex::new(vec![idx])),
                filter: col("a").eq(lit(1)),
            })
            .collect();

        Ok(res)
    }

    /// Ensure `LocalLimitExec` works for OR
    #[tokio::test]
    async fn test_or_limit_bounds_rows_reaching_fetch() -> Result<()> {
        let indexes = vec![IndexFilter::Or(limit_index_batches(vec![
            vec![1, 2, 3, 4, 5],
            vec![6, 7, 8, 9, 10],
        ])?)];

        let fetcher = Arc::new(MockRecordFetcher::new().with_data());
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(
            indexes,
            Some(3),
            fetcher.clone(),
            schema,
            UnionMode::Sequential,
        )?;

        let task_ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, task_ctx)?;
        let mut returned = 0;
        while let Some(batch) = stream.next().await {
            returned += batch?.num_rows();
        }

        assert_eq!(fetcher.rows_fetched(), 3);
        assert_eq!(returned, 3);
        Ok(())
    }

    /// Ensure `LocalLimitExec` works for AND
    #[tokio::test]
    async fn test_and_limit_bounds_rows_reaching_fetch() -> Result<()> {
        let indexes = vec![IndexFilter::And(limit_index_batches(vec![
            vec![1, 2, 3, 4, 5],
            vec![1, 2, 3, 4, 5],
        ])?)];

        let fetcher = Arc::new(MockRecordFetcher::new().with_data());
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(
            indexes,
            Some(2),
            fetcher.clone(),
            schema,
            UnionMode::Parallel,
        )?;

        let task_ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, task_ctx)?;
        let mut returned = 0;
        while let Some(batch) = stream.next().await {
            returned += batch?.num_rows();
        }

        assert_eq!(fetcher.rows_fetched(), 2);
        assert_eq!(returned, 2);
        Ok(())
    }

    /// Ensure that no `LocalLimitExec` are applied when no limits for OR
    #[tokio::test]
    async fn test_no_limit_fetches_everything() -> Result<()> {
        let indexes = vec![IndexFilter::Or(limit_index_batches(vec![
            vec![1, 2, 3, 4, 5],
            vec![6, 7, 8, 9, 10],
        ])?)];

        let fetcher = Arc::new(MockRecordFetcher::new().with_data());
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(
            indexes,
            None,
            fetcher.clone(),
            schema,
            UnionMode::Sequential,
        )?;

        let task_ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, task_ctx)?;
        let mut returned = 0;
        while let Some(batch) = stream.next().await {
            returned += batch?.num_rows();
        }

        assert_eq!(fetcher.rows_fetched(), 10);
        assert_eq!(returned, 10);
        assert!(fetcher.fetch_calls() > 0);
        Ok(())
    }

    /// Parallel OR must consume every arm when executed directly, without the
    /// `EnforceDistribution` optimizer rule inserting a coalesce.
    #[tokio::test]
    async fn test_parallel_or_direct_execution_returns_all_arms() -> Result<()> {
        let indexes = vec![IndexFilter::Or(limit_index_batches(vec![
            vec![1, 2, 3, 4, 5],
            vec![6, 7, 8, 9, 10],
        ])?)];

        let fetcher = Arc::new(MockRecordFetcher::new().with_data());
        let schema = fetcher.schema();
        let exec =
            RecordFetchExec::try_new(indexes, None, fetcher.clone(), schema, UnionMode::Parallel)?;

        let task_ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, task_ctx)?;
        let mut returned = 0;
        while let Some(batch) = stream.next().await {
            returned += batch?.num_rows();
        }

        assert_eq!(fetcher.rows_fetched(), 10);
        assert_eq!(returned, 10);
        Ok(())
    }

    /// A sequential union of ordered indexes is not itself ordered, so the OR
    /// dedup must not use the sorted aggregation mode (it would emit duplicates).
    #[tokio::test]
    async fn test_sequential_or_ordered_indexes_dedups_overlapping_pks() -> Result<()> {
        let ordered_index = |ids: Vec<u64>| -> Result<IndexFilter> {
            let batch =
                RecordBatch::try_from_iter(vec![(PK_COL, Arc::new(UInt64Array::from(ids)) as _)])?;
            Ok(IndexFilter::Single {
                index: Arc::new(MockIndex::new(vec![batch]).ordered()),
                filter: col("a").eq(lit(1)),
            })
        };
        let indexes = vec![IndexFilter::Or(vec![
            ordered_index(vec![1, 5, 9])?,
            ordered_index(vec![2, 5])?,
        ])];

        let fetcher = Arc::new(MockRecordFetcher::new().with_data());
        let schema = fetcher.schema();
        let exec = RecordFetchExec::try_new(
            indexes,
            None,
            fetcher.clone(),
            schema,
            UnionMode::Sequential,
        )?;

        let agg = exec
            .input
            .downcast_ref::<AggregateExec>()
            .expect("OR input should be an AggregateExec");
        assert_eq!(agg.group_clustering_mode(), &GroupClusteringMode::None);
        let union = agg.input();
        assert_eq!(union.name(), "SequentialUnionExec");
        assert!(union.properties().output_ordering().is_none());

        let task_ctx = Arc::new(TaskContext::default());
        let mut stream = exec.execute(0, task_ctx)?;
        let mut ids = vec![];
        while let Some(batch) = stream.next().await {
            let batch = batch?;
            let col = batch
                .column_by_name(PK_COL)
                .unwrap()
                .as_any()
                .downcast_ref::<UInt64Array>()
                .unwrap();
            ids.extend(col.values().iter().copied());
        }
        ids.sort_unstable();

        assert_eq!(ids, vec![1, 2, 5, 9]);
        assert_eq!(fetcher.rows_fetched(), 4);
        Ok(())
    }
}
