use std::sync::Arc;

use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
use datafusion_substrait::substrait::proto::Plan;
use prost::Message;

/// Decode a Substrait plan, consume it into a DataFusion `LogicalPlan` using the
/// given `SessionContext`, execute it, and collect the resulting record batches.
/// Also returns the plan's result schema so callers can answer empty results
/// (schema cannot be derived from zero batches).
pub async fn execute_substrait(
    ctx: &SessionContext,
    plan_bytes: &[u8],
) -> Result<(SchemaRef, Vec<RecordBatch>)> {
    let mut plan = Plan::decode(plan_bytes)
        .map_err(|e| DataFusionError::Execution(format!("decode substrait plan: {e}")))?;

    // DataFusion's Substrait consumer rejects multi-file `LocalFiles` reads
    // ("Only single file reads are supported"). Spark writes each parquet
    // output as a directory of `part-*.parquet` files, so every ReadRel carries
    // multiple file items. Rewrite each such read into a registered NamedTable
    // pointing at the parent directory before consuming the plan.
    crate::rewrite::rewrite_local_files_to_named_tables(ctx, &mut plan).await?;

    // The consumer rejects enum function arguments ("Function argument
    // non-Value type not supported"), which is how substrait-spark encodes
    // EXTRACT(YEAR FROM x). Rewrite extract calls into date_part('YEAR', x).
    crate::rewrite_extract::rewrite_extract_to_date_part(&mut plan);

    let logical_plan = from_substrait_plan(&ctx.state(), &plan).await?;

    let df = ctx.execute_logical_plan(logical_plan).await?;
    let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
    let batches = df.collect().await?;
    Ok((schema, batches))
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::{ParquetReadOptions, SessionContext};
    use datafusion_substrait::logical_plan::producer::to_substrait_plan;

    #[tokio::test]
    async fn scan_roundtrip_returns_all_rows() {
        let path = std::env::temp_dir().join("df_substrait_scan_test.parquet");
        let _ = std::fs::remove_file(&path);
        let path_str = path.to_str().unwrap();

        // Producer ctx: write a 5-row parquet via SQL.
        let producer_ctx = SessionContext::new();
        producer_ctx
            .sql(&format!(
                "COPY (SELECT * FROM (VALUES (0),(1),(2),(3),(4)) t(id)) \
                 TO '{path_str}' STORED AS PARQUET"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Register the parquet and build a logical plan.
        producer_ctx
            .register_parquet("data", path_str, ParquetReadOptions::default())
            .await
            .unwrap();
        let df = producer_ctx.sql("SELECT id FROM data").await.unwrap();

        // Produce a Substrait plan and encode to bytes.
        let substrait = to_substrait_plan(df.logical_plan(), &producer_ctx.state()).unwrap();
        let bytes = substrait.encode_to_vec();

        // Fresh exec ctx; re-register "data" so the NamedTable scan resolves.
        let exec_ctx = SessionContext::new();
        exec_ctx
            .register_parquet("data", path_str, ParquetReadOptions::default())
            .await
            .unwrap();

        let (_, batches) = execute_substrait(&exec_ctx, &bytes).await.unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 5);

        let _ = std::fs::remove_file(&path);
    }

    #[tokio::test]
    async fn empty_result_still_reports_schema() {
        let path = std::env::temp_dir().join("df_substrait_empty_test.parquet");
        let _ = std::fs::remove_file(&path);
        let path_str = path.to_str().unwrap();

        let producer_ctx = SessionContext::new();
        producer_ctx
            .sql(&format!(
                "COPY (SELECT * FROM (VALUES (0),(1),(2),(3),(4)) t(id)) \
                 TO '{path_str}' STORED AS PARQUET"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        producer_ctx
            .register_parquet("data", path_str, ParquetReadOptions::default())
            .await
            .unwrap();
        // No rows match: the plan's result is empty but has a schema.
        let df = producer_ctx.sql("SELECT id FROM data WHERE id > 100").await.unwrap();
        let substrait = to_substrait_plan(df.logical_plan(), &producer_ctx.state()).unwrap();
        let bytes = substrait.encode_to_vec();

        let exec_ctx = SessionContext::new();
        exec_ctx
            .register_parquet("data", path_str, ParquetReadOptions::default())
            .await
            .unwrap();
        let (schema, batches) = execute_substrait(&exec_ctx, &bytes).await.unwrap();
        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 0);
        assert_eq!(schema.fields().len(), 1);
        assert_eq!(schema.field(0).name(), "id");

        let _ = std::fs::remove_file(&path);
    }
}
