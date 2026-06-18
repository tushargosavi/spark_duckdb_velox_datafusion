//! Pre-consume rewrite pass for Substrait plans produced by Spark.
//!
//! Spark (`local[*]`) writes each parquet output as a *directory* of
//! `part-*.parquet` files plus `_SUCCESS`. The resulting Substrait `ReadRel`
//! therefore carries a `LocalFiles` read with multiple `FileOrFiles` items.
//! DataFusion 54's Substrait consumer rejects this with
//! "Only single file reads are supported".
//!
//! This pass walks the decoded `Plan`, finds every `ReadRel` whose `read_type`
//! is `LocalFiles`, registers the parent directory of those part files as a
//! parquet table under a freshly generated name, and replaces the read with a
//! `NamedTable` referencing that name. The `SessionContext` is mutated in place
//! so the (stateless, per-request) context ends up holding exactly the tables
//! this plan needs. `base_schema` is left intact.

use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::{ParquetReadOptions, SessionContext};

use datafusion_substrait::substrait::proto::plan_rel::RelType as PlanRelType;
use datafusion_substrait::substrait::proto::read_rel::local_files::file_or_files::PathType;
use datafusion_substrait::substrait::proto::read_rel::{NamedTable, ReadType};
use datafusion_substrait::substrait::proto::rel::RelType;
use datafusion_substrait::substrait::proto::{Plan, ReadRel, Rel};

/// Walk the plan and rewrite every multi-file (or single-file) `LocalFiles`
/// read into a registered parquet `NamedTable`.
pub async fn rewrite_local_files_to_named_tables(
    ctx: &SessionContext,
    plan: &mut Plan,
) -> Result<()> {
    let mut next_id: usize = 0;
    for plan_rel in plan.relations.iter_mut() {
        match plan_rel.rel_type.as_mut() {
            Some(PlanRelType::Root(root)) => {
                if let Some(input) = root.input.as_mut() {
                    rewrite_rel(ctx, input, &mut next_id).await?;
                }
            }
            Some(PlanRelType::Rel(rel)) => {
                rewrite_rel(ctx, rel, &mut next_id).await?;
            }
            None => {}
        }
    }
    Ok(())
}

/// Recurse through a `Rel`, rewriting reads and descending into every input.
///
/// Boxed future because the recursion is async and self-referential.
fn rewrite_rel<'a>(
    ctx: &'a SessionContext,
    rel: &'a mut Rel,
    next_id: &'a mut usize,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>> {
    Box::pin(async move {
        let Some(rel_type) = rel.rel_type.as_mut() else {
            return Ok(());
        };
        match rel_type {
            RelType::Read(read) => {
                rewrite_read(ctx, read, next_id).await?;
            }
            RelType::Filter(r) => {
                if let Some(input) = r.input.as_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            RelType::Fetch(r) => {
                if let Some(input) = r.input.as_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            RelType::Aggregate(r) => {
                if let Some(input) = r.input.as_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            RelType::Sort(r) => {
                if let Some(input) = r.input.as_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            RelType::Project(r) => {
                if let Some(input) = r.input.as_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            RelType::Expand(r) => {
                if let Some(input) = r.input.as_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            RelType::Join(r) => {
                if let Some(left) = r.left.as_mut() {
                    rewrite_rel(ctx, left, next_id).await?;
                }
                if let Some(right) = r.right.as_mut() {
                    rewrite_rel(ctx, right, next_id).await?;
                }
            }
            RelType::Cross(r) => {
                if let Some(left) = r.left.as_mut() {
                    rewrite_rel(ctx, left, next_id).await?;
                }
                if let Some(right) = r.right.as_mut() {
                    rewrite_rel(ctx, right, next_id).await?;
                }
            }
            RelType::HashJoin(r) => {
                if let Some(left) = r.left.as_mut() {
                    rewrite_rel(ctx, left, next_id).await?;
                }
                if let Some(right) = r.right.as_mut() {
                    rewrite_rel(ctx, right, next_id).await?;
                }
            }
            RelType::MergeJoin(r) => {
                if let Some(left) = r.left.as_mut() {
                    rewrite_rel(ctx, left, next_id).await?;
                }
                if let Some(right) = r.right.as_mut() {
                    rewrite_rel(ctx, right, next_id).await?;
                }
            }
            RelType::NestedLoopJoin(r) => {
                if let Some(left) = r.left.as_mut() {
                    rewrite_rel(ctx, left, next_id).await?;
                }
                if let Some(right) = r.right.as_mut() {
                    rewrite_rel(ctx, right, next_id).await?;
                }
            }
            RelType::Set(r) => {
                for input in r.inputs.iter_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            RelType::Window(r) => {
                if let Some(input) = r.input.as_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            RelType::Exchange(r) => {
                if let Some(input) = r.input.as_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            RelType::ExtensionSingle(r) => {
                if let Some(input) = r.input.as_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            RelType::ExtensionMulti(r) => {
                for input in r.inputs.iter_mut() {
                    rewrite_rel(ctx, input, next_id).await?;
                }
            }
            // Leaf / unsupported rels with no nested Rel inputs to rewrite.
            _ => {}
        }
        Ok(())
    })
}

/// If `read` is a `LocalFiles` read, register the parent directory as parquet
/// and replace the read with a `NamedTable`.
async fn rewrite_read(
    ctx: &SessionContext,
    read: &mut ReadRel,
    next_id: &mut usize,
) -> Result<()> {
    let Some(ReadType::LocalFiles(local)) = read.read_type.as_ref() else {
        return Ok(());
    };

    // Collect the filesystem paths of all items.
    let mut paths: Vec<String> = Vec::with_capacity(local.items.len());
    for item in &local.items {
        let raw = match item.path_type.as_ref() {
            Some(PathType::UriFile(p)) => p,
            Some(PathType::UriFolder(p)) => p,
            Some(PathType::UriPath(p)) => p,
            Some(PathType::UriPathGlob(p)) => p,
            None => {
                return Err(DataFusionError::Execution(
                    "LocalFiles item has no path_type".to_string(),
                ))
            }
        };
        paths.push(strip_file_scheme(raw));
    }

    if paths.is_empty() {
        return Err(DataFusionError::Execution(
            "LocalFiles read has no items".to_string(),
        ));
    }

    // All items of one ReadRel live in the same Spark output directory. Compute
    // the parent directory of the (part) files; if an item is already a folder,
    // use it directly.
    let dir = parent_dir(&paths[0]);

    let name = format!("offload_scan_{next_id}");
    *next_id += 1;

    ctx.register_parquet(&name, &dir, ParquetReadOptions::default())
        .await
        .map_err(|e| {
            DataFusionError::Execution(format!(
                "register parquet dir {dir:?} as {name:?}: {e}"
            ))
        })?;

    read.read_type = Some(ReadType::NamedTable(NamedTable {
        names: vec![name],
        advanced_extension: None,
    }));

    Ok(())
}

/// Strip a leading `file://` (or `file:`) scheme from a URI, returning a plain
/// filesystem path. Non-file URIs are returned unchanged.
fn strip_file_scheme(uri: &str) -> String {
    if let Some(rest) = uri.strip_prefix("file://") {
        rest.to_string()
    } else if let Some(rest) = uri.strip_prefix("file:") {
        rest.to_string()
    } else {
        uri.to_string()
    }
}

/// Return the parent directory of a path. If the path has no parent (no `/`),
/// return it unchanged.
fn parent_dir(path: &str) -> String {
    match path.rfind('/') {
        Some(0) => "/".to_string(),
        Some(idx) => path[..idx].to_string(),
        None => path.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strips_file_scheme() {
        assert_eq!(strip_file_scheme("file:///tmp/x/p.parquet"), "/tmp/x/p.parquet");
        assert_eq!(strip_file_scheme("file:/tmp/x/p.parquet"), "/tmp/x/p.parquet");
        assert_eq!(strip_file_scheme("/tmp/x/p.parquet"), "/tmp/x/p.parquet");
    }

    #[test]
    fn computes_parent_dir() {
        assert_eq!(
            parent_dir("/tmp/x/data.parquet/part-00000.parquet"),
            "/tmp/x/data.parquet"
        );
        assert_eq!(parent_dir("/p.parquet"), "/");
        assert_eq!(parent_dir("p.parquet"), "p.parquet");
    }
}
