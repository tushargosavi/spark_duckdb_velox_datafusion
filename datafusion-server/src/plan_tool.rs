//! Exports DataFusion's optimized plans as Substrait JSON, and replays
//! Substrait JSON plans on DataFusion without changing their joins. Driven by
//! `bench/plan_bench.py`.
//!
//! ```text
//! datafusion-plan-tool dump --data DIR --queries DIR --out DIR --stage logical|physical
//! datafusion-plan-tool run  --plans DIR --out DIR [--runs N]
//! both: [--threads N] [--only q01,q02]
//! ```
//!
//! `--stage physical` takes the operators from the optimized logical plan and
//! the build side of every join from the physical plan: Substrait's physical
//! relations are not produced by DataFusion, nor read by the other engines.

mod join_sides;
mod rewrite;
mod rewrite_extract;

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::{collect, displayable, ExecutionPlan};
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};
use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
use datafusion_substrait::logical_plan::producer::to_substrait_plan;
use datafusion_substrait::substrait::proto::plan_rel::RelType as PlanRelType;
use datafusion_substrait::substrait::proto::read_rel::local_files::file_or_files::{
    FileFormat, ParquetReadOptions as ParquetFormat, PathType,
};
use datafusion_substrait::substrait::proto::read_rel::local_files::FileOrFiles;
use datafusion_substrait::substrait::proto::read_rel::{LocalFiles, ReadType};
use datafusion_substrait::substrait::proto::rel::RelType;
use datafusion_substrait::substrait::proto::{Plan, Rel};
use serde_json::{json, Value};

const PLAN_SUFFIX: &str = ".substrait.json";

type Args = HashMap<String, String>;

fn main() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let argv: Vec<String> = std::env::args().skip(1).collect();
    let mode = argv.first().cloned().unwrap_or_default();
    let args: Args = argv
        .get(1..)
        .unwrap_or_default()
        .chunks_exact(2)
        .map(|c| (c[0].clone(), c[1].clone()))
        .collect();
    let has = |keys: &[&str]| keys.iter().all(|k| args.contains_key(*k));
    let known = (mode == "dump" && has(&["--data", "--queries", "--out", "--stage"]))
        || (mode == "run" && has(&["--plans", "--out"]));
    if !known {
        eprintln!(
            "usage: datafusion-plan-tool dump --data DIR --queries DIR --out DIR --stage logical|physical\n\
             \x20      datafusion-plan-tool run --plans DIR --out DIR [--runs N]\n\
             both:  [--threads N] [--only q01,q02]"
        );
        std::process::exit(2);
    }
    let threads = match args.get("--threads") {
        Some(t) => t.parse()?,
        None => std::thread::available_parallelism()?.get(),
    };
    fs::create_dir_all(&args["--out"])?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        if mode == "dump" {
            dump(&args, threads).await
        } else {
            run(&args, threads).await
        }
    })?;
    Ok(())
}

fn files(dir: &str, suffix: &str, args: &Args) -> Result<Vec<(String, PathBuf)>> {
    let only: Option<Vec<&str>> = args.get("--only").map(|o| o.split(',').collect());
    let mut out = vec![];
    for entry in fs::read_dir(dir)? {
        let path = entry?.path();
        let file = path.file_name().unwrap_or_default().to_string_lossy().to_string();
        if let Some(name) = file.strip_suffix(suffix) {
            if only.as_ref().is_none_or(|o| o.contains(&name)) {
                out.push((name.to_string(), path));
            }
        }
    }
    out.sort();
    Ok(out)
}

fn root(plan: &mut Plan) -> Result<&mut Rel> {
    for r in plan.relations.iter_mut() {
        if let Some(PlanRelType::Root(root)) = r.rel_type.as_mut() {
            if let Some(input) = root.input.as_mut() {
                return Ok(input);
            }
        }
    }
    Err(DataFusionError::Execution("plan has no root relation".into()))
}

async fn dump(args: &Args, threads: usize) -> Result<()> {
    let physical_stage = match args["--stage"].as_str() {
        "logical" => false,
        "physical" => true,
        s => return Err(DataFusionError::Execution(format!("unknown stage {s}"))),
    };
    let mut config = SessionConfig::new().with_target_partitions(threads);
    // Otherwise scalar subqueries stay expressions instead of becoming joins,
    // and the other engines cannot read them.
    config.options_mut().optimizer.enable_physical_uncorrelated_scalar_subquery = false;
    let ctx = SessionContext::new_with_config(config);
    let mut paths = HashMap::new();
    let no_filter = Args::new();
    for (table, path) in files(&args["--data"], ".parquet", &no_filter)? {
        let path = fs::canonicalize(path)?.to_string_lossy().to_string();
        ctx.register_parquet(table.as_str(), &path, ParquetReadOptions::default()).await?;
        paths.insert(table, path);
    }
    for (name, file) in files(&args["--queries"], ".sql", args)? {
        let sql = fs::read_to_string(file)?;
        match dump_one(&ctx, &sql, physical_stage, &paths).await {
            Ok((plan, physical)) => {
                let out = Path::new(&args["--out"]);
                fs::write(out.join(format!("{name}{PLAN_SUFFIX}")), plan)?;
                fs::write(out.join(format!("{name}.physical.txt")), physical)?;
                println!("datafusion dump {name} ok");
            }
            Err(e) => println!("datafusion dump {name} FAIL {e}"),
        }
    }
    Ok(())
}

async fn dump_one(
    ctx: &SessionContext,
    sql: &str,
    physical_stage: bool,
    paths: &HashMap<String, String>,
) -> Result<(String, String)> {
    let state = ctx.state();
    let logical = state.optimize(&state.create_logical_plan(sql.trim().trim_end_matches(';')).await?)?;
    let physical = state.query_planner().create_physical_plan(&logical, &state).await?;
    let mut plan = to_substrait_plan(&logical, &state)?;
    let rel = root(&mut plan)?;
    use_files(rel, paths)?;
    if physical_stage {
        join_sides::apply_physical_sides(rel, &join_sides::Joins::of(&physical)?)?;
    }
    let text = serde_json::to_string(&plan)
        .map_err(|e| DataFusionError::Execution(format!("plan to JSON: {e}")))?;
    let explain = displayable(physical.as_ref()).indent(false).to_string();
    Ok((text, explain))
}

/// Point table reads at their files, and drop their filters: DataFusion pushes
/// a copy into the scan to skip row groups and keeps the original above it.
fn use_files(rel: &mut Rel, paths: &HashMap<String, String>) -> Result<()> {
    let children: Vec<&mut Box<Rel>> = match rel.rel_type.as_mut() {
        Some(RelType::Read(r)) => {
            if let Some(ReadType::NamedTable(t)) = r.read_type.as_ref() {
                let table = t.names.last().cloned().unwrap_or_default();
                let path = paths.get(&table).ok_or_else(|| {
                    DataFusionError::Execution(format!("no file for table {table}"))
                })?;
                r.filter = None;
                r.read_type = Some(ReadType::LocalFiles(LocalFiles {
                    items: vec![FileOrFiles {
                        path_type: Some(PathType::UriFile(path.clone())),
                        file_format: Some(FileFormat::Parquet(ParquetFormat {})),
                        ..Default::default()
                    }],
                    advanced_extension: None,
                }));
            }
            vec![]
        }
        Some(RelType::Filter(r)) => r.input.iter_mut().collect(),
        Some(RelType::Fetch(r)) => r.input.iter_mut().collect(),
        Some(RelType::Aggregate(r)) => {
            // Deprecated copies of `r.grouping_expressions`; DuckDB's reader
            // rejects them.
            #[allow(deprecated)]
            if !r.grouping_expressions.is_empty() {
                r.groupings.iter_mut().for_each(|g| g.grouping_expressions.clear());
            }
            r.input.iter_mut().collect()
        }
        Some(RelType::Sort(r)) => r.input.iter_mut().collect(),
        Some(RelType::Project(r)) => r.input.iter_mut().collect(),
        Some(RelType::Join(r)) => r.left.iter_mut().chain(r.right.iter_mut()).collect(),
        Some(RelType::Cross(r)) => r.left.iter_mut().chain(r.right.iter_mut()).collect(),
        _ => return Err(DataFusionError::Execution("unsupported relation in the plan".into())),
    };
    children.into_iter().try_for_each(|c| use_files(c, paths))
}

async fn run(args: &Args, threads: usize) -> Result<()> {
    let runs: usize = args.get("--runs").and_then(|r| r.parse().ok()).unwrap_or(5).max(1);
    let out = Path::new(&args["--out"]);
    for (name, file) in files(&args["--plans"], PLAN_SUFFIX, args)? {
        let result = match replay(&file, &name, out, runs, threads).await {
            Ok(r) => {
                println!("datafusion {name} ok");
                r
            }
            Err(e) => {
                let msg: String = e.to_string().chars().take(600).collect();
                println!("datafusion {name} FAIL {}", msg.chars().take(200).collect::<String>());
                json!({ "error": msg })
            }
        };
        fs::write(out.join(format!("{name}.json")), result.to_string())?;
    }
    Ok(())
}

async fn replay(
    file: &Path,
    name: &str,
    out: &Path,
    runs: usize,
    threads: usize,
) -> Result<Value> {
    let mut plan: Plan = serde_json::from_str(&fs::read_to_string(file)?)
        .map_err(|e| DataFusionError::Execution(format!("plan JSON: {e}")))?;
    // Keep the plan's join sides: put each build input on the left, where
    // DataFusion builds, and stop it from choosing again.
    join_sides::filter_above_reads(root(&mut plan)?)?;
    join_sides::build_left(root(&mut plan)?)?;
    let mut config = SessionConfig::new().with_target_partitions(threads);
    config.options_mut().optimizer.join_reordering = false;
    let ctx = SessionContext::new_with_config(config);
    rewrite::rewrite_local_files_to_named_tables(&ctx, &mut plan).await?;
    rewrite_extract::rewrite_extract_to_date_part(&mut plan);

    let (mut wall, mut cpu, mut warmup) = (vec![], vec![], 0.0);
    let mut last: Option<(Arc<dyn ExecutionPlan>, Vec<RecordBatch>)> = None;
    for i in 0..=runs {
        drop(last.take()); // free the previous result outside the timed region
        let cpu0 = cpu_ms()?;
        let t0 = Instant::now();
        let logical = from_substrait_plan(&ctx.state(), &plan).await?;
        let physical = ctx.state().create_physical_plan(&logical).await?;
        let batches = collect(Arc::clone(&physical), ctx.task_ctx()).await?;
        let ms = t0.elapsed().as_secs_f64() * 1e3;
        if i == 0 {
            warmup = ms;
        } else {
            wall.push(ms);
            cpu.push(cpu_ms()? - cpu0);
        }
        last = Some((physical, batches));
    }
    let Some((physical, batches)) = last else { unreachable!("at least one run") };
    let mut ops = vec![];
    operators(&physical, &mut ops);
    fs::write(
        out.join(format!("{name}.plan.txt")),
        displayable(physical.as_ref()).indent(false).to_string(),
    )?;
    fs::write(out.join(format!("{name}.rows.tsv")), tsv(&batches)?)?;
    Ok(json!({
        "warmup_ms": warmup, "wall_ms": wall, "cpu_ms": cpu,
        "rows": batches.iter().map(|b| b.num_rows()).sum::<usize>(),
        "operators": ops,
    }))
}

/// Every operator with its times (ms, summed over partitions) and counters.
fn operators(plan: &Arc<dyn ExecutionPlan>, out: &mut Vec<Value>) {
    let mut metrics = serde_json::Map::new();
    if let Some(set) = plan.metrics() {
        for m in set.aggregate_by_name().iter() {
            let value = match m.value() {
                MetricValue::ElapsedCompute(t) => json!(t.value() as f64 / 1e6),
                MetricValue::Time { time, .. } => json!(time.value() as f64 / 1e6),
                MetricValue::OutputRows(c) => json!(c.value()),
                MetricValue::Count { count, .. } => json!(count.value()),
                _ => continue,
            };
            metrics.insert(m.value().name().to_string(), value);
        }
    }
    out.push(json!({ "name": plan.name(), "metrics": metrics }));
    for c in plan.children() {
        operators(c, out);
    }
}

fn tsv(batches: &[RecordBatch]) -> Result<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut out = String::new();
    for b in batches {
        let columns = b
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        for row in 0..b.num_rows() {
            let cells: Vec<String> = columns.iter().map(|c| c.value(row).to_string()).collect();
            out.push_str(&cells.join("\t"));
            out.push('\n');
        }
    }
    Ok(out)
}

/// User + system CPU time of this process (Linux: USER_HZ is 100).
fn cpu_ms() -> Result<f64> {
    let stat = fs::read_to_string("/proc/self/stat")?;
    let after = stat.rsplit(')').next().unwrap_or("");
    let ticks: f64 = after
        .split_whitespace()
        .skip(11)
        .take(2)
        .filter_map(|v| v.parse::<f64>().ok())
        .sum();
    Ok(ticks * 10.0)
}
