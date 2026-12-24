//! Join build sides in Substrait plans.
//!
//! The replayed plans follow one convention: a join builds its hash table on
//! the *right* input, as DuckDB and Velox do. DataFusion builds on the left and
//! picks the side only while planning physically, so a plan exported from its
//! optimized logical plan does not say which side was chosen.
//!
//! - [`apply_physical_sides`] reads the choice off the physical plan and writes
//!   it into the exported plan.
//! - [`build_left`] flips every join, so that DataFusion with `join_reordering`
//!   off builds on the side the plan calls "right".

use std::sync::Arc;

use datafusion::common::JoinType as DfJoinType;
use datafusion::error::{DataFusionError, Result};
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::{
    CrossJoinExec, HashJoinExec, NestedLoopJoinExec, SortMergeJoinExec,
};
use datafusion::physical_plan::{displayable, ExecutionPlan};
use datafusion_substrait::substrait::proto::expression::field_reference::ReferenceType;
use datafusion_substrait::substrait::proto::expression::reference_segment::{
    self, StructField,
};
use datafusion_substrait::substrait::proto::expression::{
    field_reference, FieldReference, ReferenceSegment, RexType,
};
use datafusion_substrait::substrait::proto::function_argument::ArgType;
use datafusion_substrait::substrait::proto::join_rel::JoinType;
use datafusion_substrait::substrait::proto::read_rel::local_files::file_or_files::PathType;
use datafusion_substrait::substrait::proto::read_rel::ReadType;
use datafusion_substrait::substrait::proto::rel::RelType;
use datafusion_substrait::substrait::proto::rel_common::{Emit, EmitKind};
use datafusion_substrait::substrait::proto::{
    Expression, FilterRel, ProjectRel, ReadRel, Rel, RelCommon,
};

fn err<T>(msg: impl Into<String>) -> Result<T> {
    Err(DataFusionError::Execution(msg.into()))
}

fn required<'a, T>(v: &'a Option<Box<T>>, what: &str) -> Result<&'a T> {
    match v {
        Some(v) => Ok(v),
        None => err(format!("plan is missing {what}")),
    }
}

/// The single input of a relation that is neither a leaf nor a join.
fn input_mut(rel: &mut RelType) -> Option<&mut Box<Rel>> {
    match rel {
        RelType::Filter(r) => r.input.as_mut(),
        RelType::Fetch(r) => r.input.as_mut(),
        RelType::Aggregate(r) => r.input.as_mut(),
        RelType::Sort(r) => r.input.as_mut(),
        RelType::Project(r) => r.input.as_mut(),
        _ => None,
    }
}

fn input(rel: &RelType) -> Option<&Rel> {
    match rel {
        RelType::Filter(r) => r.input.as_deref(),
        RelType::Fetch(r) => r.input.as_deref(),
        RelType::Aggregate(r) => r.input.as_deref(),
        RelType::Sort(r) => r.input.as_deref(),
        RelType::Project(r) => r.input.as_deref(),
        _ => None,
    }
}

fn rel_type(rel: &Rel) -> Result<&RelType> {
    match rel.rel_type.as_ref() {
        Some(t) => Ok(t),
        None => err("empty relation"),
    }
}

fn emit(common: &Option<RelCommon>) -> Option<usize> {
    match common.as_ref()?.emit_kind.as_ref()? {
        EmitKind::Emit(e) => Some(e.output_mapping.len()),
        EmitKind::Direct(_) => None,
    }
}

/// Number of columns `rel` returns.
fn width(rel: &Rel) -> Result<usize> {
    let t = rel_type(rel)?;
    let below = |i: &Option<Box<Rel>>| width(required(i, "an input")?);
    let (common, natural) = match t {
        RelType::Read(r) => (&r.common, read_width(r)?),
        RelType::Filter(r) => (&r.common, below(&r.input)?),
        RelType::Fetch(r) => (&r.common, below(&r.input)?),
        RelType::Sort(r) => (&r.common, below(&r.input)?),
        RelType::Project(r) => (&r.common, below(&r.input)? + r.expressions.len()),
        RelType::Aggregate(r) => {
            #[allow(deprecated)]
            let keys = match r.grouping_expressions.len() {
                0 => r.groupings.first().map_or(0, |g| g.grouping_expressions.len()),
                n => n,
            };
            (&r.common, keys + r.measures.len())
        }
        RelType::Cross(r) => (&r.common, below(&r.left)? + below(&r.right)?),
        RelType::Join(r) => {
            let (l, right) = (below(&r.left)?, below(&r.right)?);
            let n = match r.r#type() {
                JoinType::LeftSemi | JoinType::LeftAnti => l,
                JoinType::RightSemi | JoinType::RightAnti => right,
                JoinType::LeftMark => l + 1,
                JoinType::RightMark => right + 1,
                _ => l + right,
            };
            (&r.common, n)
        }
        _ => return err("unsupported relation in a replayed plan"),
    };
    Ok(emit(common).unwrap_or(natural))
}

fn read_width(r: &ReadRel) -> Result<usize> {
    if let Some(s) = r.projection.as_ref().and_then(|p| p.select.as_ref()) {
        return Ok(s.struct_items.len());
    }
    match r.base_schema.as_ref().and_then(|s| s.r#struct.as_ref()) {
        Some(s) => Ok(s.types.len()),
        None => err("read without a schema"),
    }
}

/// Renumber the input columns an expression refers to.
fn remap(e: &mut Expression, map: &dyn Fn(usize) -> usize) -> Result<()> {
    let Some(rex) = e.rex_type.as_mut() else { return Ok(()) };
    match rex {
        RexType::Literal(_) => {}
        RexType::Selection(s) => match s.reference_type.as_mut() {
            Some(ReferenceType::DirectReference(ReferenceSegment {
                reference_type: Some(reference_segment::ReferenceType::StructField(f)),
            })) => f.field = map(f.field as usize) as i32,
            _ => return err("unsupported field reference in a join condition"),
        },
        RexType::ScalarFunction(f) => {
            for a in f.arguments.iter_mut() {
                if let Some(ArgType::Value(v)) = a.arg_type.as_mut() {
                    remap(v, map)?;
                }
            }
        }
        RexType::Cast(c) => {
            if let Some(i) = c.input.as_mut() {
                remap(i, map)?;
            }
        }
        RexType::SingularOrList(l) => {
            if let Some(v) = l.value.as_mut() {
                remap(v, map)?;
            }
            for o in l.options.iter_mut() {
                remap(o, map)?;
            }
        }
        RexType::IfThen(i) => {
            for c in i.ifs.iter_mut() {
                for x in [c.r#if.as_mut(), c.then.as_mut()].into_iter().flatten() {
                    remap(x, map)?;
                }
            }
            if let Some(x) = i.r#else.as_mut() {
                remap(x, map)?;
            }
        }
        _ => return err("unsupported expression in a join condition"),
    }
    Ok(())
}

fn field(i: usize) -> Expression {
    Expression {
        rex_type: Some(RexType::Selection(Box::new(FieldReference {
            reference_type: Some(ReferenceType::DirectReference(ReferenceSegment {
                reference_type: Some(reference_segment::ReferenceType::StructField(Box::new(
                    StructField { field: i as i32, child: None },
                ))),
            })),
            root_type: Some(field_reference::RootType::RootReference(
                field_reference::RootReference {},
            )),
        }))),
    }
}

/// `rel` with its output columns picked and ordered by `columns`.
fn select(rel: Rel, columns: &[usize]) -> Result<Rel> {
    let n = width(&rel)?;
    Ok(Rel {
        rel_type: Some(RelType::Project(Box::new(ProjectRel {
            common: Some(RelCommon {
                emit_kind: Some(EmitKind::Emit(Emit {
                    output_mapping: (0..columns.len()).map(|i| (n + i) as i32).collect(),
                })),
                ..Default::default()
            }),
            input: Some(Box::new(rel)),
            expressions: columns.iter().map(|c| field(*c)).collect(),
            advanced_extension: None,
        }))),
    })
}

/// Exchange the inputs of the join `rel`, keeping its output columns in order.
fn swap(rel: &mut Rel) -> Result<()> {
    let mut old = std::mem::take(rel);
    let (nl, nr, both) = match old.rel_type.as_mut() {
        Some(RelType::Join(j)) => {
            let nl = width(required(&j.left, "a join input")?)?;
            let nr = width(required(&j.right, "a join input")?)?;
            let map = |i: usize| if i < nl { i + nr } else { i - nl };
            for e in [j.expression.as_mut(), j.post_join_filter.as_mut()].into_iter().flatten() {
                remap(e, &map)?;
            }
            let (t, both) = match j.r#type() {
                JoinType::Inner => (JoinType::Inner, true),
                JoinType::Outer => (JoinType::Outer, true),
                JoinType::Left => (JoinType::Right, true),
                JoinType::Right => (JoinType::Left, true),
                JoinType::LeftSemi => (JoinType::RightSemi, false),
                JoinType::RightSemi => (JoinType::LeftSemi, false),
                JoinType::LeftAnti => (JoinType::RightAnti, false),
                JoinType::RightAnti => (JoinType::LeftAnti, false),
                JoinType::LeftMark => (JoinType::RightMark, false),
                JoinType::RightMark => (JoinType::LeftMark, false),
                t => return err(format!("cannot swap the inputs of a {t:?} join")),
            };
            j.set_type(t);
            std::mem::swap(&mut j.left, &mut j.right);
            if both && emit(&j.common).is_some() {
                return err("cannot swap a join that reorders its own output");
            }
            (nl, nr, both)
        }
        Some(RelType::Cross(c)) => {
            let nl = width(required(&c.left, "a join input")?)?;
            let nr = width(required(&c.right, "a join input")?)?;
            std::mem::swap(&mut c.left, &mut c.right);
            (nl, nr, true)
        }
        _ => return err("not a join"),
    };
    *rel = if both {
        let columns: Vec<usize> = (nr..nr + nl).chain(0..nr).collect();
        select(old, &columns)?
    } else {
        old
    };
    Ok(())
}

/// Move the filter of every read into a filter relation above it.
///
/// DataFusion's Substrait consumer (56.0) passes a read's filter to the scan
/// as a pruning hint and never applies it to the rows, so results are wrong.
/// The filter may use columns the read does not return, so the read returns all
/// of them and a projection above restores its output. DataFusion's optimizer
/// prunes the unused ones again.
pub fn filter_above_reads(rel: &mut Rel) -> Result<()> {
    let Some(t) = rel.rel_type.as_mut() else { return err("empty relation") };
    if let Some(i) = input_mut(t) {
        return filter_above_reads(i);
    }
    let (filter, columns) = match t {
        RelType::Read(r) => {
            let Some(filter) = r.filter.take() else { return Ok(()) };
            if emit(&r.common).is_some() {
                return err("read with both a filter and an output mapping");
            }
            let columns = r.projection.take().and_then(|p| p.select).map(|s| {
                s.struct_items.iter().map(|i| i.field as usize).collect::<Vec<_>>()
            });
            (filter, columns)
        }
        RelType::Join(j) => {
            for side in [&mut j.left, &mut j.right].into_iter().flatten() {
                filter_above_reads(side)?;
            }
            return Ok(());
        }
        RelType::Cross(c) => {
            for side in [&mut c.left, &mut c.right].into_iter().flatten() {
                filter_above_reads(side)?;
            }
            return Ok(());
        }
        _ => return err("unsupported relation in a replayed plan"),
    };
    let filtered = Rel {
        rel_type: Some(RelType::Filter(Box::new(FilterRel {
            common: None,
            input: Some(Box::new(std::mem::take(rel))),
            condition: Some(filter),
            advanced_extension: None,
        }))),
    };
    *rel = match columns {
        Some(c) => select(filtered, &c)?,
        None => filtered,
    };
    Ok(())
}

/// Swap the inputs of every join in the plan.
pub fn build_left(rel: &mut Rel) -> Result<()> {
    let Some(t) = rel.rel_type.as_mut() else { return err("empty relation") };
    if let Some(i) = input_mut(t) {
        return build_left(i);
    }
    let (left, right) = match t {
        RelType::Read(_) => return Ok(()),
        RelType::Join(j) => (&mut j.left, &mut j.right),
        RelType::Cross(c) => (&mut c.left, &mut c.right),
        _ => return err("unsupported relation in a replayed plan"),
    };
    for side in [left, right].into_iter().flatten() {
        build_left(side)?;
    }
    swap(rel)
}

/// The joins of a physical plan, with everything between them dropped.
#[derive(Debug)]
pub enum Joins {
    Leaf(String),
    Join { kind: DfJoinType, left: Box<Joins>, right: Box<Joins> },
    /// An aggregation (of any number of steps) over the rest.
    Aggregate(Box<Joins>),
}

impl Joins {
    pub fn of(plan: &Arc<dyn ExecutionPlan>) -> Result<Self> {
        let kind = if let Some(j) = plan.downcast_ref::<HashJoinExec>() {
            Some(*j.join_type())
        } else if let Some(j) = plan.downcast_ref::<NestedLoopJoinExec>() {
            Some(*j.join_type())
        } else if let Some(j) = plan.downcast_ref::<SortMergeJoinExec>() {
            Some(j.join_type())
        } else if plan.downcast_ref::<CrossJoinExec>().is_some() {
            Some(DfJoinType::Inner)
        } else {
            None
        };
        let children = plan.children();
        match (kind, children.as_slice()) {
            (Some(kind), [l, r]) => Ok(Joins::Join {
                kind,
                left: Box::new(Joins::of(l)?),
                right: Box::new(Joins::of(r)?),
            }),
            (None, [c]) => Ok(match Joins::of(c)? {
                below @ Joins::Aggregate(_) => below,
                below if plan.downcast_ref::<AggregateExec>().is_some() => {
                    Joins::Aggregate(Box::new(below))
                }
                below => below,
            }),
            (None, []) => {
                let text = displayable(plan.as_ref()).one_line().to_string();
                match table_name(&text) {
                    Some(t) => Ok(Joins::Leaf(t)),
                    None => err(format!("not a parquet scan: {text}")),
                }
            }
            _ => err(format!("unsupported physical operator {}", plan.name())),
        }
    }

    fn tables(&self) -> Vec<String> {
        match self {
            Joins::Leaf(t) => vec![t.clone()],
            Joins::Join { left, right, .. } => sorted(left.tables(), right.tables()),
            Joins::Aggregate(below) => below.tables(),
        }
    }

    fn is_aggregate(&self) -> bool {
        matches!(self, Joins::Aggregate(_))
    }

    fn below_aggregate(&self) -> &Joins {
        match self {
            Joins::Aggregate(below) => below,
            other => other,
        }
    }
}

fn sorted(mut a: Vec<String>, b: Vec<String>) -> Vec<String> {
    a.extend(b);
    a.sort();
    a
}

/// `lineitem` from any text that contains `.../lineitem.parquet`.
fn table_name(text: &str) -> Option<String> {
    let end = text.find(".parquet")?;
    let start = text[..end].rfind('/').map_or(0, |i| i + 1);
    Some(text[start..end].to_string())
}

fn tables(rel: &Rel) -> Result<Vec<String>> {
    let t = rel_type(rel)?;
    if let Some(i) = input(t) {
        return tables(i);
    }
    match t {
        RelType::Read(r) => {
            if let Some(ReadType::LocalFiles(f)) = r.read_type.as_ref() {
                if let Some(PathType::UriFile(p)) =
                    f.items.first().and_then(|i| i.path_type.as_ref())
                {
                    if let Some(t) = table_name(p) {
                        return Ok(vec![t]);
                    }
                }
            }
            err("read is not a parquet file")
        }
        RelType::Join(j) => Ok(sorted(
            tables(required(&j.left, "a join input")?)?,
            tables(required(&j.right, "a join input")?)?,
        )),
        RelType::Cross(c) => Ok(sorted(
            tables(required(&c.left, "a join input")?)?,
            tables(required(&c.right, "a join input")?)?,
        )),
        _ => err("unsupported relation in an exported plan"),
    }
}

/// Whether `rel` aggregates above its first join or read.
fn is_aggregate(rel: &Rel) -> Result<bool> {
    let t = rel_type(rel)?;
    match input(t) {
        Some(i) => Ok(matches!(t, RelType::Aggregate(_)) || is_aggregate(i)?),
        None => Ok(false),
    }
}

/// Order the inputs of every join in `rel` so that the side DataFusion's
/// physical plan builds on (its left) is on the right. Fails if the two plans
/// do not contain the same joins.
pub fn apply_physical_sides(rel: &mut Rel, physical: &Joins) -> Result<()> {
    let physical = physical.below_aggregate();
    let Some(t) = rel.rel_type.as_mut() else { return err("empty relation") };
    if let Some(i) = input_mut(t) {
        return apply_physical_sides(i, physical);
    }
    let (left, right, one_sided) = match t {
        RelType::Read(_) => {
            return match physical {
                Joins::Leaf(_) => Ok(()),
                _ => err("physical plan has a join the logical plan lacks"),
            }
        }
        RelType::Join(j) => {
            let one_sided = !matches!(j.r#type(), JoinType::Inner | JoinType::Outer);
            let same_type = format!("{:?}", j.r#type()) == match physical {
                Joins::Join { kind, .. } => format!("{kind:?}"),
                _ => String::new(),
            };
            (&mut j.left, &mut j.right, one_sided.then_some(same_type))
        }
        RelType::Cross(c) => (&mut c.left, &mut c.right, None),
        _ => return err("unsupported relation in an exported plan"),
    };
    let Joins::Join { left: build, right: probe, .. } = physical else {
        return err("logical plan has a join the physical plan lacks");
    };
    let (Some(left), Some(right)) = (left.as_mut(), right.as_mut()) else {
        return err("plan is missing a join input");
    };
    let (l, r) = (tables(left)?, tables(right)?);
    let (b, p) = (build.tables(), probe.tables());
    let straight = l == b && r == p;
    let crossed = l == p && r == b;
    // When both sides read the same tables, the join type tells them apart, or
    // that only one of them is aggregated.
    let one_sided = one_sided.or_else(|| {
        let (l, r) = (is_aggregate(left).ok()?, is_aggregate(right).ok()?);
        (l != r && build.is_aggregate() != probe.is_aggregate())
            .then(|| l == build.is_aggregate())
    });
    let build_is_left = match (straight, crossed, one_sided) {
        (true, true, Some(same)) => same,
        (true, true, None) => {
            return err(format!("cannot tell the inputs of a self-join apart: {l:?}"))
        }
        (true, false, _) => true,
        (false, true, _) => false,
        (false, false, _) => {
            return err(format!("joins differ: logical {l:?} x {r:?}, physical {b:?} x {p:?}"))
        }
    };
    if build_is_left {
        apply_physical_sides(left, build)?;
        apply_physical_sides(right, probe)?;
        swap(rel)
    } else {
        apply_physical_sides(left, probe)?;
        apply_physical_sides(right, build)
    }
}
