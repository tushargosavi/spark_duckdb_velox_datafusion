//! Rewrite substrait-spark `extract` calls into DataFusion-consumable
//! `date_part` calls.
//!
//! substrait-spark encodes `EXTRACT(YEAR FROM x)` as a scalar function
//! `extract:...` whose first argument is an *enum* (`"YEAR"`). DataFusion 54's
//! consumer rejects any enum function argument ("Function argument non-Value
//! type not supported") and has no `extract` name mapping. DataFusion's own
//! `date_part('YEAR', x)` UDF computes the same thing, so this pass:
//!
//! 1. renames every `extract:*` extension-function declaration to
//!    `date_part:*` (the consumer resolves the name before the first `:`
//!    against its function registry), and
//! 2. replaces each enum argument of those calls with a literal string
//!    argument carrying the enum's value.

use std::collections::HashSet;

use datafusion_substrait::substrait::proto::expression::literal::LiteralType;
use datafusion_substrait::substrait::proto::expression::{Literal, RexType, ScalarFunction};
use datafusion_substrait::substrait::proto::extensions::simple_extension_declaration::MappingType;
use datafusion_substrait::substrait::proto::function_argument::ArgType;
use datafusion_substrait::substrait::proto::plan_rel::RelType as PlanRelType;
use datafusion_substrait::substrait::proto::rel::RelType;
use datafusion_substrait::substrait::proto::{Expression, FunctionArgument, Plan, Rel};

/// Rewrite all `extract` calls in `plan` to `date_part` calls. No-op when the
/// plan declares no `extract` function.
pub fn rewrite_extract_to_date_part(plan: &mut Plan) {
    let mut anchors: HashSet<u32> = HashSet::new();
    for ext in plan.extensions.iter_mut() {
        if let Some(MappingType::ExtensionFunction(f)) = ext.mapping_type.as_mut() {
            let base = f.name.split(':').next().unwrap_or("");
            if base == "extract" {
                anchors.insert(f.function_anchor);
                f.name = match f.name.split_once(':') {
                    Some((_, sig)) => format!("date_part:{sig}"),
                    None => "date_part".to_string(),
                };
            }
        }
    }
    if anchors.is_empty() {
        return;
    }
    for plan_rel in plan.relations.iter_mut() {
        match plan_rel.rel_type.as_mut() {
            Some(PlanRelType::Root(root)) => {
                if let Some(input) = root.input.as_mut() {
                    walk_rel(input, &anchors);
                }
            }
            Some(PlanRelType::Rel(rel)) => walk_rel(rel, &anchors),
            None => {}
        }
    }
}

fn walk_rel(rel: &mut Rel, anchors: &HashSet<u32>) {
    let Some(rel_type) = rel.rel_type.as_mut() else {
        return;
    };
    match rel_type {
        RelType::Read(r) => {
            if let Some(f) = r.filter.as_mut() {
                walk_expr(f, anchors);
            }
            if let Some(f) = r.best_effort_filter.as_mut() {
                walk_expr(f, anchors);
            }
        }
        RelType::Filter(r) => {
            if let Some(c) = r.condition.as_mut() {
                walk_expr(c, anchors);
            }
            if let Some(input) = r.input.as_mut() {
                walk_rel(input, anchors);
            }
        }
        RelType::Project(r) => {
            for e in r.expressions.iter_mut() {
                walk_expr(e, anchors);
            }
            if let Some(input) = r.input.as_mut() {
                walk_rel(input, anchors);
            }
        }
        RelType::Aggregate(r) => {
            for e in r.grouping_expressions.iter_mut() {
                walk_expr(e, anchors);
            }
            for g in r.groupings.iter_mut() {
                for e in g.grouping_expressions.iter_mut() {
                    walk_expr(e, anchors);
                }
            }
            for m in r.measures.iter_mut() {
                if let Some(mf) = m.measure.as_mut() {
                    for a in mf.arguments.iter_mut() {
                        walk_arg(a, anchors);
                    }
                }
                if let Some(f) = m.filter.as_mut() {
                    walk_expr(f, anchors);
                }
            }
            if let Some(input) = r.input.as_mut() {
                walk_rel(input, anchors);
            }
        }
        RelType::Sort(r) => {
            for s in r.sorts.iter_mut() {
                if let Some(e) = s.expr.as_mut() {
                    walk_expr(e, anchors);
                }
            }
            if let Some(input) = r.input.as_mut() {
                walk_rel(input, anchors);
            }
        }
        RelType::Fetch(r) => {
            if let Some(input) = r.input.as_mut() {
                walk_rel(input, anchors);
            }
        }
        RelType::Join(r) => {
            if let Some(e) = r.expression.as_mut() {
                walk_expr(e, anchors);
            }
            if let Some(e) = r.post_join_filter.as_mut() {
                walk_expr(e, anchors);
            }
            if let Some(left) = r.left.as_mut() {
                walk_rel(left, anchors);
            }
            if let Some(right) = r.right.as_mut() {
                walk_rel(right, anchors);
            }
        }
        RelType::Cross(r) => {
            if let Some(left) = r.left.as_mut() {
                walk_rel(left, anchors);
            }
            if let Some(right) = r.right.as_mut() {
                walk_rel(right, anchors);
            }
        }
        // Rel kinds Spark's producer does not emit (or that carry no
        // expressions we translate): descend where inputs exist, else stop.
        _ => {}
    }
}

fn walk_arg(arg: &mut FunctionArgument, anchors: &HashSet<u32>) {
    if let Some(ArgType::Value(e)) = arg.arg_type.as_mut() {
        walk_expr(e, anchors);
    }
}

fn walk_expr(expr: &mut Expression, anchors: &HashSet<u32>) {
    let Some(rex) = expr.rex_type.as_mut() else {
        return;
    };
    match rex {
        RexType::ScalarFunction(f) => rewrite_scalar_fn(f, anchors),
        RexType::Cast(c) => {
            if let Some(input) = c.input.as_mut() {
                walk_expr(input, anchors);
            }
        }
        RexType::IfThen(it) => {
            for branch in it.ifs.iter_mut() {
                if let Some(c) = branch.r#if.as_mut() {
                    walk_expr(c, anchors);
                }
                if let Some(t) = branch.then.as_mut() {
                    walk_expr(t, anchors);
                }
            }
            if let Some(e) = it.r#else.as_mut() {
                walk_expr(e, anchors);
            }
        }
        RexType::SingularOrList(sol) => {
            if let Some(v) = sol.value.as_mut() {
                walk_expr(v, anchors);
            }
            for o in sol.options.iter_mut() {
                walk_expr(o, anchors);
            }
        }
        _ => {}
    }
}

fn rewrite_scalar_fn(f: &mut ScalarFunction, anchors: &HashSet<u32>) {
    if anchors.contains(&f.function_reference) {
        for arg in f.arguments.iter_mut() {
            if let Some(ArgType::Enum(component)) = arg.arg_type.as_ref() {
                let lit = Expression {
                    rex_type: Some(RexType::Literal(Literal {
                        nullable: false,
                        type_variation_reference: 0,
                        literal_type: Some(LiteralType::String(component.clone())),
                    })),
                };
                arg.arg_type = Some(ArgType::Value(lit));
            }
        }
    }
    for arg in f.arguments.iter_mut() {
        walk_arg(arg, anchors);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_substrait::substrait::proto::extensions::simple_extension_declaration::ExtensionFunction;
    use datafusion_substrait::substrait::proto::extensions::SimpleExtensionDeclaration;
    use datafusion_substrait::substrait::proto::{plan_rel, FilterRel, PlanRel};

    #[test]
    fn renames_extract_and_replaces_enum_arg() {
        let extract_call = Expression {
            rex_type: Some(RexType::ScalarFunction(ScalarFunction {
                function_reference: 7,
                arguments: vec![
                    FunctionArgument {
                        arg_type: Some(ArgType::Enum("YEAR".to_string())),
                    },
                    FunctionArgument {
                        arg_type: Some(ArgType::Value(Expression { rex_type: None })),
                    },
                ],
                ..Default::default()
            })),
        };
        let mut plan = Plan {
            extensions: vec![SimpleExtensionDeclaration {
                mapping_type: Some(MappingType::ExtensionFunction(ExtensionFunction {
                    extension_urn_reference: 0,
                    function_anchor: 7,
                    name: "extract:req_i64_date".to_string(),
                })),
            }],
            relations: vec![PlanRel {
                rel_type: Some(plan_rel::RelType::Rel(Rel {
                    rel_type: Some(RelType::Filter(Box::new(FilterRel {
                        condition: Some(Box::new(extract_call)),
                        ..Default::default()
                    }))),
                })),
            }],
            ..Default::default()
        };

        rewrite_extract_to_date_part(&mut plan);

        let Some(MappingType::ExtensionFunction(f)) =
            plan.extensions[0].mapping_type.as_ref()
        else {
            panic!("extension gone");
        };
        assert_eq!(f.name, "date_part:req_i64_date");

        let Some(plan_rel::RelType::Rel(rel)) = plan.relations[0].rel_type.as_ref() else {
            panic!("rel gone");
        };
        let Some(RelType::Filter(fr)) = rel.rel_type.as_ref() else {
            panic!("filter gone");
        };
        let Some(RexType::ScalarFunction(sf)) =
            fr.condition.as_ref().unwrap().rex_type.as_ref()
        else {
            panic!("call gone");
        };
        match sf.arguments[0].arg_type.as_ref() {
            Some(ArgType::Value(e)) => match e.rex_type.as_ref() {
                Some(RexType::Literal(l)) => {
                    assert_eq!(l.literal_type, Some(LiteralType::String("YEAR".into())));
                }
                other => panic!("expected literal, got {other:?}"),
            },
            other => panic!("expected value arg, got {other:?}"),
        }
    }
}
