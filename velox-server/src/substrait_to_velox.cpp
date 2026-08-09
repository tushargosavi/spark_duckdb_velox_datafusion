#include "substrait_to_velox.hpp"

#include <algorithm>
#include <filesystem>
#include <functional>
#include <limits>
#include <stdexcept>

#include "velox_init.hpp"

#include "velox/connectors/hive/HiveConnector.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/connectors/hive/TableHandle.h"
#include "velox/dwio/common/Options.h"
#include "velox/exec/AggregateFunctionRegistry.h"
#include "velox/functions/FunctionRegistry.h"

namespace offload {

using namespace facebook::velox;

std::string SubstraitToVelox::FreshName() {
  return "c" + std::to_string(nameCounter_++);
}

std::string SubstraitToVelox::NextPlanNodeId() {
  return std::to_string(planNodeCounter_++);
}

void SubstraitToVelox::LoadFunctions(const substrait::Plan& plan) {
  fnByAnchor_.clear();
  // substrait "gte:date_date" -> "gte"; then map to Velox/Presto name.
  static const std::unordered_map<std::string, std::string> kMap = {
      {"add", "plus"},       {"subtract", "minus"}, {"multiply", "multiply"},
      {"divide", "divide"},  {"modulus", "mod"},    {"equal", "eq"},
      {"not_equal", "neq"},  {"gt", "gt"},          {"gte", "gte"},
      {"lt", "lt"},          {"lte", "lte"},        {"and", "and"},
      {"or", "or"},          {"not", "not"},        {"is_null", "is_null"},
      {"is_not_null", "__is_not_null"},  // lowered to not(is_null(x))
      {"sum", "sum"},        {"count", "count"},    {"avg", "avg"},
      {"min", "min"},        {"max", "max"},
  };
  for (const auto& ext : plan.extensions()) {
    if (!ext.has_extension_function()) continue;
    const auto& ef = ext.extension_function();
    std::string name = ef.name().substr(0, ef.name().find(':'));
    auto it = kMap.find(name);
    fnByAnchor_[ef.function_anchor()] =
        (it != kMap.end()) ? it->second : ("__unknown__" + name);
  }
}

std::string SubstraitToVelox::VeloxFunctionName(uint32_t anchor) {
  auto it = fnByAnchor_.find(anchor);
  if (it == fnByAnchor_.end()) {
    throw std::runtime_error(
        "substrait function anchor not declared in plan: " +
        std::to_string(anchor));
  }
  if (it->second.rfind("__unknown__", 0) == 0) {
    throw std::runtime_error(
        "unsupported substrait function: " + it->second.substr(11));
  }
  return it->second;
}

TypePtr SubstraitToVelox::TranslateType(const substrait::Type& t) {
  switch (t.kind_case()) {
    case substrait::Type::kBool: return BOOLEAN();
    case substrait::Type::kI8: return TINYINT();
    case substrait::Type::kI16: return SMALLINT();
    case substrait::Type::kI32: return INTEGER();
    case substrait::Type::kI64: return BIGINT();
    case substrait::Type::kFp32: return REAL();
    case substrait::Type::kFp64: return DOUBLE();
    case substrait::Type::kString: return VARCHAR();
    case substrait::Type::kVarchar: return VARCHAR();
    case substrait::Type::kFixedChar: return VARCHAR();
    case substrait::Type::kBinary: return VARBINARY();
    case substrait::Type::kDate: return DATE();
    case substrait::Type::kTimestamp: return TIMESTAMP();
    case substrait::Type::kDecimal:
      return DECIMAL(t.decimal().precision(), t.decimal().scale());
    default:
      throw std::runtime_error(
          "unsupported substrait type kind: " + std::to_string(t.kind_case()));
  }
}

namespace {

core::TypedExprPtr makeLiteral(
    const substrait::Expression::Literal& lit,
    const std::function<TypePtr(const substrait::Type&)>& typeFn) {
  switch (lit.literal_type_case()) {
    case substrait::Expression::Literal::kBoolean:
      return std::make_shared<core::ConstantTypedExpr>(
          BOOLEAN(), variant(lit.boolean()));
    case substrait::Expression::Literal::kI8:
      return std::make_shared<core::ConstantTypedExpr>(
          TINYINT(), variant(static_cast<int8_t>(lit.i8())));
    case substrait::Expression::Literal::kI16:
      return std::make_shared<core::ConstantTypedExpr>(
          SMALLINT(), variant(static_cast<int16_t>(lit.i16())));
    case substrait::Expression::Literal::kI32:
      return std::make_shared<core::ConstantTypedExpr>(
          INTEGER(), variant(lit.i32()));
    case substrait::Expression::Literal::kI64:
      return std::make_shared<core::ConstantTypedExpr>(
          BIGINT(), variant(lit.i64()));
    case substrait::Expression::Literal::kFp32:
      return std::make_shared<core::ConstantTypedExpr>(
          REAL(), variant(lit.fp32()));
    case substrait::Expression::Literal::kFp64:
      return std::make_shared<core::ConstantTypedExpr>(
          DOUBLE(), variant(lit.fp64()));
    case substrait::Expression::Literal::kString:
      return std::make_shared<core::ConstantTypedExpr>(
          VARCHAR(), variant(lit.string()));
    case substrait::Expression::Literal::kFixedChar:
      return std::make_shared<core::ConstantTypedExpr>(
          VARCHAR(), variant(lit.fixed_char()));
    case substrait::Expression::Literal::kDate:
      return std::make_shared<core::ConstantTypedExpr>(
          DATE(), variant(lit.date()));
    case substrait::Expression::Literal::kDecimal: {
      const auto& d = lit.decimal();
      // 16-byte little-endian two's-complement unscaled value.
      const auto& v = d.value();
      __int128 val = 0;
      for (int i = 15; i >= 0; --i) {
        val = (val << 8) |
              static_cast<unsigned char>(i < static_cast<int>(v.size()) ? v[i] : 0);
      }
      auto type = DECIMAL(d.precision(), d.scale());
      if (d.precision() <= 18) {
        return std::make_shared<core::ConstantTypedExpr>(
            type, variant(static_cast<int64_t>(val)));
      }
      return std::make_shared<core::ConstantTypedExpr>(
          type, variant(static_cast<int128_t>(val)));
    }
    case substrait::Expression::Literal::kNull: {
      auto type = typeFn(lit.null());
      return std::make_shared<core::ConstantTypedExpr>(
          type, Variant::null(type->kind()));
    }
    default:
      throw std::runtime_error(
          "unsupported substrait literal kind: " +
          std::to_string(lit.literal_type_case()));
  }
}

std::string stripFileScheme(const std::string& uri) {
  const std::string p = "file://";
  return uri.rfind(p, 0) == 0 ? uri.substr(p.size()) : uri;
}

}  // namespace

core::TypedExprPtr SubstraitToVelox::TranslateExpr(
    const substrait::Expression& e, const RowTypePtr& input) {
  switch (e.rex_type_case()) {
    case substrait::Expression::kSelection: {
      const auto& sel = e.selection();
      if (!sel.has_direct_reference() ||
          !sel.direct_reference().has_struct_field()) {
        throw std::runtime_error("unsupported field reference shape");
      }
      int idx = sel.direct_reference().struct_field().field();
      if (idx < 0 || idx >= static_cast<int>(input->size())) {
        throw std::runtime_error(
            "field index out of range: " + std::to_string(idx));
      }
      return std::make_shared<core::FieldAccessTypedExpr>(
          input->childAt(idx), input->nameOf(idx));
    }
    case substrait::Expression::kLiteral:
      return makeLiteral(e.literal(), [this](const substrait::Type& t) {
        return TranslateType(t);
      });
    case substrait::Expression::kScalarFunction: {
      const auto& sf = e.scalar_function();
      auto name = VeloxFunctionName(sf.function_reference());
      std::vector<core::TypedExprPtr> args;
      for (const auto& a : sf.arguments()) {
        if (!a.has_value()) {
          throw std::runtime_error("non-value function argument unsupported");
        }
        args.push_back(TranslateExpr(a.value(), input));
      }
      if (name == "__is_not_null") {
        auto isNull = std::make_shared<core::CallTypedExpr>(
            BOOLEAN(), std::vector<core::TypedExprPtr>{args.at(0)}, "is_null");
        return std::make_shared<core::CallTypedExpr>(
            BOOLEAN(), std::vector<core::TypedExprPtr>{isNull}, "not");
      }
      // Velox validates a call's declared type against its own inference
      // (e.g. decimal multiply: Spark says DECIMAL(30,4), Velox DECIMAL(31,4)),
      // so resolve through Velox's registry; the substrait-declared type is
      // only a fallback for anything the resolver can't see.
      std::vector<TypePtr> argTypes;
      for (const auto& a : args) {
        argTypes.push_back(a->type());
      }
      TypePtr outType = resolveFunctionOrCallableSpecialForm(name, argTypes);
      if (!outType) {
        outType = TranslateType(sf.output_type());
      }
      return std::make_shared<core::CallTypedExpr>(
          std::move(outType), std::move(args), std::move(name));
    }
    case substrait::Expression::kCast:
      return std::make_shared<core::CastTypedExpr>(
          TranslateType(e.cast().type()),
          TranslateExpr(e.cast().input(), input),
          false /*isTryCast*/);
    case substrait::Expression::kIfThen: {
      const auto& it = e.if_then();
      // Lower to nested if(cond, then, else).
      core::TypedExprPtr elseExpr =
          it.has_else_() ? TranslateExpr(it.else_(), input) : nullptr;
      for (int i = it.ifs_size() - 1; i >= 0; --i) {
        auto cond = TranslateExpr(it.ifs(i).if_(), input);
        auto then = TranslateExpr(it.ifs(i).then(), input);
        if (!elseExpr) {
          elseExpr = std::make_shared<core::ConstantTypedExpr>(
              then->type(), Variant::null(then->type()->kind()));
        }
        elseExpr = std::make_shared<core::CallTypedExpr>(
            then->type(),
            std::vector<core::TypedExprPtr>{cond, then, elseExpr}, "if");
      }
      return elseExpr;
    }
    default:
      throw std::runtime_error(
          "unsupported substrait expression kind: " +
          std::to_string(e.rex_type_case()));
  }
}

core::PlanNodePtr SubstraitToVelox::TranslateRead(const substrait::ReadRel& r) {
  const auto& schema = r.base_schema();
  std::vector<std::string> names(schema.names().begin(), schema.names().end());
  std::vector<TypePtr> types;
  for (const auto& t : schema.struct_().types()) {
    types.push_back(TranslateType(t));
  }
  if (names.size() != types.size()) {
    throw std::runtime_error("ReadRel schema names/types size mismatch");
  }
  auto rowType = ROW(std::move(names), std::move(types));

  if (!r.has_local_files()) {
    throw std::runtime_error("only LocalFiles reads are supported");
  }
  if (r.has_projection()) {
    throw std::runtime_error("ReadRel projection masks not supported yet");
  }
  std::vector<std::string> paths;
  for (const auto& item : r.local_files().items()) {
    std::string uri = !item.uri_file().empty()     ? item.uri_file()
                      : !item.uri_path().empty()   ? item.uri_path()
                      : !item.uri_folder().empty() ? item.uri_folder()
                                                   : "";
    if (uri.empty()) {
      throw std::runtime_error(
          "LocalFiles item without uri_file/uri_path/uri_folder");
    }
    std::string path = stripFileScheme(uri);
    if (std::filesystem::is_directory(path)) {
      for (const auto& entry : std::filesystem::directory_iterator(path)) {
        if (entry.path().extension() == ".parquet") {
          paths.push_back(entry.path().string());
        }
      }
    } else {
      paths.push_back(path);
    }
  }
  std::sort(paths.begin(), paths.end());
  paths.erase(std::unique(paths.begin(), paths.end()), paths.end());
  if (paths.empty()) {
    throw std::runtime_error("ReadRel resolved to zero parquet files");
  }

  using namespace facebook::velox::connector::hive;
  auto scanId = NextPlanNodeId();
  auto tableHandle = std::make_shared<HiveTableHandle>(
      kHiveConnectorId, "substrait_scan_" + scanId, common::SubfieldFilters{},
      /*remainingFilter=*/nullptr, rowType);
  connector::ColumnHandleMap assignments;
  for (uint32_t i = 0; i < rowType->size(); ++i) {
    assignments[rowType->nameOf(i)] = std::make_shared<HiveColumnHandle>(
        rowType->nameOf(i), HiveColumnHandle::ColumnType::kRegular,
        rowType->childAt(i), rowType->childAt(i));
  }
  auto scan = std::make_shared<core::TableScanNode>(
      scanId, rowType, tableHandle, assignments);

  ScanSplits ss;
  ss.scanNodeId = scanId;
  for (const auto& p : paths) {
    ss.splits.push_back(std::make_shared<HiveConnectorSplit>(
        kHiveConnectorId, p, dwio::common::FileFormat::PARQUET));
  }
  scans_.push_back(std::move(ss));

  core::PlanNodePtr node = scan;
  // Semantic ReadRel filter (rare from Spark, but must apply if present).
  if (r.has_filter()) {
    node = std::make_shared<core::FilterNode>(
        NextPlanNodeId(), TranslateExpr(r.filter(), node->outputType()), node);
  }
  return ApplyEmit(r.common(), node);
}

core::PlanNodePtr SubstraitToVelox::ApplyEmit(
    const substrait::RelCommon& common, const core::PlanNodePtr& full) {
  if (!common.has_emit()) return full;  // "direct": all columns.
  auto inType = full->outputType();
  std::vector<std::string> names;
  std::vector<core::TypedExprPtr> exprs;
  for (int idx : common.emit().output_mapping()) {
    if (idx < 0 || idx >= static_cast<int>(inType->size())) {
      throw std::runtime_error("emit index out of range: " + std::to_string(idx));
    }
    exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
        inType->childAt(idx), inType->nameOf(idx)));
    names.push_back(FreshName());
  }
  return std::make_shared<core::ProjectNode>(
      NextPlanNodeId(), std::move(names), std::move(exprs), full);
}

core::PlanNodePtr SubstraitToVelox::TranslateAggregate(
    const substrait::AggregateRel& agg) {
  auto input = TranslateRel(agg.input());
  auto inType = input->outputType();
  if (agg.groupings_size() > 1) {
    throw std::runtime_error("GROUPING SETS not supported");
  }

  // Collect grouping expressions. Newer producers put them at rel level with
  // index references inside groupings[0]; older ones inline them.
  std::vector<core::TypedExprPtr> keyExprs;
  if (agg.groupings_size() == 1) {
    const auto& g = agg.groupings(0);
    if (g.expression_references_size() > 0) {
      for (int ref : g.expression_references()) {
        keyExprs.push_back(TranslateExpr(agg.grouping_expressions(ref), inType));
      }
    } else {
      for (const auto& e : g.grouping_expressions()) {
        keyExprs.push_back(TranslateExpr(e, inType));
      }
    }
  }

  // Pre-project [key0..keyK, arg0..argM] as fresh columns so grouping keys and
  // aggregate args are plain field refs.
  std::vector<std::string> preNames;
  std::vector<core::TypedExprPtr> preExprs;
  for (auto& k : keyExprs) {
    preExprs.push_back(k);
    preNames.push_back(FreshName());
  }
  struct MeasureInfo {
    std::string veloxName;
    std::vector<int> argCols;  // indices into pre-project output
    std::vector<TypePtr> rawInputTypes;
    TypePtr substraitOutType;
  };
  std::vector<MeasureInfo> measures;
  for (const auto& m : agg.measures()) {
    if (m.has_filter()) {
      throw std::runtime_error("aggregate measure filters not supported yet");
    }
    const auto& fn = m.measure();
    MeasureInfo info;
    info.veloxName = VeloxFunctionName(fn.function_reference());
    info.substraitOutType = TranslateType(fn.output_type());
    for (const auto& a : fn.arguments()) {
      auto e = TranslateExpr(a.value(), inType);
      info.rawInputTypes.push_back(e->type());
      info.argCols.push_back(static_cast<int>(preExprs.size()));
      preExprs.push_back(e);
      preNames.push_back(FreshName());
    }
    measures.push_back(std::move(info));
  }
  auto pre = std::make_shared<core::ProjectNode>(
      NextPlanNodeId(), std::move(preNames), std::move(preExprs), input);
  auto preType = pre->outputType();

  std::vector<core::FieldAccessTypedExprPtr> keys;
  for (size_t i = 0; i < keyExprs.size(); ++i) {
    keys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
        preType->childAt(i), preType->nameOf(i)));
  }
  std::vector<std::string> aggNames;
  std::vector<core::AggregationNode::Aggregate> aggs;
  for (auto& m : measures) {
    std::vector<core::TypedExprPtr> args;
    for (int c : m.argCols) {
      args.push_back(std::make_shared<core::FieldAccessTypedExpr>(
          preType->childAt(c), preType->nameOf(c)));
    }
    // Resolve Velox's actual result type for this aggregate signature; fall
    // back to the substrait-declared type if resolution is unavailable.
    TypePtr resultType;
    try {
      resultType = exec::resolveResultType(m.veloxName, m.rawInputTypes);
    } catch (const std::exception&) {
      resultType = m.substraitOutType;
    }
    core::AggregationNode::Aggregate a;
    a.call = std::make_shared<core::CallTypedExpr>(
        resultType, std::move(args), m.veloxName);
    a.rawInputTypes = m.rawInputTypes;
    aggs.push_back(std::move(a));
    aggNames.push_back(FreshName());
  }
  core::PlanNodePtr node = std::make_shared<core::AggregationNode>(
      NextPlanNodeId(), core::AggregationNode::Step::kSingle, keys,
      std::vector<core::FieldAccessTypedExprPtr>{}, aggNames, aggs,
      /*ignoreNullKeys=*/false, /*noGroupsSpanBatches=*/false, pre);

  // Cast aggregate outputs to the substrait-declared types where they differ
  // (e.g. decimal sum/avg widening), so the wire schema matches Spark's.
  auto outType = node->outputType();
  bool needsCast = false;
  std::vector<std::string> postNames;
  std::vector<core::TypedExprPtr> postExprs;
  for (uint32_t i = 0; i < outType->size(); ++i) {
    auto fa = std::make_shared<core::FieldAccessTypedExpr>(
        outType->childAt(i), outType->nameOf(i));
    core::TypedExprPtr e = fa;
    if (i >= keys.size()) {
      const auto& want = measures[i - keys.size()].substraitOutType;
      if (!want->equivalent(*outType->childAt(i))) {
        e = std::make_shared<core::CastTypedExpr>(want, fa, false);
        needsCast = true;
      }
    }
    postExprs.push_back(e);
    postNames.push_back(FreshName());
  }
  if (needsCast) {
    node = std::make_shared<core::ProjectNode>(
        NextPlanNodeId(), std::move(postNames), std::move(postExprs), node);
  }
  return ApplyEmit(agg.common(), node);
}

core::PlanNodePtr SubstraitToVelox::TranslateJoin(const substrait::JoinRel& j) {
  auto left = TranslateRel(j.left());
  auto right = TranslateRel(j.right());

  // Velox requires globally unique column names across both join sides.
  {
    auto lType = left->outputType();
    auto rType = right->outputType();
    bool collision = false;
    for (uint32_t i = 0; i < rType->size(); ++i) {
      if (lType->containsChild(rType->nameOf(i))) {
        collision = true;
        break;
      }
    }
    if (collision) {
      std::vector<std::string> names;
      std::vector<core::TypedExprPtr> exprs;
      for (uint32_t i = 0; i < rType->size(); ++i) {
        exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
            rType->childAt(i), rType->nameOf(i)));
        names.push_back(FreshName());
      }
      right = std::make_shared<core::ProjectNode>(
          NextPlanNodeId(), std::move(names), std::move(exprs), right);
    }
  }

  auto lType = left->outputType();
  auto rType = right->outputType();
  // Combined type for translating the join expression (substrait indices span
  // left fields then right fields).
  std::vector<std::string> allNames;
  std::vector<TypePtr> allTypes;
  for (uint32_t i = 0; i < lType->size(); ++i) {
    allNames.push_back(lType->nameOf(i));
    allTypes.push_back(lType->childAt(i));
  }
  for (uint32_t i = 0; i < rType->size(); ++i) {
    allNames.push_back(rType->nameOf(i));
    allTypes.push_back(rType->childAt(i));
  }
  auto combined = ROW(std::move(allNames), std::move(allTypes));

  // Split the condition into equi-key pairs and a residual filter.
  std::vector<core::FieldAccessTypedExprPtr> leftKeys, rightKeys;
  std::vector<core::TypedExprPtr> residual;
  std::function<void(const substrait::Expression&)> splitConjuncts =
      [&](const substrait::Expression& e) {
        if (e.has_scalar_function()) {
          const auto& sf = e.scalar_function();
          auto name = VeloxFunctionName(sf.function_reference());
          if (name == "and") {
            for (const auto& a : sf.arguments()) {
              splitConjuncts(a.value());
            }
            return;
          }
          if (name == "eq" && sf.arguments_size() == 2 &&
              sf.arguments(0).value().has_selection() &&
              sf.arguments(1).value().has_selection()) {
            int f0 = sf.arguments(0).value().selection()
                         .direct_reference().struct_field().field();
            int f1 = sf.arguments(1).value().selection()
                         .direct_reference().struct_field().field();
            int nLeft = static_cast<int>(lType->size());
            if ((f0 < nLeft) != (f1 < nLeft)) {  // one field from each side
              int lf = f0 < nLeft ? f0 : f1;
              int rf = (f0 < nLeft ? f1 : f0) - nLeft;
              leftKeys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
                  lType->childAt(lf), lType->nameOf(lf)));
              rightKeys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
                  rType->childAt(rf), rType->nameOf(rf)));
              return;
            }
          }
        }
        residual.push_back(TranslateExpr(e, combined));
      };
  if (j.has_expression()) {
    splitConjuncts(j.expression());
  }
  if (j.has_post_join_filter()) {
    residual.push_back(TranslateExpr(j.post_join_filter(), combined));
  }
  if (leftKeys.empty()) {
    throw std::runtime_error("join without equi-keys not supported yet");
  }
  core::TypedExprPtr filter = nullptr;
  for (auto& rexpr : residual) {
    filter = filter ? std::make_shared<core::CallTypedExpr>(
                          BOOLEAN(),
                          std::vector<core::TypedExprPtr>{filter, rexpr}, "and")
                    : rexpr;
  }

  core::JoinType joinType;
  switch (j.type()) {
    case substrait::JoinRel::JOIN_TYPE_INNER:
      joinType = core::JoinType::kInner;
      break;
    case substrait::JoinRel::JOIN_TYPE_LEFT:
      joinType = core::JoinType::kLeft;
      break;
    case substrait::JoinRel::JOIN_TYPE_RIGHT:
      joinType = core::JoinType::kRight;
      break;
    case substrait::JoinRel::JOIN_TYPE_OUTER:
      joinType = core::JoinType::kFull;
      break;
    default:
      throw std::runtime_error(
          "unsupported join type: " + std::to_string(j.type()));
  }
  auto node = std::make_shared<core::HashJoinNode>(
      NextPlanNodeId(), joinType, /*nullAware=*/false, leftKeys, rightKeys,
      filter, left, right, combined);
  return ApplyEmit(j.common(), node);
}

core::PlanNodePtr SubstraitToVelox::TranslateRel(const substrait::Rel& r) {
  switch (r.rel_type_case()) {
    case substrait::Rel::kRead:
      return TranslateRead(r.read());
    case substrait::Rel::kFilter: {
      auto input = TranslateRel(r.filter().input());
      core::PlanNodePtr node = std::make_shared<core::FilterNode>(
          NextPlanNodeId(),
          TranslateExpr(r.filter().condition(), input->outputType()), input);
      return ApplyEmit(r.filter().common(), node);
    }
    case substrait::Rel::kProject: {
      auto input = TranslateRel(r.project().input());
      auto inType = input->outputType();
      // Substrait project output = input columns ++ expressions.
      std::vector<std::string> names;
      std::vector<core::TypedExprPtr> exprs;
      for (uint32_t i = 0; i < inType->size(); ++i) {
        exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
            inType->childAt(i), inType->nameOf(i)));
        names.push_back(inType->nameOf(i));
      }
      for (const auto& e : r.project().expressions()) {
        exprs.push_back(TranslateExpr(e, inType));
        names.push_back(FreshName());
      }
      core::PlanNodePtr node = std::make_shared<core::ProjectNode>(
          NextPlanNodeId(), std::move(names), std::move(exprs), input);
      return ApplyEmit(r.project().common(), node);
    }
    case substrait::Rel::kAggregate:
      return TranslateAggregate(r.aggregate());
    case substrait::Rel::kJoin:
      return TranslateJoin(r.join());
    case substrait::Rel::kSort: {
      const auto& s = r.sort();
      auto input = TranslateRel(s.input());
      auto inType = input->outputType();
      std::vector<core::FieldAccessTypedExprPtr> keys;
      std::vector<core::SortOrder> orders;
      for (const auto& sf : s.sorts()) {
        auto e = TranslateExpr(sf.expr(), inType);
        auto fa = std::dynamic_pointer_cast<const core::FieldAccessTypedExpr>(e);
        if (!fa) {
          throw std::runtime_error("sort key must be a field reference");
        }
        keys.push_back(fa);
        switch (sf.direction()) {
          case substrait::SortField::SORT_DIRECTION_ASC_NULLS_FIRST:
            orders.push_back(core::SortOrder(true, true));
            break;
          case substrait::SortField::SORT_DIRECTION_ASC_NULLS_LAST:
            orders.push_back(core::SortOrder(true, false));
            break;
          case substrait::SortField::SORT_DIRECTION_DESC_NULLS_FIRST:
            orders.push_back(core::SortOrder(false, true));
            break;
          case substrait::SortField::SORT_DIRECTION_DESC_NULLS_LAST:
            orders.push_back(core::SortOrder(false, false));
            break;
          default:
            throw std::runtime_error("unsupported sort direction");
        }
      }
      core::PlanNodePtr node = std::make_shared<core::OrderByNode>(
          NextPlanNodeId(), keys, orders, /*isPartial=*/false, input);
      return ApplyEmit(s.common(), node);
    }
    case substrait::Rel::kFetch: {
      const auto& f = r.fetch();
      auto input = TranslateRel(f.input());
      int64_t count = f.count() < 0 ? std::numeric_limits<int64_t>::max()
                                    : f.count();
      core::PlanNodePtr node = std::make_shared<core::LimitNode>(
          NextPlanNodeId(), f.offset(), count, /*isPartial=*/false, input);
      return ApplyEmit(f.common(), node);
    }
    default:
      throw std::runtime_error(
          "unsupported substrait relation kind: " +
          std::to_string(r.rel_type_case()));
  }
}

TranslateResult SubstraitToVelox::Translate(const substrait::Plan& plan) {
  if (plan.relations_size() != 1 || !plan.relations(0).has_root()) {
    throw std::runtime_error("expected exactly one root relation");
  }
  LoadFunctions(plan);
  scans_.clear();
  const auto& root = plan.relations(0).root();
  auto node = TranslateRel(root.input());

  // Rename outputs to RelRoot.names.
  if (root.names_size() > 0) {
    auto inType = node->outputType();
    if (static_cast<int>(inType->size()) != root.names_size()) {
      throw std::runtime_error("RelRoot names arity mismatch");
    }
    std::vector<std::string> names(root.names().begin(), root.names().end());
    std::vector<core::TypedExprPtr> exprs;
    for (uint32_t i = 0; i < inType->size(); ++i) {
      exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
          inType->childAt(i), inType->nameOf(i)));
    }
    node = std::make_shared<core::ProjectNode>(
        NextPlanNodeId(), std::move(names), std::move(exprs), node);
  }
  return TranslateResult{node, scans_};
}

}  // namespace offload
