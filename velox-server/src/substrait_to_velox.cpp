#include "substrait_to_velox.hpp"

#include <algorithm>
#include <filesystem>
#include <functional>
#include <limits>
#include <stdexcept>
#include <thread>

#include "velox_init.hpp"

#include "velox/connectors/hive/HiveConnector.h"
#include "velox/connectors/hive/HiveConnectorSplit.h"
#include "velox/connectors/hive/TableHandle.h"
#include "velox/dwio/common/Options.h"
#include "velox/exec/AggregateFunctionRegistry.h"
#include "velox/exec/HashPartitionFunction.h"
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
      {"like", "like"},      {"starts_with", "starts_with"},
      {"ends_with", "ends_with"},
      {"substring", "substr"},
      {"contains", "__contains"},   // lowered to gt(strpos(x, s), 0)
      {"extract", "__extract"},     // enum component; YEAR -> year(x)
      {"date_part", "__extract"},   // DataFusion: component is a string literal
      {"substr", "substr"},
      {"is_not_distinct_from", "__not_distinct"},  // not(distinct_from(a, b))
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
    case substrait::Expression::Literal::kVarChar:
      return std::make_shared<core::ConstantTypedExpr>(
          VARCHAR(), variant(lit.var_char().value()));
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

// FetchRel offset/count expression: only integer literals are supported.
int64_t FetchLiteral(const substrait::Expression& e, int64_t ifNull) {
  int64_t v = -1;
  switch (e.literal().literal_type_case()) {
    case substrait::Expression::Literal::kI32:
      v = e.literal().i32();
      break;
    case substrait::Expression::Literal::kI64:
      v = e.literal().i64();
      break;
    case substrait::Expression::Literal::kNull:
      return ifNull;
    default:
      throw std::runtime_error("fetch offset/count must be an integer literal");
  }
  if (v < 0) throw std::runtime_error("fetch offset/count must not be negative");
  return v;
}

std::string stripFileScheme(const std::string& uri) {
  const std::string p = "file://";
  return uri.rfind(p, 0) == 0 ? uri.substr(p.size()) : uri;
}

// Spark-style common type for two decimals: max integer digits + max scale,
// capped at 38. Used to unify comparison args and CASE branches, where the
// producer's coercions were lost by re-resolving types through Velox.
TypePtr commonDecimalType(const TypePtr& a, const TypePtr& b) {
  auto [p1, s1] = getDecimalPrecisionScale(*a);
  auto [p2, s2] = getDecimalPrecisionScale(*b);
  int s = std::max<int>(s1, s2);
  int ip = std::max<int>(p1 - s1, p2 - s2);
  int p = std::min(38, ip + s);
  return DECIMAL(p, s);
}

core::TypedExprPtr castTo(const core::TypedExprPtr& e, const TypePtr& t) {
  if (e->type()->equivalent(*t)) return e;
  return std::make_shared<core::CastTypedExpr>(t, e, false);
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
      std::vector<std::string> enumArgs;
      for (const auto& a : sf.arguments()) {
        if (name == "__extract" && enumArgs.empty() &&
            a.value().literal().has_string()) {
          enumArgs.push_back(a.value().literal().string());
          continue;
        }
        if (a.has_enum_()) {
          enumArgs.push_back(a.enum_());
          continue;
        }
        if (!a.has_value()) {
          throw std::runtime_error("non-value function argument unsupported");
        }
        args.push_back(TranslateExpr(a.value(), input));
      }
      if (name == "__contains") {
        auto strpos = std::make_shared<core::CallTypedExpr>(
            BIGINT(), std::vector<core::TypedExprPtr>{args.at(0), args.at(1)},
            "strpos");
        return std::make_shared<core::CallTypedExpr>(
            BOOLEAN(),
            std::vector<core::TypedExprPtr>{
                strpos,
                std::make_shared<core::ConstantTypedExpr>(
                    BIGINT(), variant(static_cast<int64_t>(0)))},
            "gt");
      }
      if (name == "__extract") {
        if (enumArgs.size() != 1 || args.size() != 1) {
          throw std::runtime_error("extract: expected one enum + one value arg");
        }
        std::transform(
            enumArgs[0].begin(), enumArgs[0].end(), enumArgs[0].begin(),
            [](unsigned char c) { return std::toupper(c); });
        if (enumArgs[0] != "YEAR") {
          throw std::runtime_error(
              "extract component not supported: " + enumArgs[0]);
        }
        auto yearType =
            resolveFunctionOrCallableSpecialForm("year", {args.at(0)->type()});
        if (!yearType) {
          throw std::runtime_error("velox has no year() for this input type");
        }
        auto year = std::make_shared<core::CallTypedExpr>(
            yearType, std::vector<core::TypedExprPtr>{args.at(0)}, "year");
        return sf.has_output_type()
            ? castTo(year, TranslateType(sf.output_type()))
            : core::TypedExprPtr(year);
      }
      if (name == "__not_distinct") {
        auto distinct = std::make_shared<core::CallTypedExpr>(
            BOOLEAN(), std::move(args), "distinct_from");
        return std::make_shared<core::CallTypedExpr>(
            BOOLEAN(), std::vector<core::TypedExprPtr>{distinct}, "not");
      }
      if (name == "__is_not_null") {
        auto isNull = std::make_shared<core::CallTypedExpr>(
            BOOLEAN(), std::vector<core::TypedExprPtr>{args.at(0)}, "is_null");
        return std::make_shared<core::CallTypedExpr>(
            BOOLEAN(), std::vector<core::TypedExprPtr>{isNull}, "not");
      }
      // Velox decimal comparisons require both sides to have identical
      // precision/scale; Spark compares mixed decimals directly. Unify.
      static const std::unordered_map<std::string, bool> kComparisons = {
          {"eq", true}, {"neq", true}, {"lt", true},
          {"lte", true}, {"gt", true}, {"gte", true}};
      if (kComparisons.count(name) && args.size() == 2 &&
          args[0]->type()->isDecimal() && args[1]->type()->isDecimal() &&
          !args[0]->type()->equivalent(*args[1]->type())) {
        auto common = commonDecimalType(args[0]->type(), args[1]->type());
        args[0] = castTo(args[0], common);
        args[1] = castTo(args[1], common);
      }
      // Velox divides decimals in the larger scale of the inputs: 0.0344, not
      // 0.034436. Widen the dividend when the plan declares a finer result.
      if (name == "divide" && args.size() == 2 && sf.has_output_type() &&
          args[0]->type()->isDecimal() && args[1]->type()->isDecimal()) {
        const auto want = TranslateType(sf.output_type());
        if (want->isDecimal()) {
          const int wantScale = getDecimalPrecisionScale(*want).second;
          auto [p0, s0] = getDecimalPrecisionScale(*args[0]->type());
          const int s1 = getDecimalPrecisionScale(*args[1]->type()).second;
          if (wantScale > std::max<int>(s0, s1)) {
            args[0] = castTo(
                args[0], DECIMAL(std::min(38, p0 + wantScale - s0), wantScale));
          }
        }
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
    case substrait::Expression::kSingularOrList: {
      const auto& sol = e.singular_or_list();
      auto value = TranslateExpr(sol.value(), input);
      if (sol.options_size() == 0) {
        throw std::runtime_error("IN-list with no options");
      }
      if (options_.nativeOperators) {
        std::vector<Variant> values;
        for (const auto& opt : sol.options()) {
          auto c = std::dynamic_pointer_cast<const core::ConstantTypedExpr>(
              TranslateExpr(opt, input));
          if (!c || c->hasValueVector() || c->value().isNull() ||
              !c->type()->equivalent(*value->type())) {
            break;
          }
          values.push_back(c->value());
        }
        if (values.size() == static_cast<size_t>(sol.options_size())) {
          auto list = std::make_shared<core::ConstantTypedExpr>(
              ARRAY(value->type()), Variant::array(std::move(values)));
          return std::make_shared<core::CallTypedExpr>(
              BOOLEAN(), std::vector<core::TypedExprPtr>{value, list}, "in");
        }
      }
      core::TypedExprPtr result = nullptr;
      for (const auto& opt : sol.options()) {
        auto eq = std::make_shared<core::CallTypedExpr>(
            BOOLEAN(),
            std::vector<core::TypedExprPtr>{value, TranslateExpr(opt, input)},
            "eq");
        result = result ? std::make_shared<core::CallTypedExpr>(
                              BOOLEAN(),
                              std::vector<core::TypedExprPtr>{result, eq}, "or")
                        : core::TypedExprPtr(eq);
      }
      return result;
    }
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
        // Branch types can drift after Velox re-resolution (e.g. decimal
        // precision); Velox requires identical then/else types.
        if (!then->type()->equivalent(*elseExpr->type())) {
          if (then->type()->isDecimal() && elseExpr->type()->isDecimal()) {
            auto common = commonDecimalType(then->type(), elseExpr->type());
            then = castTo(then, common);
            elseExpr = castTo(elseExpr, common);
          } else {
            throw std::runtime_error(
                "CASE branch type mismatch: " + then->type()->toString() +
                " vs " + elseExpr->type()->toString());
          }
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

core::PlanNodePtr SubstraitToVelox::TranslateRead(
    const substrait::ReadRel& r, const substrait::Expression* condition) {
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
  // Columns the read returns. The read's own filter refers to the full base
  // schema and may use columns that are not among them.
  auto outputType = rowType;
  if (r.has_projection()) {
    std::vector<std::string> outNames;
    std::vector<TypePtr> outTypes;
    for (const auto& item : r.projection().select().struct_items()) {
      if (item.has_child()) {
        throw std::runtime_error("nested ReadRel projections not supported");
      }
      if (item.field() < 0 ||
          item.field() >= static_cast<int>(rowType->size())) {
        throw std::runtime_error("ReadRel projection index out of range");
      }
      outNames.push_back(rowType->nameOf(item.field()));
      outTypes.push_back(rowType->childAt(item.field()));
    }
    outputType = ROW(std::move(outNames), std::move(outTypes));
  }
  // Filter evaluated by the scan itself. Velox turns the conjuncts it can into
  // column filters that skip row groups and rows.
  core::TypedExprPtr scanFilter;
  if (r.has_filter() && (options_.nativeOperators || r.has_projection())) {
    scanFilter = TranslateExpr(r.filter(), rowType);
  }
  if (condition) {
    auto c = TranslateExpr(*condition, outputType);
    scanFilter = scanFilter
        ? std::make_shared<core::CallTypedExpr>(
              BOOLEAN(), std::vector<core::TypedExprPtr>{scanFilter, c}, "and")
        : c;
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

  std::string filesetKey;
  for (const auto& p : paths) {
    filesetKey += p;
    filesetKey += '\n';
  }
  if (auto it = sharedScans_.find(filesetKey);
      it != sharedScans_.end() && outputType == rowType && !scanFilter) {
    // This file set was materialized once; feed consumers from memory.
    core::PlanNodePtr node = BuildSharedSubstitute(it->second, rowType);
    if (r.has_filter()) {
      node = std::make_shared<core::FilterNode>(
          NextPlanNodeId(), TranslateExpr(r.filter(), node->outputType()), node);
    }
    return ApplyEmit(r.common(), node);
  }

  using namespace facebook::velox::connector::hive;
  auto scanId = NextPlanNodeId();
  auto tableHandle = std::make_shared<HiveTableHandle>(
      kHiveConnectorId, "substrait_scan_" + scanId, common::SubfieldFilters{},
      /*remainingFilter=*/scanFilter, rowType);
  connector::ColumnHandleMap assignments;
  for (uint32_t i = 0; i < outputType->size(); ++i) {
    assignments[outputType->nameOf(i)] = std::make_shared<HiveColumnHandle>(
        outputType->nameOf(i), HiveColumnHandle::ColumnType::kRegular,
        outputType->childAt(i), outputType->childAt(i));
  }
  auto scan = std::make_shared<core::TableScanNode>(
      scanId, outputType, tableHandle, assignments);

  ScanSplits ss;
  ss.scanNodeId = scanId;
  AppendRangedSplits(paths, ss);
  scanBytes_[scanId] = ss.bytes;
  ss.filesetKey = filesetKey;
  ss.paths = paths;
  ss.schema = rowType;
  scans_.push_back(std::move(ss));

  core::PlanNodePtr node = scan;
  // Semantic ReadRel filter (rare from Spark, but must apply if present).
  if (r.has_filter() && !scanFilter) {
    node = std::make_shared<core::FilterNode>(
        NextPlanNodeId(), TranslateExpr(r.filter(), node->outputType()), node);
  }
  return ApplyEmit(r.common(), node);
}

void SubstraitToVelox::AppendRangedSplits(
    const std::vector<std::string>& paths, ScanSplits& ss) {
  using namespace facebook::velox::connector::hive;
  // With multiple drivers, split large files into byte ranges so a single
  // parquet file scans in parallel (the reader assigns row groups by range).
  // Adaptive target: ~2 splits per driver, clamped so tiny row groups don't
  // over-fragment and huge files don't under-parallelize.
  constexpr uint64_t kMinSplitBytes = 16ull << 20;
  constexpr uint64_t kMaxSplitBytes = 128ull << 20;
  const uint64_t targetSplits = 2ull * std::thread::hardware_concurrency();
  for (const auto& p : paths) {
    uint64_t size = 0;
    try {
      size = std::filesystem::file_size(p);
    } catch (const std::exception&) {
      size = 0;  // unknown size: one whole-file split
    }
    ss.bytes += size;
    uint64_t splitBytes = std::clamp(
        targetSplits ? size / targetSplits : size, kMinSplitBytes,
        kMaxSplitBytes);
    if (parallel_ && size > splitBytes) {
      for (uint64_t off = 0; off < size; off += splitBytes) {
        ss.splits.push_back(std::make_shared<HiveConnectorSplit>(
            kHiveConnectorId, p, dwio::common::FileFormat::PARQUET, off,
            std::min(splitBytes, size - off)));
      }
    } else {
      ss.splits.push_back(std::make_shared<HiveConnectorSplit>(
          kHiveConnectorId, p, dwio::common::FileFormat::PARQUET));
    }
  }
}

std::pair<core::PlanNodePtr, ScanSplits> SubstraitToVelox::BuildRawScan(
    const std::vector<std::string>& paths, const RowTypePtr& rowType) {
  using namespace facebook::velox::connector::hive;
  auto scanId = NextPlanNodeId();
  auto tableHandle = std::make_shared<HiveTableHandle>(
      kHiveConnectorId, "shared_scan_" + scanId, common::SubfieldFilters{},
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
  AppendRangedSplits(paths, ss);
  return {scan, std::move(ss)};
}

void SubstraitToVelox::SetSharedScans(
    std::unordered_map<std::string, SharedScanData> shared, uint32_t drivers) {
  sharedScans_ = std::move(shared);
  sharedScanDrivers_ = std::max(1u, drivers);
}

core::PlanNodePtr SubstraitToVelox::BuildSharedSubstitute(
    const SharedScanData& data, const RowTypePtr& baseSchema) {
  core::PlanNodePtr node;
  const char* feed = std::getenv("OFFLOAD_SHARED_SCAN_FEED");
  if (feed && std::string(feed) == "values") {
    // Single values feed: one driver replays the vectors; downstream
    // exchanges (if any) parallelize.
    node = std::make_shared<core::ValuesNode>(
        NextPlanNodeId(),
        std::vector<RowVectorPtr>(data.vectors.begin(), data.vectors.end()));
  } else {
    // Chunk the materialized vectors across drivers, feed them through one
    // hash repartition so downstream pipelines run parallel.
    size_t n = std::min<size_t>(
        std::max<size_t>(1, data.vectors.size()), sharedScanDrivers_);
    std::vector<core::PlanNodePtr> sources;
    for (size_t c = 0; c < n; ++c) {
      std::vector<RowVectorPtr> chunk;
      for (size_t i = c; i < data.vectors.size(); i += n) {
        chunk.push_back(data.vectors[i]);
      }
      sources.push_back(std::make_shared<core::ValuesNode>(
          NextPlanNodeId(), std::move(chunk)));
    }
    std::vector<column_index_t> keyChannels{0};
    node = std::make_shared<core::LocalPartitionNode>(
        NextPlanNodeId(), core::LocalPartitionNode::Type::kRepartition,
        /*scaleWriter=*/false,
        std::make_shared<exec::HashPartitionFunctionSpec>(
            data.rowType, std::move(keyChannels)),
        std::move(sources));
  }

  // Pad back to the full base schema so substrait's positional field indexing
  // holds. Dead columns become typed nulls — never referenced downstream by
  // construction of the liveness union.
  std::vector<std::string> names;
  std::vector<core::TypedExprPtr> exprs;
  for (uint32_t i = 0; i < baseSchema->size(); ++i) {
    const auto& name = baseSchema->nameOf(i);
    if (data.rowType->containsChild(name)) {
      exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
          data.rowType->findChild(name), name));
    } else {
      exprs.push_back(std::make_shared<core::ConstantTypedExpr>(
          baseSchema->childAt(i), Variant::null(baseSchema->childAt(i)->kind())));
    }
    names.push_back(name);
  }
  return std::make_shared<core::ProjectNode>(
      NextPlanNodeId(), std::move(names), std::move(exprs), node);
}

bool SubstraitToVelox::ScanLiveColumns(
    const core::PlanNodePtr& node,
    const std::unordered_set<std::string>& liveOut,
    std::unordered_map<std::string, std::unordered_set<std::string>>& scanLive) {
  auto exprNames = [](const core::TypedExprPtr& e,
                      std::unordered_set<std::string>& out) {
    std::function<void(const core::TypedExprPtr&)> walk =
        [&](const core::TypedExprPtr& ex) {
          if (!ex) return;
          if (auto* fa =
                  dynamic_cast<const core::FieldAccessTypedExpr*>(ex.get())) {
            out.insert(fa->name());
          }
          for (const auto& in : ex->inputs()) walk(in);
        };
    walk(e);
  };
  auto keyNames = [](const std::vector<core::FieldAccessTypedExprPtr>& keys,
                     std::unordered_set<std::string>& out) {
    for (const auto& k : keys) out.insert(k->name());
  };
  auto restrictTo = [](const std::unordered_set<std::string>& s,
                       const RowTypePtr& t) {
    std::unordered_set<std::string> r;
    for (uint32_t i = 0; i < t->size(); ++i) {
      if (s.count(t->nameOf(i))) r.insert(t->nameOf(i));
    }
    return r;
  };

  if (auto* scan = dynamic_cast<const core::TableScanNode*>(node.get())) {
    auto& live = scanLive[scan->id()];
    for (const auto& n : restrictTo(liveOut, scan->outputType())) {
      live.insert(n);
    }
    return true;
  }
  if (auto* p = dynamic_cast<const core::ProjectNode*>(node.get())) {
    std::unordered_set<std::string> liveIn;
    for (size_t i = 0; i < p->projections().size(); ++i) {
      if (liveOut.count(p->names()[i])) {
        exprNames(p->projections()[i], liveIn);
      }
    }
    return ScanLiveColumns(p->sources()[0], liveIn, scanLive);
  }
  if (auto* f = dynamic_cast<const core::FilterNode*>(node.get())) {
    auto liveIn = liveOut;
    exprNames(f->filter(), liveIn);
    return ScanLiveColumns(f->sources()[0], liveIn, scanLive);
  }
  if (auto* a = dynamic_cast<const core::AggregationNode*>(node.get())) {
    std::unordered_set<std::string> liveIn;
    keyNames(a->groupingKeys(), liveIn);
    for (const auto& agg : a->aggregates()) {
      exprNames(agg.call, liveIn);
      if (agg.mask) liveIn.insert(agg.mask->name());
      keyNames(agg.sortingKeys, liveIn);
    }
    return ScanLiveColumns(a->sources()[0], liveIn, scanLive);
  }
  if (auto* hj = dynamic_cast<const core::HashJoinNode*>(node.get())) {
    auto needed = liveOut;
    keyNames(hj->leftKeys(), needed);
    keyNames(hj->rightKeys(), needed);
    exprNames(hj->filter(), needed);
    return ScanLiveColumns(
               hj->sources()[0],
               restrictTo(needed, hj->sources()[0]->outputType()), scanLive) &&
        ScanLiveColumns(
               hj->sources()[1],
               restrictTo(needed, hj->sources()[1]->outputType()), scanLive);
  }
  if (auto* nl = dynamic_cast<const core::NestedLoopJoinNode*>(node.get())) {
    auto needed = liveOut;
    exprNames(nl->joinCondition(), needed);
    return ScanLiveColumns(
               nl->sources()[0],
               restrictTo(needed, nl->sources()[0]->outputType()), scanLive) &&
        ScanLiveColumns(
               nl->sources()[1],
               restrictTo(needed, nl->sources()[1]->outputType()), scanLive);
  }
  if (auto* ob = dynamic_cast<const core::OrderByNode*>(node.get())) {
    auto liveIn = liveOut;
    keyNames(ob->sortingKeys(), liveIn);
    return ScanLiveColumns(ob->sources()[0], liveIn, scanLive);
  }
  if (dynamic_cast<const core::LimitNode*>(node.get())) {
    return ScanLiveColumns(node->sources()[0], liveOut, scanLive);
  }
  if (dynamic_cast<const core::LocalPartitionNode*>(node.get())) {
    // Partition functions reference child columns by CHANNEL (not exposed):
    // conservatively keep each child's full output live. In plans this
    // translator emits, exchanges sit above fresh-named projections, so this
    // never widens a scan's live set.
    bool ok = true;
    for (const auto& src : node->sources()) {
      std::unordered_set<std::string> all;
      auto t = src->outputType();
      for (uint32_t i = 0; i < t->size(); ++i) all.insert(t->nameOf(i));
      ok = ok && ScanLiveColumns(src, all, scanLive);
    }
    return ok;
  }
  if (dynamic_cast<const core::ValuesNode*>(node.get())) {
    return true;
  }
  return false;  // unknown node kind: caller must not share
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
    bool distinct = false;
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
    switch (fn.invocation()) {
      case substrait::AggregateFunction::AGGREGATION_INVOCATION_DISTINCT:
        info.distinct = true;
        break;
      case substrait::AggregateFunction::AGGREGATION_INVOCATION_ALL:
      case substrait::AggregateFunction::AGGREGATION_INVOCATION_UNSPECIFIED:
        break;
      default:
        throw std::runtime_error(
            "unsupported aggregate invocation: " +
            std::to_string(fn.invocation()));
    }
    for (const auto& a : fn.arguments()) {
      auto e = TranslateExpr(a.value(), inType);
      if (info.veloxName == "avg" && e->type()->isDecimal()) {
        // Velox averages a decimal in the scale of its input: 25.52, not
        // 25.522006. Widen the input when the plan declares a finer result.
        const auto& want = info.substraitOutType;
        if (!want->isDecimal() ||
            getDecimalPrecisionScale(*want).second >
                getDecimalPrecisionScale(*e->type()).second) {
          e = castTo(e, want);
        }
      }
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
  auto finalResultType = [&](const MeasureInfo& m) {
    // Velox's actual result type for this signature; substrait-declared as
    // fallback if resolution is unavailable.
    try {
      return exec::resolveResultType(m.veloxName, m.rawInputTypes);
    } catch (const std::exception&) {
      return m.substraitOutType;
    }
  };
  auto argsOf = [&](const MeasureInfo& m) {
    std::vector<core::TypedExprPtr> args;
    for (int c : m.argCols) {
      args.push_back(std::make_shared<core::FieldAccessTypedExpr>(
          preType->childAt(c), preType->nameOf(c)));
    }
    return args;
  };

  bool anyDistinct = false;
  for (auto& m : measures) anyDistinct |= m.distinct;

  core::PlanNodePtr node;
  if (!parallel_ || anyDistinct) {
    // Single-step aggregation. A distinct measure needs one driver to see all
    // rows OF A KEY GROUP: with grouping keys, hash-repartition on the keys
    // keeps every group whole per driver AND keeps downstream parallel; only
    // a global distinct (no keys) must gather to one driver.
    core::PlanNodePtr source = pre;
    if (parallel_ && anyDistinct) {
      source = keys.empty() ? Gather(pre) : RepartitionByKeys(pre, keys.size());
    }
    std::vector<std::string> aggNames;
    std::vector<core::AggregationNode::Aggregate> aggs;
    for (auto& m : measures) {
      core::AggregationNode::Aggregate a;
      a.call = std::make_shared<core::CallTypedExpr>(
          finalResultType(m), argsOf(m), m.veloxName);
      a.rawInputTypes = m.rawInputTypes;
      a.distinct = m.distinct;
      aggs.push_back(std::move(a));
      aggNames.push_back(FreshName());
    }
    node = std::make_shared<core::AggregationNode>(
        NextPlanNodeId(), core::AggregationNode::Step::kSingle, keys,
        std::vector<core::FieldAccessTypedExprPtr>{}, aggNames, aggs,
        /*ignoreNullKeys=*/false, /*noGroupsSpanBatches=*/false, source);
  } else {
    // Partial per driver -> local exchange on the keys -> final. The node's
    // declared output type comes from Aggregate.call->type(), so partial calls
    // are typed with the aggregate's intermediate type.
    std::vector<std::string> partialNames;
    std::vector<core::AggregationNode::Aggregate> partialAggs;
    for (auto& m : measures) {
      TypePtr interType;
      try {
        interType = exec::resolveIntermediateType(m.veloxName, m.rawInputTypes);
      } catch (const std::exception& e) {
        throw std::runtime_error(
            "no intermediate type for aggregate " + m.veloxName + ": " +
            e.what());
      }
      core::AggregationNode::Aggregate a;
      a.call = std::make_shared<core::CallTypedExpr>(
          interType, argsOf(m), m.veloxName);
      a.rawInputTypes = m.rawInputTypes;
      partialAggs.push_back(std::move(a));
      partialNames.push_back(FreshName());
    }
    auto partial = std::make_shared<core::AggregationNode>(
        NextPlanNodeId(), core::AggregationNode::Step::kPartial, keys,
        std::vector<core::FieldAccessTypedExprPtr>{}, partialNames, partialAggs,
        /*ignoreNullKeys=*/false, /*noGroupsSpanBatches=*/false, pre);

    core::PlanNodePtr exchange;
    if (keys.empty()) {
      exchange = core::LocalPartitionNode::gather(
          NextPlanNodeId(), std::vector<core::PlanNodePtr>{partial});
    } else {
      std::vector<column_index_t> keyChannels;
      for (uint32_t i = 0; i < keys.size(); ++i) {
        keyChannels.push_back(i);
      }
      exchange = std::make_shared<core::LocalPartitionNode>(
          NextPlanNodeId(), core::LocalPartitionNode::Type::kRepartition,
          /*scaleWriter=*/false,
          std::make_shared<exec::HashPartitionFunctionSpec>(
              partial->outputType(), std::move(keyChannels)),
          std::vector<core::PlanNodePtr>{partial});
    }
    auto exType = exchange->outputType();

    std::vector<core::FieldAccessTypedExprPtr> finalKeys;
    for (uint32_t i = 0; i < keys.size(); ++i) {
      finalKeys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
          exType->childAt(i), exType->nameOf(i)));
    }
    std::vector<std::string> finalNames;
    std::vector<core::AggregationNode::Aggregate> finalAggs;
    for (size_t i = 0; i < measures.size(); ++i) {
      auto& m = measures[i];
      auto col = static_cast<uint32_t>(keys.size() + i);
      core::AggregationNode::Aggregate a;
      a.call = std::make_shared<core::CallTypedExpr>(
          finalResultType(m),
          std::vector<core::TypedExprPtr>{
              std::make_shared<core::FieldAccessTypedExpr>(
                  exType->childAt(col), exType->nameOf(col))},
          m.veloxName);
      a.rawInputTypes = m.rawInputTypes;
      finalAggs.push_back(std::move(a));
      finalNames.push_back(FreshName());
    }
    node = std::make_shared<core::AggregationNode>(
        NextPlanNodeId(), core::AggregationNode::Step::kFinal, finalKeys,
        std::vector<core::FieldAccessTypedExprPtr>{}, finalNames, finalAggs,
        /*ignoreNullKeys=*/false, /*noGroupsSpanBatches=*/false, exchange);
  }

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

core::PlanNodePtr SubstraitToVelox::Gather(const core::PlanNodePtr& input) {
  if (!parallel_) return input;
  return core::LocalPartitionNode::gather(
      NextPlanNodeId(), std::vector<core::PlanNodePtr>{input});
}

core::PlanNodePtr SubstraitToVelox::RepartitionByKeys(
    const core::PlanNodePtr& input, size_t nKeys) {
  if (!parallel_) return input;
  std::vector<column_index_t> keyChannels;
  for (size_t i = 0; i < nKeys; ++i) {
    keyChannels.push_back(static_cast<column_index_t>(i));
  }
  return std::make_shared<core::LocalPartitionNode>(
      NextPlanNodeId(), core::LocalPartitionNode::Type::kRepartition,
      /*scaleWriter=*/false,
      std::make_shared<exec::HashPartitionFunctionSpec>(
          input->outputType(), std::move(keyChannels)),
      std::vector<core::PlanNodePtr>{input});
}

core::PlanNodePtr SubstraitToVelox::RenameIfColliding(
    const core::PlanNodePtr& side, const RowTypePtr& other) {
  auto t = side->outputType();
  bool collision = false;
  for (uint32_t i = 0; i < t->size(); ++i) {
    if (other->containsChild(t->nameOf(i))) {
      collision = true;
      break;
    }
  }
  if (!collision) return side;
  std::vector<std::string> names;
  std::vector<core::TypedExprPtr> exprs;
  for (uint32_t i = 0; i < t->size(); ++i) {
    exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
        t->childAt(i), t->nameOf(i)));
    names.push_back(FreshName());
  }
  return std::make_shared<core::ProjectNode>(
      NextPlanNodeId(), std::move(names), std::move(exprs), side);
}

core::PlanNodePtr SubstraitToVelox::TranslateCross(const substrait::CrossRel& c) {
  auto left = TranslateRel(c.left());
  auto right = TranslateRel(c.right());
  right = RenameIfColliding(right, left->outputType());
  auto lType = left->outputType();
  auto rType = right->outputType();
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
  auto node = std::make_shared<core::NestedLoopJoinNode>(
      NextPlanNodeId(), left, right, combined);
  return ApplyEmit(c.common(), node);
}

uint64_t SubstraitToVelox::EstimateBytes(const core::PlanNodePtr& node) const {
  if (auto* scan = dynamic_cast<const core::TableScanNode*>(node.get())) {
    auto it = scanBytes_.find(scan->id());
    return it != scanBytes_.end() ? it->second : 0;
  }
  uint64_t total = 0;
  for (const auto& src : node->sources()) {
    total += EstimateBytes(src);
  }
  return total;
}

core::PlanNodePtr SubstraitToVelox::TranslateJoin(const substrait::JoinRel& j) {
  auto left = TranslateRel(j.left());
  auto right = TranslateRel(j.right());
  right = RenameIfColliding(right, left->outputType());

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
  bool nullAware = false;

  // Spark rewrites NOT IN into a LEFT_ANTI whose condition is
  //   or(eq(a, b), is_null(eq(a, b)))
  // — a null-aware anti join over one key pair. Detect that exact shape.
  auto matchNullAwareAnti = [&](const substrait::Expression& e) -> bool {
    if (!e.has_scalar_function()) return false;
    const auto& orFn = e.scalar_function();
    if (VeloxFunctionName(orFn.function_reference()) != "or" ||
        orFn.arguments_size() != 2) {
      return false;
    }
    const auto& eqSide = orFn.arguments(0).value();
    const auto& nullSide = orFn.arguments(1).value();
    if (!eqSide.has_scalar_function() || !nullSide.has_scalar_function()) {
      return false;
    }
    const auto& eqFn = eqSide.scalar_function();
    if (VeloxFunctionName(eqFn.function_reference()) != "eq" ||
        eqFn.arguments_size() != 2 ||
        !eqFn.arguments(0).value().has_selection() ||
        !eqFn.arguments(1).value().has_selection()) {
      return false;
    }
    const auto& inFn = nullSide.scalar_function();
    if (VeloxFunctionName(inFn.function_reference()) != "is_null" ||
        inFn.arguments_size() != 1) {
      return false;
    }
    std::string eqBytes, innerBytes;
    eqSide.SerializeToString(&eqBytes);
    inFn.arguments(0).value().SerializeToString(&innerBytes);
    if (eqBytes != innerBytes) return false;

    int f0 = eqFn.arguments(0).value().selection()
                 .direct_reference().struct_field().field();
    int f1 = eqFn.arguments(1).value().selection()
                 .direct_reference().struct_field().field();
    int nLeft = static_cast<int>(lType->size());
    if ((f0 < nLeft) == (f1 < nLeft)) return false;
    int lf = f0 < nLeft ? f0 : f1;
    int rf = (f0 < nLeft ? f1 : f0) - nLeft;
    leftKeys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
        lType->childAt(lf), lType->nameOf(lf)));
    rightKeys.push_back(std::make_shared<core::FieldAccessTypedExpr>(
        rType->childAt(rf), rType->nameOf(rf)));
    return true;
  };
  if (j.type() == substrait::JoinRel::JOIN_TYPE_LEFT_ANTI &&
      j.has_expression() && matchNullAwareAnti(j.expression())) {
    nullAware = true;
  }
  // Pairs compared with IS NOT DISTINCT FROM. Velox's flag for that covers all
  // keys of a join, so they only become keys when there is no plain equality.
  std::vector<std::pair<core::FieldAccessTypedExprPtr,
                        core::FieldAccessTypedExprPtr>> nullSafeKeys;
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
          if ((name == "eq" || name == "__not_distinct") &&
              sf.arguments_size() == 2 &&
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
              auto lk = std::make_shared<core::FieldAccessTypedExpr>(
                  lType->childAt(lf), lType->nameOf(lf));
              auto rk = std::make_shared<core::FieldAccessTypedExpr>(
                  rType->childAt(rf), rType->nameOf(rf));
              if (name == "eq") {
                leftKeys.push_back(lk);
                rightKeys.push_back(rk);
              } else {
                nullSafeKeys.emplace_back(lk, rk);
              }
              return;
            }
          }
        }
        residual.push_back(TranslateExpr(e, combined));
      };
  if (j.has_expression() && !nullAware) {
    splitConjuncts(j.expression());
  }
  const bool nullAsValue = leftKeys.empty() && !nullSafeKeys.empty();
  for (const auto& [lk, rk] : nullSafeKeys) {
    if (nullAsValue) {
      leftKeys.push_back(lk);
      rightKeys.push_back(rk);
    } else {
      auto distinct = std::make_shared<core::CallTypedExpr>(
          BOOLEAN(), std::vector<core::TypedExprPtr>{lk, rk}, "distinct_from");
      residual.push_back(std::make_shared<core::CallTypedExpr>(
          BOOLEAN(), std::vector<core::TypedExprPtr>{distinct}, "not"));
    }
  }
  if (j.has_post_join_filter()) {
    residual.push_back(TranslateExpr(j.post_join_filter(), combined));
  }
  core::TypedExprPtr filter = nullptr;
  for (auto& rexpr : residual) {
    filter = filter ? std::make_shared<core::CallTypedExpr>(
                          BOOLEAN(),
                          std::vector<core::TypedExprPtr>{filter, rexpr}, "and")
                    : rexpr;
  }

  if (leftKeys.empty()) {
    // Theta join (e.g. scalar-subquery comparison): nested loop with the
    // whole condition. Only inner shape appears in our plans.
    if (j.type() != substrait::JoinRel::JOIN_TYPE_INNER) {
      throw std::runtime_error(
          "non-inner join without equi-keys not supported: type " +
          std::to_string(j.type()));
    }
    auto node = std::make_shared<core::NestedLoopJoinNode>(
        NextPlanNodeId(), core::JoinType::kInner, filter, left, right, combined);
    return ApplyEmit(j.common(), node);
  }

  auto withFlag = [this](const RowTypePtr& t) {
    auto names = t->names();
    auto types = t->children();
    names.push_back(FreshName());
    types.push_back(BOOLEAN());
    return ROW(std::move(names), std::move(types));
  };
  core::JoinType joinType;
  bool leftOnlyOutput = false;
  bool rightAnti = false;
  RowTypePtr semiType;  // output when it is not left ++ right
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
    case substrait::JoinRel::JOIN_TYPE_LEFT_SEMI:
      joinType = core::JoinType::kLeftSemiFilter;
      leftOnlyOutput = true;
      break;
    case substrait::JoinRel::JOIN_TYPE_LEFT_ANTI:
      joinType = core::JoinType::kAnti;  // nullAware=false: NOT-EXISTS shape
      leftOnlyOutput = true;
      break;
    case substrait::JoinRel::JOIN_TYPE_RIGHT_SEMI:
      joinType = core::JoinType::kRightSemiFilter;
      semiType = rType;
      break;
    case substrait::JoinRel::JOIN_TYPE_RIGHT_ANTI:
      // Velox has no right anti join: flag the build rows that matched, then
      // keep the others.
      joinType = core::JoinType::kRightSemiProject;
      semiType = withFlag(rType);
      rightAnti = true;
      break;
    case substrait::JoinRel::JOIN_TYPE_LEFT_MARK:
      // The mark is NULL when a NULL key leaves the answer open, as for IN.
      joinType = core::JoinType::kLeftSemiProject;
      semiType = withFlag(lType);
      nullAware = !nullAsValue && leftKeys.size() == 1 && !filter;
      break;
    default:
      throw std::runtime_error(
          "unsupported join type: " + std::to_string(j.type()));
  }
  auto outputType = semiType ? semiType : leftOnlyOutput ? lType : combined;

  // Velox builds the hash table on the RIGHT input. Spark's plans routinely
  // put the big table there (profile evidence: q21 built a 37.9M-row table,
  // q13 a 14.8M-row one). For symmetric/flippable join types, swap sides when
  // the left subtree scans fewer bytes, so the smaller side builds. Output
  // type keeps the original left++right order — Velox resolves output columns
  // by name from either side, so emit indices stay valid.
  if (!options_.keepJoinSides && parallel_ && !nullAware && !leftOnlyOutput &&
      (joinType == core::JoinType::kInner ||
       joinType == core::JoinType::kLeft ||
       joinType == core::JoinType::kRight)) {
    uint64_t lb = EstimateBytes(left);
    uint64_t rb = EstimateBytes(right);
    if (lb > 0 && rb > 0 && lb < rb) {
      std::swap(left, right);
      std::swap(leftKeys, rightKeys);
      if (joinType == core::JoinType::kLeft) {
        joinType = core::JoinType::kRight;
      } else if (joinType == core::JoinType::kRight) {
        joinType = core::JoinType::kLeft;
      }
    }
  }

  core::PlanNodePtr node = std::make_shared<core::HashJoinNode>(
      NextPlanNodeId(), joinType, nullAware, leftKeys, rightKeys,
      filter, left, right, outputType, /*useHashTableCache=*/false,
      nullAsValue);
  if (rightAnti) {
    auto matched = std::make_shared<core::FieldAccessTypedExpr>(
        BOOLEAN(), outputType->nameOf(rType->size()));
    node = std::make_shared<core::FilterNode>(
        NextPlanNodeId(),
        std::make_shared<core::CallTypedExpr>(
            BOOLEAN(), std::vector<core::TypedExprPtr>{matched}, "not"),
        node);
    std::vector<std::string> names;
    std::vector<core::TypedExprPtr> exprs;
    for (uint32_t i = 0; i < rType->size(); ++i) {
      names.push_back(FreshName());
      exprs.push_back(std::make_shared<core::FieldAccessTypedExpr>(
          rType->childAt(i), rType->nameOf(i)));
    }
    node = std::make_shared<core::ProjectNode>(
        NextPlanNodeId(), std::move(names), std::move(exprs), node);
  }
  return ApplyEmit(j.common(), node);
}

core::PlanNodePtr SubstraitToVelox::TranslateSort(
    const substrait::SortRel& s, std::optional<int64_t> limit) {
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
  core::PlanNodePtr node;
  if (limit) {
    node = input;
    if (parallel_) {
      node = Gather(std::make_shared<core::TopNNode>(
          NextPlanNodeId(), keys, orders, *limit, /*isPartial=*/true, node));
    }
    node = std::make_shared<core::TopNNode>(
        NextPlanNodeId(), keys, orders, *limit, /*isPartial=*/false, node);
  } else if (parallel_ && options_.nativeOperators) {
    auto sorted = std::make_shared<core::OrderByNode>(
        NextPlanNodeId(), keys, orders, /*isPartial=*/true, input);
    node = std::make_shared<core::LocalMergeNode>(
        NextPlanNodeId(), keys, orders, std::vector<core::PlanNodePtr>{sorted});
  } else {
    node = std::make_shared<core::OrderByNode>(
        NextPlanNodeId(), keys, orders, /*isPartial=*/false, Gather(input));
  }
  return ApplyEmit(s.common(), node);
}

core::PlanNodePtr SubstraitToVelox::TranslateRel(const substrait::Rel& r) {
  switch (r.rel_type_case()) {
    case substrait::Rel::kRead:
      return TranslateRead(r.read());
    case substrait::Rel::kFilter: {
      const auto& in = r.filter().input();
      if (options_.nativeOperators && in.has_read() &&
          !in.read().common().has_emit()) {
        return ApplyEmit(
            r.filter().common(),
            TranslateRead(in.read(), &r.filter().condition()));
      }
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
    case substrait::Rel::kCross:
      return TranslateCross(r.cross());
    case substrait::Rel::kSort:
      return TranslateSort(r.sort(), std::nullopt);
    case substrait::Rel::kFetch: {
      const auto& f = r.fetch();
      // substrait-java >= 0.97 sends the *_expr forms; older plans the plain
      // fields. An unset count means "all rows", an unset offset 0.
      constexpr int64_t kAll = std::numeric_limits<int64_t>::max();
      int64_t offset = f.has_offset_expr()
          ? FetchLiteral(f.offset_expr(), /*ifNull=*/0)
          : f.offset();
      int64_t count = kAll;
      if (f.has_count_expr()) {
        count = FetchLiteral(f.count_expr(), /*ifNull=*/kAll);
      } else if (f.count_mode_case() == substrait::FetchRel::kCount &&
                 f.count() >= 0) {
        count = f.count();
      }
      const bool topN = options_.nativeOperators && f.input().has_sort() &&
          offset < std::numeric_limits<int32_t>::max() &&
          count < std::numeric_limits<int32_t>::max() - offset &&
          offset + count > 0;
      if (topN) {
        auto top = TranslateSort(f.input().sort(), offset + count);
        if (offset == 0) return ApplyEmit(f.common(), top);
        return ApplyEmit(
            f.common(),
            std::make_shared<core::LimitNode>(
                NextPlanNodeId(), offset, count, /*isPartial=*/false, top));
      }
      auto input = Gather(TranslateRel(f.input()));
      core::PlanNodePtr node = std::make_shared<core::LimitNode>(
          NextPlanNodeId(), offset, count, /*isPartial=*/false, input);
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
