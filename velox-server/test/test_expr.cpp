#include <google/protobuf/util/json_util.h>
#include <cassert>
#include <iostream>

#include "substrait_to_velox.hpp"

using namespace facebook::velox;

static substrait::Expression exprFromJson(const std::string& j) {
  substrait::Expression e;
  auto st = google::protobuf::util::JsonStringToMessage(j, &e);
  assert(st.ok());
  return e;
}

int main() {
  offload::SubstraitToVelox tr;

  // Types
  substrait::Type t;
  t.mutable_i32();
  assert(tr.TranslateType(t)->kindName() == std::string("INTEGER"));
  t.Clear();
  t.mutable_string();
  assert(tr.TranslateType(t)->kindName() == std::string("VARCHAR"));
  t.Clear();
  t.mutable_date();
  assert(tr.TranslateType(t)->toString() == std::string("DATE"));
  t.Clear();
  auto* d = t.mutable_decimal();
  d->set_precision(12);
  d->set_scale(2);
  assert(tr.TranslateType(t)->isDecimal());

  auto input = ROW({"id", "name"}, {INTEGER(), VARCHAR()});

  // Field reference: field 1 -> "name"
  auto fieldRef = exprFromJson(
      R"({"selection":{"directReference":{"structField":{"field":1}},"rootReference":{}}})");
  auto fe = tr.TranslateExpr(fieldRef, input);
  auto* fa = dynamic_cast<const core::FieldAccessTypedExpr*>(fe.get());
  assert(fa && fa->name() == "name");

  // Field 0 (proto3 default: structField {})
  auto fieldRef0 = exprFromJson(
      R"({"selection":{"directReference":{"structField":{}},"rootReference":{}}})");
  auto fe0 = tr.TranslateExpr(fieldRef0, input);
  assert(dynamic_cast<const core::FieldAccessTypedExpr*>(fe0.get())->name() == "id");

  // Literal i32
  auto lit = exprFromJson(R"({"literal":{"i32":42}})");
  auto le = tr.TranslateExpr(lit, input);
  assert(dynamic_cast<const core::ConstantTypedExpr*>(le.get()) != nullptr);
  assert(le->type()->kindName() == std::string("INTEGER"));

  // Scalar function gt(id, 12) via a plan's extension table
  substrait::Plan p;
  {
    auto* ef = p.add_extensions()->mutable_extension_function();
    ef->set_function_anchor(7);
    ef->set_name("gt:any_any");
  }
  tr.LoadFunctions(p);
  auto call = exprFromJson(R"({
    "scalarFunction":{"functionReference":7,
      "outputType":{"bool":{"nullability":"NULLABILITY_NULLABLE"}},
      "arguments":[
        {"value":{"selection":{"directReference":{"structField":{}},"rootReference":{}}}},
        {"value":{"literal":{"i32":12}}}]}})");
  auto ce = tr.TranslateExpr(call, input);
  auto* c = dynamic_cast<const core::CallTypedExpr*>(ce.get());
  assert(c && c->name() == "gt" && c->inputs().size() == 2);

  // is_not_null lowers to not(is_null(x))
  substrait::Plan p2;
  {
    auto* ef = p2.add_extensions()->mutable_extension_function();
    ef->set_function_anchor(2);
    ef->set_name("is_not_null:any");
  }
  tr.LoadFunctions(p2);
  auto inn = exprFromJson(R"({
    "scalarFunction":{"functionReference":2,
      "outputType":{"bool":{"nullability":"NULLABILITY_REQUIRED"}},
      "arguments":[{"value":{"selection":{"directReference":{"structField":{}},"rootReference":{}}}}]}})");
  auto ie = tr.TranslateExpr(inn, input);
  auto* nc = dynamic_cast<const core::CallTypedExpr*>(ie.get());
  assert(nc && nc->name() == "not");

  // Cast i32 -> i64
  auto cast = exprFromJson(R"({
    "cast":{"type":{"i64":{"nullability":"NULLABILITY_NULLABLE"}},
            "input":{"selection":{"directReference":{"structField":{}},"rootReference":{}}}}})");
  auto cse = tr.TranslateExpr(cast, input);
  assert(dynamic_cast<const core::CastTypedExpr*>(cse.get()) != nullptr);

  // Unknown function anchor -> loud error
  bool threw = false;
  auto bad = exprFromJson(R"({
    "scalarFunction":{"functionReference":99,
      "outputType":{"bool":{}},"arguments":[]}})");
  try {
    tr.TranslateExpr(bad, input);
  } catch (const std::exception&) {
    threw = true;
  }
  assert(threw);

  std::cout << "expr OK" << std::endl;
  return 0;
}
