// Decode a real dumped plan (JSON) -> binary -> Plan message round-trip.
#include <google/protobuf/util/json_util.h>
#include <cassert>
#include <fstream>
#include <iostream>
#include <sstream>

#include "substrait/plan.pb.h"

int main() {
  std::ifstream in(std::string(REPO_ROOT) + "/bench/tpch/plans/q06.substrait.json");
  assert(in.good());
  std::stringstream ss;
  ss << in.rdbuf();

  substrait::Plan plan;
  auto st = google::protobuf::util::JsonStringToMessage(ss.str(), &plan);
  if (!st.ok()) {
    std::cerr << "json parse failed: " << st.ToString() << std::endl;
    return 1;
  }
  assert(plan.relations_size() == 1);
  assert(plan.relations(0).has_root());
  assert(plan.extensions_size() == 9);          // q06 declares 9 functions
  assert(plan.extension_urns_size() == 4);      // URN-based extensions present

  // Binary round-trip (the wire format the Flight ticket carries).
  std::string bytes;
  bool serOk = plan.SerializeToString(&bytes);
  assert(serOk);
  substrait::Plan plan2;
  bool parseOk = plan2.ParseFromString(bytes);
  assert(parseOk);
  assert(plan2.relations_size() == 1);

  std::cout << "decode OK" << std::endl;
  return 0;
}
