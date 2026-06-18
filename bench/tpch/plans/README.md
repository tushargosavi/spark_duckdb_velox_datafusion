# Substrait plans (JSON) for the TPC-H queries

`qNN.substrait.json` is the Substrait `Plan` protobuf for `../qNN.sql`, emitted by
`substrait-spark` 0.93.0 from Spark's optimized logical plan and rendered to JSON
with protobuf's `JsonFormat`.

All 22 are present: substrait-spark **translates every query** (the 5 offload gaps
— Q11, Q15, Q16, Q21, Q22 — fail only later, inside DuckDB's `from_substrait`
consumer; see `../../../docs/superpowers/coverage.md`).

Plans were generated against SF1 table schemas, so leaf `read` relations carry
SF1 `local_files` paths; the relational/expression structure is scale-independent.

## Regenerate

```bash
cd spark-translator
JAVA_HOME=~/.sdkman/candidates/java/17.0.19-tem PATH="$JAVA_HOME/bin:$PATH" \
MAVEN_OPTS="--add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.util.calendar=ALL-UNNAMED" \
mvn -q compile exec:java -Dexec.mainClass=offload.DumpPlans \
  -Doffload.dir="$(cd .. && pwd)/bench/data/sf1" \
  -Doffload.queries="$(cd .. && pwd)/bench/tpch" \
  -Doffload.out="$(cd .. && pwd)/bench/tpch/plans"
```
(`offload.DumpPlans` needs the parquet tables to exist so the plan resolves, but
does **not** need the DuckDB server — translation is Spark-side only.)
