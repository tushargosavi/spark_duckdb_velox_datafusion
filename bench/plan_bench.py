#!/usr/bin/env python3
"""Run one optimizer's plans on several engines and compare their operators.

  dump    export optimized plans from DuckDB, DataFusion and Spark as Substrait
  run     replay those plans on Velox, DuckDB and DataFusion, joins unchanged
  report  check the results against each other and compare times
  all     the three above

Use bin/plan-bench.sh, which runs this in the build image. Output goes to
bench/out/sf<N>/: plans/<source>/, runs/<source>/<engine>/, report.md.
"""
import argparse
import json
import math
import os
import pathlib
import statistics
import subprocess
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
TOOLS = {
    "duckdb": ROOT / "duckdb-server/build/duckdb_plan_tool",
    "datafusion": ROOT / "datafusion-server/target/release/datafusion-plan-tool",
    "velox": ROOT / "velox-server/build/velox_plan_tool",
}
SOURCES = ("duckdb", "datafusion", "spark")
ENGINES = ("velox", "velox-tuned", "duckdb", "datafusion")
SUFFIX = ".substrait.json"

# velox-tuned is Velox with one setting changed: collect rows per partition before
# a local exchange passes them on. By default it does so from 33 partitions, so
# with 32 threads it passes on batches of a few rows each.
VELOX_TUNED = ("min_local_exchange_partition_count_to_use_partition_buffer=2",)

KINDS = ("scan", "filter/project", "join", "aggregate", "sort", "exchange", "other")


def csv(allowed):
    def parse(text):
        items = [t for t in text.split(",") if t]
        bad = [t for t in items if t not in allowed]
        if bad:
            raise argparse.ArgumentTypeError(f"unknown {bad}, use {','.join(allowed)}")
        return items
    return parse


def call(cmd, **kw):
    sys.stdout.flush()
    code = subprocess.run([str(c) for c in cmd], **kw).returncode
    if code:
        sys.exit(f"failed ({code}): {cmd[0]}")


# ---- dump -------------------------------------------------------------------

def inline_references(plan):
    """Replace ReferenceRel (a shared subplan, DuckDB's CTEs) by the subplan.

    Only DuckDB reads these. Inlining makes every engine compute the subplan
    once per use, so they still all do the same work.
    """
    relations = plan["relations"]

    def expand(node):
        if isinstance(node, list):
            return [expand(n) for n in node]
        if not isinstance(node, dict):
            return node
        if "reference" in node:
            target = relations[node["reference"].get("subtreeOrdinal", 0)]
            return expand(target["rel"])
        return {k: expand(v) for k, v in node.items()}

    plan["relations"] = [expand(r) for r in relations if "root" in r]
    return plan


def dump(args):
    data = ROOT / f"bench/data/sf{args.sf}"
    if not (data / "lineitem.parquet").exists():
        sys.exit(f"no data in {data}: run bench/gen_tpch.sh {args.sf}")
    for source in args.source:
        out = args.out / "plans" / f"{source}-{args.stage}"
        out.mkdir(parents=True, exist_ok=True)
        only = ["--only", args.only] if args.only else []
        common = ["--data", data, "--queries", ROOT / "bench/tpch", "--out", out, *only]
        if source == "duckdb":
            # DuckDB fixes build sides in its logical optimizer, so both stages
            # are the same plan.
            call([TOOLS["duckdb"], "dump", *common])
            for f in out.glob("*" + SUFFIX):
                f.write_text(json.dumps(inline_references(json.loads(f.read_text()))))
        elif source == "datafusion":
            call([TOOLS["datafusion"], "dump", *common, "--stage", args.stage])
        else:
            opens = ("java.nio java.lang java.lang.invoke java.io java.net java.util "
                     "java.util.concurrent sun.nio.ch sun.nio.cs sun.security.action "
                     "sun.util.calendar jdk.internal.ref").split()
            env = dict(os.environ, MAVEN_OPTS=" ".join(
                f"--add-opens=java.base/{p}=ALL-UNNAMED" for p in opens))
            call(["mvn", "-q", "-B", "compile", "exec:java",
                  "-Dexec.mainClass=offload.DumpPlans", f"-Doffload.dir={data}",
                  f"-Doffload.queries={ROOT / 'bench/tpch'}", f"-Doffload.out={out}",
                  f"-Doffload.stage={args.stage}"],
                 cwd=ROOT / "spark-translator", env=env)


# ---- run --------------------------------------------------------------------

def run(args):
    for source in args.source:
        plans = args.out / "plans" / f"{source}-{args.stage}"
        if not plans.is_dir():
            sys.exit(f"no plans in {plans}: run 'dump' first")
        for engine in args.engine:
            out = args.out / "runs" / f"{source}-{args.stage}" / engine
            out.mkdir(parents=True, exist_ok=True)
            velox = engine.startswith("velox")
            cmd = [TOOLS["velox" if velox else engine]] + ([] if velox else ["run"])
            cmd += ["--plans", plans, "--out", out, "--runs", args.runs,
                    "--threads", args.threads]
            if args.only:
                cmd += ["--only", args.only]
            if engine == "velox-tuned":
                for setting in VELOX_TUNED:
                    cmd += ["--config", setting]
            call(cmd)


# ---- operator times ---------------------------------------------------------

def kind_of(name):
    n = name.lower().replace("_", "")
    for kind, words in (
        ("exchange", ("localpartition", "localexchange", "repartition", "coalesce")),
        ("sort", ("topn", "orderby", "sort", "merge")),
        ("aggregate", ("aggregat", "groupby")),
        ("join", ("join", "hashbuild", "hashprobe", "crossproduct")),
        ("scan", ("scan", "datasource", "readparquet")),
        ("filter/project", ("filter", "project")),
    ):
        if any(w in n for w in words):
            return kind
    return "other"


def duckdb_operators(node):
    ops = []
    if "operator_type" in node:
        ops.append((node["operator_type"], node.get("operator_timing", 0) * 1e3))
    for child in node.get("children", []):
        ops += duckdb_operators(child)
    return ops


def datafusion_time(op):
    m = op["metrics"]
    if "build_time" in m or "join_time" in m:
        return m.get("build_time", 0) + m.get("join_time", 0)
    if "time_elapsed_processing" in m:
        return m["time_elapsed_processing"]
    if "repartition_time" in m:
        return m["repartition_time"]
    return m.get("elapsed_compute", 0)


def operators(engine, result, folder):
    if engine == "duckdb":
        return duckdb_operators(json.loads((folder / result["profile"]).read_text()))
    if engine == "datafusion":
        return [(o["name"], datafusion_time(o)) for o in result["operators"]]
    return [(o["name"], o["cpu_ms"]) for o in result["operators"]]


# ---- report -----------------------------------------------------------------

def cell(text):
    try:
        return float(text)
    except ValueError:
        return {"true": 1.0, "false": 0.0}.get(text, text)


def same_rows(a, b):
    """Rows in any order. Engines average decimals to 6 digits or as doubles."""
    def load(path):
        rows = [[cell(c) for c in line.split("\t")]
                for line in path.read_text().splitlines()]
        def key(row):
            return [f"{c:.0f}" if isinstance(c, float) else c for c in row]
        return sorted(rows, key=lambda r: (key(r), str(r)))
    x, y = load(a), load(b)
    if len(x) != len(y):
        return False
    for r, s in zip(x, y):
        if len(r) != len(s):
            return False
        for c, d in zip(r, s):
            if isinstance(c, float) and isinstance(d, float):
                if not math.isclose(c, d, rel_tol=1e-9, abs_tol=2e-6):
                    return False
            elif c != d:
                return False
    return True


def table(head, rows):
    lines = ["| " + " | ".join(head) + " |", "|" + "---|" * len(head)]
    return lines + ["| " + " | ".join(str(c) for c in r) + " |" for r in rows] + [""]


def report(args):
    lines = [f"# Same plan, different engines: TPC-H SF{args.sf}", ""]
    for source in args.source:
        base = args.out / "runs" / f"{source}-{args.stage}"
        plans = args.out / "plans" / f"{source}-{args.stage}"
        names = sorted(p.name[:-len(SUFFIX)] for p in plans.glob("*" + SUFFIX))
        if args.only:
            names = [n for n in names if n in args.only.split(",")]
        engines = [e for e in args.engine if (base / e).is_dir()]
        results, problems = {}, []
        for n in names:
            for e in engines:
                f = base / e / f"{n}.json"
                r = json.loads(f.read_text()) if f.exists() else {"error": "not run"}
                if "error" in r:
                    problems.append(f"- {n} on {e}: {r['error'][:180]}")
                else:
                    results[n, e] = r
        shared = []
        for n in names:
            done = [e for e in engines if (n, e) in results]
            differs = [e for e in done[1:] if not same_rows(
                base / done[0] / f"{n}.rows.tsv", base / e / f"{n}.rows.tsv")]
            for e in differs:
                problems.append(f"- {n}: rows on {e} differ from {done[0]}")
            if len(done) == len(engines) and not differs:
                shared.append(n)

        lines += [f"## Plans from {source} ({args.stage})", "",
                  f"{len(shared)} of {len(names)} plans ran on every engine with equal "
                  "results. Only those are counted.", ""]
        median = lambda n, e, k: statistics.median(results[n, e][k])
        rows = []
        for n in shared:
            wall = {e: median(n, e, "wall_ms") for e in engines}
            best = min(wall, key=wall.get)
            rows.append([n] + [f"**{wall[e]:.0f}**" if e == best else f"{wall[e]:.0f}"
                               for e in engines]
                        + [f"{median(n, e, 'cpu_ms'):.0f}" for e in engines])
        if shared:
            rows.append(["**total**"]
                        + [f"{sum(median(n, e, 'wall_ms') for n in shared):.0f}" for e in engines]
                        + [f"{sum(median(n, e, 'cpu_ms') for n in shared):.0f}" for e in engines])
        lines += ["Median ms: elapsed, then CPU of the whole process.", ""]
        lines += table(["query"] + engines + [f"{e} CPU" for e in engines], rows)

        kinds = {e: dict.fromkeys(KINDS, 0.0) for e in engines}
        for n in shared:
            for e in engines:
                for name, ms in operators(e, results[n, e], base / e):
                    kinds[e][kind_of(name)] += ms
        rows = [[k] + [f"{kinds[e][k]:.0f}" for e in engines] for k in KINDS]
        rows.append(["**all operators**"] + [f"{sum(kinds[e].values()):.0f}" for e in engines])
        rows.append(["share of process CPU"] + [
            f"{100 * sum(kinds[e].values()) / max(1, sum(median(n, e, 'cpu_ms') for n in shared)):.0f}%"
            for e in engines])
        lines += ["Operator ms, summed over threads and queries.", ""]
        lines += table(["operator"] + engines, rows)
        if problems:
            lines += ["Not counted:", ""] + problems + [""]
    text = "\n".join(lines)
    (args.out / "report.md").write_text(text)
    print(text)


def main():
    p = argparse.ArgumentParser(description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("command", choices=("dump", "run", "report", "all"))
    p.add_argument("--sf", default="1", help="scale factor (default 1)")
    p.add_argument("--stage", choices=("logical", "physical"), default="physical",
                   help="physical (default) also carries each join's build side")
    p.add_argument("--source", type=csv(SOURCES), default=list(SOURCES),
                   help="whose plans, comma separated")
    p.add_argument("--engine", type=csv(ENGINES), default=list(ENGINES),
                   help="engines to replay on, comma separated")
    p.add_argument("--only", help="queries, e.g. q01,q03")
    p.add_argument("--runs", default="5", help="timed runs after one warm-up")
    p.add_argument("--threads", default=str(os.cpu_count()))
    args = p.parse_args()
    args.out = ROOT / f"bench/out/sf{args.sf}"
    args.out.mkdir(parents=True, exist_ok=True)
    steps = {"dump": dump, "run": run, "report": report}
    for name in steps if args.command == "all" else [args.command]:
        steps[name](args)


if __name__ == "__main__":
    main()
