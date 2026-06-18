# DataFusion Substrait Executor Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add a standalone Rust DataFusion server that executes Spark→Substrait plans over Arrow Flight (port 33334), so the existing round-trip test suites run against both DuckDB and DataFusion.

**Architecture:** A new `datafusion-server/` Cargo crate implements `arrow-flight`'s `FlightService`. Its `do_get` decodes the Substrait `Plan` protobuf from the Flight ticket, consumes it into a DataFusion `LogicalPlan` via `datafusion-substrait`, executes it end-to-end against local parquet, and streams Arrow batches back. The Scala test harness is parameterized by engine so the same suites validate both backends. No changes to `SubstraitTranslator` or `FlightSender`.

**Tech Stack:** Rust (DataFusion, datafusion-substrait, arrow-flight, tonic, tokio, prost), Scala/Spark test harness, Arrow Flight.

**Reference spec:** `docs/superpowers/specs/2026-06-18-datafusion-substrait-executor-design.md`

---

## File Structure

| Path | Responsibility | Action |
|------|----------------|--------|
| `datafusion-server/Cargo.toml` | Crate manifest, pinned compatible deps | Create |
| `datafusion-server/src/main.rs` | Tokio runtime; bind Flight server to `0.0.0.0:33334` | Create |
| `datafusion-server/src/execute.rs` | `execute_substrait`: bytes → LogicalPlan → RecordBatches (+ unit test) | Create |
| `datafusion-server/src/plan_service.rs` | `FlightService` impl; `do_get` wires decode→execute→encode | Create |
| `spark-translator/src/test/scala/offload/OffloadEngine.scala` | Engine descriptor (name, exe path, port) + selection | Create |
| `spark-translator/src/test/scala/offload/RoundTripSupport.scala` | Boot selected engines; assert offload == Spark per engine | Modify (rewrite) |
| `bin/datafusion-server.sh` | Build + run the DataFusion server | Create |
| `.gitignore` | Ignore Rust build output | Modify |
| `README.md` | Document the second engine | Modify |

---

## Task 1: Scaffold the Rust crate with a compatible dependency set

**Files:**
- Create: `datafusion-server/Cargo.toml`
- Create: `datafusion-server/src/main.rs`

- [ ] **Step 1: Create the manifest**

`datafusion-server/Cargo.toml`:

```toml
[package]
name = "datafusion-server"
version = "0.1.0"
edition = "2021"

[[bin]]
name = "datafusion-server"
path = "src/main.rs"

[dependencies]
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
prost = "0.13"
futures = "0.3"
# datafusion, datafusion-substrait, arrow-flight, tonic are added & version-aligned in Step 3.
```

- [ ] **Step 2: Create a placeholder main so the crate compiles**

`datafusion-server/src/main.rs`:

```rust
fn main() {
    println!("datafusion-server scaffold");
}
```

- [ ] **Step 3: Add and version-align the DataFusion/Flight dependencies**

`arrow-flight` must use the SAME `arrow` major version that `datafusion` pulls in, and `tonic` must match what `arrow-flight` pulls in — otherwise the types won't unify. Resolve this empirically:

```bash
cd datafusion-server
cargo add datafusion datafusion-substrait
cargo tree -i arrow | head -1     # note the arrow major, e.g. "arrow v54.3.1"
cargo add arrow-flight@<arrow-major>   # e.g. cargo add arrow-flight@54
cargo tree -i tonic | head -1     # note the tonic major pulled by arrow-flight, e.g. "tonic v0.12.3"
cargo add tonic@<tonic-major>     # e.g. cargo add tonic@0.12
```

- [ ] **Step 4: Verify it builds**

Run: `cd datafusion-server && cargo build`
Expected: compiles cleanly, prints no errors; produces `target/debug/datafusion-server`.

- [ ] **Step 5: Commit**

```bash
git add datafusion-server/Cargo.toml datafusion-server/Cargo.lock datafusion-server/src/main.rs
git commit -m "feat(datafusion-server): scaffold crate with aligned deps"
```

---

## Task 2: Implement `execute_substrait` with a round-trip unit test (TDD)

This is the core: decode plan bytes, consume into a `LogicalPlan`, execute, return batches. The unit test produces a Substrait plan with DataFusion's own producer (a `NamedTable` scan) and runs it back through the function — validating the decode→consume→execute→collect pipeline without needing Spark. (Spark's plans use `LocalFiles` scans; that path is validated by the Scala e2e in Task 5.)

**Files:**
- Create: `datafusion-server/src/execute.rs`
- Modify: `datafusion-server/src/main.rs` (declare the module)

- [ ] **Step 1: Declare the module in main.rs**

Replace `datafusion-server/src/main.rs` with:

```rust
mod execute;

fn main() {
    println!("datafusion-server scaffold");
}
```

- [ ] **Step 2: Write the failing test + an empty function**

`datafusion-server/src/execute.rs`:

```rust
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::error::{DataFusionError, Result};
use datafusion::prelude::SessionContext;
use datafusion_substrait::logical_plan::consumer::from_substrait_plan;
use datafusion_substrait::substrait::proto::Plan;
use prost::Message;

/// Decode Substrait plan bytes, consume into a DataFusion `LogicalPlan`, execute
/// end-to-end, and return the materialized record batches. The provided context
/// supplies scan resolution (LocalFiles paths are read directly from the plan).
pub async fn execute_substrait(ctx: &SessionContext, plan_bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    let _ = (ctx, plan_bytes, Plan::default());
    let _ = |e: prost::DecodeError| DataFusionError::Execution(e.to_string());
    let _ = from_substrait_plan;
    let _: fn(&Plan) -> Vec<u8> = |p| p.encode_to_vec();
    todo!("implement in step 4")
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::prelude::*;
    use datafusion_substrait::logical_plan::producer::to_substrait_plan;

    #[tokio::test]
    async fn scan_roundtrip_returns_all_rows() {
        let path = std::env::temp_dir()
            .join("df_substrait_scan_test.parquet")
            .to_str()
            .unwrap()
            .to_string();
        let _ = std::fs::remove_file(&path);

        // Write a 5-row parquet via DataFusion.
        let producer_ctx = SessionContext::new();
        producer_ctx
            .sql(&format!(
                "COPY (SELECT * FROM (VALUES (0),(1),(2),(3),(4)) t(id)) \
                 TO '{path}' STORED AS PARQUET"
            ))
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();

        // Produce a Substrait plan for "SELECT id FROM data".
        producer_ctx
            .register_parquet("data", &path, ParquetReadOptions::default())
            .await
            .unwrap();
        let df = producer_ctx.sql("SELECT id FROM data").await.unwrap();
        let substrait = to_substrait_plan(df.logical_plan(), &producer_ctx.state()).unwrap();
        let bytes = substrait.encode_to_vec();

        // Consume + execute in a FRESH context (table re-registered by name).
        let exec_ctx = SessionContext::new();
        exec_ctx
            .register_parquet("data", &path, ParquetReadOptions::default())
            .await
            .unwrap();
        let batches = execute_substrait(&exec_ctx, &bytes).await.unwrap();

        let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        assert_eq!(rows, 5, "expected all 5 rows back");

        let _ = std::fs::remove_file(&path);
    }
}
```

- [ ] **Step 3: Run the test to verify it fails**

Run: `cd datafusion-server && cargo test scan_roundtrip_returns_all_rows`
Expected: FAIL — panics at `todo!("implement in step 4")`.

- [ ] **Step 4: Implement `execute_substrait`**

Replace the function body (keep the `use` block and the `#[cfg(test)]` module):

```rust
pub async fn execute_substrait(ctx: &SessionContext, plan_bytes: &[u8]) -> Result<Vec<RecordBatch>> {
    let plan = Plan::decode(plan_bytes)
        .map_err(|e| DataFusionError::Execution(format!("decode substrait plan: {e}")))?;
    let logical_plan = from_substrait_plan(&ctx.state(), &plan).await?;
    let df = ctx.execute_logical_plan(logical_plan).await?;
    let batches = df.collect().await?;
    Ok(batches)
}
```

> Version note: in some `datafusion-substrait` releases `from_substrait_plan` takes `&SessionState` (use `&ctx.state()` as above); in others it takes `&SessionContext` (use `&ctx`) or a `&impl SubstraitConsumer`. If it fails to compile, check the signature for your resolved version with `cargo doc --open -p datafusion-substrait` and adapt this one line.

- [ ] **Step 5: Run the test to verify it passes**

Run: `cd datafusion-server && cargo test scan_roundtrip_returns_all_rows`
Expected: PASS — `test result: ok. 1 passed`.

- [ ] **Step 6: Commit**

```bash
git add datafusion-server/src/execute.rs datafusion-server/src/main.rs datafusion-server/Cargo.lock
git commit -m "feat(datafusion-server): execute_substrait with round-trip unit test"
```

---

## Task 3: Implement the Flight server (`do_get`) and bootstrap

**Files:**
- Create: `datafusion-server/src/plan_service.rs`
- Modify: `datafusion-server/src/main.rs`

- [ ] **Step 1: Implement the FlightService**

`datafusion-server/src/plan_service.rs`:

```rust
use arrow_flight::encode::FlightDataEncoderBuilder;
use arrow_flight::error::FlightError;
use arrow_flight::flight_service_server::FlightService;
use arrow_flight::{
    Action, ActionType, Criteria, Empty, FlightData, FlightDescriptor, FlightInfo,
    HandshakeRequest, HandshakeResponse, PollInfo, PutResult, SchemaResult, Ticket,
};
use datafusion::prelude::SessionContext;
use futures::{stream::BoxStream, StreamExt, TryStreamExt};
use tonic::{Request, Response, Status, Streaming};

use crate::execute::execute_substrait;

/// Stateless Flight service: each `do_get` carries a complete Substrait plan
/// whose scans embed their parquet paths, so a fresh context per request needs
/// no pre-registered tables.
pub struct PlanService;

#[tonic::async_trait]
impl FlightService for PlanService {
    type HandshakeStream = BoxStream<'static, Result<HandshakeResponse, Status>>;
    type ListFlightsStream = BoxStream<'static, Result<FlightInfo, Status>>;
    type DoGetStream = BoxStream<'static, Result<FlightData, Status>>;
    type DoPutStream = BoxStream<'static, Result<PutResult, Status>>;
    type DoActionStream = BoxStream<'static, Result<arrow_flight::Result, Status>>;
    type ListActionsStream = BoxStream<'static, Result<ActionType, Status>>;
    type DoExchangeStream = BoxStream<'static, Result<FlightData, Status>>;

    async fn do_get(
        &self,
        request: Request<Ticket>,
    ) -> Result<Response<Self::DoGetStream>, Status> {
        let ticket = request.into_inner();
        let ctx = SessionContext::new();
        let batches = execute_substrait(&ctx, ticket.ticket.as_ref())
            .await
            .map_err(|e| Status::internal(format!("execute substrait: {e}")))?;

        let schema = match batches.first() {
            Some(b) => b.schema(),
            None => return Err(Status::internal("plan produced no result schema")),
        };
        let input = futures::stream::iter(batches.into_iter().map(Ok::<_, FlightError>));
        let flight_stream = FlightDataEncoderBuilder::new()
            .with_schema(schema)
            .build(input)
            .map_err(|e| Status::internal(e.to_string()));
        Ok(Response::new(flight_stream.boxed()))
    }

    async fn handshake(
        &self,
        _: Request<Streaming<HandshakeRequest>>,
    ) -> Result<Response<Self::HandshakeStream>, Status> {
        Err(Status::unimplemented("handshake"))
    }
    async fn list_flights(
        &self,
        _: Request<Criteria>,
    ) -> Result<Response<Self::ListFlightsStream>, Status> {
        Err(Status::unimplemented("list_flights"))
    }
    async fn get_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<FlightInfo>, Status> {
        Err(Status::unimplemented("get_flight_info"))
    }
    async fn poll_flight_info(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<PollInfo>, Status> {
        Err(Status::unimplemented("poll_flight_info"))
    }
    async fn get_schema(
        &self,
        _: Request<FlightDescriptor>,
    ) -> Result<Response<SchemaResult>, Status> {
        Err(Status::unimplemented("get_schema"))
    }
    async fn do_put(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoPutStream>, Status> {
        Err(Status::unimplemented("do_put"))
    }
    async fn do_action(
        &self,
        _: Request<Action>,
    ) -> Result<Response<Self::DoActionStream>, Status> {
        Err(Status::unimplemented("do_action"))
    }
    async fn list_actions(
        &self,
        _: Request<Empty>,
    ) -> Result<Response<Self::ListActionsStream>, Status> {
        Err(Status::unimplemented("list_actions"))
    }
    async fn do_exchange(
        &self,
        _: Request<Streaming<FlightData>>,
    ) -> Result<Response<Self::DoExchangeStream>, Status> {
        Err(Status::unimplemented("do_exchange"))
    }
}
```

> Version note: if `with_schema` is not found on the builder for your arrow-flight version, drop that line — the encoder infers the schema from the first batch. The empty-result guard above already covers the zero-batch case for this increment.

- [ ] **Step 2: Wire up the server in main.rs**

Replace `datafusion-server/src/main.rs` with:

```rust
mod execute;
mod plan_service;

use std::net::SocketAddr;

use arrow_flight::flight_service_server::FlightServiceServer;
use tonic::transport::Server;

use plan_service::PlanService;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let port: u16 = std::env::var("DATAFUSION_FLIGHT_PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(33334);
    let addr: SocketAddr = format!("0.0.0.0:{port}").parse()?;

    println!("datafusion flight_server listening on grpc://{addr}");
    Server::builder()
        .add_service(FlightServiceServer::new(PlanService))
        .serve(addr)
        .await?;
    Ok(())
}
```

- [ ] **Step 3: Build the server**

Run: `cd datafusion-server && cargo build --release`
Expected: compiles; produces `target/release/datafusion-server`.

- [ ] **Step 4: Smoke-test that it boots and listens**

Run:
```bash
cd datafusion-server
./target/release/datafusion-server &
SRV=$!
sleep 1
# Confirm the port is open, then stop the server.
(exec 3<>/dev/tcp/127.0.0.1/33334) && echo "PORT OPEN" || echo "PORT CLOSED"
kill $SRV
```
Expected: prints the "listening on grpc://0.0.0.0:33334" line and `PORT OPEN`.

- [ ] **Step 5: Commit**

```bash
git add datafusion-server/src/plan_service.rs datafusion-server/src/main.rs datafusion-server/Cargo.lock
git commit -m "feat(datafusion-server): Arrow Flight do_get serving Substrait plans on :33334"
```

---

## Task 4: Parameterize the Scala test harness by engine

Introduce an `OffloadEngine` descriptor and rewrite `RoundTripSupport` to boot the selected engine(s) and assert the offloaded result matches Spark for each. Test bodies in the existing IT suites do not change. DuckDB stays green.

**Files:**
- Create: `spark-translator/src/test/scala/offload/OffloadEngine.scala`
- Modify (rewrite): `spark-translator/src/test/scala/offload/RoundTripSupport.scala`

- [ ] **Step 1: Add the engine descriptor**

`spark-translator/src/test/scala/offload/OffloadEngine.scala`:

```scala
package offload

/** A backend offload engine: how to launch its Flight server and where it listens. */
case class OffloadEngine(name: String, exePath: String, port: Int)

object OffloadEngine {
  val DuckDb: OffloadEngine =
    OffloadEngine("duckdb", "../duckdb-server/build/flight_server", 33333)
  val DataFusion: OffloadEngine =
    OffloadEngine("datafusion", "../datafusion-server/target/release/datafusion-server", 33334)

  /** Engines under test. Override with -Doffload.engines=duckdb,datafusion (default: both). */
  def selected(): Seq[OffloadEngine] = {
    val all = Map("duckdb" -> DuckDb, "datafusion" -> DataFusion)
    Option(System.getProperty("offload.engines")) match {
      case Some(csv) => csv.split(",").map(_.trim).filter(_.nonEmpty).map(all).toList
      case None      => List(DuckDb, DataFusion)
    }
  }
}
```

- [ ] **Step 2: Rewrite RoundTripSupport to boot engines and compare per engine**

Replace the entire contents of `spark-translator/src/test/scala/offload/RoundTripSupport.scala`:

```scala
package offload

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.{BeforeAndAfterAll, Suite}

import java.net.{InetSocketAddress, Socket}
import java.nio.file.Paths

/**
 * Boots the selected offload engine server(s) once per suite and provides a
 * Spark-vs-offload value comparison run against each engine. Suites run
 * sequentially (scalatest default), so the fixed ports are safe.
 */
trait RoundTripSupport extends BeforeAndAfterAll { this: Suite =>
  protected val host = "127.0.0.1"
  protected def engines: Seq[OffloadEngine] = OffloadEngine.selected()

  private var servers: Map[OffloadEngine, Process] = Map.empty
  protected var spark: SparkSession = _

  override def beforeAll(): Unit = {
    super.beforeAll()
    servers = engines.map { eng =>
      val exe = Paths.get(eng.exePath).toAbsolutePath.toString
      val proc = new ProcessBuilder(exe).inheritIO().start()
      if (!waitForPort(host, eng.port, 30000)) {
        proc.destroy()
        throw new RuntimeException(s"${eng.name} server did not open port ${eng.port} in time")
      }
      eng -> proc
    }.toMap
    // local[*] uses all cores so the native-Spark baseline is a fair comparison
    // against engines that also use all cores by default.
    spark = SparkSession.builder().master("local[*]").appName(suiteName).getOrCreate()
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
    } finally {
      servers.values.foreach(_.destroy())
      super.afterAll()
    }
  }

  /** Canonical, order-independent comparison of the offloaded result vs Spark,
    * asserted for every selected engine. */
  protected def assertOffloadMatchesSpark(df: DataFrame): Unit = {
    val sparkRows: List[List[String]] =
      df.collect().toList.map { row =>
        (0 until row.size).map { i =>
          val o = row.get(i)
          if (o == null) "∅" else o.toString
        }.toList
      }
    val bytes = SubstraitTranslator.toProtoBytes(df)
    engines.foreach { eng =>
      val offloadRows = FlightSender.sendAndCollectRows(host, eng.port, bytes)
      assert(
        RowCompare.equalUnordered(sparkRows, offloadRows),
        s"[${eng.name}] offload mismatch\n" + RowCompare.describe(sparkRows, offloadRows)
      )
    }
  }

  /** Poll a TCP connect until the server's Flight port accepts connections. */
  private def waitForPort(host: String, port: Int, timeoutMs: Int): Boolean = {
    val deadline = System.currentTimeMillis() + timeoutMs
    while (System.currentTimeMillis() < deadline) {
      val s = new Socket()
      try {
        s.connect(new InetSocketAddress(host, port), 500)
        return true
      } catch {
        case _: Throwable => Thread.sleep(200)
      } finally {
        try s.close()
        catch { case _: Throwable => () }
      }
    }
    false
  }
}
```

- [ ] **Step 3: Verify the harness compiles and DuckDB-only suites still pass**

First confirm the DuckDB server is built (`duckdb-server/build/flight_server` exists; if not, build per README). Then run the existing suites against DuckDB only:

Run:
```bash
cd spark-translator
export JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem"
export PATH="$JAVA_HOME/bin:$PATH"
mvn -q -Doffload.engines=duckdb test
```
Expected: `ScanRoundTripIT`, `FilterProjectIT`, `AggregateIT`, `JoinIT` all PASS (no regression from the rewrite).

- [ ] **Step 4: Commit**

```bash
git add spark-translator/src/test/scala/offload/OffloadEngine.scala spark-translator/src/test/scala/offload/RoundTripSupport.scala
git commit -m "test(harness): parameterize RoundTripSupport by offload engine"
```

---

## Task 5: Validate the four round-trips against DataFusion

Run the scan suite against DataFusion first to de-risk `LocalFiles` scan resolution, then the rest. No new test code — the existing suites already drive both engines through the rewritten harness.

**Files:** none (validation task; contingency may modify `datafusion-server/src/execute.rs`).

- [ ] **Step 1: Build both servers**

```bash
( cd duckdb-server && cmake --build build )
( cd datafusion-server && cargo build --release )
```
Expected: both binaries present.

- [ ] **Step 2: Run the scan suite against DataFusion only (de-risk LocalFiles)**

Run:
```bash
cd spark-translator
export JAVA_HOME="$HOME/.sdkman/candidates/java/17.0.19-tem"
export PATH="$JAVA_HOME/bin:$PATH"
mvn -q -Doffload.engines=datafusion -Dsuites=offload.ScanRoundTripIT test
```
Expected: `ScanRoundTripIT` PASS.

**Contingency — only if Step 2 fails with a Substrait consumer error about the read/scan type** (DataFusion could not resolve Spark's `LocalFiles` scan):

1. Capture the exact error and inspect the scan shape. Add a temporary debug print to `execute_substrait` right after decode:
   ```rust
   eprintln!("substrait plan:\n{plan:#?}");
   ```
   Re-run Step 2, read the `ReadRel` `read_type` (`LocalFiles { items: [ FileOrFiles { path/uri ... } ] }`), then remove the debug line.

2. Implement a pre-consume registration pass in `datafusion-server/src/execute.rs`: walk the decoded plan's relations, and for each `ReadRel` whose `read_type` is `LocalFiles`, register each parquet path as a named table whose name matches the `ReadRel`'s `named_table`/`base_schema` expectation, then let the consumer resolve it. Concretely, add and call before `from_substrait_plan`:
   ```rust
   use datafusion::prelude::ParquetReadOptions;
   use datafusion_substrait::substrait::proto::read_rel::ReadType;
   use datafusion_substrait::substrait::proto::rel::RelType;
   use datafusion_substrait::substrait::proto::{Rel, plan_rel::RelType as PlanRelType};

   async fn register_local_files(ctx: &SessionContext, plan: &Plan) -> Result<()> {
       for pr in &plan.relations {
           if let Some(rel) = match &pr.rel_type {
               Some(PlanRelType::Root(r)) => r.input.as_deref(),
               Some(PlanRelType::Rel(r)) => Some(r),
               None => None,
           } {
               register_rel(ctx, rel).await?;
           }
       }
       Ok(())
   }

   fn register_rel<'a>(
       ctx: &'a SessionContext,
       rel: &'a Rel,
   ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + 'a>> {
       Box::pin(async move {
           match &rel.rel_type {
               Some(RelType::Read(read)) => {
                   if let Some(ReadType::LocalFiles(lf)) = &read.read_type {
                       for (i, f) in lf.items.iter().enumerate() {
                           let path = f.path_type.as_ref().map(|p| format!("{p:?}")).unwrap_or_default();
                           // Extract the concrete path string from path_type (UriFile/UriPath),
                           // then register it; name it to match the plan's table reference.
                           let name = format!("t{i}");
                           ctx.register_parquet(&name, &path, ParquetReadOptions::default()).await?;
                       }
                   }
               }
               Some(RelType::Filter(r)) => if let Some(i) = &r.input { register_rel(ctx, i).await?; },
               Some(RelType::Project(r)) => if let Some(i) = &r.input { register_rel(ctx, i).await?; },
               Some(RelType::Aggregate(r)) => if let Some(i) = &r.input { register_rel(ctx, i).await?; },
               Some(RelType::Join(r)) => {
                   if let Some(l) = &r.left { register_rel(ctx, l).await?; }
                   if let Some(rr) = &r.right { register_rel(ctx, rr).await?; }
               }
               _ => {}
           }
           Ok(())
       })
   }
   ```
   This contingency is genuinely shape-dependent; use the `{plan:#?}` dump from sub-step 1 to fill in the exact path extraction and table-name matching for your resolved versions. If the consumer already handles `LocalFiles` (the expected case), skip this entirely.

3. Re-run Step 2 until `ScanRoundTripIT` passes, then commit the fallback:
   ```bash
   git add datafusion-server/src/execute.rs datafusion-server/Cargo.lock
   git commit -m "feat(datafusion-server): register LocalFiles parquet scans before consume"
   ```

- [ ] **Step 3: Run all four suites against DataFusion only**

Run:
```bash
cd spark-translator
mvn -q -Doffload.engines=datafusion test
```
Expected: `ScanRoundTripIT`, `FilterProjectIT`, `AggregateIT`, `JoinIT` all PASS.

> If `AggregateIT` or `JoinIT` fails with an unsupported-Substrait-feature error from DataFusion's consumer, that is a documented coverage gap (not all Spark-emitted Substrait is consumable by every engine). Record it in the README engine table (Task 6) and proceed; do not force it in this increment.

- [ ] **Step 4: Run all four suites against BOTH engines (the goal)**

Run:
```bash
cd spark-translator
mvn -q test
```
Expected: each suite reports PASS for both `[duckdb]` and `[datafusion]` (every passing-coverage assertion runs twice, once per engine).

- [ ] **Step 5: Commit (if any test-only adjustments were needed)**

```bash
git add -A
git commit -m "test: validate four round-trips on both duckdb and datafusion" || echo "nothing to commit"
```

---

## Task 6: Build/run wrapper, gitignore, and docs

**Files:**
- Create: `bin/datafusion-server.sh`
- Modify: `.gitignore`
- Modify: `README.md`

- [ ] **Step 1: Add the run wrapper**

`bin/datafusion-server.sh`:

```bash
#!/usr/bin/env bash
# Build (if needed) and run the DataFusion Substrait Flight server on :33334.
# Override the port with DATAFUSION_FLIGHT_PORT.
set -euo pipefail
cd "$(dirname "$0")/../datafusion-server"
cargo build --release
exec ./target/release/datafusion-server
```

Make it executable:
```bash
chmod +x bin/datafusion-server.sh
```

- [ ] **Step 2: Ignore Rust build output**

Add to `.gitignore` (under a new heading):

```
# Rust / Cargo
datafusion-server/target/
```

(Keep `datafusion-server/Cargo.lock` tracked — it is a binary crate.)

- [ ] **Step 3: Document the second engine in README.md**

Under the `## Layout` list, add:
```
- `datafusion-server/` — Rust Arrow Flight server executing Substrait via DataFusion.
```

Add a new section after the DuckDB build/test instructions:

````markdown
### Rust DataFusion server (second engine)
```bash
cd datafusion-server
cargo build --release          # pulls datafusion + datafusion-substrait from crates.io
cargo test                     # self-contained Substrait round-trip unit test
./target/release/datafusion-server   # serves grpc://0.0.0.0:33334 (DATAFUSION_FLIGHT_PORT overrides)
```

### Running the e2e suites against both engines
```bash
cd spark-translator
mvn test                                   # both duckdb (:33333) and datafusion (:33334)
mvn -Doffload.engines=datafusion test      # datafusion only
mvn -Doffload.engines=duckdb test          # duckdb only
```
DataFusion coverage vs DuckDB (record any consumer gaps found in Task 5 here):

| Round-trip | DuckDB | DataFusion |
|------------|--------|------------|
| scan       | ✅     | ✅ |
| filter+project | ✅ | ✅ |
| aggregate  | ✅     | ✅ |
| join       | ✅     | ✅ |
````

(Update the DataFusion column to match the actual Task 5 results before committing.)

- [ ] **Step 4: Verify scripts and docs**

Run: `bash -n bin/datafusion-server.sh && git check-ignore datafusion-server/target && echo OK`
Expected: prints `datafusion-server/target` then `OK` (script parses; target is ignored).

- [ ] **Step 5: Commit**

```bash
git add bin/datafusion-server.sh .gitignore README.md
git commit -m "docs: build/run wrapper + README for the DataFusion engine"
```

---

## Self-Review notes

- **Spec coverage:** new server crate (Tasks 1–3), `LocalFiles` scan resolution with fallback (Task 5 contingency), engine-parameterized harness (Task 4), four basic round-trips on both engines (Task 5), Rust unit test (Task 2), bin wrapper + docs (Task 6). No translator/`FlightSender` changes (none in plan). All spec sections mapped.
- **Out of scope (per spec):** TPC-H coverage, benchmark timing against DataFusion, dependency vendoring — intentionally deferred.
- **Type consistency:** `execute_substrait(&SessionContext, &[u8]) -> Result<Vec<RecordBatch>>` used identically in Task 2 (definition/test) and Task 3 (`do_get` call via `ticket.ticket.as_ref()`). `OffloadEngine(name, exePath, port)` and `OffloadEngine.selected()` defined in Task 4 Step 1 and consumed in Step 2. `-Doffload.engines` CSV used consistently in Tasks 4–5.
- **Known-fragile spots flagged inline:** `from_substrait_plan` signature, `with_schema` availability, and the `LocalFiles` fallback path traversal are all version-dependent and carry explicit adapt-to-your-version notes.
