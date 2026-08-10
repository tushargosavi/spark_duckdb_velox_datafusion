mod execute;
mod plan_service;
mod rewrite;
mod rewrite_extract;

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
