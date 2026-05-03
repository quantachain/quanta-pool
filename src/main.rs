mod config;
mod state;
mod node;
mod job;
mod stratum;
mod share;
mod payout;

use config::PoolConfig;
use node::client::NodeClient;
use job::manager::JobManager;
use stratum::server::StratumServer;
use share::database::ShareDatabase;
use payout::engine::PayoutEngine;
use std::sync::Arc;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt::init();
    tracing::info!("Starting Quanta Mining Pool Server");

    // Load configuration
    let config = PoolConfig::load("pool.toml").unwrap_or_else(|e| {
        tracing::error!("Failed to load config: {}", e);
        std::process::exit(1);
    });

    tracing::info!("Configuration loaded. Name: {}", config.pool.name);
    
    // Get miner address from environment or use a default testnet address
    let pool_address = std::env::var("QUANTA_POOL_ADDRESS")
        .unwrap_or_else(|_| "0x1683be267318d2ddd8cee8df4a4548dcffb1e088".to_string());
    
    // Initialize Node Client
    let node_client = Arc::new(NodeClient::new(config.node.api_url.clone()));
    
    // Initialize Job Manager
    let job_manager = Arc::new(JobManager::new(
        node_client.clone(),
        pool_address,
        config.stratum.job_ttl_seconds,
    ));

    // Initialize Database
    let db = ShareDatabase::new("sqlite:shares.db?mode=rwc").await.unwrap_or_else(|e| {
        tracing::error!("Failed to initialize SQLite database: {}", e);
        std::process::exit(1);
    });

    // Start Job Manager polling task
    let jm_clone = job_manager.clone();
    tokio::spawn(async move {
        jm_clone.start_polling().await;
    });

    // Start Payout Engine if wallet password is provided
    if let Ok(password) = std::env::var("QUANTA_POOL_WALLET_PASSWORD") {
        match PayoutEngine::new(db.clone(), config.clone(), &password) {
            Ok(payout_engine) => {
                let pe = Arc::new(payout_engine);
                tokio::spawn(async move {
                    pe.run().await;
                });
            }
            Err(e) => {
                tracing::warn!("Failed to initialize Payout Engine (check wallet password): {}", e);
                tracing::warn!("Pool will run without automatic payouts.");
            }
        }
    } else {
        tracing::warn!("QUANTA_POOL_WALLET_PASSWORD not set. Running without automatic payouts.");
    }

    // Start Stratum Server
    let stratum_server = StratumServer::new(
        config.stratum.listen_addr.clone(),
        job_manager.clone(),
        db,
    );
    
    // Start Stratum server task (blocking)
    stratum_server.start().await;

    Ok(())
}
