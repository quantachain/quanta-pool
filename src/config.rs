use serde::Deserialize;

#[derive(Debug, Deserialize, Clone)]
pub struct PoolConfig {
    pub pool: PoolSettings,
    pub node: NodeSettings,
    pub stratum: StratumSettings,
    pub vardiff: VarDiffSettings,
    pub wallet: WalletSettings,
    pub api: ApiSettings,
}

#[derive(Debug, Deserialize, Clone)]
pub struct PoolSettings {
    pub name: String,
    pub fee_percent: f64,
    pub payout_threshold_microunits: u64,
    pub payout_interval_blocks: u64,
    pub pplns_window: usize,
}

#[derive(Debug, Deserialize, Clone)]
pub struct NodeSettings {
    pub api_url: String,
    pub rpc_url: String,
    pub network: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct StratumSettings {
    pub listen_addr: String,
    pub max_connections: usize,
    pub job_ttl_seconds: u64,
    pub initial_pool_difficulty: u64,
}

#[derive(Debug, Deserialize, Clone)]
pub struct VarDiffSettings {
    pub target_shares_per_minute: f64,
    pub min_difficulty: u64,
    pub max_difficulty: u64,
    pub adjustment_interval_seconds: u64,
}

#[derive(Debug, Deserialize, Clone)]
pub struct WalletSettings {
    pub pool_wallet_file: String,
}

#[derive(Debug, Deserialize, Clone)]
pub struct ApiSettings {
    pub listen_addr: String,
    pub enable_cors: bool,
}

impl PoolConfig {
    pub fn load(path: &str) -> Result<Self, config::ConfigError> {
        let settings = config::Config::builder()
            .add_source(config::File::with_name(path))
            .build()?;
        settings.try_deserialize()
    }
}
