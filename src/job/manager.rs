use quanta::core::block::Block;
use std::sync::Arc;
use tokio::sync::RwLock;
use std::time::{Duration, Instant};
use dashmap::DashMap;
use crate::node::client::NodeClient;

#[derive(Debug, Clone)]
pub struct MiningJob {
    pub job_id: String,
    pub block_template: Block,
    pub network_difficulty: u64,
    pub pool_difficulty: u64,
    pub created_at: Instant,
}

pub struct JobManager {
    pub node_client: Arc<NodeClient>,
    current_job: Arc<RwLock<Option<MiningJob>>>,
    active_jobs: Arc<DashMap<String, MiningJob>>,
    miner_address: String,
    job_ttl: Duration,
}

impl JobManager {
    pub fn new(node_client: Arc<NodeClient>, miner_address: String, job_ttl_seconds: u64) -> Self {
        Self {
            node_client,
            current_job: Arc::new(RwLock::new(None)),
            active_jobs: Arc::new(DashMap::new()),
            miner_address,
            job_ttl: Duration::from_secs(job_ttl_seconds),
        }
    }

    pub async fn get_current_job(&self) -> Option<MiningJob> {
        self.current_job.read().await.clone()
    }

    pub fn get_job(&self, job_id: &str) -> Option<MiningJob> {
        self.active_jobs.get(job_id).map(|j| j.clone())
    }

    pub async fn fetch_new_template(&self) -> Result<MiningJob, reqwest::Error> {
        let template = self.node_client.get_block_template(&self.miner_address).await?;
        
        let job_id = format!("{:016x}", rand::random::<u64>());
        let network_difficulty = template.difficulty as u64; // Should get from stats or template

        let job = MiningJob {
            job_id: job_id.clone(),
            block_template: template,
            network_difficulty,
            pool_difficulty: 4096, // TODO: From config or vardiff
            created_at: Instant::now(),
        };

        // Update current job
        *self.current_job.write().await = Some(job.clone());
        self.active_jobs.insert(job_id.clone(), job.clone());

        // Cleanup stale jobs
        self.cleanup_stale_jobs();

        Ok(job)
    }

    fn cleanup_stale_jobs(&self) {
        let now = Instant::now();
        self.active_jobs.retain(|_, job| now.duration_since(job.created_at) < self.job_ttl);
    }

    pub async fn start_polling(&self) {
        loop {
            match self.fetch_new_template().await {
                Ok(job) => {
                    tracing::debug!("Fetched new job {} for height {}", job.job_id, job.block_template.index);
                }
                Err(e) => {
                    tracing::error!("Failed to fetch block template: {}", e);
                }
            }
            // Poll every 5 seconds or could be WebSocket-driven later
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    }
}
