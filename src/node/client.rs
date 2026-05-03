use quanta::consensus::blockchain::BlockchainStats;
use quanta::core::block::Block;
use reqwest::{Client, Error};
use std::time::Duration;

pub struct NodeClient {
    client: Client,
    api_url: String,
}

impl NodeClient {
    pub fn new(api_url: String) -> Self {
        Self {
            client: Client::builder()
                .timeout(Duration::from_secs(5))
                .build()
                .unwrap(),
            api_url,
        }
    }

    /// Get the latest blockchain stats (includes current difficulty and height)
    pub async fn get_stats(&self) -> Result<BlockchainStats, Error> {
        let url = format!("{}/api/stats", self.api_url);
        self.client.get(&url).send().await?.json().await
    }

    /// Submit a successfully mined block back to the node
    pub async fn submit_block(&self, block: &Block) -> Result<bool, Error> {
        let url = format!("{}/api/blocks/submit", self.api_url);
        let res = self.client.post(&url).json(block).send().await?;
        Ok(res.status().is_success())
    }

    /// Get an unmined block template for the pool to distribute
    pub async fn get_block_template(&self, miner_address: &str) -> Result<Block, Error> {
        let url = format!("{}/api/mine/template?address={}", self.api_url, miner_address);
        self.client.get(&url).send().await?.json().await
    }
}
