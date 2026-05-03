use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use crate::job::manager::JobManager;
use crate::stratum::messages::{StratumRequest, StratumResponse, NotifyParams, SubmitParams};
use crate::share::validator::{validate_share, ShareResult};
use quanta::core::block::Block;
use std::time::Instant;
use dashmap::DashMap;
use tokio::sync::mpsc;
use tokio::time::Duration;

use crate::share::database::ShareDatabase;

pub struct MinerConnection {
    stream: Option<TcpStream>,
    job_manager: Arc<JobManager>,
    db: ShareDatabase,
    worker_id: Option<i64>,
    worker_name: Option<String>,
    subscribed: bool,
    authorized: bool,
}

impl MinerConnection {
    pub fn new(stream: TcpStream, job_manager: Arc<JobManager>, db: ShareDatabase) -> Self {
        Self {
            stream: Some(stream),
            job_manager,
            db,
            worker_id: None,
            worker_name: None,
            subscribed: false,
            authorized: false,
        }
    }

    pub async fn process(mut self) -> Result<(), std::io::Error> {
        // Take the stream out of the Option so we can split it into owned halves
        let stream = self.stream.take().expect("Stream already taken");
        let (reader, mut writer) = stream.into_split();
        let mut reader = BufReader::new(reader);
        let mut line = String::new();

        // Channel for pushing jobs from JobManager polling loop to this connection
        let (tx, mut rx) = mpsc::channel::<crate::job::manager::MiningJob>(10);
        let active_jobs_sent = DashMap::new();

        // Spawn a task that watches for new jobs and sends them
        let jm_clone = self.job_manager.clone();
        tokio::spawn(async move {
            let mut last_job_id = String::new();
            loop {
                if let Some(job) = jm_clone.get_current_job().await {
                    if job.job_id != last_job_id {
                        last_job_id = job.job_id.clone();
                        let _ = tx.send(job).await;
                    }
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        });

        loop {
            tokio::select! {
                result = reader.read_line(&mut line) => {
                    let bytes_read = result?;
                    if bytes_read == 0 {
                        break; // EOF
                    }
                    if let Err(e) = self.handle_request(&line, &mut writer).await {
                        tracing::debug!("Request handling error: {}", e);
                    }
                    line.clear();
                }
                Some(job) = rx.recv() => {
                    if self.authorized {
                        active_jobs_sent.insert(job.job_id.clone(), Instant::now());
                        self.send_job(&job, &mut writer).await?;
                    }
                }
            }
        }
        Ok(())
    }

    async fn handle_request(
        &mut self,
        line: &str,
        writer: &mut tokio::net::tcp::OwnedWriteHalf,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let req: StratumRequest = serde_json::from_str(line)?;
        let mut res = StratumResponse {
            id: req.id,
            result: None,
            error: None,
        };

        match req.method.as_str() {
            "mining.subscribe" => {
                self.subscribed = true;
                res.result = Some(serde_json::json!(true));
            }
            "mining.authorize" => {
                if !self.subscribed {
                    res.error = Some(serde_json::json!([25, "Not subscribed", null]));
                } else {
                    let params = req.params.as_array().ok_or("Invalid params")?;
                    if let Some(worker) = params.get(0).and_then(|v| v.as_str()) {
                        let parts: Vec<&str> = worker.split('.').collect();
                        let address = parts.get(0).unwrap_or(&"unknown");
                        let worker_name = parts.get(1).unwrap_or(&"default");

                        match self.db.get_or_create_worker(address, worker_name).await {
                            Ok(id) => {
                                self.worker_id = Some(id);
                                self.worker_name = Some(worker.to_string());
                                self.authorized = true;
                                res.result = Some(serde_json::json!(true));
                                tracing::info!("Worker authorized: {} (DB id: {})", worker, id);
                                
                                // Send current difficulty
                                let diff_req = StratumRequest {
                                    id: None,
                                    method: "mining.set_difficulty".to_string(),
                                    params: serde_json::json!([4096]), // Example static diff
                                };
                                let diff_str = format!("{}\n", serde_json::to_string(&diff_req).unwrap());
                                writer.write_all(diff_str.as_bytes()).await?;
                                
                                // Immediately send the current job if one exists
                                if let Some(job) = self.job_manager.get_current_job().await {
                                    self.send_job(&job, writer).await?;
                                }
                            }
                            Err(e) => {
                                tracing::error!("Database error authorizing worker {}: {}", worker, e);
                                res.error = Some(serde_json::json!([20, "Database error", null]));
                            }
                        }
                    } else {
                        res.error = Some(serde_json::json!([20, "Invalid params", null]));
                    }
                }
            }
            "mining.submit" => {
                if !self.authorized {
                    res.error = Some(serde_json::json!([24, "Unauthorized", null]));
                } else {
                    let params: SubmitParams = serde_json::from_value(req.params)?;
                    let nonce = u64::from_str_radix(&params.nonce, 16)?;

                    if let Some(job) = self.job_manager.get_job(&params.job_id) {
                        match validate_share(&job, nonce) {
                            ShareResult::BlockFound(n) => {
                                tracing::info!("BLOCK FOUND by worker {}", self.worker_name.as_deref().unwrap_or("unknown"));
                                let mut solved_block = job.block_template.clone();
                                solved_block.nonce = n;
                                solved_block.hash = solved_block.calculate_hash();
                                
                                // Submit to node
                                let solved = solved_block.clone();
                                let jm = self.job_manager.clone();
                                tokio::spawn(async move {
                                    if let Err(e) = jm.node_client.submit_block(&solved).await {
                                        tracing::error!("Failed to submit block to node: {}", e);
                                    } else {
                                        tracing::info!("Block {} successfully accepted by network!", solved.index);
                                    }
                                });
                                
                                if let Some(wid) = self.worker_id {
                                    let _ = self.db.record_share(wid, &params.job_id, nonce, job.pool_difficulty as f64, job.block_template.index, true).await;
                                }
                                res.result = Some(serde_json::json!(true));
                            }
                            ShareResult::ValidShare => {
                                tracing::debug!("Valid share from {}", self.worker_name.as_deref().unwrap_or("unknown"));
                                if let Some(wid) = self.worker_id {
                                    if let Err(e) = self.db.record_share(wid, &params.job_id, nonce, job.pool_difficulty as f64, job.block_template.index, false).await {
                                        tracing::error!("Failed to record share: {}", e);
                                    }
                                }
                                res.result = Some(serde_json::json!(true));
                            }
                            ShareResult::LowDifficulty => {
                                tracing::debug!("Low difficulty share rejected");
                                res.error = Some(serde_json::json!([23, "Low difficulty share", null]));
                            }
                            ShareResult::StaleJob => {
                                tracing::debug!("Stale share rejected");
                                res.error = Some(serde_json::json!([21, "Job not found", null]));
                            }
                        }
                    } else {
                        res.error = Some(serde_json::json!([21, "Job not found", null]));
                    }
                }
            }
            _ => {
                res.error = Some(serde_json::json!([20, "Method not found", null]));
            }
        }

        let res_str = format!("{}\n", serde_json::to_string(&res).unwrap());
        writer.write_all(res_str.as_bytes()).await?;
        Ok(())
    }
    
    async fn send_job(
        &self, 
        job: &crate::job::manager::MiningJob, 
        writer: &mut tokio::net::tcp::OwnedWriteHalf
    ) -> Result<(), std::io::Error> {
        let notify = StratumRequest {
            id: None,
            method: "mining.notify".to_string(),
            params: serde_json::json!([
                job.job_id,
                job.block_template.previous_hash,
                job.block_template.state_root,
                format!("{:x}", job.block_template.timestamp),
                job.network_difficulty,
                job.pool_difficulty,
                true // clean_jobs
            ]),
        };
        let notify_str = format!("{}\n", serde_json::to_string(&notify).unwrap());
        writer.write_all(notify_str.as_bytes()).await?;
        Ok(())
    }
}
