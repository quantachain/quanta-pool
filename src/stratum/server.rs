use tokio::net::TcpListener;
use std::sync::Arc;
use crate::job::manager::JobManager;
use crate::stratum::connection::MinerConnection;
use crate::share::database::ShareDatabase;

pub struct StratumServer {
    listen_addr: String,
    job_manager: Arc<JobManager>,
    db: ShareDatabase,
}

impl StratumServer {
    pub fn new(listen_addr: String, job_manager: Arc<JobManager>, db: ShareDatabase) -> Self {
        Self {
            listen_addr,
            job_manager,
            db,
        }
    }

    pub async fn start(&self) {
        let listener = TcpListener::bind(&self.listen_addr).await.expect("Failed to bind stratum server");
        tracing::info!("Stratum-Q server listening on {}", self.listen_addr);

        loop {
            match listener.accept().await {
                Ok((stream, addr)) => {
                    tracing::debug!("New Stratum connection from {}", addr);
                    let job_manager_clone = self.job_manager.clone();
                    let db_clone = self.db.clone();
                    tokio::spawn(async move {
                        let connection = MinerConnection::new(stream, job_manager_clone, db_clone);
                        if let Err(e) = connection.process().await {
                            tracing::debug!("Stratum connection closed cleanly: {}", e);
                        }
                    });
                }
                Err(e) => {
                    tracing::error!("Failed to accept Stratum connection: {}", e);
                }
            }
        }
    }
}
