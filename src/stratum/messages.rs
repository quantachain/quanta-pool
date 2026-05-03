use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct StratumRequest {
    pub id: Option<u64>,
    pub method: String,
    pub params: serde_json::Value,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct StratumResponse {
    pub id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct SubscribeParams {
    pub user_agent: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct AuthorizeParams {
    pub worker_name: String,
    pub password: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct SubmitParams {
    pub worker_name: String,
    pub job_id: String,
    pub nonce: String,
}

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct NotifyParams {
    pub job_id: String,
    pub prev_hash: String,
    pub state_root: String,
    pub timestamp: String,
    pub difficulty_bits: u64,
    pub pool_target_bits: u64,
    pub clean_jobs: bool,
}
