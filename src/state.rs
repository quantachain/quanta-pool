use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BlockTemplate {
    pub index: u64,
    pub previous_hash: String,
    pub timestamp: i64,
    pub difficulty: u32,
    pub state_root: String,
    // Add raw block representation here if needed, or build it dynamically
}
