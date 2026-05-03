use crate::job::manager::MiningJob;
use sha3::{Sha3_256, Digest};
use std::time::Instant;

pub enum ShareResult {
    BlockFound(u64), // nonce
    ValidShare,
    LowDifficulty,
    StaleJob,
}

pub fn validate_share(job: &MiningJob, nonce: u64) -> ShareResult {
    let now = Instant::now();
    // 30s TTL
    if now.duration_since(job.created_at).as_secs() > 30 {
        return ShareResult::StaleJob;
    }

    let mut block = job.block_template.clone();
    block.nonce = nonce;
    
    let hash = block.calculate_hash();
    if hash.len() < 16 {
        return ShareResult::LowDifficulty;
    }

    // Parse the first 16 hex characters (64 bits) of the hash
    let hash_prefix = match u64::from_str_radix(&hash[..16], 16) {
        Ok(v) => v,
        Err(_) => return ShareResult::LowDifficulty,
    };

    let net_target = if job.network_difficulty == 0 { u64::MAX } else { u64::MAX / job.network_difficulty };
    let pool_target = if job.pool_difficulty == 0 { u64::MAX } else { u64::MAX / job.pool_difficulty };

    if hash_prefix <= net_target {
        ShareResult::BlockFound(nonce)
    } else if hash_prefix <= pool_target {
        ShareResult::ValidShare
    } else {
        ShareResult::LowDifficulty
    }
}
