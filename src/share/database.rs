use sqlx::{sqlite::SqlitePoolOptions, SqlitePool, Row};

#[derive(Clone)]
pub struct ShareDatabase {
    pool: SqlitePool,
}

impl ShareDatabase {
    pub async fn new(db_url: &str) -> Result<Self, sqlx::Error> {
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect(db_url)
            .await?;

        let db = Self { pool };
        db.init_schema().await?;
        
        Ok(db)
    }

    async fn init_schema(&self) -> Result<(), sqlx::Error> {
        sqlx::query(
            "CREATE TABLE IF NOT EXISTS workers (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                address TEXT NOT NULL,
                worker_name TEXT NOT NULL,
                first_seen INTEGER NOT NULL,
                last_share INTEGER NOT NULL,
                total_shares INTEGER DEFAULT 0,
                valid_shares INTEGER DEFAULT 0,
                UNIQUE(address, worker_name)
            );"
        )
        .execute(&self.pool)
        .await?;

        sqlx::query(
            "CREATE TABLE IF NOT EXISTS shares (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                worker_id INTEGER REFERENCES workers(id),
                job_id TEXT NOT NULL,
                nonce TEXT NOT NULL,
                difficulty REAL NOT NULL,
                block_height INTEGER NOT NULL,
                is_block_solution BOOLEAN DEFAULT FALSE,
                timestamp INTEGER NOT NULL
            );"
        )
        .execute(&self.pool)
        .await?;

        Ok(())
    }

    pub async fn get_or_create_worker(&self, address: &str, worker_name: &str) -> Result<i64, sqlx::Error> {
        let now = chrono::Utc::now().timestamp();
        
        let row = sqlx::query(
            "INSERT INTO workers (address, worker_name, first_seen, last_share) 
             VALUES (?, ?, ?, ?)
             ON CONFLICT(address, worker_name) DO UPDATE SET last_share = ?
             RETURNING id"
        )
        .bind(address)
        .bind(worker_name)
        .bind(now)
        .bind(now)
        .bind(now)
        .fetch_one(&self.pool)
        .await?;

        Ok(row.get("id"))
    }

    pub async fn record_share(
        &self, 
        worker_id: i64, 
        job_id: &str, 
        nonce: u64, 
        difficulty: f64, 
        height: u64, 
        is_block: bool
    ) -> Result<(), sqlx::Error> {
        let now = chrono::Utc::now().timestamp();

        let mut tx = self.pool.begin().await?;

        sqlx::query(
            "INSERT INTO shares (worker_id, job_id, nonce, difficulty, block_height, is_block_solution, timestamp) 
             VALUES (?, ?, ?, ?, ?, ?, ?)"
        )
        .bind(worker_id)
        .bind(job_id)
        .bind(format!("{:x}", nonce))
        .bind(difficulty)
        .bind(height as i64)
        .bind(is_block)
        .bind(now)
        .execute(&mut *tx)
        .await?;

        sqlx::query(
            "UPDATE workers SET total_shares = total_shares + 1, valid_shares = valid_shares + 1, last_share = ? WHERE id = ?"
        )
        .bind(now)
        .bind(worker_id)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(())
    }
}
