use sqlx::SqlitePool;
use crate::dashboard::SharedDashboard;

/// Flat DTO for SQLite storage. Maps to the `backend_state` table.
#[derive(sqlx::FromRow)]
pub struct PersistedBackend {
    pub url: String,
    pub request_count: i64,
    pub error_count: i64,
    pub failed_count: i64,
    pub circuit_state: String,
}

/// Creates the `backend_state` table if it doesn't exist.
pub async fn init_db(pool: &SqlitePool) {
    sqlx::query(
        "CREATE TABLE IF NOT EXISTS backend_state (
            url TEXT PRIMARY KEY,
            request_count INTEGER NOT NULL DEFAULT 0,
            error_count   INTEGER NOT NULL DEFAULT 0,
            failed_count  INTEGER NOT NULL DEFAULT 0,
            circuit_state TEXT NOT NULL DEFAULT 'closed'
        )"
    )
    .execute(pool)
    .await
    .expect("Failed to create backend_state table");
}

/// Loads all saved backend state from SQLite.
pub async fn load_state(pool: &SqlitePool) -> Vec<PersistedBackend> {
    sqlx::query_as::<_, PersistedBackend>("SELECT * FROM backend_state")
        .fetch_all(pool)
        .await
        .unwrap_or_default()
}

/// The rows to persist, copied out of the dashboard so no lock is held while writing.
pub fn snapshot(dashboard: &SharedDashboard) -> Vec<PersistedBackend> {
    let dash = dashboard.lock().unwrap();
    dash.backends.iter().map(|b| PersistedBackend {
        url: b.url.clone(),
        request_count: b.request_count as i64,
        error_count: b.error_count as i64,
        failed_count: b.failed_count as i64,
        circuit_state: b.circuit_state.to_db_string().to_string(),
    }).collect()
}

/// Replaces the saved state with `rows` in one transaction: either the whole new
/// snapshot lands or the previous one stays, never an empty or half-written table.
pub async fn save_state(pool: &SqlitePool, rows: &[PersistedBackend]) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM backend_state").execute(&mut *tx).await?;
    for r in rows {
        sqlx::query(
            "INSERT INTO backend_state (url, request_count, error_count, failed_count, circuit_state)
             VALUES (?, ?, ?, ?, ?)"
        )
        .bind(&r.url)
        .bind(r.request_count)
        .bind(r.error_count)
        .bind(r.failed_count)
        .bind(&r.circuit_state)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await
}

/// Snapshot the dashboard and save it. The one save path: periodic, Ctrl+C and quit.
pub async fn save_dashboard(pool: &SqlitePool, dashboard: &SharedDashboard) {
    if let Err(e) = save_state(pool, &snapshot(dashboard)).await {
        tracing::warn!("could not save backend state: {}", e);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::dashboard::{BackendInfo, CircuitState, DashboardState};
    use sqlx::sqlite::SqlitePoolOptions;

    async fn db() -> SqlitePool {
        let pool = SqlitePoolOptions::new().max_connections(1).connect("sqlite::memory:").await.unwrap();
        init_db(&pool).await;
        pool
    }

    #[tokio::test]
    async fn saved_stats_come_back() {
        let pool = db().await;
        let mut b = BackendInfo::new("http://127.0.0.1:4000", 1, "/".into(), "api");
        b.request_count = 42;
        b.error_count = 3;
        b.circuit_state = CircuitState::HalfOpen;
        save_dashboard(&pool, &DashboardState::for_test(vec![b])).await;

        let rows = load_state(&pool).await;
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].request_count, rows[0].error_count, rows[0].circuit_state.as_str()), (42, 3, "half_open"));
    }

    #[tokio::test]
    async fn a_backend_removed_from_config_is_not_saved_again() {
        let pool = db().await;
        let a = || BackendInfo::new("http://127.0.0.1:4000", 1, "/".into(), "api");
        let b = BackendInfo::new("http://127.0.0.1:4001", 1, "/".into(), "api");
        save_dashboard(&pool, &DashboardState::for_test(vec![a(), b])).await;
        save_dashboard(&pool, &DashboardState::for_test(vec![a()])).await;
        let urls: Vec<String> = load_state(&pool).await.into_iter().map(|r| r.url).collect();
        assert_eq!(urls, ["http://127.0.0.1:4000"]);
    }
}
