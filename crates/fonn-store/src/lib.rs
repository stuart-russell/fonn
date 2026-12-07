use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::{Row, SqlitePool};

use fonn_http::{fetch_channels, fetch_servers, LoginError};
use fonn_model::{ChannelKind, ChannelSummary, ServerSummary};

/// Events emitted by the cache while refreshing in the background.
pub trait EventSink: Send + Sync {
    fn servers_updated(&self, servers: Vec<ServerSummary>);
}

const CACHE_TTL_SECS: i64 = 300;

pub struct Cache {
    pub pool: SqlitePool,
}

impl Cache {
    pub async fn open(path: &std::path::Path) -> Result<Cache, sqlx::Error> {
        let options = SqliteConnectOptions::new()
            .filename(path)
            .create_if_missing(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(5)
            .connect_with(options)
            .await?;
        sqlx::migrate!().run(&pool).await?;
        Ok(Cache { pool })
    }

    pub async fn clear(&self) {
        let _ = sqlx::query("DELETE FROM servers").execute(&self.pool).await;
        let _ = sqlx::query("DELETE FROM channels")
            .execute(&self.pool)
            .await;
    }
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn fresh_cutoff() -> i64 {
    now_secs() - CACHE_TTL_SECS
}

pub async fn get_servers(
    cache: &Cache,
    sink: &Arc<dyn EventSink>,
    token: &str,
) -> Result<Vec<ServerSummary>, LoginError> {
    let rows =
        sqlx::query("SELECT id, name, icon, fetched_at FROM servers ORDER BY fetched_at DESC")
            .fetch_all(&cache.pool)
            .await
            .map_err(|e| LoginError::Other(format!("cache read failed: {e}")))?;

    let summaries: Vec<ServerSummary> = rows
        .iter()
        .map(|row| ServerSummary {
            id: row.get("id"),
            name: row.get("name"),
            icon_url: row.get::<Option<String>, _>("icon"),
        })
        .collect();

    if summaries.is_empty() {
        let fresh_servers = fetch_servers(token).await?;
        replace_servers(cache, &fresh_servers).await;
        Ok(fresh_servers)
    } else {
        let pool = cache.pool.clone();
        let token = token.to_string();
        let sink = Arc::clone(sink);
        tokio::spawn(async move {
            match fetch_servers(&token).await {
                Ok(servers) => {
                    replace_servers(&Cache { pool }, &servers).await;
                    sink.servers_updated(servers);
                }
                Err(e) => eprintln!("[cache] background server refresh failed: {e:?}"),
            }
        });
        Ok(summaries)
    }
}

async fn replace_servers(cache: &Cache, servers: &[ServerSummary]) {
    let fetched_at = now_secs();
    let mut tx = match cache.pool.begin().await {
        Ok(tx) => tx,
        Err(e) => {
            eprintln!("[cache] server cache write failed: {e}");
            return;
        }
    };
    let _ = sqlx::query("DELETE FROM servers").execute(&mut *tx).await;
    for server in servers {
        let _ = sqlx::query(
            "INSERT OR REPLACE INTO servers (id, name, icon, fetched_at) VALUES (?, ?, ?, ?)",
        )
        .bind(&server.id)
        .bind(&server.name)
        .bind(&server.icon_url)
        .bind(fetched_at)
        .execute(&mut *tx)
        .await;
    }
    let _ = tx.commit().await;
}

pub async fn insert_server(cache: &Cache, server: &ServerSummary) {
    let fetched_at = now_secs();
    let _ = sqlx::query(
        "INSERT OR REPLACE INTO servers (id, name, icon, fetched_at) VALUES (?, ?, ?, ?)",
    )
    .bind(&server.id)
    .bind(&server.name)
    .bind(&server.icon_url)
    .bind(fetched_at)
    .execute(&cache.pool)
    .await;
}

pub async fn remove_server(cache: &Cache, guild_id: &str) {
    let _ = sqlx::query("DELETE FROM channels WHERE guild_id = ?")
        .bind(guild_id)
        .execute(&cache.pool)
        .await;
    let _ = sqlx::query("DELETE FROM servers WHERE id = ?")
        .bind(guild_id)
        .execute(&cache.pool)
        .await;
}

pub async fn get_channels(
    cache: &Cache,
    token: &str,
    guild_id: &str,
) -> Result<Vec<ChannelSummary>, LoginError> {
    let rows = sqlx::query(
        "SELECT id, name, kind, parent_id, position, fetched_at FROM channels WHERE guild_id = ? ORDER BY position",
    )
    .bind(guild_id)
    .fetch_all(&cache.pool)
    .await
    .map_err(|e| LoginError::Other(format!("cache read failed: {e}")))?;

    let summaries: Vec<ChannelSummary> = rows
        .iter()
        .map(|row| ChannelSummary {
            id: row.get("id"),
            name: row.get("name"),
            kind: kind_from_str(row.get("kind")),
            parent_id: row.get("parent_id"),
            position: row.get("position"),
        })
        .collect();

    let fresh = !summaries.is_empty()
        && rows
            .iter()
            .any(|row| row.get::<i64, _>("fetched_at") >= fresh_cutoff());

    if summaries.is_empty() {
        let fresh_channels = fetch_channels(token, guild_id).await?;
        replace_channels(cache, guild_id, &fresh_channels).await;
        Ok(fresh_channels)
    } else if fresh {
        Ok(summaries)
    } else {
        let pool = cache.pool.clone();
        let token = token.to_string();
        let guild_id = guild_id.to_string();
        tokio::spawn(async move {
            match fetch_channels(&token, &guild_id).await {
                Ok(channels) => replace_channels(&Cache { pool }, &guild_id, &channels).await,
                Err(e) => eprintln!("[cache] background channel refresh failed: {e:?}"),
            }
        });
        Ok(summaries)
    }
}

async fn replace_channels(cache: &Cache, guild_id: &str, channels: &[ChannelSummary]) {
    let fetched_at = now_secs();
    let mut tx = match cache.pool.begin().await {
        Ok(tx) => tx,
        Err(e) => {
            eprintln!("[cache] channel cache write failed: {e}");
            return;
        }
    };
    let _ = sqlx::query("DELETE FROM channels WHERE guild_id = ?")
        .bind(guild_id)
        .execute(&mut *tx)
        .await;
    for channel in channels {
        let _ = sqlx::query(
            "INSERT OR REPLACE INTO channels (id, guild_id, name, kind, parent_id, position, fetched_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(&channel.id)
        .bind(guild_id)
        .bind(&channel.name)
        .bind(kind_to_str(channel.kind))
        .bind(&channel.parent_id)
        .bind(channel.position)
        .bind(fetched_at)
        .execute(&mut *tx)
        .await;
    }
    let _ = tx.commit().await;
}

fn kind_to_str(kind: ChannelKind) -> &'static str {
    match kind {
        ChannelKind::Text => "text",
        ChannelKind::Voice => "voice",
        ChannelKind::Category => "category",
        ChannelKind::Other => "other",
    }
}

fn kind_from_str(kind: &str) -> ChannelKind {
    match kind {
        "text" => ChannelKind::Text,
        "voice" => ChannelKind::Voice,
        "category" => ChannelKind::Category,
        _ => ChannelKind::Other,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kind_round_trips() {
        for kind in [
            ChannelKind::Text,
            ChannelKind::Voice,
            ChannelKind::Category,
            ChannelKind::Other,
        ] {
            assert_eq!(kind_from_str(kind_to_str(kind)), kind);
        }
    }

    #[test]
    fn unknown_kind_is_other() {
        assert_eq!(kind_from_str("garbage"), ChannelKind::Other);
    }
}
