//! Voice transport for Fonn, built on songbird's standalone driver.
//!
//! Fonn owns the user gateway, so we construct songbird's `ConnectionInfo`
//! ourselves from the `VOICE_STATE_UPDATE` and `VOICE_SERVER_UPDATE` events.

use std::num::NonZeroU64;
use std::sync::Mutex;

use songbird::driver::Driver;
use songbird::id::{ChannelId, GuildId, UserId};
use songbird::{Config, ConnectionInfo};

#[derive(Debug, Clone)]
pub struct VoiceConnectionInfo {
    pub guild_id: u64,
    pub channel_id: u64,
    pub session_id: String,
    pub token: String,
    pub endpoint: String,
    pub user_id: u64,
}

pub struct VoiceManager {
    driver: tokio::sync::Mutex<Driver>,
    connected: Mutex<Option<(u64, u64)>>,
}

impl Default for VoiceManager {
    fn default() -> Self {
        Self::new()
    }
}

impl VoiceManager {
    pub fn new() -> Self {
        Self {
            driver: tokio::sync::Mutex::new(Driver::new(Config::default())),
            connected: Mutex::new(None),
        }
    }

    pub async fn join(&self, info: VoiceConnectionInfo) -> Result<(), String> {
        let channel_id = NonZeroU64::new(info.channel_id)
            .ok_or_else(|| "channel id must be non-zero".to_string())?;
        let guild_id = NonZeroU64::new(info.guild_id)
            .ok_or_else(|| "guild id must be non-zero".to_string())?;
        let user_id =
            NonZeroU64::new(info.user_id).ok_or_else(|| "user id must be non-zero".to_string())?;
        let connection = ConnectionInfo {
            channel_id: ChannelId::from(channel_id),
            endpoint: info.endpoint,
            guild_id: GuildId::from(guild_id),
            session_id: info.session_id,
            token: info.token,
            user_id: UserId::from(user_id),
        };
        let mut driver = self.driver.lock().await;
        driver
            .connect(connection)
            .await
            .map_err(|error| error.to_string())?;
        *self.connected.lock().unwrap() = Some((info.guild_id, info.channel_id));
        Ok(())
    }

    pub async fn leave(&self) {
        self.driver.lock().await.leave();
        *self.connected.lock().unwrap() = None;
    }

    pub fn connected(&self) -> Option<(u64, u64)> {
        *self.connected.lock().unwrap()
    }
}
