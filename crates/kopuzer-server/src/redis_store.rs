//! Redis-backed IP login rate limiter (3 failed attempts -> 1h cooldown, reset
//! on successful login), ephemeral OAuth/WebAuthn state store, online device
//! presence registry, and cross-replica Pub/Sub fanout.

use std::time::Duration;

use anyhow::{Context, Result};
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, Script};
use serde::{Deserialize, Serialize};

use crate::config::RateLimitConfig;

const LOGIN_FAIL_LUA: &str = r#"
local key = KEYS[1]
local max_attempts = tonumber(ARGV[1])
local cooldown = tonumber(ARGV[2])

local current = redis.call('INCR', key)
if current == 1 then
    redis.call('EXPIRE', key, cooldown)
elseif current >= max_attempts then
    redis.call('EXPIRE', key, cooldown)
end
local ttl = redis.call('TTL', key)
return { current, ttl }
"#;

const REMOVE_ONLINE_IF_CONN_LUA: &str = r#"
local key = KEYS[1]
local index_key = KEYS[2]
local device_id = ARGV[1]
local conn_id = ARGV[2]

local raw = redis.call('GET', key)
if not raw then
    redis.call('SREM', index_key, device_id)
    return 0
end
local ok, parsed = pcall(cjson.decode, raw)
if not ok or not parsed['connection_id'] or parsed['connection_id'] == '' or parsed['connection_id'] == conn_id then
    redis.call('DEL', key)
    redis.call('SREM', index_key, device_id)
    return 1
end
return 0
"#;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RateLimitStatus {
    Allowed { remaining: u32 },
    Blocked { retry_after_secs: u64 },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnlineDevicePresence {
    pub device_id: String,
    pub name: String,
    pub platform: String,
    pub public_key: Vec<u8>,
    pub state_ciphertext: Vec<u8>,
    pub state_nonce: Vec<u8>,
    pub last_heartbeat_unix_ms: i64,
    #[serde(default)]
    pub connection_id: String,
}

/// A device connected to a Jam room's stream.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JamPresence {
    pub user_id: String,
    pub display_name: String,
    pub device_id: String,
    pub is_host: bool,
    pub joined_at_unix_ms: i64,
}

/// Jam membership outlives a crashed replica by at most this long; every join refreshes it.
const JAM_MEMBERS_TTL_SECS: i64 = 12 * 60 * 60;

#[derive(Clone)]
pub struct RedisStore {
    client: redis::Client,
    conn: Option<ConnectionManager>,
    rate_limit: RateLimitConfig,
}

impl RedisStore {
    pub async fn connect(redis_url: &str, rate_limit: RateLimitConfig) -> Result<Self> {
        let client = redis::Client::open(redis_url).context("invalid REDIS_URL")?;
        let conn = ConnectionManager::new(client.clone())
            .await
            .context("failed to connect to Redis")?;
        Ok(Self {
            client,
            conn: Some(conn),
            rate_limit,
        })
    }

    /// Builds a store without opening a Redis connection. Used by tests that
    /// only exercise database-backed handlers.
    #[cfg(test)]
    pub fn disconnected(redis_url: &str, rate_limit: RateLimitConfig) -> Result<Self> {
        let client = redis::Client::open(redis_url).context("invalid REDIS_URL")?;
        Ok(Self {
            client,
            conn: None,
            rate_limit,
        })
    }

    fn conn(&self) -> Result<ConnectionManager> {
        self.conn
            .clone()
            .context("Redis connection is not available")
    }

    pub async fn ping(&self) -> Result<()> {
        let mut conn = self.conn()?;
        let pong: String = redis::cmd("PING").query_async(&mut conn).await?;
        if pong != "PONG" {
            anyhow::bail!("unexpected Redis PING response: {pong}");
        }
        Ok(())
    }

    pub async fn open_pubsub(&self) -> Result<redis::aio::PubSub> {
        self.client
            .get_async_pubsub()
            .await
            .context("failed to open Redis PubSub connection")
    }

    fn login_key(ip: &str) -> String {
        format!("kopuzer:auth:login_fail:{ip}")
    }

    /// Check whether `ip` is currently in the 1-hour login cooldown.
    pub async fn check_login_rate_limit(&self, ip: &str) -> Result<RateLimitStatus> {
        let mut conn = self.conn()?;
        let key = Self::login_key(ip);
        let attempts: Option<u32> = conn.get(&key).await?;
        let attempts = attempts.unwrap_or(0);
        if attempts >= self.rate_limit.max_login_attempts {
            let ttl: i64 = conn.ttl(&key).await?;
            let retry_after = if ttl > 0 {
                ttl as u64
            } else {
                self.rate_limit.cooldown_secs
            };
            return Ok(RateLimitStatus::Blocked {
                retry_after_secs: retry_after,
            });
        }
        Ok(RateLimitStatus::Allowed {
            remaining: self.rate_limit.max_login_attempts.saturating_sub(attempts),
        })
    }

    /// Record a failed login attempt for `ip`. Once attempts reach
    /// `max_login_attempts` (default 3), locks out `ip` for `cooldown_secs`
    /// (default 3600s = 1 hour).
    pub async fn record_login_failure(&self, ip: &str) -> Result<RateLimitStatus> {
        let mut conn = self.conn()?;
        let script = Script::new(LOGIN_FAIL_LUA);
        let (attempts, ttl): (u32, i64) = script
            .key(Self::login_key(ip))
            .arg(self.rate_limit.max_login_attempts)
            .arg(self.rate_limit.cooldown_secs)
            .invoke_async(&mut conn)
            .await?;
        if attempts >= self.rate_limit.max_login_attempts {
            Ok(RateLimitStatus::Blocked {
                retry_after_secs: ttl.max(1) as u64,
            })
        } else {
            Ok(RateLimitStatus::Allowed {
                remaining: self.rate_limit.max_login_attempts.saturating_sub(attempts),
            })
        }
    }

    /// Reset the failed login attempt counter for `ip` upon successful login.
    pub async fn reset_login_attempts(&self, ip: &str) -> Result<()> {
        let mut conn = self.conn()?;
        let _: usize = conn.del(Self::login_key(ip)).await?;
        Ok(())
    }

    pub async fn set_ephemeral(&self, key: &str, value: &str, ttl: Duration) -> Result<()> {
        let mut conn = self.conn()?;
        let _: () = conn.set_ex(key, value, ttl.as_secs().max(1)).await?;
        Ok(())
    }

    pub async fn take_ephemeral(&self, key: &str) -> Result<Option<String>> {
        let mut conn = self.conn()?;
        let value: Option<String> = conn.get_del(key).await?;
        Ok(value)
    }

    /// Store online device presence with a 90s heartbeat TTL.
    pub async fn upsert_online_device(
        &self,
        user_id: &str,
        presence: &OnlineDevicePresence,
    ) -> Result<()> {
        let mut conn = self.conn()?;
        let key = format!("kopuzer:online:{user_id}:{}", presence.device_id);
        let index_key = format!("kopuzer:online_set:{user_id}");
        let encoded = serde_json::to_string(presence)?;
        let _: () = conn.set_ex(&key, encoded, 90).await?;
        let _: () = conn.sadd(&index_key, &presence.device_id).await?;
        let _: () = conn.expire(&index_key, 120).await?;
        Ok(())
    }

    pub async fn remove_online_device(&self, user_id: &str, device_id: &str) -> Result<()> {
        let mut conn = self.conn()?;
        let key = format!("kopuzer:online:{user_id}:{device_id}");
        let index_key = format!("kopuzer:online_set:{user_id}");
        let _: usize = conn.del(&key).await?;
        let _: usize = conn.srem(&index_key, device_id).await?;
        Ok(())
    }

    /// Remove online presence only if Redis still holds `connection_id`, so a
    /// closing tunnel never wipes a newer reconnect for the same device.
    pub async fn remove_online_device_if_connection(
        &self,
        user_id: &str,
        device_id: &str,
        connection_id: &str,
    ) -> Result<bool> {
        let mut conn = self.conn()?;
        let key = format!("kopuzer:online:{user_id}:{device_id}");
        let index_key = format!("kopuzer:online_set:{user_id}");
        let script = Script::new(REMOVE_ONLINE_IF_CONN_LUA);
        let removed: i32 = script
            .key(&key)
            .key(&index_key)
            .arg(device_id)
            .arg(connection_id)
            .invoke_async(&mut conn)
            .await?;
        Ok(removed != 0)
    }

    pub async fn list_online_devices(&self, user_id: &str) -> Result<Vec<OnlineDevicePresence>> {
        let mut conn = self.conn()?;
        let index_key = format!("kopuzer:online_set:{user_id}");
        let ids: Vec<String> = conn.smembers(&index_key).await?;
        let mut devices = Vec::new();
        for id in ids {
            let key = format!("kopuzer:online:{user_id}:{id}");
            let raw: Option<String> = conn.get(&key).await?;
            match raw.and_then(|s| serde_json::from_str::<OnlineDevicePresence>(&s).ok()) {
                Some(presence) => devices.push(presence),
                None => {
                    let _: usize = conn.srem(&index_key, &id).await.unwrap_or(0);
                }
            }
        }
        Ok(devices)
    }

    pub async fn add_jam_member(&self, room_id: &str, member: &JamPresence) -> Result<()> {
        let mut conn = self.conn()?;
        let key = jam_members_key(room_id);
        let encoded = serde_json::to_string(member)?;
        let _: () = conn.hset(&key, &member.device_id, encoded).await?;
        let _: () = conn.expire(&key, JAM_MEMBERS_TTL_SECS).await?;
        Ok(())
    }

    pub async fn remove_jam_member(&self, room_id: &str, device_id: &str) -> Result<()> {
        let mut conn = self.conn()?;
        let _: usize = conn.hdel(jam_members_key(room_id), device_id).await?;
        Ok(())
    }

    /// Everyone connected to the room, earliest joiner first.
    pub async fn list_jam_members(&self, room_id: &str) -> Result<Vec<JamPresence>> {
        let mut conn = self.conn()?;
        let raw: Vec<String> = conn.hvals(jam_members_key(room_id)).await?;
        let mut members: Vec<JamPresence> = raw
            .iter()
            .filter_map(|s| serde_json::from_str(s).ok())
            .collect();
        members.sort_by_key(|m| m.joined_at_unix_ms);
        Ok(members)
    }

    pub async fn publish(&self, channel: &str, payload: &str) -> Result<usize> {
        let mut conn = self.conn()?;
        let subscribers: usize = conn.publish(channel, payload).await?;
        Ok(subscribers)
    }
}

pub fn sync_channel(user_id: &str) -> String {
    format!("kopuzer:sync:{user_id}")
}

pub fn remote_device_channel(user_id: &str, device_id: &str) -> String {
    format!("kopuzer:remote:{user_id}:{device_id}")
}

pub fn jam_room_channel(room_id: &str) -> String {
    format!("kopuzer:jam:{room_id}")
}

fn jam_members_key(room_id: &str) -> String {
    format!("kopuzer:jam_members:{room_id}")
}
