//! Redis-backed IP login rate limiter (3 failed attempts -> 1h cooldown, reset
//! on successful login), ephemeral OAuth/WebAuthn state store, online device
//! presence registry, and cross-replica Pub/Sub fanout.

use std::time::Duration;

use anyhow::{Context, Result};
use redis::aio::ConnectionManager;
use redis::{AsyncCommands, Script};
use serde::{Deserialize, Serialize};

use crate::config::RateLimitConfig;
use crate::pairing::{
    CompleteOutcome, DeviceSubmission, FetchOutcome, PairingCompletion, StoredPairingSession,
    SubmitOutcome,
};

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

const CREATE_PAIRING_LUA: &str = r#"
local session_key = KEYS[1]
local token_key = KEYS[2]
local code_key = KEYS[3]
local ttl_ms = ARGV[2]
local session_id = ARGV[3]

if redis.call('EXISTS', token_key) == 1 or redis.call('EXISTS', code_key) == 1 then
    return 0
end
redis.call('SET', session_key, ARGV[1], 'PX', ttl_ms)
redis.call('SET', token_key, session_id, 'PX', ttl_ms)
redis.call('SET', code_key, session_id, 'PX', ttl_ms)
return 1
"#;

const PAIRING_CREATE_RATE_LUA: &str = r#"
local current = redis.call('INCR', KEYS[1])
if current == 1 then
    redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return current
"#;

const SUBMIT_PAIRING_LUA: &str = r#"
local raw = redis.call('GET', KEYS[1])
if not raw then
    return {0, ''}
end
local session = cjson.decode(raw)
local now = tonumber(ARGV[1])
local status = session['status']
if status == 'expired' then
    return {3, ''}
end
if status ~= 'completed' and now >= tonumber(session['expires_at_unix_ms']) then
    return {3, ''}
end
if status == 'completed' then
    return {4, raw}
end
if status == 'device_ready' then
    if session['device_public_key'] == ARGV[4]
        and session['device_name'] == ARGV[2]
        and session['device_platform'] == ARGV[3] then
        return {7, raw}
    end
    return {2, ''}
end
session['status'] = 'device_ready'
session['device_name'] = ARGV[2]
session['device_platform'] = ARGV[3]
session['device_public_key'] = ARGV[4]
session['submitted_at_unix_ms'] = tonumber(ARGV[5])
local updated = cjson.encode(session)
local pttl = redis.call('PTTL', KEYS[1])
if pttl and pttl > 0 then
    redis.call('SET', KEYS[1], updated, 'PX', pttl)
else
    redis.call('SET', KEYS[1], updated, 'KEEPTTL')
end
return {1, updated}
"#;

const COMPLETE_PAIRING_LUA: &str = r#"
local raw = redis.call('GET', KEYS[1])
if not raw then
    return {0, ''}
end
local session = cjson.decode(raw)
if session['user_id'] ~= ARGV[2] then
    return {5, ''}
end
local now = tonumber(ARGV[1])
local status = session['status']
if status == 'expired' then
    return {3, ''}
end
if status ~= 'completed' and now >= tonumber(session['expires_at_unix_ms']) then
    return {3, ''}
end
if status == 'completed' then
    return {4, raw}
end
if status ~= 'device_ready' then
    return {6, ''}
end
session['status'] = 'completed'
session['ciphertext'] = ARGV[3]
session['nonce'] = ARGV[4]
session['key_version'] = tonumber(ARGV[5])
session['completed_at_unix_ms'] = tonumber(ARGV[6])
local updated = cjson.encode(session)
local pttl = redis.call('PTTL', KEYS[1])
if pttl and pttl > 0 then
    redis.call('SET', KEYS[1], updated, 'PX', pttl)
else
    redis.call('SET', KEYS[1], updated, 'KEEPTTL')
end
return {1, updated}
"#;

const FETCH_PAIRING_LUA: &str = r#"
local raw = redis.call('GET', KEYS[1])
if not raw then
    return {0, ''}
end
local session = cjson.decode(raw)
local now = tonumber(ARGV[1])
local status = session['status']
if status == 'expired' then
    return {2, raw}
end
if status ~= 'completed' and now >= tonumber(session['expires_at_unix_ms']) then
    return {2, raw}
end
if status ~= 'completed' then
    return {1, raw}
end
redis.call('DEL', KEYS[1])
local token = session['pairing_token']
local code = session['pairing_code']
if token and token ~= '' then
    redis.call('DEL', 'kopuzer:pairing:token:' .. token)
end
if code and code ~= '' then
    redis.call('DEL', 'kopuzer:pairing:code:' .. code)
end
return {3, raw}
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

    /// Whether `device_id` is currently present in the room as `user_id`.
    pub async fn is_jam_member(
        &self,
        room_id: &str,
        device_id: &str,
        user_id: &str,
    ) -> Result<bool> {
        let mut conn = self.conn()?;
        let raw: Option<String> = conn.hget(jam_members_key(room_id), device_id).await?;
        Ok(raw
            .and_then(|s| serde_json::from_str::<JamPresence>(&s).ok())
            .is_some_and(|p| p.user_id == user_id))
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

    pub async fn jam_member_count(&self, room_id: &str) -> Result<usize> {
        let mut conn = self.conn()?;
        let count: usize = conn.hlen(jam_members_key(room_id)).await?;
        Ok(count)
    }

    pub async fn publish(&self, channel: &str, payload: &str) -> Result<usize> {
        let mut conn = self.conn()?;
        let subscribers: usize = conn.publish(channel, payload).await?;
        Ok(subscribers)
    }

    /// Increment the per-user pairing creation counter for abuse mitigation.
    pub async fn record_pairing_creation(&self, user_id: &str, window_secs: u64) -> Result<u32> {
        let mut conn = self.conn()?;
        let script = Script::new(PAIRING_CREATE_RATE_LUA);
        let count: u32 = script
            .key(format!("kopuzer:pairing:create:{user_id}"))
            .arg(window_secs)
            .invoke_async(&mut conn)
            .await?;
        Ok(count)
    }

    /// Number of failed unauthenticated pairing lookups from `ip` in the
    /// current window.
    pub async fn pairing_misses(&self, ip: &str) -> Result<u32> {
        let mut conn = self.conn()?;
        let misses: Option<u32> = conn.get(pairing_miss_key(ip)).await?;
        Ok(misses.unwrap_or(0))
    }

    /// Record a failed unauthenticated pairing lookup from `ip`.
    pub async fn record_pairing_miss(&self, ip: &str, window_secs: u64) -> Result<u32> {
        let mut conn = self.conn()?;
        let script = Script::new(PAIRING_CREATE_RATE_LUA);
        let count: u32 = script
            .key(pairing_miss_key(ip))
            .arg(window_secs)
            .invoke_async(&mut conn)
            .await?;
        Ok(count)
    }

    /// Atomically create a session plus its token and code lookup keys.
    /// Returns `false` when the generated token or code is already in use.
    pub async fn create_pairing_session(
        &self,
        session: &StoredPairingSession,
        ttl_ms: i64,
    ) -> Result<bool> {
        let mut conn = self.conn()?;
        let encoded = serde_json::to_string(session)?;
        let script = Script::new(CREATE_PAIRING_LUA);
        let created: i32 = script
            .key(pairing_session_key(&session.session_id))
            .key(pairing_token_key(&session.pairing_token))
            .key(pairing_code_key(&session.pairing_code))
            .arg(encoded)
            .arg(ttl_ms.max(1))
            .arg(&session.session_id)
            .invoke_async(&mut conn)
            .await?;
        Ok(created == 1)
    }

    pub async fn get_pairing_session(
        &self,
        session_id: &str,
    ) -> Result<Option<StoredPairingSession>> {
        let mut conn = self.conn()?;
        let raw: Option<String> = conn.get(pairing_session_key(session_id)).await?;
        raw.map(|s| serde_json::from_str(&s).map_err(Into::into))
            .transpose()
    }

    /// Resolve a session ID from a bearer token (preferred) or short code.
    pub async fn resolve_pairing_session_id(
        &self,
        token: Option<&str>,
        code: Option<&str>,
    ) -> Result<Option<String>> {
        let mut conn = self.conn()?;
        if let Some(token) = token {
            let id: Option<String> = conn.get(pairing_token_key(token)).await?;
            if id.is_some() {
                return Ok(id);
            }
        }
        if let Some(code) = code {
            let id: Option<String> = conn.get(pairing_code_key(code)).await?;
            return Ok(id);
        }
        Ok(None)
    }

    /// Atomically check the session state and record the new device key.
    pub async fn submit_pairing_device(
        &self,
        session_id: &str,
        submission: &DeviceSubmission,
    ) -> Result<SubmitOutcome> {
        let mut conn = self.conn()?;
        let script = Script::new(SUBMIT_PAIRING_LUA);
        let (code, raw): (i32, String) = script
            .key(pairing_session_key(session_id))
            .arg(submission.submitted_at_unix_ms)
            .arg(&submission.device_name)
            .arg(&submission.device_platform)
            .arg(&submission.public_key_b64)
            .arg(submission.submitted_at_unix_ms)
            .invoke_async(&mut conn)
            .await?;
        let session = if raw.is_empty() {
            None
        } else {
            Some(serde_json::from_str::<StoredPairingSession>(&raw)?)
        };
        Ok(match code {
            1 => match session {
                Some(session) => SubmitOutcome::Updated(session),
                None => SubmitOutcome::NotFound,
            },
            7 => match session {
                Some(session) => SubmitOutcome::Idempotent(session),
                None => SubmitOutcome::NotFound,
            },
            2 => SubmitOutcome::Conflict,
            3 => SubmitOutcome::Expired,
            4 => SubmitOutcome::AlreadyCompleted,
            _ => SubmitOutcome::NotFound,
        })
    }

    /// Atomically validate ownership and readiness, then store the sealed key.
    pub async fn complete_pairing_session(
        &self,
        session_id: &str,
        completion: &PairingCompletion,
    ) -> Result<CompleteOutcome> {
        let mut conn = self.conn()?;
        let script = Script::new(COMPLETE_PAIRING_LUA);
        let now_ms = completion.completed_at_unix_ms;
        let (code, raw): (i32, String) = script
            .key(pairing_session_key(session_id))
            .arg(now_ms)
            .arg(&completion.user_id)
            .arg(&completion.ciphertext_b64)
            .arg(&completion.nonce_b64)
            .arg(completion.key_version)
            .arg(completion.completed_at_unix_ms)
            .invoke_async(&mut conn)
            .await?;
        let session = if raw.is_empty() {
            None
        } else {
            Some(serde_json::from_str::<StoredPairingSession>(&raw)?)
        };
        Ok(match code {
            1 => match session {
                Some(session) => CompleteOutcome::Completed(Box::new(session)),
                None => CompleteOutcome::NotFound,
            },
            3 => CompleteOutcome::Expired,
            4 => CompleteOutcome::AlreadyCompleted,
            5 => CompleteOutcome::NotOwner,
            6 => CompleteOutcome::DeviceNotReady,
            _ => CompleteOutcome::NotFound,
        })
    }

    /// Return pending status without consuming; consume completed results once.
    pub async fn fetch_pairing_result(&self, session_id: &str) -> Result<FetchOutcome> {
        let mut conn = self.conn()?;
        let now_ms = chrono::Utc::now().timestamp_millis();
        let script = Script::new(FETCH_PAIRING_LUA);
        let (code, raw): (i32, String) = script
            .key(pairing_session_key(session_id))
            .arg(now_ms)
            .invoke_async(&mut conn)
            .await?;
        let session = if raw.is_empty() {
            None
        } else {
            Some(serde_json::from_str::<StoredPairingSession>(&raw)?)
        };
        Ok(match code {
            1 => session.map_or(FetchOutcome::NotFound, FetchOutcome::Pending),
            2 => session.map_or(FetchOutcome::NotFound, FetchOutcome::Expired),
            3 => session.map_or(FetchOutcome::NotFound, FetchOutcome::Completed),
            _ => FetchOutcome::NotFound,
        })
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

pub fn pairing_session_key(session_id: &str) -> String {
    format!("kopuzer:pairing:session:{session_id}")
}

pub fn pairing_token_key(token: &str) -> String {
    format!("kopuzer:pairing:token:{token}")
}

pub fn pairing_code_key(code: &str) -> String {
    format!("kopuzer:pairing:code:{code}")
}

pub fn pairing_miss_key(ip: &str) -> String {
    format!("kopuzer:pairing:miss:{ip}")
}

#[cfg(test)]
impl RedisStore {
    /// Connects to `KOPUZER_TEST_REDIS_URL`; tests that need Redis skip when
    /// it is unset.
    pub(crate) async fn test_redis() -> Option<Self> {
        let url = std::env::var("KOPUZER_TEST_REDIS_URL").ok()?;
        let store = Self::connect(
            &url,
            RateLimitConfig {
                max_login_attempts: 3,
                cooldown_secs: 3600,
            },
        )
        .await
        .expect("connect test redis");
        store.ping().await.expect("ping test redis");
        Some(store)
    }

    pub(crate) async fn test_del(&self, key: &str) -> Result<()> {
        let mut conn = self.conn()?;
        let _: usize = conn.del(key).await?;
        Ok(())
    }

    pub(crate) async fn test_ttl_ms(&self, key: &str) -> Result<i64> {
        let mut conn = self.conn()?;
        Ok(conn.pttl(key).await?)
    }
}
