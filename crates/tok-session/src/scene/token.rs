//! 局内场景连接令牌的本地签发与 HMAC-SHA256 验签，验证路径零外部 I/O。

use super::SceneTarget;
use crate::credentials::{Error, Result};
use crate::resume_token::Config;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use hmac::{Hmac, KeyInit, Mac};
use prost::Message;
use sha2::Sha256;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// 接收的场景令牌最大字节数，解码前校验，避免无界解析。
pub const MAX_SCENE_TOKEN_BYTES: usize = 4096;
/// 令牌附带业务元数据的最大字节数。
pub const MAX_SCENE_METADATA_BYTES: usize = 1024;
const PREFIX: &str = "tok-scene-hs256-v1";

/// 场景令牌校验通过后产生的可信身份与目标路由。
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SceneClaims {
    /// 经匹配服/逻辑服签发的可信主体业务 ID。
    pub subject_id: String,
    /// 令牌绑定的目标战斗服节点与场景 ID。
    pub target: SceneTarget,
    /// 可选可信业务元数据（如阵营、队伍、角色位），客户端无法篡改。
    pub metadata: Vec<u8>,
}

/// 场景连接令牌的本地签发与验签契约，不允许访问外部网络或数据库。
pub trait SceneTokenCodec: Send + Sync {
    /// 签发带有限有效期的场景连接令牌。
    fn issue(&self, claims: &SceneClaims, ttl: Duration) -> Result<String>;
    /// 本地校验签名、格式和有效期；无效或过期返回 `Ok(None)`。
    fn verify(&self, token: &str) -> Result<Option<SceneClaims>>;
}

#[derive(Clone, PartialEq, Message)]
struct Payload {
    #[prost(string, tag = "1")]
    subject_id: String,
    #[prost(string, tag = "2")]
    node_id: String,
    #[prost(string, tag = "3")]
    service_name: String,
    #[prost(string, tag = "4")]
    scene_id: String,
    #[prost(bytes = "vec", tag = "5")]
    metadata: Vec<u8>,
    #[prost(uint64, tag = "6")]
    issued_at_ms: u64,
    #[prost(uint64, tag = "7")]
    expires_at_ms: u64,
}

fn hex_key(value: &str) -> Result<[u8; 32]> {
    if value.len() != 64 || !value.is_ascii() {
        return Err(Error::InvalidConfig(
            "场景令牌密钥必须为 32 字节十六进制编码".into(),
        ));
    }
    let mut bytes = [0; 32];
    for (index, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[index * 2..index * 2 + 2], 16)
            .map_err(|_| Error::InvalidConfig("场景令牌密钥编码无效".into()))?;
    }
    Ok(bytes)
}

fn now_ms() -> Result<u64> {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Unavailable("系统时钟早于 Unix 纪元"))?
        .as_millis();
    u64::try_from(millis).map_err(|_| Error::Unavailable("系统时钟超出毫秒表示范围"))
}

/// 基于固定共享密钥的 HMAC-SHA256 场景令牌实现；匹配服签发，场景网关或战斗服本地验签。
pub struct SignedSceneTokens {
    mac: Hmac<Sha256>,
    clock_skew_ms: u64,
}

impl SignedSceneTokens {
    /// 加载 32 字节共享密钥，复用 `resume_token::Config`。
    pub fn new(config: Config) -> Result<Self> {
        if config.clock_skew_ms > 60_000 {
            return Err(Error::InvalidConfig("场景令牌时钟容差无效".into()));
        }
        let mac = Hmac::<Sha256>::new_from_slice(&hex_key(&config.secret_key)?)
            .map_err(|_| Error::InvalidConfig("场景令牌共享密钥无效".into()))?;
        Ok(Self {
            mac,
            clock_skew_ms: config.clock_skew_ms,
        })
    }

    /// 为单进程开发生成临时随机共享密钥。
    pub fn ephemeral() -> Result<Self> {
        let mut secret = [0; 32];
        getrandom::fill(&mut secret).map_err(|_| Error::Unavailable("系统随机源不可用"))?;
        Self::new(Config {
            secret_key: secret.iter().map(|byte| format!("{byte:02x}")).collect(),
            clock_skew_ms: 5000,
        })
    }

    fn issue_at(&self, claims: &SceneClaims, ttl: Duration, now: u64) -> Result<String> {
        if claims.subject_id.trim().is_empty()
            || claims.subject_id.len() > 256
            || claims.target.validate().is_err()
            || claims.metadata.len() > MAX_SCENE_METADATA_BYTES
            || ttl < Duration::from_millis(1)
            || ttl > Duration::from_secs(86_400)
        {
            return Err(Error::InvalidInput("场景令牌载荷或有效期无效".into()));
        }
        let expires = now
            .checked_add(ttl.as_millis() as u64)
            .ok_or(Error::Unavailable("令牌到期时刻超出表示范围"))?;
        let payload = Payload {
            subject_id: claims.subject_id.clone(),
            node_id: claims.target.node_id.clone(),
            service_name: claims.target.service_name.clone(),
            scene_id: claims.target.scene_id.clone(),
            metadata: claims.metadata.clone(),
            issued_at_ms: now,
            expires_at_ms: expires,
        };
        let signing_input = format!(
            "{PREFIX}.{}",
            URL_SAFE_NO_PAD.encode(payload.encode_to_vec())
        );
        let mut mac = self.mac.clone();
        mac.update(signing_input.as_bytes());
        let token = format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        );
        if token.len() > MAX_SCENE_TOKEN_BYTES {
            return Err(Error::InvalidInput("场景令牌过长".into()));
        }
        Ok(token)
    }

    fn verify_at(&self, token: &str, now: u64) -> Result<Option<SceneClaims>> {
        if token.len() > MAX_SCENE_TOKEN_BYTES {
            return Ok(None);
        }
        let parts: Vec<_> = token.split('.').collect();
        if parts.len() != 3 || parts[0] != PREFIX {
            return Ok(None);
        }
        let Some((signing_input, _)) = token.rsplit_once('.') else {
            return Ok(None);
        };
        let Ok(signature) = URL_SAFE_NO_PAD.decode(parts[2]) else {
            return Ok(None);
        };
        let mut mac = self.mac.clone();
        mac.update(signing_input.as_bytes());
        if mac.verify_slice(&signature).is_err() {
            return Ok(None);
        }
        let Ok(bytes) = URL_SAFE_NO_PAD.decode(parts[1]) else {
            return Ok(None);
        };
        let Ok(payload) = Payload::decode(bytes.as_slice()) else {
            return Ok(None);
        };
        let target = SceneTarget {
            node_id: payload.node_id,
            service_name: payload.service_name,
            scene_id: payload.scene_id,
        };
        if payload.subject_id.trim().is_empty()
            || payload.subject_id.len() > 256
            || target.validate().is_err()
            || payload.metadata.len() > MAX_SCENE_METADATA_BYTES
            || payload.issued_at_ms > now.saturating_add(self.clock_skew_ms)
            || payload.expires_at_ms <= now
            || payload.expires_at_ms <= payload.issued_at_ms
            || payload.expires_at_ms - payload.issued_at_ms > 86_400_000
        {
            return Ok(None);
        }
        Ok(Some(SceneClaims {
            subject_id: payload.subject_id,
            target,
            metadata: payload.metadata,
        }))
    }
}

impl SceneTokenCodec for SignedSceneTokens {
    fn issue(&self, claims: &SceneClaims, ttl: Duration) -> Result<String> {
        self.issue_at(claims, ttl, now_ms()?)
    }

    fn verify(&self, token: &str) -> Result<Option<SceneClaims>> {
        self.verify_at(token, now_ms()?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_claims() -> SceneClaims {
        SceneClaims {
            subject_id: "player-7".into(),
            target: SceneTarget {
                node_id: "battle-1".into(),
                service_name: "battle".into(),
                scene_id: "room-42".into(),
            },
            metadata: b"team=blue".to_vec(),
        }
    }

    #[test]
    fn issue_and_verify_round_trip_and_reject_tampering_or_expiry() {
        let codec = SignedSceneTokens::new(Config {
            secret_key: "ab".repeat(32),
            clock_skew_ms: 5,
        })
        .unwrap();
        let claims = sample_claims();
        let token = codec
            .issue_at(&claims, Duration::from_millis(100), 100)
            .unwrap();
        assert_eq!(codec.verify_at(&token, 150).unwrap(), Some(claims));
        assert_eq!(codec.verify_at(&token, 200).unwrap(), None);
        assert_eq!(codec.verify_at(&token, 94).unwrap(), None);
        assert_eq!(codec.verify_at(&(token + "x"), 150).unwrap(), None);

        let other = SignedSceneTokens::new(Config {
            secret_key: "cd".repeat(32),
            clock_skew_ms: 5,
        })
        .unwrap();
        assert_eq!(
            other
                .verify_at(
                    &codec
                        .issue_at(&sample_claims(), Duration::from_secs(1), 100)
                        .unwrap(),
                    150
                )
                .unwrap(),
            None
        );
    }
}
