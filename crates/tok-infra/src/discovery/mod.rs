//! 服务目录的开发后端与生产后端扩展入口。

pub mod memory;
#[cfg(feature = "redis")]
pub mod redis;

pub use memory::MemoryDirectory;
#[cfg(feature = "redis")]
pub use redis::{RedisDirectory, RedisDiscoveryConfig};

fn validate_service(service: &tok_core::ServiceDescriptor) -> tok_core::discovery::Result<()> {
    if service.node_id.trim().is_empty()
        || service.node_id.len() > 256
        || service.service_name.trim().is_empty()
        || service.protocol.trim().is_empty()
        || service.address.ip().is_unspecified()
        || service.address.port() == 0
    {
        return Err(tok_core::discovery::Error::InvalidInput(
            "注册身份或发布地址无效".into(),
        ));
    }
    Ok(())
}
