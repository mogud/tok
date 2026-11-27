//! Scene 接入组件：面向局内战斗服与无缝大世界的高频双向异步流接入。

mod codec;
mod config;
mod ingress;

#[expect(
    clippy::module_name_repetitions,
    reason = "公开场景帧编解码器保留 Scene 前缀，跨模块导入时与逻辑 FrameCodec 明确区分。"
)]
pub use codec::SceneFrameCodec;
pub use codec::VERSION;
pub use config::{Config, ConfigError};
pub use ingress::Ingress;
/// 客户端场景协议信封。
pub use tok_session::scene::protocol;
