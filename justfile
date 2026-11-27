[windows]
set shell := ["powershell.exe", "-NoLogo", "-NoProfile", "-Command"]

# 显示可用任务
default:
    @just --list

# 检查全部 crate
check:
    cargo check --workspace --all-targets --locked

# 验证类型化处理链、本地状态借用与最小网关能力组装，不绑定端口
execution-smoke:
    cargo run -p demo-game --example execution --locked

# 开发构建下观察共同执行保护层数的相对开销，不启用 release
execution-layer-bench:
    cargo run -p tok-execution --example layer_cost --locked

# 验证普通服务与 TCP 网关共用的构建、任务监督和生命周期
lifecycle-smoke:
    cargo run -p demo-game --example lifecycle --locked

# 验证公共服务 Reminder、生命周期监督、执行保护与请求级锁协同，不绑定端口
reminder-smoke:
    cargo run -p demo-game --example reminder --locked

# 验证 tok 门面多粒度快捷组装（Hello World TCP Logic Gateway + 后台 Reminder）
quickstart-smoke:
    cargo run -p demo-game --example quickstart --locked

# 执行 workspace 测试
test:
    cargo test --workspace --locked

# 分别检查 protobuf 的基础 codec 和各适配 feature，避免 workspace feature 合并掩盖依赖问题
protobuf-feature-check:
    cargo check -p tok-protobuf --no-default-features --locked
    cargo check -p tok-protobuf --no-default-features --features events --locked
    cargo check -p tok-protobuf --no-default-features --features message --locked
    cargo check -p tok-protobuf --no-default-features --features nats --locked
    cargo check -p tok-protobuf --no-default-features --features session --locked

# 格式化 Rust 代码
fmt:
    cargo fmt --all

# 检查代码格式
fmt-check:
    cargo fmt --all -- --check

# 检查工程文本文件的 LF 换行约束
line-endings-check:
    cargo test -p tok --test line_endings --locked

# 检查全部 crate 的 lint
clippy:
    cargo clippy --workspace --all-targets --locked -- -D warnings

# 构建当前平台的游戏示例二进制
build:
    cargo build --release -p demo-game --locked

# 持续运行客户端 TCP 和内部 RPC，Ctrl+C 优雅退出
run config="examples/demo-game/config/local.toml":
    cargo run -p demo-game --locked -- --config "{{config}}"

# 运行一秒后优雅退出，供 CI 验证进程生命周期
smoke:
    cargo run -p demo-game --locked -- --config examples/demo-game/config/local.toml --run-for 1

# 验证共享 gRPC 端点上的 player 和 guild 调用，再优雅退出
rpc-smoke:
    cargo run -p demo-game --locked -- --config examples/demo-game/config/local.toml --rpc-smoke

# 通过真实 TCP 验证客户端登录、状态读写与公会调用，再优雅退出
client-smoke:
    cargo run -p demo-game --locked -- --config examples/demo-game/config/local.toml --client-smoke

# Redis 集成测试需要真实 Redis，TOK_TEST_REDIS_URL 默认 redis://127.0.0.1:6379/
redis-test:
    cargo test -p tok-infra --features redis --test redis_discovery --locked -- --ignored

# 启动独立游戏和网关进程验证跨进程调用、注销、重启与崩溃过期
redis-smoke:
    cargo test -p demo-game --test redis_discovery --locked -- --ignored two_process

# 验证 Redis session 所有权的竞争、条件操作、过期与 epoch 精度
ownership-test:
    cargo test -p tok-infra --features redis,ownership --test redis_ownership --locked -- --ignored

# 验证真实 Redis 请求锁的跨进程竞争、过期及条件释放
locks-test:
    cargo test -p tok-infra --features redis --test redis_locks --locked -- --ignored

# 分别检查网关默认明文与启用 tls / kcp feature 的构建和测试
gateway-feature-check:
    cargo check -p tok-gateway --no-default-features --locked
    cargo check -p tok-gateway --features tls --all-targets --locked
    cargo check -p tok-gateway --features kcp --all-targets --locked
    cargo check -p tok-gateway --features tls,kcp --all-targets --locked
    cargo check -p tok --features tls,kcp --locked
    cargo test -p tok-gateway --features tls --test tls --locked
    cargo test -p tok-gateway --features kcp --test kcp_scene --locked

# 分别检查 tok-reminder 默认内存仓储与可选 mongodb feature 的构建和单元测试
reminder-feature-check:
    cargo check -p tok-reminder --no-default-features --locked
    cargo check -p tok-reminder --features mongodb --all-targets --locked
    cargo check -p tok --features reminder-mongodb --locked
    cargo test -p tok-reminder --features mongodb --lib --locked

# MongoDB 集成测试需要真实 MongoDB，TOK_TEST_MONGO_URL 默认 mongodb://127.0.0.1:27017
reminder-mongo-test:
    cargo test -p tok-reminder --features mongodb --test mongo --locked -- --ignored

# 分别检查基础设施的内存实现及 Redis / session 所有权 feature
infra-feature-check:
    cargo check -p tok-infra --no-default-features --locked
    cargo check -p tok-infra --no-default-features --features redis --locked
    cargo check -p tok-infra --no-default-features --features ownership --locked
    cargo check -p tok-infra --no-default-features --features redis,ownership --locked

# 验证独立网关进程共享所有权、租约丢失和崩溃过期
ownership-smoke:
    cargo test -p demo-game --test redis_discovery --locked -- --ignored ownership

# 验证本地签名凭证、有效期和维护更换密钥后的失效
resume-token-test:
    cargo test -p tok-session resume_token --locked

# 验证真实 Redis 与三个独立进程间的跨网关恢复
handoff-smoke:
    cargo test -p demo-game --test redis_discovery --locked -- --ignored handoff

# 验证指定服务配置
config-check config="examples/demo-game/config/local.toml":
    cargo run -p demo-game --locked -- --config "{{config}}" --check-config

# 检查并在输入变化时生成框架和示例游戏协议
proto:
    cargo check -p tok-proto -p demo-game --locked

# 生成框架用户指南和 workspace API 文档，入口 target/doc/tok/index.html
docs:
    cargo doc --workspace --no-deps --locked

# 完成常规开发检查
verify: fmt-check clippy test

# 需要真实 NATS；TOK_TEST_NATS_URL 默认本机 4222
nats-test:
    cargo test -p tok-nats --test nats --locked -- --ignored
    cargo test -p tok-nats --test trace_publication --locked -- --ignored
    cargo test -p tok-protobuf --features nats --test nats --locked -- --ignored
    cargo test -p tok --test service_events --locked -- --ignored
    cargo test -p tok-session --test service_events --locked -- --ignored
    cargo test -p tok-gateway --test player_tcp --locked -- --ignored nats_independent_gateways

# 使用真实 NATS、TCP 与内部 RPC 验证转发与广播
nats-smoke:
    cargo run -p demo-game --locked -- --config examples/demo-game/config/events.toml --event-smoke

# 验证本地与远程解码共用事件注册链，不依赖外部服务
events-smoke:
    cargo run -p demo-game --example events --locked

# 验证应用配置组装 RPC 与无端点事件服务，共用 Layer 与服务生命周期
application-smoke:
    cargo run -p demo-game --example application --locked

# 验证传输无关的消息分发与公会本地调用
dispatch-smoke:
    cargo run -p demo-game --example dispatch --locked
