//! 配置驱动的 RPC 组装声明；沿用原有 Factory，不建立平行生命周期。
use super::{Application, Error};
use std::convert::Infallible;
use std::{collections::BTreeMap, sync::Arc};
use tok_grpc::{
    Listener,
    tonic::{body::Body, codegen::http, server::NamedService},
    tower::Service,
};
use tok_lifecycle as lifecycle;
use tok_lifecycle::Factory;

type EndpointBinding = Box<dyn FnOnce(Listener) -> Result<Listener, tok_grpc::Error> + Send>;
pub(super) struct Registration {
    pub(super) endpoint: String,
    pub(super) service: String,
    protocol: &'static str,
    bind: EndpointBinding,
}
impl Registration {
    pub(super) fn new(
        endpoint: String,
        service: String,
        protocol: &'static str,
        bind: EndpointBinding,
    ) -> Self {
        Self {
            endpoint,
            service,
            protocol,
            bind,
        }
    }
}
/// 能注入服务工厂并检查处理链安装状态的 RPC 绑定。
pub trait RpcBinding: Clone + Send + Sync + 'static {
    /// 查询工厂是否已安装处理链。
    fn is_installed(&self) -> bool;
}
impl RpcBinding for tok_message::rpc::Binding {
    fn is_installed(&self) -> bool {
        self.is_installed()
    }
}
impl RpcBinding for tok_session::logic::rpc::Binding {
    fn is_installed(&self) -> bool {
        self.is_installed()
    }
}
/// 可由应用构建并延迟安装处理链的 RPC 入口。
pub trait RpcEntry: Sized {
    /// 与入口配对的工厂绑定。
    type Binding: RpcBinding;
    /// 创建入口与对应的未安装绑定。
    fn deferred(
        node_id: &str,
        service_name: &str,
    ) -> Result<(Self, Self::Binding), tok_grpc::Error>;
}
impl RpcEntry for tok_message::rpc::Service {
    type Binding = tok_message::rpc::Binding;
    fn deferred(
        node_id: &str,
        service_name: &str,
    ) -> Result<(Self, Self::Binding), tok_grpc::Error> {
        Self::deferred(node_id, service_name)
    }
}
impl RpcEntry for tok_session::logic::rpc::Service {
    type Binding = tok_session::logic::rpc::Binding;
    fn deferred(
        node_id: &str,
        service_name: &str,
    ) -> Result<(Self, Self::Binding), tok_grpc::Error> {
        Self::deferred(node_id, service_name)
    }
}
struct FactoryBinding<B> {
    factory: Arc<dyn Factory>,
    bindings: BTreeMap<String, B>,
}
impl<B: RpcBinding> Factory for FactoryBinding<B> {
    fn initialize(&self, mut init: lifecycle::Init) -> lifecycle::InitFuture {
        let binding = self.bindings.get(&init.identity.service_name).cloned();
        let factory = Arc::clone(&self.factory);
        Box::pin(async move {
            let binding =
                binding.ok_or_else(|| std::io::Error::other("初始化服务缺少 RPC 绑定"))?;
            init.extensions.insert(binding.clone());
            let task = factory.initialize(init).await?;
            if !binding.is_installed() {
                return Err(std::io::Error::other("RPC 工厂没有安装处理链").into());
            }
            Ok(task)
        })
    }
}
impl Application {
    pub(super) fn validate_rpc(
        &self,
        service_name: &str,
        protocol: &'static str,
    ) -> Result<String, Error> {
        let service = self
            .config
            .services
            .iter()
            .find(|service| service.service_name == service_name)
            .ok_or_else(|| {
                crate::config::Error::Invalid(format!("RPC 服务未配置：{service_name}"))
            })?;
        let name = service.endpoint.as_deref().ok_or_else(|| {
            crate::config::Error::Invalid(format!("RPC 服务缺少端点：{service_name}"))
        })?;
        if !self
            .config
            .endpoints
            .iter()
            .any(|endpoint| endpoint.name == name && endpoint.protocol == "grpc")
            || self.rpc_endpoints.contains_key(name)
            || self.rpc_registrations.iter().any(|entry| {
                entry.service == service_name
                    || (entry.endpoint == name && entry.protocol == protocol)
            })
        {
            return Err(crate::config::Error::Invalid(format!(
                "RPC 端点协议或绑定冲突：{service_name} / {protocol}"
            ))
            .into());
        }
        Ok(name.to_owned())
    }
    /// 将自定义 protobuf 服务绑定到配置中业务服务的 grpc 端点；生命周期仍由其 Factory 负责。
    /// 同一端点的各项绑定可分别声明；拒绝与整端点 register_rpc_endpoint 混用。
    pub fn bind_rpc<S>(&mut self, service_name: impl Into<String>, service: S) -> Result<(), Error>
    where
        S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
            + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        let service_name = service_name.into();
        let endpoint = self.validate_rpc(&service_name, S::NAME)?;
        self.rpc_registrations.push(Registration {
            endpoint,
            service: service_name.clone(),
            protocol: S::NAME,
            bind: Box::new(move |endpoint| endpoint.add_service(service_name, service)),
        });
        Ok(())
    }
    /// 注册统一 RPC 工厂；按入口类型将相应的一次性 Binding 注入 Init.extensions。
    /// 工厂必须在初始化中安装实际状态和处理链；protocol 只选择协议，不推导业务锁或中间件。
    /// 参数校验失败不保留部分工厂或绑定；没有匹配配置时仅注册工厂。
    pub fn register_rpc_factory<R: RpcEntry, S>(
        &mut self,
        name: impl Into<String>,
        factory: impl Factory + 'static,
        protocol: impl Fn(R) -> S,
    ) -> Result<(), Error>
    where
        S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>
            + NamedService
            + Clone
            + Send
            + Sync
            + 'static,
        S::Future: Send + 'static,
    {
        let name = name.into();
        if self.factories.contains_key(&name) {
            return Err(Error::DuplicateFactory(name));
        }
        let services: Vec<_> = self
            .config
            .services
            .iter()
            .filter(|service| service.factory_name() == name)
            .map(|service| service.service_name.clone())
            .collect();
        let mut endpoints = std::collections::BTreeSet::new();
        for service in &services {
            let endpoint = self.validate_rpc(service, S::NAME)?;
            if !endpoints.insert(endpoint) {
                return Err(crate::config::Error::Invalid(format!(
                    "同一端点不能绑定重复 protobuf 服务：{}",
                    S::NAME
                ))
                .into());
            }
        }
        let mut bindings = BTreeMap::new();
        let mut registrations = Vec::new();
        for service in services {
            let (rpc, binding) = R::deferred(&self.config.node_id, &service)?;
            let endpoint = self.validate_rpc(&service, S::NAME)?;
            let protocol = protocol(rpc);
            bindings.insert(service.clone(), binding);
            registrations.push(Registration {
                endpoint,
                service: service.clone(),
                protocol: S::NAME,
                bind: Box::new(move |endpoint| endpoint.add_service(service, protocol)),
            });
        }
        self.factories.insert(
            name,
            Arc::new(FactoryBinding {
                factory: Arc::new(factory),
                bindings,
            }),
        );
        self.rpc_registrations.extend(registrations);
        Ok(())
    }
    pub(super) fn assemble_rpc(&mut self) -> Result<(), Error> {
        let mut endpoints = BTreeMap::new();
        for registration in std::mem::take(&mut self.rpc_registrations) {
            let endpoint = endpoints
                .remove(&registration.endpoint)
                .unwrap_or_else(Listener::new);
            endpoints.insert(registration.endpoint, (registration.bind)(endpoint)?);
        }
        for (name, endpoint) in endpoints {
            self.register_rpc_endpoint(name, endpoint)?;
        }
        Ok(())
    }
}
