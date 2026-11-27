//! 可选 TLS 接入适配的真实握手、断线恢复、慢连接隔离与异常拒绝集成测试。
#![cfg(feature = "tls")]

use std::{sync::Arc, time::Duration};
use tok_core::Identity as SessionOwner;
use tok_gateway::{
    ErrorCode, Gateway, GatewayError,
    codec::{FrameCodec, VERSION},
    logic::{AuthenticatedIdentity, Config, Ingress, auth},
    protocol::{self, Frame, frame::Content},
    transport::tls::{TlsIngress, TlsStream, rustls},
};
use tok_infra::ownership::MemoryOwnership;
use tok_session::{
    LogicalMessage, MessageKind,
    logic::{Input, Output, Pipeline, Reply},
};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
};
use tokio_rustls::{
    TlsConnector,
    rustls::{
        ClientConfig, RootCertStore, ServerConfig,
        pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName},
    },
};
use tokio_util::sync::CancellationToken;

// 仅用于本测试套件的 localhost 测试 CA 与 CA:FALSE 终端服务器证书/PKCS#8 私钥（DER 的 Base64 编码）。
const TEST_CA_DER_B64: &str = "MIIBkjCCATmgAwIBAgIUYcroRsi0X11cv+N7pXY1MyBT76swCgYIKoZIzj0EAwIwFjEUMBIGA1UEAwwLdG9rLXRlc3QtY2EwIBcNMjYxMTI3MDcxMDEwWhgPMjEyNjExMDMwNzEwMTBaMBYxFDASBgNVBAMMC3Rvay10ZXN0LWNhMFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAELvghvfUHJhEFwNnk2XzjJas6RGOa9/pzQgbBW9stN+z76K2WH3nLtVq8Fngs6wPKsjv3YXbZ/gX57uTQaI6/CqNjMGEwHQYDVR0OBBYEFE16QsSBIfOnsfn7eeA5zdMW8T3rMB8GA1UdIwQYMBaAFE16QsSBIfOnsfn7eeA5zdMW8T3rMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0PAQH/BAQDAgEGMAoGCCqGSM49BAMCA0cAMEQCIC5SKYnWnC4cwdP5VWcVg4N8pjuQzaAfQIFoJu9ExmkQAiAR1gr7TN85BhlGSjBfotf9ws+4uyy69AFwZk/M8aFrfw==";
const TEST_CERT_DER_B64: &str = "MIIBvDCCAWGgAwIBAgIUWlHvXvxr3wTaeFDNICO01k+x5BMwCgYIKoZIzj0EAwIwFjEUMBIGA1UEAwwLdG9rLXRlc3QtY2EwIBcNMjYxMTI3MDcxMDEwWhgPMjEyNjExMDMwNzEwMTBaMBQxEjAQBgNVBAMMCWxvY2FsaG9zdDBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABPTJAGOnhV7SuL0yFzpjPCjsUfaFkamWNqhxoeDvbcnRAHvMR4E7jAblT2N06PkPDfOT9w7gli3MtkgZ9OwUEXCjgYwwgYkwDAYDVR0TAQH/BAIwADAOBgNVHQ8BAf8EBAMCB4AwEwYDVR0lBAwwCgYIKwYBBQUHAwEwFAYDVR0RBA0wC4IJbG9jYWxob3N0MB0GA1UdDgQWBBSw9uwlVRqpL+xNoG/grG1MeRbDkzAfBgNVHSMEGDAWgBRNekLEgSHzp7H5+3ngOc3TFvE96zAKBggqhkjOPQQDAgNJADBGAiEA10uWsgL4gXIiC6lp0CE7qwaVWmlwtE5Kdegny4p9HTsCIQCf2Sz+rEoGL/MKlVyVQfmBfr3+yMnkuMktojyErhlE1A==";
const TEST_KEY_DER_B64: &str = "MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgT9K4cotlo7nD0Djti+pZJ9SIVTWGAx7WS38vOREp/oehRANCAAT0yQBjp4Ve0ri9Mhc6Yzwo7FH2hZGpljaocaHg723J0QB7zEeBO4wG5U9jdOj5Dw3zk/cO4JYtzLZIGfTsFBFw";

fn decode_b64(input: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0u8;
    for byte in input.bytes() {
        let val = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'=' => break,
            _ => continue,
        };
        buf = (buf << 6) | u32::from(val);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xff) as u8);
        }
    }
    out
}

fn tls_configs() -> (Arc<ServerConfig>, Arc<ClientConfig>) {
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let ca = CertificateDer::from(decode_b64(TEST_CA_DER_B64));
    let cert = CertificateDer::from(decode_b64(TEST_CERT_DER_B64));
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(decode_b64(TEST_KEY_DER_B64)));
    let server = ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(ca).unwrap();
    let client = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    (Arc::new(server), Arc::new(client))
}

fn echo_pipeline() -> Pipeline {
    Pipeline::from_service(tower::service_fn(
        |request: tok_execution::Request<Input>| async move {
            match request.input {
                Input::Request(req) => {
                    Ok::<_, GatewayError>(tok_execution::Response::new(Output::Request(Reply {
                        response: Some(LogicalMessage {
                            kind: MessageKind::Response,
                            message_id: req.message.message_id + 100,
                            request_id: req.message.request_id,
                            server_seq: None,
                            error_code: 0,
                            body: req.message.body,
                        }),
                        timers: None,
                    })))
                }
                _ => Err(ErrorCode::UnknownMessage.into()),
            }
        },
    ))
}

fn test_auth() -> auth::Service {
    auth::Service::new(tower::service_fn(
        |request: tok_execution::Request<String>| async move {
            Ok::<_, GatewayError>(tok_execution::Response::new(AuthenticatedIdentity {
                subject_id: request.input,
            }))
        },
    ))
}

async fn start_tls_gateway(
    server_config: Arc<ServerConfig>,
    handshake_timeout: Duration,
) -> (
    std::net::SocketAddr,
    tok_gateway::Handle,
    tok_session::logic::SessionManager,
    CancellationToken,
    tokio::task::JoinHandle<std::io::Result<()>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let config = Config::default();
    let owner = SessionOwner {
        node_id: "tls-node".into(),
        service_name: "gateway".into(),
    };
    let ownership = Arc::new(MemoryOwnership::new(16).unwrap());
    let gateway = Gateway::new(owner.clone(), config.gateway_limits(), |handle| {
        let ingress = Ingress::<TlsStream<TcpStream>>::new(
            handle,
            config,
            owner,
            test_auth(),
            ownership,
            echo_pipeline(),
        )?;
        TlsIngress::new(ingress, server_config, handshake_timeout)
    })
    .unwrap();
    let handle = gateway.handle();
    let sessions = gateway.ingress().inner().sessions();
    let stop = CancellationToken::new();
    let task = tokio::spawn(gateway.serve(listener, stop.clone()));
    (addr, handle, sessions, stop, task)
}

#[tokio::test]
async fn tls_gateway_serves_login_business_and_session_resume_over_new_tls_connection() {
    let (server_cfg, client_cfg) = tls_configs();
    let (addr, _handle, sessions, stop, task) =
        start_tls_gateway(server_cfg, Duration::from_secs(2)).await;
    let connector = TlsConnector::from(client_cfg);
    let codec = FrameCodec::new(4096, Duration::from_secs(2)).unwrap();

    // 1. 首次建立 TLS 连接并完成登录与业务请求。
    let tcp = TcpStream::connect(addr).await.unwrap();
    let mut stream = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    codec
        .write(
            &mut stream,
            &Frame {
                version: VERSION,
                content: Some(Content::Login(protocol::LoginRequest {
                    request_id: 1,
                    credential: "tls-player".into(),
                    resume_token: String::new(),
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::LoggedIn(login)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected LoggedIn")
    };
    assert_eq!(login.error_code, 0);
    assert_eq!(login.subject_id, "tls-player");
    assert!(!login.resume_token.is_empty());

    codec
        .write(
            &mut stream,
            &Frame {
                version: VERSION,
                content: Some(Content::Request(protocol::BusinessRequest {
                    request_id: 2,
                    message_id: 9,
                    body: b"hello-tls".to_vec(),
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Response(resp)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected Response")
    };
    assert_eq!(resp.error_code, 0);
    assert_eq!(resp.message_id, 109);
    assert_eq!(resp.server_seq, 1);
    assert_eq!(resp.body, b"hello-tls");

    // 2. 断开旧 TLS 连接，在宽限期内通过会话句柄推送下行通知。
    drop(stream);
    let session = sessions.session("tls-player").unwrap().unwrap();
    session
        .notify(LogicalMessage {
            kind: MessageKind::Notify,
            message_id: 200,
            request_id: 0,
            server_seq: None,
            error_code: 0,
            body: b"while-detached".to_vec(),
        })
        .await
        .unwrap();

    // 3. 建立全新 TLS 连接（新流量密钥），恢复原逻辑会话并接收补发。
    let tcp2 = TcpStream::connect(addr).await.unwrap();
    let mut stream2 = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp2)
        .await
        .unwrap();
    codec
        .write(
            &mut stream2,
            &Frame {
                version: VERSION,
                content: Some(Content::Resume(protocol::ResumeRequest {
                    request_id: 3,
                    resume_token: login.resume_token,
                    ack_seq: 1,
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::Resumed(resumed)) = codec.read(&mut stream2).await.unwrap().unwrap().content
    else {
        panic!("expected Resumed")
    };
    assert_eq!(resumed.error_code, 0);
    assert_eq!(resumed.session_id, login.session_id);
    let Some(Content::Notify(notify)) = codec.read(&mut stream2).await.unwrap().unwrap().content
    else {
        panic!("expected replayed Notify")
    };
    assert_eq!(notify.server_seq, 2);
    assert_eq!(notify.body, b"while-detached");
    let Some(Content::Recovered(done)) = codec.read(&mut stream2).await.unwrap().unwrap().content
    else {
        panic!("expected RecoveryComplete")
    };
    assert_eq!(done.through_seq, 2);

    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn slow_handshake_times_out_without_blocking_other_tls_clients() {
    let (server_cfg, client_cfg) = tls_configs();
    let (addr, handle, _sessions, stop, task) =
        start_tls_gateway(server_cfg, Duration::from_millis(80)).await;
    let connector = TlsConnector::from(client_cfg);
    let codec = FrameCodec::new(4096, Duration::from_secs(2)).unwrap();

    // 慢客户端建立 TCP 后不发送 ClientHello。
    let _slow = TcpStream::connect(addr).await.unwrap();

    // 正常客户端应立刻完成 TLS 握手并登录，不被慢连接阻塞。
    let tcp = TcpStream::connect(addr).await.unwrap();
    let mut stream = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    codec
        .write(
            &mut stream,
            &Frame {
                version: VERSION,
                content: Some(Content::Login(protocol::LoginRequest {
                    request_id: 1,
                    credential: "fast-player".into(),
                    resume_token: String::new(),
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::LoggedIn(login)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected LoggedIn")
    };
    assert_eq!(login.error_code, 0);

    // 等待慢握手超时后，连接名额应归还（仅剩 1 条活动连接）。
    tokio::time::sleep(Duration::from_millis(160)).await;
    assert_eq!(handle.snapshot().connections, 1);

    stop.cancel();
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn plaintext_client_is_rejected_without_affecting_subsequent_tls_client() {
    let (server_cfg, client_cfg) = tls_configs();
    let (addr, _handle, _sessions, stop, task) =
        start_tls_gateway(server_cfg, Duration::from_secs(2)).await;
    let connector = TlsConnector::from(client_cfg);
    let codec = FrameCodec::new(4096, Duration::from_secs(2)).unwrap();

    let mut plain = TcpStream::connect(addr).await.unwrap();
    plain.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
    drop(plain);

    let tcp = TcpStream::connect(addr).await.unwrap();
    let mut stream = connector
        .connect(ServerName::try_from("localhost").unwrap(), tcp)
        .await
        .unwrap();
    codec
        .write(
            &mut stream,
            &Frame {
                version: VERSION,
                content: Some(Content::Login(protocol::LoginRequest {
                    request_id: 1,
                    credential: "valid-tls".into(),
                    resume_token: String::new(),
                })),
            },
        )
        .await
        .unwrap();
    let Some(Content::LoggedIn(login)) = codec.read(&mut stream).await.unwrap().unwrap().content
    else {
        panic!("expected LoggedIn")
    };
    assert_eq!(login.error_code, 0);

    stop.cancel();
    task.await.unwrap().unwrap();
}

#[test]
fn invalid_handshake_timeout_is_rejected() {
    let (server_cfg, _) = tls_configs();
    let config = Config::default();
    let owner = SessionOwner {
        node_id: "tls-node".into(),
        service_name: "gateway".into(),
    };
    let ownership = Arc::new(MemoryOwnership::new(16).unwrap());
    for invalid in [Duration::ZERO, Duration::from_secs(61)] {
        let server_cfg = Arc::clone(&server_cfg);
        let config = config.clone();
        let owner = owner.clone();
        let ownership = Arc::clone(&ownership);
        let err = Gateway::new(owner.clone(), config.gateway_limits(), |handle| {
            let ingress = Ingress::<TlsStream<TcpStream>>::new(
                handle,
                config,
                owner,
                test_auth(),
                ownership,
                echo_pipeline(),
            )?;
            TlsIngress::new(ingress, server_cfg, invalid)
        })
        .err()
        .unwrap();
        assert_eq!(err.code, ErrorCode::InvalidRequest);
    }
}
