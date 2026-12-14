//! The TCP listener over TLS, end to end with ofr-client: the token, the
//! certificate and the `https://` host. Its own test binary, because it points
//! `SSL_CERT_FILE` at a test certificate.

use axum::routing::get;
use axum::{Json, Router};
use ofr_client::{Client, Error, Host};
use ofr_types::VersionView;

#[tokio::test(flavor = "multi_thread")]
async fn https_with_a_token_reaches_the_api() {
    let dir = tempfile::tempdir().unwrap();
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
    let cert_path = dir.path().join("cert.pem");
    let key_path = dir.path().join("key.pem");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    std::fs::write(&key_path, cert.signing_key.serialize_pem()).unwrap();
    // The client trusts the machine's roots; here, only the test certificate.
    // SAFETY: set before any other thread of this test binary reads the environment.
    unsafe { std::env::set_var("SSL_CERT_FILE", &cert_path) };

    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let tls = axum_server::tls_rustls::RustlsConfig::from_pem_file(&cert_path, &key_path)
        .await
        .unwrap();
    let api = Router::new().route(
        "/v1/version",
        get(|| async {
            Json(VersionView {
                version: "test".into(),
                api: "v1".into(),
                spec_version: "0.1".into(),
            })
        }),
    );
    let app = ofrd::api::tcp_router(api, "s3cret-token".into(), &[]).unwrap();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let port = listener.local_addr().unwrap().port();
    let server = axum_server::from_tcp_rustls(listener, tls).unwrap();
    tokio::spawn(server.serve(app.into_make_service()));

    let host: Host = format!("https://localhost:{port}").parse().unwrap();
    let client = Client::connect(host.clone(), Some("s3cret-token".into())).unwrap();
    assert_eq!(client.version().await.unwrap().version, "test");

    let wrong = Client::connect(host.clone(), Some("nope".into())).unwrap();
    match wrong.version().await {
        Err(Error::Api { status, .. }) => assert_eq!(status, 401),
        other => panic!("a wrong token should be 401, got {other:?}"),
    }
    let plain = Client::connect(
        format!("tcp://localhost:{port}").parse().unwrap(),
        Some("s3cret-token".into()),
    )
    .unwrap();
    assert!(plain.version().await.is_err(), "plain HTTP to a TLS listener must fail");
}
