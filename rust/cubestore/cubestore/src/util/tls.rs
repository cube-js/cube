/// reqwest is built without a rustls provider and panics if none is installed.
/// Build every client here: it installs aws-lc-rs, which offers X25519MLKEM768 first.
pub fn http_client_builder() -> reqwest::ClientBuilder {
    // Err only means a provider is already installed.
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    reqwest::Client::builder()
}

#[cfg(test)]
mod tests {
    use std::net::TcpListener;
    use std::sync::Arc;

    use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
    use rustls::crypto::CryptoProvider;
    use rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};
    use rustls::NamedGroup;

    use super::http_client_builder;

    /// Accepts one TLS 1.3 handshake offering only X25519MLKEM768; returns the group it agreed.
    fn spawn_pq_only_server() -> (u16, std::thread::JoinHandle<Option<NamedGroup>>) {
        let key =
            rcgen::KeyPair::generate_rsa_for(&rcgen::PKCS_RSA_SHA256, rcgen::RsaKeySize::_3072)
                .unwrap();
        let cert = rcgen::CertificateParams::new(vec!["127.0.0.1".to_string()])
            .unwrap()
            .self_signed(&key)
            .unwrap();
        let provider = CryptoProvider {
            kx_groups: vec![kx_group::X25519MLKEM768],
            ..default_provider()
        };
        let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider))
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
            )
            .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let handle = std::thread::spawn(move || {
            let (mut tcp, _) = listener.accept().unwrap();
            let mut conn = rustls::ServerConnection::new(Arc::new(config)).unwrap();
            while conn.is_handshaking() {
                if conn.complete_io(&mut tcp).is_err() {
                    break;
                }
            }
            conn.negotiated_key_exchange_group().map(|g| g.name())
        });
        (port, handle)
    }

    #[tokio::test]
    async fn client_negotiates_x25519mlkem768() {
        let (port, server) = spawn_pq_only_server();
        // The client rejects the self-signed cert, but only after the group is agreed.
        let client = http_client_builder().use_rustls_tls().build().unwrap();
        let _ = client
            .get(format!("https://127.0.0.1:{port}/"))
            .send()
            .await;
        assert_eq!(server.join().unwrap(), Some(NamedGroup::X25519MLKEM768));
    }
}
