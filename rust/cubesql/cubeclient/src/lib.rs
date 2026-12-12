#![allow(unused_imports)]
#![allow(clippy::too_many_arguments)]
#![allow(clippy::derivable_impls)]

extern crate reqwest;
extern crate serde;
extern crate serde_json;
extern crate serde_repr;
extern crate url;

pub mod apis;

/// Makes aws-lc-rs the process-wide rustls provider unless one is already installed. reqwest
/// ships without a provider here and panics on `Client::build()` if none is set.
pub fn install_default_crypto_provider() {
    if rustls::crypto::CryptoProvider::get_default().is_none() {
        // Losing the race to another installer is fine: a provider is set either way.
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    }
}

pub mod models;

#[cfg(test)]
mod tests {
    #[test]
    fn prefers_post_quantum_key_exchange() {
        super::install_default_crypto_provider();
        let provider = rustls::crypto::CryptoProvider::get_default().unwrap();

        assert_eq!(
            provider.kx_groups[0].name(),
            rustls::NamedGroup::X25519MLKEM768
        );
    }

    #[tokio::test]
    #[ignore = "needs network"]
    async fn negotiates_ml_kem_with_a_live_server() {
        super::install_default_crypto_provider();
        let trace = reqwest::get("https://pq.cloudflareresearch.com/cdn-cgi/trace")
            .await
            .unwrap()
            .text()
            .await
            .unwrap();

        assert!(trace.contains("kex=X25519MLKEM768"), "{}", trace);
    }
}
