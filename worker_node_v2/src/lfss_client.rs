use anyhow::{Context, Result};
use reqwest::{Certificate, Client};
use serde::Serialize;
use std::fs;
use std::time::Duration;

#[derive(Clone)]
pub struct LfssClient {
    client: Client,
    endpoint: String,
    token: String,
}

impl LfssClient {
    pub fn from_env(client: Client) -> Result<Self> {
        let endpoint = std::env::var("LFSS_ENDPOINT")
            .unwrap_or_else(|_| "http://localhost:8000".to_string())
            .trim()
            .trim_end_matches('/')
            .to_string();
        let token = env_required("LFSS_TOKEN")?;
        let client = build_client_with_verify_override(client)?;

        Ok(Self {
            client,
            endpoint,
            token,
        })
    }

    pub async fn put(&self, remote_path: &str, bytes: &[u8], conflict: &str) -> Result<()> {
        let path = normalize_path(remote_path);
        let url = format!("{}/{}", self.endpoint, encode_path(path));
        self.client
            .put(url)
            .bearer_auth(&self.token)
            .query(&[("conflict", conflict)])
            .header(reqwest::header::CONTENT_TYPE, "application/octet-stream")
            .body(bytes.to_vec())
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }

    pub async fn put_json<T: Serialize + ?Sized>(
        &self,
        remote_path: &str,
        value: &T,
        conflict: &str,
    ) -> Result<()> {
        let path = normalize_path(remote_path);
        let url = format!("{}/{}", self.endpoint, encode_path(path));
        self.client
            .put(url)
            .bearer_auth(&self.token)
            .query(&[("conflict", conflict)])
            .json(value)
            .send()
            .await?
            .error_for_status()?;
        Ok(())
    }
}

fn env_required(key: &str) -> Result<String> {
    let value = std::env::var(key).with_context(|| format!("{key} is not set"))?;
    let value = value.trim().to_string();
    if value.is_empty() {
        anyhow::bail!("{key} is empty");
    }
    Ok(value)
}

fn build_client_with_verify_override(base_client: Client) -> Result<Client> {
    let Some(raw_verify) = std::env::var("LFSS_CLIENT_VERIFY").ok() else {
        return Ok(base_client);
    };

    let verify = raw_verify.trim();
    if verify.is_empty() {
        return Ok(base_client);
    }

    if matches!(verify, "0" | "false" | "False") {
        return Ok(lfss_client_builder()
            .danger_accept_invalid_certs(true)
            .build()?);
    }

    if matches!(verify, "1" | "true" | "True") {
        return Ok(base_client);
    }

    let cert_bytes = fs::read(verify)
        .with_context(|| format!("failed to read LFSS_CLIENT_VERIFY cert path: {verify}"))?;
    let cert = Certificate::from_pem(&cert_bytes)
        .or_else(|_| Certificate::from_der(&cert_bytes))
        .with_context(|| format!("invalid cert format in LFSS_CLIENT_VERIFY path: {verify}"))?;

    Ok(lfss_client_builder().add_root_certificate(cert).build()?)
}

fn lfss_client_builder() -> reqwest::ClientBuilder {
    Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(10))
        .pool_idle_timeout(Duration::from_secs(30))
        .pool_max_idle_per_host(64)
        .tcp_keepalive(Duration::from_secs(30))
}

fn normalize_path(path: &str) -> &str {
    path.strip_prefix('/').unwrap_or(path)
}

fn encode_path(path: &str) -> String {
    path.split('/')
        .map(urlencoding::encode)
        .map(|s| s.into_owned())
        .collect::<Vec<_>>()
        .join("/")
}
