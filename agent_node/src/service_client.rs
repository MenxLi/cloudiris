use crate::protocol::{ExecuteResult, ImageRecordFull, ImageRecordSimple};
use anyhow::{Context, Result};
use std::collections::HashMap;
use reqwest::Client;
use url::Url;

#[derive(Clone)]
pub struct IndexClient {
    client: Client,
    base_url: Url,
}

impl IndexClient {
    pub fn new(client: Client, index_service_url: &str) -> Result<Self> {
        Ok(Self {
            client,
            base_url: Url::parse(index_service_url)
                .with_context(|| format!("invalid index_service_url: {index_service_url}"))?,
        })
    }

    pub async fn get_next(&self, count: usize) -> Result<Vec<ImageRecordSimple>> {
        let mut url = self.base_url.join("next")?;
        url.query_pairs_mut().append_pair("count", &count.to_string());
        let resp = self.client.get(url).send().await?;
        let resp = resp.error_for_status()?;
        Ok(resp.json::<Vec<ImageRecordSimple>>().await?)
    }

    pub async fn get_record(&self, sample_id: &str) -> Result<Option<ImageRecordFull>> {
        let url = self.base_url.join(&format!("record/{sample_id}"))?;
        let resp = self.client.get(url).send().await?;
        if resp.status().as_u16() == 404 {
            return Ok(None);
        }
        let resp = resp.error_for_status()?;
        Ok(Some(resp.json::<ImageRecordFull>().await?))
    }
}

#[derive(Clone)]
pub struct JournalClient {
    client: Client,
    base_url: Url,
    token: Option<String>,
}

impl JournalClient {
    pub fn new(client: Client, journal_service_url: &str, token: Option<String>) -> Result<Self> {
        Ok(Self {
            client,
            base_url: Url::parse(journal_service_url)
                .with_context(|| format!("invalid journal_service_url: {journal_service_url}"))?,
            token,
        })
    }

    async fn log_result_batch(&self, results: &[&ExecuteResult], chunk_id: &str) -> Result<()> {
        let url = self.base_url.join(&format!("{}/log_batch", chunk_id))?;
        let timestamp = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
        let data = serde_json::json!({
            "timestamps": results.iter().map(|_| timestamp).collect::<Vec<_>>(),
            "levels": results.iter().map(|r| if r.success { "info" } else { "error" }).collect::<Vec<_>>(),
            "codes": results.iter().map(|r| r.code).collect::<Vec<_>>(),
            "messages": results.iter().map(|r| format!("{}|{}", r.sample_id, r.message)).collect::<Vec<_>>(),
        });
        let mut req = self.client.post(url).json(&data);
        if let Some(token) = &self.token {
            req = req.bearer_auth(token);
        }
        req.send().await?.error_for_status()?;
        Ok(())
    }

    pub async fn log_results(&self, results: &[ExecuteResult]) -> Result<()> {
        let mut results_by_chunk: HashMap<&str, Vec<&ExecuteResult>> = HashMap::new();
        for result in results {
            results_by_chunk.entry(&result.chunk_id).or_default().push(result);
        }
        for (chunk_id, chunk_results) in results_by_chunk {
            self.log_result_batch(&chunk_results, chunk_id).await?;
        }
        Ok(())
    }
}


#[derive(Clone)]
pub struct JudgeClient {
    client: Client,
    base_url: Url,
}

impl JudgeClient {
    pub fn new(client: Client, judge_service_url: &str) -> Result<Self> {
        Ok(Self {
            client,
            base_url: Url::parse(judge_service_url)
                .with_context(|| format!("invalid judge_service_url: {judge_service_url}"))?,
        })
    }

    pub async fn classify(&self, image_bytes: &[bytes::Bytes]) -> Result<Vec<bool>> {
        let lengths = image_bytes
            .iter()
            .map(|b| b.len().to_string())
            .collect::<Vec<_>>()
            .join(",");
        let mut url = self.base_url.join("judge-batch")?;
        url.query_pairs_mut().append_pair("length", &lengths);

        let payload_len = image_bytes.iter().map(|b| b.len()).sum();
        let mut payload = Vec::with_capacity(payload_len);
        for img in image_bytes {
            payload.extend_from_slice(img);
        }

        let resp = self.client.post(url).body(payload).send().await?;
        let resp = resp.error_for_status()?;
        Ok(resp.json::<Vec<bool>>().await?)
    }
}
