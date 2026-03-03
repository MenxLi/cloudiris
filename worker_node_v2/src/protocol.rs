use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ImageRecordSimple {
    pub chunk_id: String,
    pub sample_id: String,
    pub url: String,
}

pub type ImageRecordFull = Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecuteResult {
    pub chunk_id: String,
    pub sample_id: String,
    pub success: bool,
    pub code: i32,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct ImageData {
    pub mime_type: String,
    pub data: Bytes,
    pub transport_data: Bytes,
}
