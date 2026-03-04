use crate::protocol::{ExecuteResult, ImageData, ImageRecordSimple};
use bytes::Bytes;
use image::{DynamicImage, GenericImageView, ImageFormat};
use reqwest::header::{CACHE_CONTROL, PRAGMA, USER_AGENT};
use reqwest::{Client, StatusCode};
use std::io::Cursor;

pub type FetchResult = (ExecuteResult, Option<ImageData>);

const BROWSER_USER_AGENT: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36";

pub async fn fetch_image(client: &Client, record: &ImageRecordSimple) -> FetchResult {
    let response = match client
        .get(&record.url)
        .header(USER_AGENT, BROWSER_USER_AGENT)
        .header(CACHE_CONTROL, "no-cache")
        .header(PRAGMA, "no-cache")
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(err) => {
            return (
                ExecuteResult {
                    chunk_id: record.chunk_id.clone(),
                    sample_id: record.sample_id.clone(),
                    success: false,
                    code: -1,
                    message: format!("HTTP request failed: {err}"),
                },
                None,
            );
        }
    };

    let status = response.status();
    let mime_type = response
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();

    let body = match response.bytes().await {
        Ok(bytes) => bytes,
        Err(err) => {
            return (
                ExecuteResult {
                    chunk_id: record.chunk_id.clone(),
                    sample_id: record.sample_id.clone(),
                    success: false,
                    code: -1,
                    message: format!("HTTP body read failed: {err}"),
                },
                None,
            );
        }
    };

    if !(StatusCode::OK..StatusCode::MULTIPLE_CHOICES).contains(&status) {
        return (
            ExecuteResult {
                chunk_id: record.chunk_id.clone(),
                sample_id: record.sample_id.clone(),
                success: false,
                code: i32::from(status.as_u16()),
                message: format!(
                    "Failed to fetch image: {}",
                    String::from_utf8_lossy(&body)
                        .chars()
                        .take(1024)
                        .collect::<String>()
                ),
            },
            None,
        );
    }

    match tokio::task::spawn_blocking(move || process_image(body, mime_type)).await {
        Ok(Ok(image_data)) => (
            ExecuteResult {
                chunk_id: record.chunk_id.clone(),
                sample_id: record.sample_id.clone(),
                success: true,
                code: 0,
                message: String::new(),
            },
            Some(image_data),
        ),
        Ok(Err(err)) => (
            ExecuteResult {
                chunk_id: record.chunk_id.clone(),
                sample_id: record.sample_id.clone(),
                success: false,
                code: -2,
                message: format!("Error processing image: {err}"),
            },
            None,
        ),
        Err(err) => (
            ExecuteResult {
                chunk_id: record.chunk_id.clone(),
                sample_id: record.sample_id.clone(),
                success: false,
                code: -2,
                message: format!("Image processing task failed: {err}"),
            },
            None,
        ),
    }
}

fn process_image(mut data: Bytes, mut mime_type: String) -> anyhow::Result<ImageData> {
    let mut image = image::load_from_memory(&data)?;

    let (w, h) = image.dimensions();
    if w.max(h) > 6_000 {
        anyhow::bail!("Image dimensions are too large");
    }

    image = DynamicImage::ImageRgb8(image.to_rgb8());
    let area = u64::from(w) * u64::from(h);
    if area < 64 * 64 {
        anyhow::bail!("Image dimensions too small");
    }

    if area > 224 * 224 {
        image = image.resize_exact(224, 224, image::imageops::FilterType::Triangle);
    }

    let mut encoded = Vec::new();
    image.write_to(&mut Cursor::new(&mut encoded), ImageFormat::Jpeg)?;

    if mime_type.is_empty() || !mime_type.starts_with("image/") {
        // try to save as png if no mime type provided
        mime_type = "image/png".to_string();
        let mut buffer = Vec::new();
        image.write_to(&mut Cursor::new(&mut buffer), ImageFormat::Png)?;
        data = Bytes::from(buffer);
    }

    Ok(ImageData {
        mime_type,
        data,
        transport_data: Bytes::from(encoded),
    })
}

pub fn image_extension_from_mime(mime_type: &str) -> &'static str {
    let mime = mime_type
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    match mime.as_str() {
        "image/jpeg" => "jpg",
        "image/png" => "png",
        "image/gif" => "gif",
        "image/webp" => "webp",
        "image/bmp" => "bmp",
        "image/tiff" => "tiff",
        _ => "unknown",
    }
}
