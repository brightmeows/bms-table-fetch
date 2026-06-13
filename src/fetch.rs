//! HTTP fetch and persistence: fetch table data and list data from remote, save to disk.

use std::collections::BTreeMap;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use bms_table::{BmsTableData, BmsTableHeader, BmsTableHtml, BmsTableInfo, BmsTableList};
use log::{info, warn};
use reqwest::{
    Client,
    header::{HeaderMap, HeaderName, HeaderValue},
};
use serde::de::DeserializeOwned;
use serde_json::Value;
use tokio::fs;
use url::Url;

use crate::config::list::Source;
use crate::filesystem::{deep_sort_json_value, is_changed, write_atomic};
use crate::rename::{expected_dir_name, maybe_rename_dir};

/// Create a lenient HTTP client with browser-like headers.
///
/// # Errors
///
/// Returns an error if building the HTTP client fails.
pub fn make_lenient_client() -> Result<Client> {
    let mut headers = HeaderMap::new();
    headers.insert(
        HeaderName::from_static("accept"),
        HeaderValue::from_static(
            "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,\
             image/apng,*/*;q=0.8,application/signed-exchange;v=b3;q=0.9",
        ),
    );
    headers.insert(
        HeaderName::from_static("accept-language"),
        HeaderValue::from_static("zh-CN,zh;q=0.9,en;q=0.8"),
    );
    headers.insert(
        HeaderName::from_static("upgrade-insecure-requests"),
        HeaderValue::from_static("1"),
    );
    headers.insert(
        HeaderName::from_static("connection"),
        HeaderValue::from_static("keep-alive"),
    );

    let client = Client::builder()
        .default_headers(headers)
        .user_agent(
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 \
             (KHTML, like Gecko) Chrome/119 Safari/537.36 bms-table-rs",
        )
        .timeout(Duration::from_mins(1))
        .redirect(reqwest::redirect::Policy::limited(100))
        .referer(true)
        .cookie_store(true)
        .danger_accept_invalid_certs(true)
        .danger_accept_invalid_hostnames(true)
        .build()
        .context("When building HTTP client")?;
    Ok(client)
}

/// Return type for [`get_web_header_json_value`].
enum HeaderQueryContent<T> {
    /// Extracted header JSON URL (may be relative).
    Url(String),
    /// Parsed header JSON content.
    Value(T),
}

/// Remove non-printable control characters from text.
fn replace_control_chars(s: &str) -> String {
    s.chars().filter(|ch| !ch.is_control()).collect()
}

/// Parse JSON from a raw string with a cleaning fallback.
fn parse_json_with_fallback<T: DeserializeOwned>(raw: &str) -> Result<(T, String)> {
    if let Ok(v) = serde_json::from_str::<T>(raw) {
        Ok((v, raw.to_string()))
    } else {
        let cleaned = replace_control_chars(raw);
        let v = serde_json::from_str::<T>(&cleaned)
            .with_context(|| "JSON parse failed even after cleaning control characters")?;
        Ok((v, cleaned))
    }
}

/// Extract the bmstable header JSON URL from HTML content.
///
/// Tries `<meta name="bmstable">` via [`BmsTableHtml::extract_url`], then
/// falls back to a plain text search for a `"header*.json"`-like substring.
fn extract_bmstable_url(html_content: &str) -> Result<String> {
    if let Ok(url) = BmsTableHtml::extract_url(html_content) {
        return Ok(url);
    }

    find_header_json_in_text(html_content)
        .ok_or_else(|| anyhow!("bmstable URL not found in HTML content"))
}

/// Find a substring like `"header*.json"` in raw text.
fn find_header_json_in_text(s: &str) -> Option<String> {
    let lower = s.to_ascii_lowercase();
    let mut pos = 0;
    while let Some(idx) = lower[pos..].find("header") {
        let global_idx = pos + idx;
        if let Some(json_rel) = lower[global_idx..].find(".json") {
            let end = global_idx + json_rel + ".json".len();
            let start = lower[..global_idx]
                .rfind(|c: char| c == '"' || c == '\'' || c.is_whitespace())
                .map_or(global_idx, |i| i + 1);
            if end > start {
                return Some(s[start..end].to_string());
            }
        }
        pos = global_idx + 6; // skip "header"
    }
    None
}

/// Parse a response string into the header JSON or its URL.
///
/// Strategy: first attempt to parse as JSON; if it fails, parse as HTML and
/// extract the bmstable URL.
fn get_web_header_json_value<T: DeserializeOwned>(
    response_str: &str,
) -> Result<HeaderQueryContent<T>> {
    let cleaned = replace_control_chars(response_str);
    if let Ok(header_json) = serde_json::from_str::<T>(&cleaned) {
        Ok(HeaderQueryContent::Value(header_json))
    } else {
        let bmstable_url = extract_bmstable_url(response_str)?;
        Ok(HeaderQueryContent::Url(bmstable_url))
    }
}

/// Parse a response string with fallback cleaning.
fn header_query_with_fallback<T: DeserializeOwned>(
    raw: &str,
) -> Result<(HeaderQueryContent<T>, String)> {
    if let Ok(v) = get_web_header_json_value::<T>(raw) {
        Ok((v, raw.to_string()))
    } else {
        let cleaned = replace_control_chars(raw);
        let v = get_web_header_json_value::<T>(&cleaned)?;
        Ok((v, cleaned))
    }
}

/// Fetch a URL as text.
async fn fetch_text(client: &Client, url: Url, fetch_ctx: &'static str) -> Result<String> {
    client
        .get(url)
        .send()
        .await
        .with_context(|| format!("When fetching {fetch_ctx}"))?
        .text()
        .await
        .with_context(|| format!("When reading {fetch_ctx} body"))
}

/// Fetch a URL and parse JSON with a control-character cleaning fallback.
async fn fetch_json_with_fallback<T: DeserializeOwned>(
    client: &Client,
    url: Url,
    fetch_ctx: &'static str,
    parse_ctx: &'static str,
) -> Result<(T, String)> {
    let text = fetch_text(client, url, fetch_ctx).await?;
    parse_json_with_fallback::<T>(&text).with_context(|| format!("When parsing {parse_ctx}"))
}

/// Fetch all list sources and save to `output_dir`.
///
/// On individual source failure, logs a warning and preserves the old cached file.
/// Other sources continue to be fetched.
///
/// # Errors
///
/// Returns an error if the output directory cannot be created.
pub async fn fetch_list_sources(sources: &[Source], output_dir: &Path) -> Result<()> {
    fs::create_dir_all(output_dir).await?;
    let client = make_lenient_client()?;

    for idx in sources {
        info!("Fetching table list from: {} ({})", idx.name, idx.url);
        let url = Url::parse(idx.url.as_str())
            .with_context(|| format!("Invalid list URL: {}", idx.url))?;
        match fetch_json_with_fallback::<BmsTableList>(
            &client,
            url,
            "table list",
            "table list json",
        )
        .await
        {
            Ok((list, _raw_used)) => {
                let infos = list.listes;
                let serialized = serde_json::to_string_pretty(&infos)?;

                let file_path = output_dir.join(format!("{}.json", idx.name));
                if is_changed::<Value>(&file_path, &serialized, deep_sort_json_value).await? {
                    write_atomic(&file_path, &serialized).await?;
                    info!("Saved {} tables from {}", infos.len(), idx.name);
                } else {
                    info!(
                        "{} tables from {} unchanged — skipping write",
                        infos.len(),
                        idx.name
                    );
                }
            }
            Err(e) => {
                warn!(
                    "Failed to fetch list from {} ({}): {e} — keeping cached file",
                    idx.name, idx.url
                );
            }
        }
    }

    info!("List fetch completed.");
    Ok(())
}

/// Fetch a single table from remote and save to disk.
///
/// Steps:
/// 1. Pre-fetch rename using overlaid info
/// 2. HTTP fetch (web page → header JSON → data JSON)
/// 3. Compute response-based directory name, rename if needed
/// 4. Write info.json, header.json, data.json (conditional)
///
/// # Errors
///
/// Returns an error if the HTTP fetch fails or file writing fails.
pub async fn fetch_and_save_table(
    client: &Client,
    mut info: BmsTableInfo,
    base_dir: &Path,
    old_dir_name: Option<String>,
) -> Result<()> {
    // Phase 1: Pre-fetch rename using overlaid info
    let pre_dir_name = expected_dir_name(&info, old_dir_name.as_deref());
    maybe_rename_dir(base_dir, &pre_dir_name, old_dir_name.as_deref()).await?;

    // Phase 2: HTTP fetch — replicate Fetcher::fetch_table logic
    let web_url = Url::parse(info.url.as_str())
        .with_context(|| format!("Invalid table URL: {}", info.url))?;
    let web_page_text = fetch_text(client, web_url.clone(), "web page").await?;

    let (web_header_query, web_used_text) =
        header_query_with_fallback::<BmsTableHeader>(&web_page_text)
            .with_context(|| "When extracting header query from web page")?;

    let (header_json_url, header, header_raw) = match web_header_query {
        HeaderQueryContent::Url(header_url_string) => {
            let resolved_url = web_url
                .join(&header_url_string)
                .with_context(|| format!("When resolving header JSON URL: {header_url_string}"))?;

            let header_text = fetch_text(client, resolved_url.clone(), "header json").await?;

            let (header_query2, header_used_text) =
                header_query_with_fallback::<BmsTableHeader>(&header_text)
                    .with_context(|| "When parsing header JSON")?;

            let HeaderQueryContent::Value(header) = header_query2 else {
                return Err(anyhow!(
                    "Cycled header found. web_url: {web_url}, resolved_url: {resolved_url}"
                ));
            };

            (resolved_url, header, header_used_text)
        }
        HeaderQueryContent::Value(header) => (web_url, header, web_used_text),
    };

    let data_json_url = header_json_url
        .join(&header.data_url)
        .with_context(|| format!("When resolving data JSON URL from: {}", header.data_url))?;

    let (data, data_raw) = fetch_json_with_fallback::<BmsTableData>(
        client,
        data_json_url.clone(),
        "data json",
        "data json",
    )
    .await?;

    // Phase 3: Update info with fetched data
    info.name.clone_from(&header.name);
    info.symbol.clone_from(&header.symbol);
    *info.extra.entry("url_header_json".to_string()).or_default() =
        serde_json::to_value(&header_json_url)?;
    *info.extra.entry("url_data_json".to_string()).or_default() =
        serde_json::to_value(&data_json_url)?;

    // Phase 4: Compute final directory name from updated info
    let dir_name = expected_dir_name(&info, Some(&pre_dir_name));

    let final_dir_name = if dir_name == pre_dir_name {
        pre_dir_name
    } else {
        maybe_rename_dir(base_dir, &dir_name, Some(&pre_dir_name)).await?;
        dir_name
    };
    let out_dir = base_dir.join(&final_dir_name);

    let patched_header = patch_data_url(&header_raw);

    fs::create_dir_all(&out_dir).await?;
    let header_path = out_dir.join("header.json");
    let data_path = out_dir.join("data.json");

    // Conditional write for header
    if is_changed::<BmsTableHeader>(&header_path, &patched_header, |h| {
        h.extra = BTreeMap::default();
    })
    .await?
    {
        let header_to_write = match serde_json::from_str::<BmsTableHeader>(&patched_header) {
            Ok(_) => patched_header,
            Err(_) => serde_json::to_string_pretty(&header)?,
        };
        write_atomic(&header_path, &header_to_write).await?;
    }

    // Conditional write for data
    if is_changed::<BmsTableData>(&data_path, &data_raw, |d| {
        d.charts
            .iter_mut()
            .for_each(|v| v.extra = BTreeMap::default());
    })
    .await?
    {
        let data_to_write = match serde_json::from_str::<BmsTableData>(&data_raw) {
            Ok(_) => data_raw,
            Err(_) => serde_json::to_string_pretty(&data)?,
        };
        write_atomic(&data_path, &data_to_write).await?;
    }

    // Write info.json
    let info_path = out_dir.join("info.json");
    let info_data = serde_json::to_string_pretty(&info)?;
    if is_changed::<Value>(&info_path, &info_data, deep_sort_json_value).await? {
        write_atomic(&info_path, &info_data).await?;
    }

    Ok(())
}

/// Patch `"data_url"` value in header JSON to `"./data.json"`.
///
/// Uses byte-level search so it works even when the serializer escapes `"/"`.
#[must_use]
pub fn patch_data_url(header_raw: &str) -> String {
    let mut result = header_raw.to_string();
    let key = br#""data_url""#;
    let key_len = key.len();

    if let Some(key_pos) = header_raw.find(r#""data_url""#)
        && let Some(tail) = header_raw.get(key_pos + key_len..)
        && let Some(colon) = tail.bytes().position(|b| b == b':')
        && let Some(after_colon) = header_raw.get(key_pos + key_len + colon + 1..)
        && let Some(quote) = after_colon.bytes().position(|b| b == b'"')
    {
        let content_start = key_pos + key_len + colon + 1 + quote + 1;
        let content = &header_raw[content_start..];

        // Find unescaped closing quote
        let mut content_end = None;
        let mut chars = content.char_indices();
        while let Some((off, ch)) = chars.next() {
            if ch == '\\' {
                chars.next();
                continue;
            }
            if ch == '"' {
                content_end = Some(off);
                break;
            }
        }

        if let Some(end) = content_end {
            result.replace_range(content_start..content_start + end, "./data.json");
        }
    }

    result
}
