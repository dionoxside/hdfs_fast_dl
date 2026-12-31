use crate::core::auth::get_spnego_header;
use reqwest::{header::AUTHORIZATION, redirect::Policy, Client};
use serde::Deserialize;
use std::time::Duration;

#[derive(Debug, Deserialize)]
struct FileStatsuWrapper {
    #[serde(rename = "FileStatus")]
    file_status: FileStatus,
}

#[derive(Debug, Deserialize)]
struct FileStatus {
    length: u64,
}

#[derive(Debug, Deserialize)]
struct ListStatusWrapper {
    #[serde(rename = "FileStatuses")]
    file_statuses: FileStatuses,
}

#[derive(Debug, Deserialize)]
struct FileStatuses {
    #[serde(rename = "FileStatus")]
    file_status: Vec<HdfsEntryStatus>,
}

#[derive(Debug, Deserialize)]
struct HdfsEntryStatus {
    #[serde(rename = "pathSuffix")]
    path_suffix: String,
    #[serde(rename = "type")]
    entry_type: String,
    length: u64,
}

pub(crate) fn build_hdfs_client(timeout_secs: u64) -> Result<Client, String> {
    Client::builder()
        .no_proxy()
        .danger_accept_invalid_certs(true)
        .redirect(Policy::none())
        .timeout(Duration::from_secs(timeout_secs))
        .build()
        .map_err(|e| e.to_string())
}

pub(crate) async fn fetch_hdfs_file_details(
    host: String,
    port: u16,
    hdfs_dir: String,
    suffix_filter: Option<Vec<String>>,
    recursive: bool,
    use_https: bool,
) -> Result<Vec<(String, String, u64)>, String> {
    let client = build_hdfs_client(60)?;
    let scheme = if use_https { "https" } else { "http" };
    let trimmed = hdfs_dir.trim().trim_end_matches('/');
    let clean_root = if trimmed.starts_with('/') {
        trimmed.to_string()
    } else {
        format!("/{}", trimmed)
    };
    let mut dirs_to_scan = vec![clean_root];
    let mut results: Vec<(String, String, u64)> = Vec::new();

    while let Some(current_dir) = dirs_to_scan.pop() {
        let api_dir = if current_dir.is_empty() {
            "/"
        } else {
            &current_dir
        };
        let url = format!(
            "{}://{}:{}/webhdfs/v1{}?op=LISTSTATUS",
            scheme, host, port, api_dir
        );
        let auth = get_spnego_header(&host)?;
        let res = client
            .get(&url)
            .header(AUTHORIZATION, auth)
            .send()
            .await
            .map_err(|e| e.to_string())?
            .error_for_status()
            .map_err(|e| format!("Gagal LISTSTATUS pada '{}': {}", api_dir, e))?;

        let wrapper: ListStatusWrapper = res.json().await.map_err(|e| e.to_string())?;
        for item in wrapper.file_statuses.file_status {
            let full_path = format!("{}/{}", current_dir, item.path_suffix);

            if item.entry_type == "DIRECTORY" {
                if recursive {
                    dirs_to_scan.push(full_path);
                }
            } else if item.entry_type == "FILE" {
                let match_suffix = match &suffix_filter {
                    Some(filters) if !filters.is_empty() => {
                        filters.iter().any(|sfx| item.path_suffix.ends_with(sfx))
                    }
                    _ => true,
                };
                if match_suffix {
                    results.push((full_path, item.path_suffix, item.length));
                }
            }
        }
    }
    results.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(results)
}

pub(crate) async fn get_file_size(
    client: &Client,
    host: &str,
    port: u16,
    hdfs_path: &str,
    use_https: bool,
) -> Result<u64, String> {
    let scheme = if use_https { "https" } else { "http" };
    let url = format!(
        "{}://{}:{}/webhdfs/v1{}?op=GETFILESTATUS",
        scheme, host, port, hdfs_path
    );
    let auth = get_spnego_header(host)?;

    let res = client
        .get(&url)
        .header(AUTHORIZATION, auth)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .error_for_status()
        .map_err(|e| e.to_string())?;
    let meta: FileStatsuWrapper = res.json().await.map_err(|e| e.to_string())?;
    Ok(meta.file_status.length)
}
