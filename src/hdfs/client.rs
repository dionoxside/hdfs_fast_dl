use crate::core::{auth::get_spnego_header, http::build_client};
use reqwest::{header::AUTHORIZATION, Client, Url};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct FileStatusWrapper {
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

#[derive(Clone)]
pub(crate) struct HdfsEndpoint {
    pub host: String,
    pub port: u16,
    pub use_https: bool,
}

impl HdfsEndpoint {
    /// Encode path components separately from query parameters.
    pub fn url(&self, path: &str, op: &str) -> Result<Url, String> {
        let scheme = if self.use_https { "https" } else { "http" };
        let mut url = Url::parse(&format!(
            "{}://{}:{}/webhdfs/v1",
            scheme, self.host, self.port
        ))
        .map_err(|e| e.to_string())?;
        url.path_segments_mut()
            .map_err(|_| "Invalid WebHDFS base URL")?
            .extend(path.trim_matches('/').split('/'));
        url.query_pairs_mut().append_pair("op", op);
        Ok(url)
    }
}

pub(crate) async fn fetch_hdfs_file_details(
    endpoint: HdfsEndpoint,
    hdfs_dir: String,
    suffix_filter: Option<Vec<String>>,
    recursive: bool,
) -> Result<Vec<(String, String, u64)>, String> {
    let client = build_client(60)?;
    let clean_root = format!("/{}", hdfs_dir.trim_matches('/'));
    let mut dirs_to_scan = vec![clean_root];
    let mut results: Vec<(String, String, u64)> = Vec::new();

    while let Some(current_dir) = dirs_to_scan.pop() {
        let url = endpoint.url(&current_dir, "LISTSTATUS")?;
        let auth = get_spnego_header(&endpoint.host)?;
        let res = client
            .get(url)
            .header(AUTHORIZATION, auth)
            .send()
            .await
            .map_err(|e| e.to_string())?
            .error_for_status()
            .map_err(|e| format!("Gagal LISTSTATUS pada '{}': {}", current_dir, e))?;

        let wrapper: ListStatusWrapper = res.json().await.map_err(|e| e.to_string())?;
        for item in wrapper.file_statuses.file_status {
            let full_path = format!("{}/{}", current_dir.trim_end_matches('/'), item.path_suffix);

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
    endpoint: &HdfsEndpoint,
    hdfs_path: &str,
) -> Result<u64, String> {
    let url = endpoint.url(hdfs_path, "GETFILESTATUS")?;
    let auth = get_spnego_header(&endpoint.host)?;

    let res = client
        .get(url)
        .header(AUTHORIZATION, auth)
        .send()
        .await
        .map_err(|e| e.to_string())?
        .error_for_status()
        .map_err(|e| e.to_string())?;
    let meta: FileStatusWrapper = res.json().await.map_err(|e| e.to_string())?;
    Ok(meta.file_status.length)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_and_literal_path_characters() {
        let endpoint = HdfsEndpoint {
            host: "example.org".into(),
            port: 9871,
            use_https: true,
        };
        let root = endpoint.url("/", "LISTSTATUS").unwrap();
        assert_eq!(root.path(), "/webhdfs/v1/");
        let url = endpoint.url("/sales/Q4 #1?%.csv", "OPEN").unwrap();
        assert_eq!(url.path(), "/webhdfs/v1/sales/Q4%20%231%3F%25.csv");
        assert_eq!(url.query(), Some("op=OPEN"));
        assert_eq!(url.fragment(), None);
    }
}
