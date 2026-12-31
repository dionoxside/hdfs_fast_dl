use reqwest::{redirect::Policy, Certificate, Client};
use std::{env, fs, time::Duration};

/// The internal cluster historically uses self-signed certificates. Supplying
/// a CA bundle enables verification for every HTTP client in the pipeline.
pub(crate) fn build_client(timeout_secs: u64) -> Result<Client, String> {
    let mut builder = Client::builder()
        .no_proxy()
        .redirect(Policy::none())
        .timeout(Duration::from_secs(timeout_secs));
    if let Some(path) = env::var_os("HDFS_FAST_DL_CA_BUNDLE") {
        let pem =
            fs::read(path).map_err(|e| format!("Cannot read HDFS_FAST_DL_CA_BUNDLE: {}", e))?;
        let certs = Certificate::from_pem_bundle(&pem).map_err(|e| e.to_string())?;
        if certs.is_empty() {
            return Err("HDFS_FAST_DL_CA_BUNDLE contains no certificates".into());
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    } else {
        builder = builder.danger_accept_invalid_certs(true);
    }
    builder.build().map_err(|e| e.to_string())
}
