use super::error::{Error, Kind, Result};
use reqwest::{redirect::Policy, Certificate, Client};
use std::{
    env, fs,
    sync::{Mutex, OnceLock},
    time::Duration,
};

struct Cached {
    timeout: u64,
    ca: Option<Vec<u8>>,
    client: Client,
}
// Two timeout profiles (metadata/download, upload). The trust bundle content
// is part of the key so a changed certificate never reuses stale trust settings.
static CLIENTS: OnceLock<Mutex<Vec<Cached>>> = OnceLock::new();
pub(crate) fn build_client(timeout_secs: u64) -> Result<Client> {
    let ca = env::var_os("HDFS_FAST_DL_CA_BUNDLE")
        .map(fs::read)
        .transpose()
        .map_err(|e| {
            Error::new(
                Kind::Io,
                format!("Cannot read HDFS_FAST_DL_CA_BUNDLE: {}", e),
            )
        })?;
    let mut cache = CLIENTS
        .get_or_init(|| Mutex::new(Vec::new()))
        .lock()
        .unwrap();
    if let Some(c) = cache
        .iter()
        .find(|c| c.timeout == timeout_secs && c.ca == ca)
    {
        return Ok(c.client.clone());
    }
    let mut builder = Client::builder()
        .no_proxy()
        .redirect(Policy::none())
        .timeout(Duration::from_secs(timeout_secs))
        .pool_idle_timeout(Duration::from_secs(30))
        .pool_max_idle_per_host(2);
    if let Some(pem) = &ca {
        let certs = Certificate::from_pem_bundle(pem)?;
        if certs.is_empty() {
            return Err(Error::new(
                Kind::Network,
                "HDFS_FAST_DL_CA_BUNDLE contains no certificates",
            ));
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    } else {
        builder = builder.danger_accept_invalid_certs(true);
    }
    let client = builder.build()?;
    cache.retain(|c| c.timeout != timeout_secs);
    cache.push(Cached {
        timeout: timeout_secs,
        ca,
        client: client.clone(),
    });
    Ok(client)
}
