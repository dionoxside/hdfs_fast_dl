use pyo3::{create_exception, exceptions::PyRuntimeError, prelude::*};
use std::fmt;

create_exception!(hdfs_fast_dl, HdfsFastDlError, PyRuntimeError);
create_exception!(hdfs_fast_dl, NetworkError, HdfsFastDlError);
create_exception!(hdfs_fast_dl, HttpError, HdfsFastDlError);
create_exception!(hdfs_fast_dl, IntegrityError, HdfsFastDlError);
create_exception!(hdfs_fast_dl, ArchiveError, HdfsFastDlError);
create_exception!(hdfs_fast_dl, AuthenticationError, HdfsFastDlError);
create_exception!(hdfs_fast_dl, ResourceError, HdfsFastDlError);
create_exception!(hdfs_fast_dl, CancelledError, HdfsFastDlError);
create_exception!(hdfs_fast_dl, LocalIoError, HdfsFastDlError);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Internal,
    Network,
    Http,
    Integrity,
    Archive,
    Authentication,
    Resource,
    Cancelled,
    Io,
}

#[derive(Debug)]
pub(crate) struct Error {
    pub kind: Kind,
    pub message: String,
    pub retryable: bool,
}
pub(crate) type Result<T> = std::result::Result<T, Error>;
impl Error {
    pub fn new(kind: Kind, msg: impl Into<String>) -> Self {
        Self {
            kind,
            message: msg.into(),
            retryable: false,
        }
    }
    pub fn transient(kind: Kind, msg: impl Into<String>) -> Self {
        Self {
            retryable: true,
            ..Self::new(kind, msg)
        }
    }
    pub fn http(status: reqwest::StatusCode, context: &str) -> Self {
        let mut e = Self::new(Kind::Http, format!("HTTP {} {}", status, context));
        e.retryable = status.as_u16() == 429 || matches!(status.as_u16(), 500 | 502 | 503 | 504);
        e
    }
    pub fn network(e: reqwest::Error) -> Self {
        if let Some(status) = e.status() {
            return Self::http(status, "request failed");
        }
        let retryable = e.is_timeout() || e.is_connect() || e.is_body() || e.is_request();
        Self {
            kind: Kind::Network,
            message: e.without_url().to_string(),
            retryable,
        }
    }
    pub fn cancelled() -> Self {
        Self::new(Kind::Cancelled, "Operation cancelled")
    }
    pub fn into_py(self) -> PyErr {
        let msg = self.message;
        match self.kind {
            Kind::Internal => HdfsFastDlError::new_err(msg),
            Kind::Network => NetworkError::new_err(msg),
            Kind::Http => HttpError::new_err(msg),
            Kind::Integrity => IntegrityError::new_err(msg),
            Kind::Archive => ArchiveError::new_err(msg),
            Kind::Authentication => AuthenticationError::new_err(msg),
            Kind::Resource => ResourceError::new_err(msg),
            Kind::Cancelled => CancelledError::new_err(msg),
            Kind::Io => LocalIoError::new_err(msg),
        }
    }
}
impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}
impl std::error::Error for Error {}
impl From<String> for Error {
    fn from(s: String) -> Self {
        Self::new(Kind::Internal, s)
    }
}
impl From<&str> for Error {
    fn from(s: &str) -> Self {
        Self::new(Kind::Internal, s)
    }
}
impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        // Recover typed errors passed through std::io::Read (streaming ZIP).
        if let Some(inner) = e.get_ref().and_then(|e| e.downcast_ref::<Error>()) {
            return Self {
                kind: inner.kind,
                message: inner.message.clone(),
                retryable: inner.retryable,
            };
        }
        Self::new(Kind::Io, e.to_string())
    }
}
impl From<reqwest::Error> for Error {
    fn from(e: reqwest::Error) -> Self {
        Self::network(e)
    }
}
impl From<zip::result::ZipError> for Error {
    fn from(e: zip::result::ZipError) -> Self {
        match e {
            zip::result::ZipError::Io(e) => e.into(),
            e => Self::new(Kind::Archive, e.to_string()),
        }
    }
}
pub fn register(py: Python<'_>, m: &PyModule) -> PyResult<()> {
    macro_rules! add { ($($e:ident),*) => { $(m.add(stringify!($e), py.get_type::<$e>())?;)* } }
    add!(
        HdfsFastDlError,
        NetworkError,
        HttpError,
        IntegrityError,
        ArchiveError,
        AuthenticationError,
        ResourceError,
        CancelledError,
        LocalIoError
    );
    Ok(())
}
