use crate::route::{HttpRoute, TcpRoute, TlsRoute};

#[derive(Debug, Clone)]
pub enum Listener {
    Tls(TlsListener),
    Https(HttpsListener),
    Http(HttpListener),
    Tcp(TcpListener),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsListener {
    pub name: String,
    pub hostname: Option<String>,
    pub tls: TlsConfig,
    pub routes: Vec<TlsRoute>,
}

#[derive(Debug, Clone)]
pub struct HttpsListener {
    pub name: String,
    pub hostname: Option<String>,
    pub tls: TlsConfig,
    pub routes: Vec<HttpRoute>,
}

#[derive(Debug, Clone)]
pub struct HttpListener {
    pub name: String,
    pub hostname: Option<String>,
    pub routes: Vec<HttpRoute>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TcpListener {
    pub name: String,
    pub routes: Vec<TcpRoute>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsConfig {
    pub mode: TlsMode,
    pub certificates: Vec<CertRef>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TlsMode {
    Terminate,
    Passthrough,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CertRef {
    /// Namespace of the referenced Secret.
    pub namespace: String,
    pub name: String,
    pub kind: String,
}

impl Listener {
    pub fn name(&self) -> &str {
        match self {
            Self::Tls(l) => &l.name,
            Self::Https(l) => &l.name,
            Self::Http(l) => &l.name,
            Self::Tcp(l) => &l.name,
        }
    }
}
