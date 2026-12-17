use crate::backend::BackendRef;
use crate::filter::{HttpFilter, TcpFilter, TlsFilter};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsRoute {
    pub name: String,
    pub matches: Vec<SniMatch>,
    pub backend_refs: Vec<BackendRef>,
    pub filters: Vec<TlsFilter>,
}

#[derive(Debug, Clone)]
pub struct HttpRoute {
    pub name: String,
    pub matches: Vec<HttpMatch>,
    pub backend_refs: Vec<BackendRef>,
    pub filters: Vec<HttpFilter>,
    pub inference_pool: Option<InferencePoolRef>,
}

/// The inference pool that the gateway picks a route's destinations from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InferencePoolRef {
    pub namespace: String,
    pub name: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TcpRoute {
    pub name: String,
    pub backend_refs: Vec<BackendRef>,
    pub filters: Vec<TcpFilter>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SniMatch {
    pub sni: String,
}

/// Single HTTP route match. Typed values throughout: `http::Method`
/// for method, `http::HeaderName` / `http::HeaderValue` for header
/// matches, and pre-compiled `regex::Regex` for regex variants.
/// Invalid input fails when the config stream's message is converted.
#[derive(Debug, Clone)]
pub struct HttpMatch {
    pub host: Option<String>,
    pub path: PathMatch,
    pub method: Option<http::Method>,
    /// Header matches. All entries must match for the rule to apply.
    /// Header names compare case-insensitively (`http::HeaderName`'s
    /// `==`); values per the variant.
    pub headers: Vec<HeaderMatch>,
    /// Query-param matches. All entries must match for the rule to
    /// apply. Names are case-sensitive.
    pub query_params: Vec<QueryParamMatch>,
}

#[derive(Debug, Clone)]
pub enum PathMatch {
    PathPrefix { value: String },
    Exact { value: String },
    Regex { value: regex::Regex },
}

#[derive(Debug, Clone)]
pub struct HeaderMatch {
    pub name: http::HeaderName,
    pub value: HeaderValueMatch,
}

#[derive(Debug, Clone)]
pub enum HeaderValueMatch {
    Exact { value: http::HeaderValue },
    Regex { value: regex::Regex },
}

#[derive(Debug, Clone)]
pub struct QueryParamMatch {
    pub name: String,
    pub value: QueryValueMatch,
}

#[derive(Debug, Clone)]
pub enum QueryValueMatch {
    Exact { value: String },
    Regex { value: regex::Regex },
}
