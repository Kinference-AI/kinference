//! The checks of a backend's URL, TLS settings and credential settings.
//! Pure: [`validate`] reads the spec only.
//!
//! gatewayd rejects a whole update over one backend that it can't dial, so
//! every such spec is an [`InvalidBackend`] here.

use std::fmt;

use crate::crd::{InferenceProviderSpec, ProviderAuth, ProviderTls, SecretKeyReference};

const AUTH_API_KEY: &str = "ApiKey";
const AUTH_OAUTH2: &str = "OAuth2";
const CA_FIELD: &str = "tls.ca";
const API_KEY_SECRET_FIELD: &str = "auth.apiKey.secretRef";
const OAUTH2_SECRET_FIELD: &str = "auth.oauth2.clientSecretRef";

/// A provider's backend after validation, with every default filled in.
/// Holds Secret names and data keys, never a value.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderBackend {
    pub host: String,
    pub port: u16,
    /// Empty for a URL without a path, and for `/`.
    pub path_prefix: String,
    /// `Some` exactly when `baseURL` is `https`.
    pub tls: Option<BackendTls>,
    pub auth: Option<BackendAuth>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendTls {
    /// The name of a Secret in the backend's namespace.
    pub ca: Option<String>,
    pub sni: Option<String>,
    /// In preference order. Empty offers no ALPN.
    pub alpn: Vec<Alpn>,
    pub insecure_skip_verify: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Alpn {
    H2,
    Http11,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackendAuth {
    ApiKey {
        secret: SecretKeyRef,
        /// A valid header name, in the operator's spelling.
        header: String,
        /// Empty sends the credential bare.
        prefix: String,
    },
    OAuth2 {
        token_url: String,
        client_id: String,
        secret: SecretKeyRef,
        scopes: Vec<String>,
        client_auth_method: ClientAuthMethod,
    },
}

/// One data key of a Secret in the backend's namespace. Neither is empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SecretKeyRef {
    pub name: String,
    pub key: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientAuthMethod {
    ClientSecretBasic,
    ClientSecretPost,
}

/// One Secret that a backend names, in the backend's namespace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SecretRef<'a> {
    /// The spec field, such as `tls.ca` or `auth.apiKey.secretRef`.
    pub field: &'static str,
    pub name: &'a str,
    /// `None` for a CA, which is the Secret's certificate chain.
    pub key: Option<&'a str>,
}

impl ProviderBackend {
    /// The CA of `tls` and the credential of `auth`, for each one that is
    /// set.
    pub fn secret_refs(&self) -> impl Iterator<Item = SecretRef<'_>> {
        let ca = self.tls.as_ref().and_then(|tls| tls.ca.as_deref());
        let ca = ca.map(|name| SecretRef {
            field: CA_FIELD,
            name,
            key: None,
        });
        let credential = self.auth.as_ref().map(|auth| {
            let (field, secret) = match auth {
                BackendAuth::ApiKey { secret, .. } => (API_KEY_SECRET_FIELD, secret),
                BackendAuth::OAuth2 { secret, .. } => (OAUTH2_SECRET_FIELD, secret),
            };
            SecretRef {
                field,
                name: &secret.name,
                key: Some(&secret.key),
            }
        });
        ca.into_iter().chain(credential)
    }
}

/// Why a spec gives no backend.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidBackend {
    /// Absent, or not an absolute `http` or `https` URL with a host, a
    /// nonzero port and no query.
    BaseUrl,
    /// A `tls` block on an `http` URL.
    TlsWithoutHttps,
    Alpn(String),
    /// A `tls.ca` without a name.
    CaRef,
    /// Absent, or neither `ApiKey` nor `OAuth2`.
    AuthType,
    /// `auth.type` names a scheme whose block is absent.
    AuthBlock(&'static str),
    /// A secret reference without a name or a key, by its field.
    SecretRef(&'static str),
    /// Not an HTTP header name.
    Header(String),
    /// Absent, or not an absolute `http` or `https` URL.
    TokenUrl,
    ClientId,
    ClientAuthMethod(String),
}

impl fmt::Display for InvalidBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BaseUrl => write!(f, "baseURL is not an absolute http or https URL"),
            Self::TlsWithoutHttps => write!(f, "tls needs an https baseURL"),
            Self::Alpn(alpn) => write!(f, "tls.alpn holds {alpn:?}"),
            Self::CaRef => write!(f, "tls.ca has no name"),
            Self::AuthType => write!(f, "auth.type is neither ApiKey nor OAuth2"),
            Self::AuthBlock(block) => write!(f, "auth.{block} is absent"),
            Self::SecretRef(field) => write!(f, "{field} needs a name and a key"),
            Self::Header(header) => write!(f, "auth.apiKey.header {header:?} is not a header name"),
            Self::TokenUrl => write!(
                f,
                "auth.oauth2.tokenURL is not an absolute http or https URL"
            ),
            Self::ClientId => write!(f, "auth.oauth2.clientID is empty"),
            Self::ClientAuthMethod(method) => {
                write!(f, "auth.oauth2.clientAuthMethod is {method:?}")
            }
        }
    }
}

pub fn validate(spec: &InferenceProviderSpec) -> Result<ProviderBackend, InvalidBackend> {
    let url = parse_base_url(spec.base_url.as_deref().unwrap_or_default())?;
    // The scheme decides whether gatewayd originates TLS. gatewayd would
    // ignore the settings of a cleartext URL.
    if !url.tls && spec.tls.is_some() {
        return Err(InvalidBackend::TlsWithoutHttps);
    }
    let tls = url
        .tls
        .then(|| backend_tls(spec.tls.as_ref()))
        .transpose()?;
    let auth = spec.auth.as_ref().map(backend_auth).transpose()?;
    Ok(ProviderBackend {
        host: url.host,
        port: url.port,
        path_prefix: url.path_prefix,
        tls,
        auth,
    })
}

struct BaseUrl {
    host: String,
    port: u16,
    path_prefix: String,
    tls: bool,
}

fn parse_base_url(raw: &str) -> Result<BaseUrl, InvalidBackend> {
    let uri = raw
        .parse::<http::Uri>()
        .map_err(|_| InvalidBackend::BaseUrl)?;
    let tls = match uri.scheme_str() {
        Some("https") => true,
        Some("http") => false,
        _ => return Err(InvalidBackend::BaseUrl),
    };
    let host = uri
        .host()
        .filter(|h| !h.is_empty())
        .ok_or(InvalidBackend::BaseUrl)?;
    let port = uri.port_u16().unwrap_or(if tls { 443 } else { 80 });
    if port == 0 || uri.query().is_some() {
        return Err(InvalidBackend::BaseUrl);
    }
    let path = uri.path();
    Ok(BaseUrl {
        host: host.to_string(),
        port,
        path_prefix: if path == "/" { "" } else { path }.to_string(),
        tls,
    })
}

fn backend_tls(tls: Option<&ProviderTls>) -> Result<BackendTls, InvalidBackend> {
    // gatewayd picks HTTP/2 where the provider offers it.
    let both = || vec![Alpn::H2, Alpn::Http11];
    let Some(tls) = tls else {
        return Ok(BackendTls {
            ca: None,
            sni: None,
            alpn: both(),
            insecure_skip_verify: false,
        });
    };
    let ca = tls
        .ca
        .as_ref()
        .map(|ca| {
            let name = ca.name.as_deref().filter(|n| !n.is_empty());
            name.map(str::to_string).ok_or(InvalidBackend::CaRef)
        })
        .transpose()?;
    let alpn = match &tls.alpn {
        None => both(),
        Some(alpn) => alpn
            .iter()
            .map(|p| match p.as_str() {
                "h2" => Ok(Alpn::H2),
                "http/1.1" => Ok(Alpn::Http11),
                _ => Err(InvalidBackend::Alpn(p.clone())),
            })
            .collect::<Result<_, _>>()?,
    };
    Ok(BackendTls {
        ca,
        sni: tls.sni.clone(),
        alpn,
        insecure_skip_verify: tls.insecure_skip_verify,
    })
}

fn backend_auth(auth: &ProviderAuth) -> Result<BackendAuth, InvalidBackend> {
    match auth.r#type.as_deref() {
        Some(AUTH_API_KEY) => {
            let api_key = auth
                .api_key
                .as_ref()
                .ok_or(InvalidBackend::AuthBlock("apiKey"))?;
            let secret = secret_ref(api_key.secret_ref.as_ref(), API_KEY_SECRET_FIELD)?;
            let header = api_key
                .header
                .clone()
                .unwrap_or_else(|| http::header::AUTHORIZATION.to_string());
            if http::HeaderName::try_from(&header).is_err() {
                return Err(InvalidBackend::Header(header));
            }
            Ok(BackendAuth::ApiKey {
                secret,
                header,
                // An absent prefix is the default. An empty prefix sends
                // the credential bare.
                prefix: api_key
                    .prefix
                    .clone()
                    .unwrap_or_else(|| "Bearer ".to_string()),
            })
        }
        Some(AUTH_OAUTH2) => {
            let oauth2 = auth
                .oauth2
                .as_ref()
                .ok_or(InvalidBackend::AuthBlock("oauth2"))?;
            let token_url = oauth2.token_url.clone().unwrap_or_default();
            if !is_absolute_http_url(&token_url) {
                return Err(InvalidBackend::TokenUrl);
            }
            let client_id = oauth2.client_id.clone().unwrap_or_default();
            if client_id.is_empty() {
                return Err(InvalidBackend::ClientId);
            }
            let secret = secret_ref(oauth2.client_secret_ref.as_ref(), OAUTH2_SECRET_FIELD)?;
            let client_auth_method = match oauth2.client_auth_method.as_deref() {
                None | Some("ClientSecretBasic") => ClientAuthMethod::ClientSecretBasic,
                Some("ClientSecretPost") => ClientAuthMethod::ClientSecretPost,
                Some(other) => return Err(InvalidBackend::ClientAuthMethod(other.to_string())),
            };
            Ok(BackendAuth::OAuth2 {
                token_url,
                client_id,
                secret,
                scopes: oauth2.scopes.clone(),
                client_auth_method,
            })
        }
        _ => Err(InvalidBackend::AuthType),
    }
}

fn secret_ref(
    secret_ref: Option<&SecretKeyReference>,
    field: &'static str,
) -> Result<SecretKeyRef, InvalidBackend> {
    let non_empty = |s: &Option<String>| s.clone().filter(|s| !s.is_empty());
    let name = secret_ref.and_then(|r| non_empty(&r.name));
    let key = secret_ref.and_then(|r| non_empty(&r.key));
    let (Some(name), Some(key)) = (name, key) else {
        return Err(InvalidBackend::SecretRef(field));
    };
    Ok(SecretKeyRef { name, key })
}

fn is_absolute_http_url(url: &str) -> bool {
    let Ok(uri) = url.parse::<http::Uri>() else {
        return false;
    };
    uri.host().is_some_and(|h| !h.is_empty()) && matches!(uri.scheme_str(), Some("http" | "https"))
}

#[cfg(test)]
mod tests;
