//! What `resolve` produces, in types that both processes read. Nothing here
//! names a Kubernetes crate.

use std::fmt;

/// The spec fields that name a Secret, as [`SecretRef::field`] gives them.
pub const CA_FIELD: &str = "tls.ca";
pub const API_KEY_SECRET_FIELD: &str = "auth.apiKey.secretRef";
pub const OAUTH2_SECRET_FIELD: &str = "auth.oauth2.clientSecretRef";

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

#[cfg(test)]
mod tests;
