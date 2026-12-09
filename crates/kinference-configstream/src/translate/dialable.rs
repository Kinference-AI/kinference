//! From one `GatewayBackend` to the dialable backend that gatewayd dials.
//! Pure.
//!
//! gatewayd rejects a whole update over one backend that it can't convert,
//! so every such `GatewayBackend` is an [`InvalidBackend`] here.

use std::fmt;

use gateway_cp_proto::v1 as pb;
use kinference_policy::crd::{
    GatewayBackendAuth, GatewayBackendSpec, GatewayBackendTls, SecretKeyReference,
};

const AUTH_API_KEY: &str = "ApiKey";
const AUTH_OAUTH2: &str = "OAuth2";

/// Why a `GatewayBackend` gives no dialable backend.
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

/// The dialable backend of one `GatewayBackend` in `namespace`. Each secret
/// reference names `namespace`, the object's own.
pub fn dialable(
    namespace: &str,
    spec: &GatewayBackendSpec,
) -> Result<pb::Dialable, InvalidBackend> {
    let url = parse_base_url(spec.base_url.as_deref().unwrap_or_default())?;
    // The scheme decides whether gatewayd originates TLS. gatewayd would
    // ignore the settings of a cleartext URL.
    if !url.tls && spec.tls.is_some() {
        return Err(InvalidBackend::TlsWithoutHttps);
    }
    let tls = url
        .tls
        .then(|| backend_tls(namespace, spec.tls.as_ref()))
        .transpose()?;
    let auth = spec
        .auth
        .as_ref()
        .map(|auth| backend_auth(namespace, auth))
        .transpose()?;
    Ok(pb::Dialable {
        host: url.host,
        port: u32::from(url.port),
        path_prefix: url.path_prefix,
        tls,
        auth,
    })
}

/// The Secret and the data key of the credential that `dialable` spends.
pub fn credential(dialable: &pb::Dialable) -> Option<(&pb::SecretKey, &str)> {
    match dialable.auth.as_ref()?.kind.as_ref()? {
        pb::backend_auth::Kind::ApiKey(a) => Some((a.secret.as_ref()?, &a.data_key)),
        pb::backend_auth::Kind::Oauth2(a) => Some((a.secret.as_ref()?, &a.data_key)),
    }
}

struct BaseUrl {
    host: String,
    port: u16,
    /// Empty for a URL without a path, and for `/`.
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

fn backend_tls(
    namespace: &str,
    tls: Option<&GatewayBackendTls>,
) -> Result<pb::BackendTls, InvalidBackend> {
    // gatewayd picks HTTP/2 where the provider offers it.
    let Some(tls) = tls else {
        return Ok(pb::BackendTls {
            alpn: vec![pb::AlpnProtocol::H2 as i32, pb::AlpnProtocol::Http11 as i32],
            ..Default::default()
        });
    };
    let ca = tls
        .ca
        .as_ref()
        .map(|ca| {
            let name = ca.name.as_deref().filter(|n| !n.is_empty());
            Ok(pb::SecretKey {
                namespace: namespace.to_string(),
                name: name.ok_or(InvalidBackend::CaRef)?.to_string(),
            })
        })
        .transpose()?;
    let alpn = match &tls.alpn {
        None => vec![pb::AlpnProtocol::H2 as i32, pb::AlpnProtocol::Http11 as i32],
        Some(alpn) => alpn
            .iter()
            .map(|p| match p.as_str() {
                "h2" => Ok(pb::AlpnProtocol::H2 as i32),
                "http/1.1" => Ok(pb::AlpnProtocol::Http11 as i32),
                _ => Err(InvalidBackend::Alpn(p.clone())),
            })
            .collect::<Result<_, _>>()?,
    };
    Ok(pb::BackendTls {
        ca,
        sni: tls.sni.clone().unwrap_or_default(),
        alpn,
        insecure_skip_verify: tls.insecure_skip_verify,
    })
}

fn backend_auth(
    namespace: &str,
    auth: &GatewayBackendAuth,
) -> Result<pb::BackendAuth, InvalidBackend> {
    let kind = match auth.r#type.as_deref() {
        Some(AUTH_API_KEY) => {
            let api_key = auth
                .api_key
                .as_ref()
                .ok_or(InvalidBackend::AuthBlock("apiKey"))?;
            let (secret, data_key) = secret_ref(
                namespace,
                api_key.secret_ref.as_ref(),
                "auth.apiKey.secretRef",
            )?;
            let header = api_key
                .header
                .clone()
                .unwrap_or_else(|| http::header::AUTHORIZATION.to_string());
            if http::HeaderName::try_from(&header).is_err() {
                return Err(InvalidBackend::Header(header));
            }
            pb::backend_auth::Kind::ApiKey(pb::ApiKeyAuth {
                secret: Some(secret),
                data_key,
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
            let (secret, data_key) = secret_ref(
                namespace,
                oauth2.client_secret_ref.as_ref(),
                "auth.oauth2.clientSecretRef",
            )?;
            let client_auth_method = match oauth2.client_auth_method.as_deref() {
                None | Some("ClientSecretBasic") => pb::ClientAuthMethod::ClientSecretBasic,
                Some("ClientSecretPost") => pb::ClientAuthMethod::ClientSecretPost,
                Some(other) => return Err(InvalidBackend::ClientAuthMethod(other.to_string())),
            };
            pb::backend_auth::Kind::Oauth2(pb::OAuth2Auth {
                token_url,
                client_id,
                secret: Some(secret),
                data_key,
                scopes: oauth2.scopes.clone(),
                client_auth_method: client_auth_method as i32,
            })
        }
        _ => return Err(InvalidBackend::AuthType),
    };
    Ok(pb::BackendAuth { kind: Some(kind) })
}

fn secret_ref(
    namespace: &str,
    secret_ref: Option<&SecretKeyReference>,
    field: &'static str,
) -> Result<(pb::SecretKey, String), InvalidBackend> {
    let non_empty = |s: &Option<String>| s.clone().filter(|s| !s.is_empty());
    let name = secret_ref.and_then(|r| non_empty(&r.name));
    let key = secret_ref.and_then(|r| non_empty(&r.key));
    let (Some(name), Some(key)) = (name, key) else {
        return Err(InvalidBackend::SecretRef(field));
    };
    Ok((
        pb::SecretKey {
            namespace: namespace.to_string(),
            name,
        },
        key,
    ))
}

fn is_absolute_http_url(url: &str) -> bool {
    let Ok(uri) = url.parse::<http::Uri>() else {
        return false;
    };
    uri.host().is_some_and(|h| !h.is_empty()) && matches!(uri.scheme_str(), Some("http" | "https"))
}

#[cfg(test)]
mod tests;
