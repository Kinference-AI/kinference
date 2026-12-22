//! The checks of a backend's URL, TLS settings and credential settings.
//! Pure: [`validate`] reads the spec only.
//!
//! gatewayd rejects a whole update over one backend that it can't dial, so
//! every such spec is an [`InvalidBackend`] here.

use crate::crd::{InferenceProviderSpec, ProviderAuth, ProviderTls, SecretKeyReference};
use kinference_policy::resolved::{
    API_KEY_SECRET_FIELD, Alpn, BackendAuth, BackendTls, ClientAuthMethod, InvalidBackend,
    OAUTH2_SECRET_FIELD, ProviderBackend, SecretKeyRef,
};

const AUTH_API_KEY: &str = "ApiKey";
const AUTH_OAUTH2: &str = "OAuth2";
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
