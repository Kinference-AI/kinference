//! From one validated backend to the dialable backend that gatewayd dials.
//! Pure.

use gateway_cp_proto::v1 as pb;
use kinference_policy::backend::{
    Alpn, BackendAuth, BackendTls, ClientAuthMethod, ProviderBackend, SecretKeyRef,
};

/// The dial settings of `backend`. Each secret reference names
/// `namespace`, the namespace of the backend's object.
pub fn provider_dial(namespace: &str, backend: &ProviderBackend) -> pb::ProviderDial {
    pb::ProviderDial {
        host: backend.host.clone(),
        port: u32::from(backend.port),
        path_prefix: backend.path_prefix.clone(),
        tls: backend.tls.as_ref().map(|tls| backend_tls(namespace, tls)),
        auth: backend
            .auth
            .as_ref()
            .map(|auth| backend_auth(namespace, auth)),
    }
}

/// The dialable backend of `backend`, with the same parts as its dial
/// settings.
pub fn dialable(namespace: &str, backend: &ProviderBackend) -> pb::Dialable {
    let dial = provider_dial(namespace, backend);
    pb::Dialable {
        host: dial.host,
        port: dial.port,
        path_prefix: dial.path_prefix,
        tls: dial.tls,
        auth: dial.auth,
    }
}

/// The Secret and the data key of the credential that `dialable` spends.
pub fn credential(dialable: &pb::Dialable) -> Option<(&pb::SecretKey, &str)> {
    match dialable.auth.as_ref()?.kind.as_ref()? {
        pb::backend_auth::Kind::ApiKey(a) => Some((a.secret.as_ref()?, &a.data_key)),
        pb::backend_auth::Kind::Oauth2(a) => Some((a.secret.as_ref()?, &a.data_key)),
    }
}

fn secret_key(namespace: &str, name: &str) -> pb::SecretKey {
    pb::SecretKey {
        namespace: namespace.to_string(),
        name: name.to_string(),
    }
}

fn backend_tls(namespace: &str, tls: &BackendTls) -> pb::BackendTls {
    pb::BackendTls {
        ca: tls.ca.as_deref().map(|name| secret_key(namespace, name)),
        // gatewayd reads an empty `sni` as unset.
        sni: tls.sni.clone().unwrap_or_default(),
        alpn: tls
            .alpn
            .iter()
            .map(|p| match p {
                Alpn::H2 => pb::AlpnProtocol::H2 as i32,
                Alpn::Http11 => pb::AlpnProtocol::Http11 as i32,
            })
            .collect(),
        insecure_skip_verify: tls.insecure_skip_verify,
    }
}

fn backend_auth(namespace: &str, auth: &BackendAuth) -> pb::BackendAuth {
    let key = |secret: &SecretKeyRef| Some(secret_key(namespace, &secret.name));
    let kind = match auth {
        BackendAuth::ApiKey {
            secret,
            header,
            prefix,
        } => pb::backend_auth::Kind::ApiKey(pb::ApiKeyAuth {
            secret: key(secret),
            data_key: secret.key.clone(),
            header: header.clone(),
            prefix: prefix.clone(),
        }),
        BackendAuth::OAuth2 {
            token_url,
            client_id,
            secret,
            scopes,
            client_auth_method,
        } => pb::backend_auth::Kind::Oauth2(pb::OAuth2Auth {
            token_url: token_url.clone(),
            client_id: client_id.clone(),
            secret: key(secret),
            data_key: secret.key.clone(),
            scopes: scopes.clone(),
            client_auth_method: match client_auth_method {
                ClientAuthMethod::ClientSecretBasic => pb::ClientAuthMethod::ClientSecretBasic,
                ClientAuthMethod::ClientSecretPost => pb::ClientAuthMethod::ClientSecretPost,
            } as i32,
        }),
    };
    pb::BackendAuth { kind: Some(kind) }
}

#[cfg(test)]
mod tests;
