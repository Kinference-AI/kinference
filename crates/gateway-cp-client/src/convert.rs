//! Pure functions that turn proto messages from `gateway_cp_proto::v1`
//! into the gateway's native `gateway_config` types and `gateway_state`
//! keys.
//!
//! No I/O, no Store interaction — `apply` calls these and feeds the
//! result into the Store. Each function fails closed on missing or
//! invalid input rather than silently defaulting, so translator-side
//! bugs surface as errors at the data plane.

use std::collections::HashMap;

use gateway_config::backend::{
    AlpnProtocol, ApiKeyAuth, BackendAuth, BackendTls, ClientAuthMethod, OAuth2Auth, TrustRoots,
};
use gateway_config::extension::{ConfigValue, Extension, FailureMode, Limits, RequestBodyLimit};
use gateway_config::secret::{
    OpaqueSecret, Secret, SecretError, SecretRef, SecretValue, TLS_CERT_KEY, TLS_KEY_KEY, TlsSecret,
};
use gateway_cp_proto::v1 as pb;
use gateway_state::{ExtensionKey, ProviderDial, SecretKey};
use http::HeaderName;

use crate::error::Error;

// ==================== Upserts ====================

/// # Errors
/// Returns [`Error::InvalidValue`] for an empty host and for a port that
/// is 0 or over 65535, and the errors of the TLS and auth blocks.
pub fn provider_dial(msg: pb::ProviderDial) -> Result<ProviderDial, Error> {
    if msg.host.is_empty() {
        return Err(Error::InvalidValue {
            field: "ProviderDial.host",
            value: msg.host,
        });
    }
    let port = u16::try_from(msg.port)
        .ok()
        .filter(|port| *port != 0)
        .ok_or_else(|| Error::InvalidValue {
            field: "ProviderDial.port",
            value: msg.port.to_string(),
        })?;
    Ok(ProviderDial {
        host: msg.host,
        port,
        path_prefix: non_empty(msg.path_prefix),
        tls: msg.tls.map(backend_tls).transpose()?,
        auth: msg.auth.map(backend_auth).transpose()?,
    })
}

fn backend_tls(msg: pb::BackendTls) -> Result<BackendTls, Error> {
    let alpn: Result<Vec<AlpnProtocol>, Error> = msg.alpn.into_iter().map(alpn_protocol).collect();
    Ok(BackendTls {
        // No CA named means the platform trust store, which is what
        // a public provider chains to.
        ca: match msg.ca {
            Some(k) => TrustRoots::Secret {
                namespace: k.namespace,
                name: k.name,
            },
            None => TrustRoots::System,
        },
        sni: non_empty(msg.sni),
        alpn: alpn?,
        insecure_skip_verify: msg.insecure_skip_verify,
    })
}

fn backend_auth(msg: pb::BackendAuth) -> Result<BackendAuth, Error> {
    let kind = msg.kind.ok_or(Error::MissingField("BackendAuth.kind"))?;
    match kind {
        pb::backend_auth::Kind::ApiKey(a) => {
            let header =
                HeaderName::try_from(&a.header).map_err(|source| Error::InvalidHeaderName {
                    name: a.header.clone(),
                    source,
                })?;
            Ok(BackendAuth::ApiKey(ApiKeyAuth {
                secret_ref: secret_ref(a.secret, a.data_key, "ApiKeyAuth.secret")?,
                header,
                prefix: a.prefix,
            }))
        }
        pb::backend_auth::Kind::Oauth2(a) => Ok(BackendAuth::OAuth2(OAuth2Auth {
            token_url: a.token_url,
            client_id: a.client_id,
            client_secret_ref: secret_ref(a.secret, a.data_key, "OAuth2Auth.secret")?,
            scopes: a.scopes,
            client_auth_method: client_auth_method(a.client_auth_method)?,
        })),
    }
}

fn secret_ref(
    secret: Option<pb::SecretKey>,
    data_key: String,
    field: &'static str,
) -> Result<SecretRef, Error> {
    let secret = secret.ok_or(Error::MissingField(field))?;
    Ok(SecretRef::new(secret.namespace, secret.name, data_key))
}

/// Build a secret from its data map, by the type the CP stamped on
/// it: TLS material is parsed to DER here, credentials are carried
/// as they arrived.
///
/// An empty `tls.key` is a CA-only secret: certificates to verify an
/// upstream against, with no key to serve. A keypair secret carries
/// both.
///
/// # Errors
/// Returns [`Error::InvalidSecret`] if the type is unspecified, a TLS
/// data key is missing or not UTF-8, or the PEM is malformed (parsed
/// up front so a bad secret is rejected here rather than at handshake
/// time).
pub fn secret(msg: pb::SecretUpsert) -> Result<Secret, Error> {
    // Namespace-qualified for the error so two same-named secrets in
    // different namespaces are distinguishable in logs.
    let name = SecretKey::new(msg.namespace.clone(), msg.name.clone()).to_string();
    build_secret(msg).map_err(|source| Error::InvalidSecret { name, source })
}

fn build_secret(msg: pb::SecretUpsert) -> Result<Secret, SecretError> {
    match pb::SecretType::try_from(msg.r#type) {
        Ok(pb::SecretType::Tls) => {
            let cert_pem = required_utf8(&msg.data, TLS_CERT_KEY)?;
            // Present but empty is how a CA-only secret arrives; a
            // `kubernetes.io/tls` Secret always carries the key.
            let key_pem = required_utf8(&msg.data, TLS_KEY_KEY)?;
            let parsed = if key_pem.is_empty() {
                TlsSecret::ca(msg.namespace, msg.name, cert_pem)?
            } else {
                TlsSecret::new(msg.namespace, msg.name, cert_pem, key_pem)?
            };
            Ok(parsed.into())
        }
        Ok(pb::SecretType::Opaque) => {
            let data = msg
                .data
                .into_iter()
                .map(|(k, v)| (k, SecretValue::new(v)))
                .collect();
            Ok(OpaqueSecret::new(msg.namespace, msg.name, data).into())
        }
        Ok(pb::SecretType::Unspecified) | Err(_) => Err(SecretError::UnspecifiedType),
    }
}

/// One TLS data key, as text. Absent and non-UTF-8 are told apart:
/// the first is a Secret that never carried the material, the second
/// one that carries something that is not PEM.
fn required_utf8<'a>(
    data: &'a HashMap<String, Vec<u8>>,
    key: &'static str,
) -> Result<&'a str, SecretError> {
    let bytes = data.get(key).ok_or(SecretError::MissingData(key))?;
    std::str::from_utf8(bytes).map_err(|_| SecretError::NotUtf8(key))
}

/// # Errors
/// Returns [`Error::InvalidExtension`] if `config_yaml` is not valid
/// YAML (parsed up front so a bad object is rejected here rather than
/// at resolution time) or an enum value is unknown.
pub fn extension(msg: pb::ExtensionUpsert) -> Result<Extension, Error> {
    let failure_mode = match pb::FailureMode::try_from(msg.failure_mode) {
        Ok(pb::FailureMode::Open) => FailureMode::Open,
        // Closed, Unspecified (unset) both default to Closed.
        Ok(_) => FailureMode::Closed,
        Err(_) => {
            return Err(Error::UnsupportedEnum {
                kind: "FailureMode",
                value: msg.failure_mode,
            });
        }
    };
    let limits = msg.limits.map_or_else(Limits::default, |l| Limits {
        request_body: match pb::RequestBodyLimit::try_from(l.request_body) {
            Ok(pb::RequestBodyLimit::None) => Some(RequestBodyLimit::None),
            Ok(pb::RequestBodyLimit::Stream) => Some(RequestBodyLimit::Stream),
            Ok(pb::RequestBodyLimit::Buffer) => Some(RequestBodyLimit::Buffer),
            // Unspecified or unknown: no ceiling.
            _ => None,
        },
        max_buffer_bytes: (l.max_buffer_bytes != 0).then_some(l.max_buffer_bytes),
    });
    let config = if msg.config_yaml.is_empty() {
        ConfigValue::Null
    } else {
        serde_yaml::from_str(&msg.config_yaml).map_err(|source| Error::InvalidExtension {
            name: ExtensionKey::new(msg.namespace.clone(), msg.name.clone()).to_string(),
            source,
        })?
    };
    Ok(Extension {
        namespace: msg.namespace,
        name: msg.name,
        class: msg.class,
        failure_mode,
        limits,
        config,
    })
}

// ==================== Remove keys ====================

pub fn secret_key(msg: pb::SecretKey) -> SecretKey {
    SecretKey::new(msg.namespace, msg.name)
}

pub fn extension_key(msg: pb::ExtensionKey) -> ExtensionKey {
    ExtensionKey::new(msg.namespace, msg.name)
}

// ==================== Pieces ====================

fn alpn_protocol(value: i32) -> Result<AlpnProtocol, Error> {
    match pb::AlpnProtocol::try_from(value) {
        Ok(pb::AlpnProtocol::H2) => Ok(AlpnProtocol::H2),
        Ok(pb::AlpnProtocol::Http11) => Ok(AlpnProtocol::Http11),
        Ok(pb::AlpnProtocol::Unspecified) | Err(_) => Err(Error::UnsupportedEnum {
            kind: "AlpnProtocol",
            value,
        }),
    }
}

fn client_auth_method(value: i32) -> Result<ClientAuthMethod, Error> {
    match pb::ClientAuthMethod::try_from(value) {
        // Basic is what the RFC says a client SHOULD use and a
        // server MUST support, so an unset method is that one rather
        // than an error.
        Ok(pb::ClientAuthMethod::Unspecified | pb::ClientAuthMethod::ClientSecretBasic) => {
            Ok(ClientAuthMethod::ClientSecretBasic)
        }
        Ok(pb::ClientAuthMethod::ClientSecretPost) => Ok(ClientAuthMethod::ClientSecretPost),
        Err(_) => Err(Error::UnsupportedEnum {
            kind: "ClientAuthMethod",
            value,
        }),
    }
}

/// A proto string field standing in for an `Option<String>` whose
/// empty value is not a legitimate one.
fn non_empty(value: String) -> Option<String> {
    if value.is_empty() { None } else { Some(value) }
}
