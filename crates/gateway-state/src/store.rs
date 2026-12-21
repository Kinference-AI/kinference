use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use parking_lot::{RwLock, RwLockReadGuard};

use gateway_config::backend::{BackendAuth, BackendTls, TrustRoots};
use gateway_config::extension::Extension;
use gateway_config::secret::{OpaqueSecret, Secret, TlsSecret};
use kinference_policy::PoolKey;

use crate::active::{ActiveBackendAuth, ActiveBackendTls, ActiveProvider, ActiveTrustRoots};
use crate::fleet::{Destination, Fleet, FleetView, InferencePool, ProviderDial, Worker, WorkerSet};
use crate::key::{ExtensionKey, InferencePoolKey, ProviderKey, RegisteredKeys, SecretKey};

#[derive(Clone)]
pub struct Store {
    inner: Arc<RwLock<Inner>>,
    /// The handles of `Inner::fleet`, readable without the lock.
    fleet: FleetView,
}

impl Default for Store {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Default)]
struct Inner {
    /// TLS material and credentials alike.
    secrets: HashMap<SecretKey, Secret>,
    extensions: HashMap<ExtensionKey, Arc<Extension>>,

    /// The providers of the inference pools that the fleet holds, with
    /// their Secrets resolved.
    providers: HashMap<ProviderKey, Arc<ActiveProvider>>,
    /// Index: providers naming a given Secret as their CA or credential.
    providers_by_secret: HashMap<SecretKey, HashSet<ProviderKey>>,
    /// Monotonic stamp for [`ActiveProvider::revision`].
    provider_revision: u64,

    fleet: Fleet,
}

impl Store {
    pub fn new() -> Self {
        let inner = Inner::default();
        Self {
            fleet: inner.fleet.view().clone(),
            inner: Arc::new(RwLock::new(inner)),
        }
    }

    /// The fleet's handles. Reading through them takes no lock of the
    /// store.
    pub fn fleet(&self) -> &FleetView {
        &self.fleet
    }

    pub fn upsert_inference_pool(&self, pool: InferencePool) {
        self.inner.write().upsert_inference_pool(pool);
    }

    pub fn remove_inference_pool(&self, key: &InferencePoolKey) {
        self.inner.write().remove_inference_pool(key);
    }

    /// Builds the worker set's pool, or gives a known pool its new tuning.
    /// Must run inside a Tokio runtime.
    pub fn upsert_worker_set(&self, set: WorkerSet) {
        self.inner.write().fleet.upsert_worker_set(set);
    }

    pub fn remove_worker_set(&self, key: &PoolKey) {
        self.inner.write().fleet.remove_worker_set(key);
    }

    /// A worker whose worker set is missing waits for the worker set.
    pub fn upsert_worker(&self, worker: Worker) {
        self.inner.write().fleet.upsert_worker(worker);
    }

    pub fn remove_worker(&self, id: u64) {
        self.inner.write().fleet.remove_worker(id);
    }

    pub fn read(&self) -> StoreRead<'_> {
        StoreRead {
            guard: self.inner.read(),
        }
    }

    pub fn upsert_extension(&self, ext: Extension) {
        let key = ExtensionKey::new(ext.namespace.clone(), ext.name.clone());
        self.inner.write().extensions.insert(key, Arc::new(ext));
    }

    pub fn remove_extension(&self, key: &ExtensionKey) {
        self.inner.write().extensions.remove(key);
    }

    pub fn upsert_secret(&self, secret: Secret) {
        self.inner.write().upsert_secret(secret);
    }

    pub fn remove_secret(&self, key: &SecretKey) {
        self.inner.write().remove_secret(key);
    }

    /// Drop every registered key not in `keep`.
    pub fn retain(&self, keep: &RegisteredKeys) {
        let (stale_extensions, stale_secrets, stale_pools, stale_workers, stale_sets) = {
            let read = self.read();
            (
                read.registered_extension_keys()
                    .filter(|k| !keep.extensions.contains(k))
                    .collect::<Vec<_>>(),
                read.registered_secret_keys()
                    .filter(|k| !keep.secrets.contains(k))
                    .collect::<Vec<_>>(),
                read.registered_inference_pool_keys()
                    .filter(|k| !keep.inference_pools.contains(k))
                    .collect::<Vec<_>>(),
                read.registered_worker_ids()
                    .filter(|id| !keep.workers.contains(id))
                    .collect::<Vec<_>>(),
                read.registered_worker_set_keys()
                    .filter(|k| !keep.worker_sets.contains(k))
                    .collect::<Vec<_>>(),
            )
        };
        for k in &stale_extensions {
            self.remove_extension(k);
        }
        for k in &stale_secrets {
            self.remove_secret(k);
        }
        for k in &stale_pools {
            self.remove_inference_pool(k);
        }
        for id in stale_workers {
            self.remove_worker(id);
        }
        for k in &stale_sets {
            self.remove_worker_set(k);
        }
    }
}

pub struct StoreRead<'a> {
    guard: RwLockReadGuard<'a, Inner>,
}

impl StoreRead<'_> {
    pub fn provider(&self, key: &ProviderKey) -> Option<Arc<ActiveProvider>> {
        self.guard.providers.get(key).cloned()
    }

    pub fn extension(&self, key: &ExtensionKey) -> Option<Arc<Extension>> {
        self.guard.extensions.get(key).cloned()
    }

    pub fn secret(&self, key: &SecretKey) -> Option<Secret> {
        self.guard.secrets.get(key).cloned()
    }

    pub fn registered_secret_keys(&self) -> impl Iterator<Item = SecretKey> + '_ {
        self.guard.secrets.keys().cloned()
    }

    pub fn registered_extension_keys(&self) -> impl Iterator<Item = ExtensionKey> + '_ {
        self.guard.extensions.keys().cloned()
    }

    pub fn registered_inference_pool_keys(&self) -> impl Iterator<Item = InferencePoolKey> + '_ {
        self.guard.fleet.inference_pool_keys()
    }

    pub fn registered_worker_set_keys(&self) -> impl Iterator<Item = PoolKey> + '_ {
        self.guard.fleet.worker_set_keys()
    }

    /// Every worker that the control plane sent, with or without its
    /// worker set.
    pub fn registered_worker_ids(&self) -> impl Iterator<Item = u64> + '_ {
        self.guard.fleet.worker_ids()
    }
}

impl Inner {
    fn resolve_tls(&self, tls: BackendTls) -> Arc<ActiveBackendTls> {
        Arc::new(ActiveBackendTls {
            roots: match tls.ca {
                TrustRoots::System => ActiveTrustRoots::System,
                TrustRoots::Secret { namespace, name } => {
                    let key = SecretKey::new(namespace, name);
                    let secret = self.tls_secret(&key);
                    ActiveTrustRoots::Secret { key, secret }
                }
            },
            sni: tls.sni,
            alpn: tls.alpn,
            insecure_skip_verify: tls.insecure_skip_verify,
        })
    }

    fn resolve_auth(&self, auth: &BackendAuth) -> Arc<ActiveBackendAuth> {
        let secret_ref = auth.secret_ref();
        let key = SecretKey::new(secret_ref.namespace.clone(), secret_ref.name.clone());
        Arc::new(ActiveBackendAuth::resolve(
            auth,
            self.opaque_secret(&key).as_ref(),
        ))
    }

    /// Resolves the providers of every inference pool again. A provider
    /// whose resolved dial settings did not change keeps its `Arc` and
    /// its revision, so the request path keeps the provider's client.
    fn rebuild_providers(&mut self) {
        let mut dials: Vec<(ProviderKey, &ProviderDial)> = self
            .fleet
            .inference_pools()
            .flat_map(|pool| &pool.destinations)
            .filter_map(|dest| match dest {
                Destination::Provider { provider, dial } => Some((
                    ProviderKey::new(provider.namespace.clone(), provider.name.clone()),
                    dial,
                )),
                Destination::WorkerSet(_) => None,
            })
            .collect();
        // Two pools may list one provider. The order decides which pool's
        // settings win while the two differ.
        dials.sort_by(|(a, _), (b, _)| (&a.namespace, &a.name).cmp(&(&b.namespace, &b.name)));
        dials.dedup_by(|(a, _), (b, _)| a == b);

        let mut providers = HashMap::with_capacity(dials.len());
        let mut by_secret: HashMap<SecretKey, HashSet<ProviderKey>> = HashMap::new();
        let mut revision = self.provider_revision;
        for (key, dial) in dials {
            let tls = dial.tls.clone().map(|tls| self.resolve_tls(tls));
            let auth = dial.auth.as_ref().map(|auth| self.resolve_auth(auth));
            if let Some(tls) = tls.as_deref()
                && let ActiveTrustRoots::Secret { key: secret, .. } = &tls.roots
            {
                by_secret
                    .entry(secret.clone())
                    .or_default()
                    .insert(key.clone());
            }
            if let Some(auth) = auth.as_deref() {
                let secret = auth.secret();
                by_secret
                    .entry(SecretKey::new(
                        secret.namespace.clone(),
                        secret.name.clone(),
                    ))
                    .or_default()
                    .insert(key.clone());
            }

            let current = self.providers.get(&key);
            let in_the_clear = |p: &ActiveProvider| p.auth.is_some() && p.tls.is_none();
            if auth.is_some() && tls.is_none() && !current.is_some_and(|p| in_the_clear(p)) {
                tracing::warn!(
                    provider = %key,
                    "provider sends a credential over an unencrypted connection"
                );
            }
            let provider = match current {
                Some(p)
                    if p.host == dial.host
                        && p.port == dial.port
                        && p.path_prefix == dial.path_prefix
                        && p.tls == tls
                        && p.auth == auth =>
                {
                    Arc::clone(p)
                }
                _ => {
                    revision += 1;
                    Arc::new(ActiveProvider {
                        key: key.clone(),
                        revision,
                        host: dial.host.clone(),
                        port: dial.port,
                        path_prefix: dial.path_prefix.clone(),
                        tls,
                        auth,
                    })
                }
            };
            providers.insert(key, provider);
        }
        self.provider_revision = revision;
        self.providers = providers;
        self.providers_by_secret = by_secret;
    }

    /// The TLS material under `key`. `None` when the secret is absent,
    /// or holds credentials instead of a certificate.
    fn tls_secret(&self, key: &SecretKey) -> Option<Arc<TlsSecret>> {
        self.secrets.get(key).and_then(Secret::as_tls).cloned()
    }

    /// The credentials under `key`. `None` when the secret is absent, or
    /// holds a certificate instead of credentials.
    fn opaque_secret(&self, key: &SecretKey) -> Option<Arc<OpaqueSecret>> {
        self.secrets.get(key).and_then(Secret::as_opaque).cloned()
    }

    fn upsert_secret(&mut self, secret: Secret) {
        let key = SecretKey::new(secret.namespace(), secret.name());
        self.secrets.insert(key.clone(), secret);
        if self.providers_by_secret.contains_key(&key) {
            self.rebuild_providers();
        }
    }

    fn remove_secret(&mut self, key: &SecretKey) {
        if self.secrets.remove(key).is_some() && self.providers_by_secret.contains_key(key) {
            self.rebuild_providers();
        }
    }

    fn upsert_inference_pool(&mut self, pool: InferencePool) {
        self.fleet.upsert_inference_pool(pool);
        self.rebuild_providers();
    }

    fn remove_inference_pool(&mut self, key: &InferencePoolKey) {
        self.fleet.remove_inference_pool(key);
        self.rebuild_providers();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::active::{ActiveApiKey, ActiveOAuth2, ClientSecret};

    use std::collections::BTreeMap;

    use gateway_config::backend::{ApiKeyAuth, ClientAuthMethod, OAuth2Auth};
    use gateway_config::extension::{FailureMode, Limits};
    use gateway_config::secret::{SecretRef, SecretValue};

    #[test]
    fn store_clone_shares_state() {
        let s1 = Store::new();
        let s2 = s1.clone();
        s1.upsert_secret(tls_secret("app-tls"));
        assert!(s2.read().secret(&secretkey("app-tls")).is_some());
    }

    // --- secrets ---

    // Throwaway self-signed EC cert + PKCS#8 key (same pair as the
    // gateway-config fixtures).
    const CERT_PEM: &str = "-----BEGIN CERTIFICATE-----\n\
MIIBgjCCASmgAwIBAgIUW/OT9NoEgpMEra4i2ttY/oSsRe0wCgYIKoZIzj0EAwIw\n\
FzEVMBMGA1UEAwwMZ2F0ZXdheS10ZXN0MB4XDTI2MDYyNjEwNTEyOFoXDTM2MDYy\n\
MzEwNTEyOFowFzEVMBMGA1UEAwwMZ2F0ZXdheS10ZXN0MFkwEwYHKoZIzj0CAQYI\n\
KoZIzj0DAQcDQgAEZoF6gHnR0OJdILhqvT75ZE5oX/NkCobjCPRKQmQAvEFeN8ku\n\
f+C449e9U2Gq6S7C72DJWjcsr8gaxjiMRie0H6NTMFEwHQYDVR0OBBYEFKmMFFZT\n\
6oW/R893bFKGDqRaBuoRMB8GA1UdIwQYMBaAFKmMFFZT6oW/R893bFKGDqRaBuoR\n\
MA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDRwAwRAIgEdjQ6EJUY9QMrNQy\n\
YhAYK89fjb5J6TE0AJY4QnmcFR0CIHo7A7WYP2hT7rr6orgxEqAVx7DGbd0aCCqe\n\
GkIpYyxV\n\
-----END CERTIFICATE-----\n";

    const KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\n\
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgcB/ubr8b5gfbp97H\n\
/hzgYBDdRqvQrz6jRyF1kz8TrcChRANCAARmgXqAedHQ4l0guGq9PvlkTmhf82QK\n\
huMI9EpCZAC8QV43yS5/4Ljj171TYarpLsLvYMlaNyyvyBrGOIxGJ7Qf\n\
-----END PRIVATE KEY-----\n";

    // A second throwaway self-signed cert (CN=second-listener), for
    // telling one secret's material from another's.
    const CERT_B_PEM: &str = "-----BEGIN CERTIFICATE-----\n\
MIIBiTCCAS+gAwIBAgIUFYI3ownf3oEEVFFQj8pA8hpuPD4wCgYIKoZIzj0EAwIw\n\
GjEYMBYGA1UEAwwPc2Vjb25kLWxpc3RlbmVyMB4XDTI2MDYyOTEyNTAxNloXDTM2\n\
MDYyNjEyNTAxNlowGjEYMBYGA1UEAwwPc2Vjb25kLWxpc3RlbmVyMFkwEwYHKoZI\n\
zj0CAQYIKoZIzj0DAQcDQgAEZ90r7ZoDZDtVSfaKwdubEVIcx9yc89Q+btUYkf7b\n\
Z1/daa1AQ0LJZPOipoZ1JmP4j98Byz9NRbH6dYL3DZZaRaNTMFEwHQYDVR0OBBYE\n\
FHCcJHdHZnLHXupUl2eIsslQIr/dMB8GA1UdIwQYMBaAFHCcJHdHZnLHXupUl2eI\n\
sslQIr/dMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSAAwRQIhAMDHA+8t\n\
VPeL5LaOAxi6qR1c9B0mIA7zMqSGUOgjHxWpAiB3x6X14G0y4v4OuV2GhSQSkwAm\n\
abIF6YlJNVR6UhS8sg==\n\
-----END CERTIFICATE-----\n";

    fn secretkey(name: &str) -> SecretKey {
        SecretKey::local(name)
    }

    fn tls_secret(name: &str) -> Secret {
        TlsSecret::new("", name, CERT_PEM, KEY_PEM)
            .expect("valid test secret")
            .into()
    }

    #[test]
    fn upsert_secret_is_readable() {
        let store = Store::new();
        store.upsert_secret(tls_secret("app-tls"));
        let s = store.read().secret(&secretkey("app-tls")).expect("present");
        let tls = s.as_tls().expect("TLS material");
        assert_eq!(tls.name, "app-tls");
        assert_eq!(tls.certs.len(), 1);
    }

    #[test]
    fn remove_secret_evicts() {
        let store = Store::new();
        store.upsert_secret(tls_secret("app-tls"));
        store.remove_secret(&secretkey("app-tls"));
        assert!(store.read().secret(&secretkey("app-tls")).is_none());
    }

    fn ca_secret(name: &str) -> Secret {
        TlsSecret::ca("", name, CERT_PEM)
            .expect("valid test CA secret")
            .into()
    }

    fn opaque_secret(name: &str, key: &str, value: &str) -> Secret {
        OpaqueSecret::new(
            "",
            name,
            BTreeMap::from([(key.to_string(), SecretValue::new(value))]),
        )
        .into()
    }

    fn extension_object(name: &str) -> Extension {
        Extension {
            namespace: String::new(),
            name: name.into(),
            class: "some_class".into(),
            failure_mode: FailureMode::default(),
            limits: Limits::default(),
            config: gateway_config::extension::ConfigValue::Null,
        }
    }

    #[test]
    fn an_extension_is_readable_until_its_remove() {
        let store = Store::new();
        store.upsert_extension(extension_object("picker"));
        let key = ExtensionKey::local("picker");
        assert_eq!(
            store.read().extension(&key).expect("present").class,
            "some_class"
        );

        store.remove_extension(&key);
        assert!(store.read().extension(&key).is_none());
    }

    #[test]
    fn retain_keeps_listed_extension_drops_unlisted() {
        let store = Store::new();
        store.upsert_extension(extension_object("keep"));
        store.upsert_extension(extension_object("drop"));

        let keep = RegisteredKeys {
            extensions: [ExtensionKey::local("keep")].into_iter().collect(),
            ..Default::default()
        };
        store.retain(&keep);

        assert!(
            store
                .read()
                .extension(&ExtensionKey::local("keep"))
                .is_some()
        );
        assert!(
            store
                .read()
                .extension(&ExtensionKey::local("drop"))
                .is_none()
        );
    }

    #[test]
    fn retain_keeps_listed_secret_drops_unlisted() {
        let store = Store::new();
        store.upsert_secret(tls_secret("keep"));
        store.upsert_secret(tls_secret("drop"));

        let keep = RegisteredKeys {
            secrets: [secretkey("keep")].into_iter().collect(),
            ..Default::default()
        };
        store.retain(&keep);

        assert!(store.read().secret(&secretkey("keep")).is_some());
        assert!(store.read().secret(&secretkey("drop")).is_none());
    }

    fn inference_pool(name: &str, resource_version: &str) -> InferencePool {
        InferencePool {
            key: InferencePoolKey::new("infra", name),
            resource_version: resource_version.into(),
            policy: Arc::new(kinference_policy::compile::CompiledPolicy::serve_as_asked(
                "<implicit>",
            )),
            policy_source: None,
            destinations: Vec::new(),
        }
    }

    fn provider_dial(host: &str) -> ProviderDial {
        ProviderDial {
            host: host.into(),
            port: 443,
            path_prefix: Some("/v1".into()),
            tls: None,
            auth: None,
        }
    }

    /// Dial settings that name the CA Secret `vendor-ca` and the
    /// credential Secret `vendor-key`.
    fn secured_dial() -> ProviderDial {
        ProviderDial {
            tls: Some(BackendTls {
                ca: TrustRoots::Secret {
                    namespace: String::new(),
                    name: "vendor-ca".into(),
                },
                sni: None,
                alpn: vec![],
                insecure_skip_verify: false,
            }),
            auth: Some(BackendAuth::ApiKey(ApiKeyAuth {
                secret_ref: SecretRef::new("", "vendor-key", "token"),
                header: http::header::AUTHORIZATION,
                prefix: "Bearer ".into(),
            })),
            ..provider_dial("api.vendor.example")
        }
    }

    fn pool_with_provider(pool: &str, provider: &str, dial: ProviderDial) -> InferencePool {
        let mut pool = inference_pool(pool, "7");
        pool.destinations = vec![Destination::Provider {
            provider: kinference_policy::resolve::ResolvedProvider {
                name: provider.into(),
                namespace: "infra".into(),
                uid: None,
                labels: BTreeMap::new(),
                backend: None,
                api: kinference_policy::crd::ApiFormat::OpenAI,
                path: None,
                models: Vec::new(),
            },
            dial,
        }];
        pool
    }

    fn provider(store: &Store, name: &str) -> Option<Arc<ActiveProvider>> {
        store.read().provider(&ProviderKey::new("infra", name))
    }

    fn provider_api_key(store: &Store, name: &str) -> Option<http::HeaderValue> {
        let provider = provider(store, name).expect("provider registered");
        match provider.auth.as_deref().expect("auth block") {
            ActiveBackendAuth::ApiKey(key) => key.value.clone(),
            ActiveBackendAuth::OAuth2(_) => panic!("expected an API key"),
        }
    }

    /// Dial settings with TLS that verifies against the CA Secret `ca`.
    /// `None` is the system store.
    fn tls_dial(ca: Option<&str>) -> ProviderDial {
        ProviderDial {
            tls: Some(BackendTls {
                ca: match ca {
                    Some(name) => TrustRoots::Secret {
                        namespace: String::new(),
                        name: name.into(),
                    },
                    None => TrustRoots::System,
                },
                sni: None,
                alpn: vec![],
                insecure_skip_verify: false,
            }),
            ..provider_dial("api.example.com")
        }
    }

    /// Dial settings with an API key over TLS. `None` for `header` and
    /// `prefix` gives the defaults.
    fn api_key_dial(
        secret: &str,
        key: &str,
        header: Option<&str>,
        prefix: Option<&str>,
    ) -> ProviderDial {
        ProviderDial {
            auth: Some(BackendAuth::ApiKey(ApiKeyAuth {
                secret_ref: SecretRef::new("", secret, key),
                header: header.map_or(http::header::AUTHORIZATION, |h| {
                    http::HeaderName::from_bytes(h.as_bytes()).expect("valid header name")
                }),
                prefix: prefix.unwrap_or("Bearer ").to_string(),
            })),
            ..tls_dial(None)
        }
    }

    /// Dial settings with the client-credentials grant, which spends
    /// `key` of `secret` at the token endpoint.
    fn oauth2_dial(secret: &str, key: &str) -> ProviderDial {
        ProviderDial {
            auth: Some(BackendAuth::OAuth2(OAuth2Auth {
                token_url: "https://idp.example.com/oauth2/token".into(),
                client_id: "gateway".into(),
                client_secret_ref: SecretRef::new("", secret, key),
                scopes: vec!["read".into()],
                client_auth_method: ClientAuthMethod::ClientSecretBasic,
            })),
            ..tls_dial(None)
        }
    }

    /// Gives the pool `chat` the one provider `be` with `dial`.
    fn upsert_provider(store: &Store, dial: ProviderDial) {
        store.upsert_inference_pool(pool_with_provider("chat", "be", dial));
    }

    fn revision_of(store: &Store) -> u64 {
        provider(store, "be").expect("provider registered").revision
    }

    fn tls_of(store: &Store) -> Arc<ActiveBackendTls> {
        let provider = provider(store, "be").expect("provider registered");
        provider.tls.clone().expect("tls block")
    }

    fn auth_of(store: &Store) -> Arc<ActiveBackendAuth> {
        let provider = provider(store, "be").expect("provider registered");
        provider.auth.clone().expect("auth block")
    }

    fn api_key_of(store: &Store) -> ActiveApiKey {
        match &*auth_of(store) {
            ActiveBackendAuth::ApiKey(k) => k.clone(),
            ActiveBackendAuth::OAuth2(_) => panic!("expected an API key"),
        }
    }

    fn oauth2_of(store: &Store) -> ActiveOAuth2 {
        match &*auth_of(store) {
            ActiveBackendAuth::OAuth2(o) => o.clone(),
            ActiveBackendAuth::ApiKey(_) => panic!("expected an OAuth2 block"),
        }
    }

    /// Trust roots are TLS material or nothing: a CA reference that
    /// lands on an opaque secret reads exactly like one whose secret
    /// has not arrived, and never falls back to the system store.
    #[test]
    fn provider_ca_naming_an_opaque_secret_stays_unresolved() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-ca", "apiKey", "sk-not-a-real-key"));
        upsert_provider(&store, tls_dial(Some("provider-ca")));

        let ActiveTrustRoots::Secret { secret: None, .. } = &tls_of(&store).roots else {
            panic!("an opaque secret carries no trust roots");
        };
    }

    #[test]
    fn system_roots_need_no_secret() {
        let store = Store::new();
        upsert_provider(&store, tls_dial(None));
        assert!(matches!(tls_of(&store).roots, ActiveTrustRoots::System));
    }

    /// Re-pointing a provider at another CA drops the old dependency:
    /// a change to the secret it no longer names must not touch it.
    #[test]
    fn provider_moved_off_a_ca_secret_stops_following_it() {
        let store = Store::new();
        store.upsert_secret(ca_secret("old-ca"));
        store.upsert_secret(ca_secret("new-ca"));
        upsert_provider(&store, tls_dial(Some("old-ca")));
        upsert_provider(&store, tls_dial(Some("new-ca")));

        let before = tls_of(&store);
        store.remove_secret(&secretkey("old-ca"));
        let after = tls_of(&store);
        assert!(
            Arc::ptr_eq(&before, &after),
            "a secret the provider no longer names must not re-resolve it"
        );
        let ActiveTrustRoots::Secret {
            key,
            secret: Some(_),
        } = &after.roots
        else {
            panic!("expected the new CA to stay resolved");
        };
        assert_eq!(key, &secretkey("new-ca"));
    }

    /// The control-plane resync case: reconnecting re-sends every
    /// secret, and the same certificates arriving as a new object
    /// must read as unchanged. Comparing the secret by identity here
    /// would bump the revision and drop every upstream connection on
    /// a rollover.
    #[test]
    fn a_ca_secret_re_sent_unchanged_does_not_bump_the_revision() {
        let store = Store::new();
        store.upsert_secret(ca_secret("provider-ca"));
        upsert_provider(&store, tls_dial(Some("provider-ca")));
        let revision = revision_of(&store);
        let tls = tls_of(&store);

        store.upsert_secret(ca_secret("provider-ca"));

        assert_eq!(revision_of(&store), revision);
        assert!(Arc::ptr_eq(&tls, &tls_of(&store)));
    }

    /// Different certificates under the same name are a real change.
    #[test]
    fn a_ca_secret_re_sent_with_other_certificates_bumps_the_revision() {
        let store = Store::new();
        store.upsert_secret(ca_secret("provider-ca"));
        upsert_provider(&store, tls_dial(Some("provider-ca")));
        let revision = revision_of(&store);

        store.upsert_secret(
            TlsSecret::ca("", "provider-ca", CERT_B_PEM)
                .expect("valid CA")
                .into(),
        );

        assert!(revision_of(&store) > revision);
    }

    #[test]
    fn provider_credential_resolves_when_already_registered() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-test"));
        upsert_provider(&store, api_key_dial("provider-key", "apiKey", None, None));

        let auth = api_key_of(&store);
        assert_eq!(auth.header, http::header::AUTHORIZATION);
        assert_eq!(auth.value.as_ref().expect("resolved"), "Bearer sk-test");
    }

    /// The header and prefix an operator names are what goes out: a
    /// provider that wants the key bare, under its own header, gets
    /// exactly that.
    #[test]
    fn provider_credential_uses_the_configured_header_and_prefix() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-test"));
        upsert_provider(
            &store,
            api_key_dial("provider-key", "apiKey", Some("x-api-key"), Some("")),
        );

        let auth = api_key_of(&store);
        assert_eq!(auth.header, "x-api-key");
        assert_eq!(auth.value.as_ref().expect("resolved"), "sk-test");
    }

    /// A Secret written from a file carries the newline the file
    /// ended with. It is not part of the credential, and no header
    /// may hold it, so it is trimmed rather than left to fail the
    /// request for a reason the operator cannot see.
    #[test]
    fn provider_credential_is_trimmed_of_surrounding_whitespace() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-key", "apiKey", "  sk-test\n"));
        upsert_provider(&store, api_key_dial("provider-key", "apiKey", None, None));

        assert_eq!(
            api_key_of(&store).value.as_ref().expect("resolved"),
            "Bearer sk-test"
        );
    }

    /// Whitespace is all that is trimmed: a credential is sent
    /// verbatim otherwise, whatever it looks like.
    #[test]
    fn provider_credential_material_is_otherwise_verbatim() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-a b/c=+.~"));
        upsert_provider(&store, api_key_dial("provider-key", "apiKey", None, None));

        assert_eq!(
            api_key_of(&store).value.as_ref().expect("resolved"),
            "Bearer sk-a b/c=+.~"
        );
    }

    /// Nothing a header cannot carry, and nothing empty: both leave
    /// the credential unresolved, which the request path fails on
    /// rather than reaching the provider without it.
    #[test]
    fn unusable_credential_material_stays_unresolved() {
        for material in ["", "   \n", "sk-\r\nx-injected: yes"] {
            let store = Store::new();
            store.upsert_secret(opaque_secret("provider-key", "apiKey", material));
            upsert_provider(&store, api_key_dial("provider-key", "apiKey", None, None));

            assert!(
                api_key_of(&store).value.is_none(),
                "material {material:?} must not resolve to a header"
            );
        }
    }

    #[test]
    fn credential_naming_a_missing_data_key_stays_unresolved() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-test"));
        upsert_provider(&store, api_key_dial("provider-key", "api-key", None, None));

        assert!(api_key_of(&store).value.is_none());
    }

    /// The mirror of a CA reference landing on credentials: a
    /// credential reference that lands on a certificate reads exactly
    /// like one whose secret has not arrived.
    #[test]
    fn credential_naming_a_tls_secret_stays_unresolved() {
        let store = Store::new();
        store.upsert_secret(tls_secret("provider-key"));
        upsert_provider(&store, api_key_dial("provider-key", "apiKey", None, None));

        assert!(api_key_of(&store).value.is_none());
    }

    /// A provider naming both a CA and a credential depends on both,
    /// and a change to either re-resolves it: the dependencies are a
    /// set, not the one slot trust roots used to have.
    #[test]
    fn a_provider_follows_both_its_roots_and_its_credential() {
        let store = Store::new();
        store.upsert_secret(ca_secret("provider-ca"));
        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-test"));
        let mut d = api_key_dial("provider-key", "apiKey", None, None);
        d.tls.as_mut().expect("tls block").ca = TrustRoots::Secret {
            namespace: String::new(),
            name: "provider-ca".into(),
        };
        upsert_provider(&store, d);

        store.remove_secret(&secretkey("provider-ca"));
        // The credential survives a change to the other secret.
        assert!(api_key_of(&store).value.is_some());
        let ActiveTrustRoots::Secret { secret: None, .. } = &tls_of(&store).roots else {
            panic!("roots must unresolve when their secret goes away");
        };

        store.remove_secret(&secretkey("provider-key"));
        assert!(api_key_of(&store).value.is_none());
    }

    /// Re-pointing a provider at another credential drops the old
    /// dependency, the same way trust roots do.
    #[test]
    fn provider_moved_off_a_credential_secret_stops_following_it() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("old-key", "apiKey", "sk-old"));
        store.upsert_secret(opaque_secret("new-key", "apiKey", "sk-new"));
        upsert_provider(&store, api_key_dial("old-key", "apiKey", None, None));
        upsert_provider(&store, api_key_dial("new-key", "apiKey", None, None));

        let revision = revision_of(&store);
        store.remove_secret(&secretkey("old-key"));

        assert_eq!(revision_of(&store), revision);
        assert_eq!(
            api_key_of(&store).value.as_ref().expect("resolved"),
            "Bearer sk-new"
        );
    }

    /// A rotated credential is a real change: the revision moves, so
    /// everything the request path derived from the provider is
    /// rebuilt against the new key rather than kept.
    #[test]
    fn a_rotated_credential_bumps_the_revision() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-old"));
        upsert_provider(&store, api_key_dial("provider-key", "apiKey", None, None));
        let revision = revision_of(&store);

        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-new"));

        assert!(revision_of(&store) > revision);
        assert_eq!(
            api_key_of(&store).value.as_ref().expect("resolved"),
            "Bearer sk-new"
        );
    }

    /// A resync re-sends the same secret, and that must cost nothing.
    #[test]
    fn a_credential_re_sent_unchanged_does_not_bump_the_revision() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-test"));
        upsert_provider(&store, api_key_dial("provider-key", "apiKey", None, None));
        let revision = revision_of(&store);
        let auth = auth_of(&store);

        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-test"));

        assert_eq!(revision_of(&store), revision);
        assert!(Arc::ptr_eq(&auth, &auth_of(&store)));
    }

    /// Everything about a credential is printable except the
    /// credential: a resolved provider is `Debug`, and a `{:?}` of it
    /// is a thing that gets logged.
    #[test]
    fn a_resolved_credential_never_prints() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-not-a-real-key"));
        upsert_provider(&store, api_key_dial("provider-key", "apiKey", None, None));

        let provider = provider(&store, "be").expect("provider registered");
        let printed = format!("{provider:?}");
        assert!(!printed.contains("sk-not-a-real-key"), "{printed}");
        // The reference and whether it resolved are diagnostic, and
        // are what a reader needs from the line.
        assert!(printed.contains("/provider-key#apiKey"), "{printed}");
        assert!(printed.contains(r#"value: "<redacted>""#), "{printed}");
    }

    // ---- provider credentials: OAuth2 ----

    /// What the store settles for this scheme is the client secret,
    /// and only that: the token is the request path's, and everything
    /// the operator wrote is carried through untouched for it.
    #[test]
    fn a_client_secret_resolves_and_the_rest_is_carried_through() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-creds", "clientSecret", "cs-test"));
        upsert_provider(&store, oauth2_dial("provider-creds", "clientSecret"));

        let oauth = oauth2_of(&store);
        assert_eq!(oauth.token_url, "https://idp.example.com/oauth2/token");
        assert_eq!(oauth.client_id, "gateway");
        assert_eq!(oauth.scopes, vec!["read".to_string()]);
        assert_eq!(
            oauth.client_auth_method,
            ClientAuthMethod::ClientSecretBasic
        );
        assert_eq!(
            oauth.client_secret.as_ref().map(ClientSecret::expose),
            Some("cs-test")
        );
    }

    /// The trailing newline a Secret written from a file carries is
    /// not part of the secret, and would be sent as if it were.
    #[test]
    fn a_client_secret_is_trimmed_of_surrounding_whitespace() {
        let store = Store::new();
        store.upsert_secret(opaque_secret(
            "provider-creds",
            "clientSecret",
            "  cs-test\n",
        ));
        upsert_provider(&store, oauth2_dial("provider-creds", "clientSecret"));

        assert_eq!(
            oauth2_of(&store)
                .client_secret
                .as_ref()
                .map(ClientSecret::expose),
            Some("cs-test")
        );
    }

    /// The same three states an API key has, and the request path
    /// answers all three the same way: a secret that has not arrived,
    /// a data key the operator never set, and material that cannot be
    /// sent.
    #[test]
    fn an_unusable_client_secret_stays_unresolved() {
        let store = Store::new();
        upsert_provider(&store, oauth2_dial("provider-creds", "clientSecret"));
        assert!(
            oauth2_of(&store).client_secret.is_none(),
            "a secret that has not been registered leaves the client secret unresolved"
        );

        store.upsert_secret(opaque_secret("provider-creds", "somethingElse", "cs-test"));
        assert!(
            oauth2_of(&store).client_secret.is_none(),
            "a data key the operator never set leaves it unresolved"
        );

        store.upsert_secret(Secret::from(OpaqueSecret::new(
            "",
            "provider-creds",
            BTreeMap::from([(
                "clientSecret".to_string(),
                SecretValue::new(vec![0xff, 0xfe]),
            )]),
        )));
        assert!(
            oauth2_of(&store).client_secret.is_none(),
            "material that is not text cannot be sent to a token endpoint"
        );

        store.upsert_secret(opaque_secret("provider-creds", "clientSecret", "   "));
        assert!(
            oauth2_of(&store).client_secret.is_none(),
            "material that is empty once trimmed is no credential"
        );
    }

    /// The ordering fact: a provider applied before its secret picks
    /// the secret up when it lands, without being re-applied.
    #[test]
    fn a_client_secret_resolves_when_the_secret_lands_later() {
        let store = Store::new();
        upsert_provider(&store, oauth2_dial("provider-creds", "clientSecret"));
        let revision = revision_of(&store);

        store.upsert_secret(opaque_secret("provider-creds", "clientSecret", "cs-test"));

        assert_eq!(
            oauth2_of(&store)
                .client_secret
                .as_ref()
                .map(ClientSecret::expose),
            Some("cs-test")
        );
        assert!(
            revision_of(&store) > revision,
            "a credential arriving is a change, and the request path has to see it"
        );
    }

    /// A rotation is a real change, and has to reach whatever the
    /// request path cached against the provider: here, the token
    /// fetched with the old secret.
    #[test]
    fn a_rotated_client_secret_bumps_the_revision() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-creds", "clientSecret", "cs-test"));
        upsert_provider(&store, oauth2_dial("provider-creds", "clientSecret"));
        let revision = revision_of(&store);

        store.upsert_secret(opaque_secret("provider-creds", "clientSecret", "cs-new"));

        assert!(revision_of(&store) > revision);
        assert_eq!(
            oauth2_of(&store)
                .client_secret
                .as_ref()
                .map(ClientSecret::expose),
            Some("cs-new")
        );

        // A resync re-sending the same material is not a change.
        let revision = revision_of(&store);
        store.upsert_secret(opaque_secret("provider-creds", "clientSecret", "cs-new"));
        assert_eq!(revision_of(&store), revision);
    }

    /// The dependency index follows this scheme's secret exactly as
    /// it follows an API key's: removing it unresolves the provider.
    #[test]
    fn removing_the_client_secret_unresolves_the_provider() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-creds", "clientSecret", "cs-test"));
        upsert_provider(&store, oauth2_dial("provider-creds", "clientSecret"));
        assert!(oauth2_of(&store).client_secret.is_some());

        store.remove_secret(&SecretKey::new("", "provider-creds"));

        assert!(oauth2_of(&store).client_secret.is_none());
    }

    /// A `{:?}` of a resolved provider is a thing that gets logged.
    #[test]
    fn a_resolved_client_secret_never_prints() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-creds", "clientSecret", "cs-test"));
        upsert_provider(&store, oauth2_dial("provider-creds", "clientSecret"));

        let provider = provider(&store, "be").expect("provider registered");
        let printed = format!("{provider:?}");
        assert!(!printed.contains("cs-test"), "{printed}");
        assert!(printed.contains("provider-creds"), "{printed}");
        // The client id is not a credential and stays readable.
        assert!(printed.contains("gateway"), "{printed}");
    }

    /// A credential over cleartext is a mistake in production and
    /// legitimate in a local config or against a mock provider, so it
    /// is warned about rather than refused: the provider applies and
    /// the credential resolves.
    #[test]
    fn a_credential_without_tls_is_applied_not_refused() {
        let store = Store::new();
        store.upsert_secret(opaque_secret("provider-key", "apiKey", "sk-test"));
        let mut d = api_key_dial("provider-key", "apiKey", None, None);
        d.tls = None;
        upsert_provider(&store, d);

        assert_eq!(
            api_key_of(&store).value.as_ref().expect("resolved"),
            "Bearer sk-test"
        );
    }

    /// So is a change to the provider's own settings.
    #[test]
    fn changed_provider_settings_bump_the_revision() {
        let store = Store::new();
        store.upsert_secret(ca_secret("provider-ca"));
        upsert_provider(&store, tls_dial(Some("provider-ca")));
        let revision = revision_of(&store);

        let mut d = tls_dial(Some("provider-ca"));
        d.tls.as_mut().expect("tls block").sni = Some("edge.example.com".into());
        upsert_provider(&store, d);

        assert!(revision_of(&store) > revision);
    }

    /// The store holds the providers of a pool from the pool's upsert to
    /// its remove.
    #[test]
    fn a_pool_registers_its_providers_until_its_remove() {
        let store = Store::new();
        store.upsert_inference_pool(pool_with_provider(
            "chat",
            "vendor",
            provider_dial("api.vendor.example"),
        ));

        let vendor = provider(&store, "vendor").expect("provider registered");
        assert_eq!(vendor.host, "api.vendor.example");
        assert_eq!(vendor.port, 443);
        assert_eq!(vendor.path_prefix.as_deref(), Some("/v1"));

        store.remove_inference_pool(&InferencePoolKey::new("infra", "chat"));
        assert!(provider(&store, "vendor").is_none());
    }

    /// A pool that drops a provider from its destinations drops the
    /// provider from the store.
    #[test]
    fn a_pool_update_without_the_provider_drops_it() {
        let store = Store::new();
        store.upsert_inference_pool(pool_with_provider(
            "chat",
            "vendor",
            provider_dial("api.vendor.example"),
        ));

        store.upsert_inference_pool(inference_pool("chat", "8"));

        assert!(provider(&store, "vendor").is_none());
    }

    /// The same dial settings keep the provider's revision, and a changed
    /// host gives a new one.
    #[test]
    fn a_provider_revision_follows_its_dial_settings() {
        let store = Store::new();
        let pool = || pool_with_provider("chat", "vendor", provider_dial("api.vendor.example"));
        store.upsert_inference_pool(pool());
        let first = provider(&store, "vendor").unwrap();

        store.upsert_inference_pool(pool());
        let again = provider(&store, "vendor").unwrap();
        assert!(Arc::ptr_eq(&first, &again));

        store.upsert_inference_pool(pool_with_provider(
            "chat",
            "vendor",
            provider_dial("eu.vendor.example"),
        ));
        let moved = provider(&store, "vendor").unwrap();
        assert_eq!(moved.host, "eu.vendor.example");
        assert!(moved.revision > first.revision);
    }

    /// The CA Secret resolves when it arrives and unresolves at its remove,
    /// each time with a new revision.
    #[test]
    fn a_provider_follows_its_ca_secret() {
        let store = Store::new();
        store.upsert_inference_pool(pool_with_provider("chat", "vendor", secured_dial()));
        let roots = |store: &Store| {
            let provider = provider(store, "vendor").unwrap();
            match &provider.tls.as_deref().unwrap().roots {
                ActiveTrustRoots::Secret { secret, .. } => (provider.revision, secret.is_some()),
                ActiveTrustRoots::System => panic!("expected a CA Secret"),
            }
        };
        let (before, resolved) = roots(&store);
        assert!(!resolved);

        store.upsert_secret(ca_secret("vendor-ca"));
        let (with_ca, resolved) = roots(&store);
        assert!(resolved);
        assert!(with_ca > before);

        store.remove_secret(&secretkey("vendor-ca"));
        let (without_ca, resolved) = roots(&store);
        assert!(!resolved);
        assert!(without_ca > with_ca);
    }

    /// The credential Secret resolves when it arrives, follows a rotation
    /// and unresolves at its remove, each time with a new revision.
    #[test]
    fn a_provider_follows_its_credential_secret() {
        let store = Store::new();
        store.upsert_inference_pool(pool_with_provider("chat", "vendor", secured_dial()));
        let revision = |store: &Store| provider(store, "vendor").unwrap().revision;
        let before = revision(&store);
        assert_eq!(provider_api_key(&store, "vendor"), None);

        store.upsert_secret(opaque_secret("vendor-key", "token", "one"));
        let with_key = revision(&store);
        assert_eq!(provider_api_key(&store, "vendor").unwrap(), "Bearer one");
        assert!(with_key > before);

        store.upsert_secret(opaque_secret("vendor-key", "token", "two"));
        let rotated = revision(&store);
        assert_eq!(provider_api_key(&store, "vendor").unwrap(), "Bearer two");
        assert!(rotated > with_key);

        store.remove_secret(&secretkey("vendor-key"));
        assert_eq!(provider_api_key(&store, "vendor"), None);
        assert!(revision(&store) > rotated);
    }

    /// A Secret that no provider names leaves every provider alone.
    #[test]
    fn a_provider_ignores_a_secret_that_it_does_not_name() {
        let store = Store::new();
        store.upsert_inference_pool(pool_with_provider("chat", "vendor", secured_dial()));
        let before = provider(&store, "vendor").unwrap();

        store.upsert_secret(opaque_secret("other", "token", "one"));

        assert!(Arc::ptr_eq(&before, &provider(&store, "vendor").unwrap()));
    }

    /// A provider that two pools list stays while one of the pools does.
    #[test]
    fn a_provider_of_two_pools_outlives_one_of_them() {
        let store = Store::new();
        let dial = || provider_dial("api.vendor.example");
        store.upsert_inference_pool(pool_with_provider("chat", "vendor", dial()));
        store.upsert_inference_pool(pool_with_provider("batch", "vendor", dial()));
        let before = provider(&store, "vendor").unwrap();

        store.remove_inference_pool(&InferencePoolKey::new("infra", "chat"));

        assert!(Arc::ptr_eq(&before, &provider(&store, "vendor").unwrap()));
    }
}
