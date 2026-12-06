//! BonsaiGrid security: authentication (hashed credentials + identity provider),
//! authorization (Hazelcast-parity resource+action RBAC), and (later) TLS config.
//!
//! Pure logic — no sockets, no io_uring. The server binds a [`Principal`] to each
//! connection at authentication and calls [`optable::classify`] +
//! [`Principal::authorize`] in the dispatch path (allocation-free).

pub mod config;
pub mod credential;
pub mod identity;
pub mod optable;
pub mod permission;
pub mod principal;
pub mod tls;

pub use identity::{IdentityProvider, StaticIdentityProvider};
pub use optable::{
    check_sql_access, classify, classify_create_proxy, resource_name, Decision, SqlOpKind,
};
pub use permission::{Action, ResourceType};
pub use principal::Principal;

use std::sync::Arc;

/// The assembled, immutable per-node security state. Shared across the per-core
/// reactor threads by clone/`Arc` — read-only, so no locking.
pub struct SecurityContext {
    provider: StaticIdentityProvider,
}

impl SecurityContext {
    /// The permissive default used when no security config is present:
    /// authentication is not required and everyone is the full `anonymous`
    /// principal. Preserves today's no-auth behavior.
    pub fn open() -> SecurityContext {
        SecurityContext {
            provider: StaticIdentityProvider::open(),
        }
    }

    /// Load from JSON config text (principals + credentials + permissions).
    pub fn from_json(json: &str) -> Result<SecurityContext, config::ConfigError> {
        Ok(SecurityContext {
            provider: config::load_provider(json)?,
        })
    }

    /// Authenticate a client. `None` = rejected.
    pub fn authenticate(&self, user: Option<&str>, pass: Option<&str>) -> Option<Arc<Principal>> {
        self.provider.authenticate(user, pass)
    }

    /// Authenticate a mutually-authenticated TLS client by its certificate: extract
    /// the subject CN and resolve it to a principal (the cert is the credential).
    /// `None` if the CN can't be read or has no matching principal.
    pub fn authenticate_cert(&self, cert_der: &[u8]) -> Option<Arc<Principal>> {
        let cn = principal::cn_from_cert_der(cert_der)?;
        self.provider.authenticate_cert(&cn)
    }

    /// The principal to use before/without authentication.
    pub fn anonymous(&self) -> Arc<Principal> {
        self.provider.anonymous()
    }

    /// Whether a client must present valid credentials.
    pub fn requires_auth(&self) -> bool {
        self.provider.requires_auth()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn open_context_authorizes_everything() {
        let ctx = SecurityContext::open();
        assert!(!ctx.requires_auth());
        let p = ctx.authenticate(None, None).unwrap();
        assert!(p.authorize(ResourceType::Map, "any", Action::Put));
    }

    #[test]
    fn authenticate_cert_resolves_subject_cn() {
        let salt = [7u8; 16];
        let hash = credential::hash_password(b"pw", &salt, credential::DEFAULT_ITERATIONS);
        let json = format!(
            r#"{{"principals":[{{"name":"svc-a","credential":{{"salt_hex":"{}","hash_hex":"{}","iterations":{}}},"permissions":[{{"resource_type":"map","name":"orders*","actions":["read"]}}]}}]}}"#,
            credential::bytes_to_hex(&salt),
            credential::bytes_to_hex(&hash),
            credential::DEFAULT_ITERATIONS,
        );
        let ctx = SecurityContext::from_json(&json).unwrap();

        let mut params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "svc-a");
        let kp = rcgen::KeyPair::generate().unwrap();
        let cert = params.self_signed(&kp).unwrap();
        let princ = ctx.authenticate_cert(cert.der().as_ref()).unwrap();
        assert_eq!(princ.name, "svc-a");
        assert!(princ.authorize(ResourceType::Map, "orders1", Action::Read));
        assert!(!princ.authorize(ResourceType::Map, "orders1", Action::Put));

        let mut unknown_params = rcgen::CertificateParams::new(vec!["localhost".into()]).unwrap();
        unknown_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "unknown");
        let unknown_cert = unknown_params.self_signed(&kp).unwrap();
        assert!(ctx.authenticate_cert(unknown_cert.der().as_ref()).is_none());
    }
}
