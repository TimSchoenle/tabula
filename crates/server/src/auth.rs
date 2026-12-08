//! Who is calling: bearer tokens, the principals they prove, and the scope each principal has.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use tabula_core::TenantId;
use tonic::metadata::MetadataMap;

/// The identity a verified credential proves, such as
/// `system:serviceaccount:billing:billing-worker` for a Kubernetes ServiceAccount token.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Principal(String);

impl Principal {
    /// A principal by its id.
    pub fn new(id: impl Into<String>) -> Self {
        Self(id.into())
    }

    /// The principal's id.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Principal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Principal").field(&self.0).finish()
    }
}

impl fmt::Display for Principal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Why a credential was not accepted.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum AuthError {
    /// The call carried no bearer token.
    #[error("no bearer token")]
    Missing,
    /// The token was checked and refused. The reason is for the server's log, never for the
    /// caller: it may say which check failed.
    #[error("token refused: {0}")]
    Invalid(String),
    /// The token could not be checked: the issuer's keys or the review API were unreachable. A
    /// [`FallbackAuthenticator`] tries its second authenticator on this one only.
    #[error("token cannot be checked now: {0}")]
    Unavailable(String),
}

/// Verifies a bearer token.
///
/// Implementations must be cheap to call per request: cache what they fetch.
#[async_trait]
pub trait Authenticator: Send + Sync {
    /// The principal `token` proves.
    ///
    /// # Errors
    /// [`AuthError::Invalid`] for a token that fails a check, [`AuthError::Unavailable`] when the
    /// token cannot be checked now.
    async fn authenticate(&self, token: &str) -> Result<Principal, AuthError>;
}

/// Tries `primary`, and `secondary` only when `primary` cannot check the token at all: a token
/// `primary` refused stays refused. The design's "JWKS, with TokenReview as a fallback".
pub struct FallbackAuthenticator {
    primary: Arc<dyn Authenticator>,
    secondary: Arc<dyn Authenticator>,
}

impl FallbackAuthenticator {
    /// `primary`, falling back to `secondary`.
    pub fn new(primary: Arc<dyn Authenticator>, secondary: Arc<dyn Authenticator>) -> Self {
        Self { primary, secondary }
    }
}

#[async_trait]
impl Authenticator for FallbackAuthenticator {
    async fn authenticate(&self, token: &str) -> Result<Principal, AuthError> {
        match self.primary.authenticate(token).await {
            Err(AuthError::Unavailable(reason)) => {
                tracing::warn!(%reason, "tabula falls back to its second authenticator");
                self.secondary.authenticate(token).await
            }
            other => other,
        }
    }
}

/// The bearer token in a call's `authorization` metadata.
///
/// # Errors
/// [`AuthError::Missing`] when there is none, or it is not `Bearer <token>`.
pub fn bearer(metadata: &MetadataMap) -> Result<&str, AuthError> {
    let value = metadata
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .ok_or(AuthError::Missing)?;
    let (scheme, token) = value.split_once(' ').ok_or(AuthError::Missing)?;
    let token = token.trim();
    if !scheme.eq_ignore_ascii_case("bearer") || token.is_empty() {
        return Err(AuthError::Missing);
    }
    Ok(token)
}

/// What one principal may do.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Scope {
    /// The sections it may register and claim the work of. A section's work covers every
    /// tenant: workers serve all tenants.
    pub sections: BTreeSet<String>,
    /// The tenants whose restrictions it may watch; `None` for every tenant.
    pub tenants: Option<BTreeSet<TenantId>>,
}

impl Scope {
    /// A scope over `sections`, watching every tenant's restrictions.
    pub fn new(sections: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self {
            sections: sections.into_iter().map(Into::into).collect(),
            tenants: None,
        }
    }

    /// The same scope, watching the restrictions of `tenants` only.
    #[must_use]
    pub fn with_tenants(mut self, tenants: impl IntoIterator<Item = TenantId>) -> Self {
        self.tenants = Some(tenants.into_iter().collect());
        self
    }

    /// Whether the scope covers `section`.
    #[must_use]
    pub fn covers(&self, section: &str) -> bool {
        self.sections.contains(section)
    }

    /// Whether the scope may watch `tenant`'s restrictions.
    #[must_use]
    pub fn watches(&self, tenant: &TenantId) -> bool {
        self.tenants.as_ref().is_none_or(|t| t.contains(tenant))
    }
}

/// The scope of every principal the server accepts. A verified principal without an entry is
/// refused: a valid token alone grants nothing.
#[derive(Clone, Debug, Default)]
pub struct Scopes(BTreeMap<Principal, Scope>);

impl Scopes {
    /// The scopes, by principal.
    pub fn new(scopes: impl IntoIterator<Item = (Principal, Scope)>) -> Self {
        Self(scopes.into_iter().collect())
    }

    /// `principal`'s scope, if it has one.
    #[must_use]
    pub fn get(&self, principal: &Principal) -> Option<&Scope> {
        self.0.get(principal)
    }

    /// Checks that no section is in two principals' scopes, since a section has one owner.
    ///
    /// # Errors
    /// The first section in two scopes.
    pub fn validate(&self) -> Result<(), String> {
        let mut seen = BTreeMap::new();
        for (principal, scope) in &self.0 {
            for section in &scope.sections {
                if let Some(other) = seen.insert(section.as_str(), principal) {
                    return Err(format!(
                        "section {section} is in the scope of both {other} and {principal}"
                    ));
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixed(Result<Principal, AuthError>);

    #[async_trait]
    impl Authenticator for Fixed {
        async fn authenticate(&self, _: &str) -> Result<Principal, AuthError> {
            self.0.clone()
        }
    }

    #[tokio::test]
    async fn the_fallback_runs_only_when_the_first_cannot_check() {
        let ok = || Arc::new(Fixed(Ok(Principal::new("b")))) as Arc<dyn Authenticator>;
        let down = Arc::new(Fixed(Err(AuthError::Unavailable("jwks".into()))));
        let refused = Arc::new(Fixed(Err(AuthError::Invalid("exp".into()))));
        let falls_back = FallbackAuthenticator::new(down, ok());
        assert_eq!(falls_back.authenticate("t").await, Ok(Principal::new("b")));
        let stays_refused = FallbackAuthenticator::new(refused, ok());
        assert!(matches!(
            stays_refused.authenticate("t").await,
            Err(AuthError::Invalid(_))
        ));
    }

    #[test]
    fn the_bearer_scheme_is_required() {
        let mut map = MetadataMap::new();
        assert_eq!(bearer(&map), Err(AuthError::Missing));
        map.insert("authorization", "Basic abc".parse().expect("value"));
        assert_eq!(bearer(&map), Err(AuthError::Missing));
        map.insert("authorization", "bearer abc".parse().expect("value"));
        assert_eq!(bearer(&map), Ok("abc"));
    }

    #[test]
    fn a_section_has_one_owner() {
        let scopes = Scopes::new([
            (Principal::new("a"), Scope::new(["orders"])),
            (Principal::new("b"), Scope::new(["orders", "crm"])),
        ]);
        assert!(scopes.validate().is_err());
        let tenant = TenantId::new("acme").expect("tenant");
        let scope = Scope::new(["orders"]).with_tenants([tenant.clone()]);
        assert!(scope.covers("orders") && !scope.covers("crm"));
        assert!(scope.watches(&tenant));
        assert!(!scope.watches(&TenantId::new("other").expect("tenant")));
    }
}
