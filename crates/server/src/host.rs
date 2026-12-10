//! Hosts calling the request API on a subject's behalf, in server mode.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use async_trait::async_trait;
use http::request::Parts;
use tabula_axum::{Authenticate, Caller, Unauthenticated};
use tabula_core::{Region, SubjectRef, TenantId};

use crate::auth::{Authenticator, Principal};

/// The header naming the subject a host acts for.
pub const SUBJECT_HEADER: &str = "tabula-subject";
/// The header naming the subject's tenant; the default tenant when absent.
pub const TENANT_HEADER: &str = "tabula-tenant";
/// The header naming the subject's region; none when absent.
pub const REGION_HEADER: &str = "tabula-region";

/// Lets trusted host backends call `tabula-axum`'s request API for their subjects.
///
/// A host authenticates with its own JWT, like a remote worker, and names the subject in
/// [`SUBJECT_HEADER`] (with [`TENANT_HEADER`] and [`REGION_HEADER`]). The host is trusted to have
/// authenticated the subject itself: tabula cannot tell one subject from another behind it, so
/// list only backends, never a token a browser holds. A host may be limited to some tenants.
pub struct HostAuthenticate {
    auth: Arc<dyn Authenticator>,
    hosts: BTreeMap<Principal, Option<BTreeSet<TenantId>>>,
}

impl HostAuthenticate {
    /// Hosts verified by `auth`, each with the tenants it may act in (`None` for every tenant).
    pub fn new(
        auth: Arc<dyn Authenticator>,
        hosts: impl IntoIterator<Item = (Principal, Option<BTreeSet<TenantId>>)>,
    ) -> Self {
        Self {
            auth,
            hosts: hosts.into_iter().collect(),
        }
    }
}

fn header<'a>(parts: &'a Parts, name: &str) -> Result<Option<&'a str>, Unauthenticated> {
    parts
        .headers
        .get(name)
        .map(|v| v.to_str().map_err(|_| Unauthenticated))
        .transpose()
}

#[async_trait]
impl Authenticate for HostAuthenticate {
    async fn caller(&self, parts: &Parts) -> Result<Caller, Unauthenticated> {
        let token = header(parts, "authorization")?
            .and_then(|v| v.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token.trim())
            .filter(|t| !t.is_empty())
            .ok_or(Unauthenticated)?;
        let principal = self.auth.authenticate(token).await.map_err(|err| {
            tracing::info!(error = %err, "tabula refused a host token");
            Unauthenticated
        })?;
        let tenants = self.hosts.get(&principal).ok_or_else(|| {
            tracing::warn!(%principal, "tabula refused a caller that is not a host");
            Unauthenticated
        })?;
        let tenant = match header(parts, TENANT_HEADER)? {
            Some(t) => TenantId::new(t).map_err(|_| Unauthenticated)?,
            None => TenantId::default(),
        };
        if tenants.as_ref().is_some_and(|t| !t.contains(&tenant)) {
            tracing::warn!(%principal, tenant = %tenant.as_str(), "tabula refused a host outside its tenants");
            return Err(Unauthenticated);
        }
        let id = header(parts, SUBJECT_HEADER)?.ok_or(Unauthenticated)?;
        let subject = SubjectRef::in_tenant(tenant, id).map_err(|_| Unauthenticated)?;
        let region = header(parts, REGION_HEADER)?
            .map(Region::new)
            .transpose()
            .map_err(|_| Unauthenticated)?;
        Ok({
            let mut v = Caller::new(subject);
            v.region = region;
            v
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::AuthError;

    struct Names;

    #[async_trait]
    impl Authenticator for Names {
        async fn authenticate(&self, token: &str) -> Result<Principal, AuthError> {
            Ok(Principal::new(token))
        }
    }

    fn parts(headers: &[(&str, &str)]) -> Parts {
        let mut request = http::Request::builder();
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        request.body(()).expect("request").into_parts().0
    }

    #[tokio::test]
    async fn a_host_acts_for_the_subject_it_names() {
        let acme = TenantId::new("acme").expect("tenant");
        let auth = HostAuthenticate::new(
            Arc::new(Names),
            [
                (Principal::new("app"), None),
                (
                    Principal::new("acme-app"),
                    Some(BTreeSet::from([acme.clone()])),
                ),
            ],
        );
        let caller = auth
            .caller(&parts(&[
                ("authorization", "Bearer app"),
                (SUBJECT_HEADER, "user-1"),
                (REGION_HEADER, "eu"),
            ]))
            .await
            .expect("a host");
        assert_eq!(caller.subject.id(), "user-1");
        assert_eq!(caller.subject.tenant(), &TenantId::default());
        assert_eq!(
            caller.region.map(|r| r.as_str().to_owned()).as_deref(),
            Some("eu")
        );
        let limited = [("authorization", "Bearer acme-app"), (SUBJECT_HEADER, "u")];
        assert!(
            auth.caller(&parts(&limited)).await.is_err(),
            "the default tenant is not acme"
        );
        let in_acme = [
            ("authorization", "Bearer acme-app"),
            (SUBJECT_HEADER, "u"),
            (TENANT_HEADER, "acme"),
        ];
        assert_eq!(
            auth.caller(&parts(&in_acme))
                .await
                .expect("acme")
                .subject
                .tenant(),
            &acme
        );
        let stranger = [("authorization", "Bearer worker"), (SUBJECT_HEADER, "u")];
        assert!(auth.caller(&parts(&stranger)).await.is_err(), "not a host");
        let nobody = [("authorization", "Bearer app")];
        assert!(auth.caller(&parts(&nobody)).await.is_err(), "no subject");
    }
}
