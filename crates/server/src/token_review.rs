//! ServiceAccount tokens checked by the Kubernetes API server (`TokenReview`), the fallback when
//! the issuer's keys cannot be fetched.

use std::path::PathBuf;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

use crate::auth::{AuthError, Authenticator, Principal};
use crate::jwks::{https_client, read_token_file};

/// The in-cluster defaults: the API server's service address and the mounted ServiceAccount.
pub const IN_CLUSTER_API: &str = "https://kubernetes.default.svc";
/// The mounted ServiceAccount's token.
pub const IN_CLUSTER_TOKEN: &str = "/var/run/secrets/kubernetes.io/serviceaccount/token";
/// The mounted cluster CA.
pub const IN_CLUSTER_CA: &str = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt";

/// Asks the API server whether a token is valid for the audience.
///
/// The server's own ServiceAccount needs `create` on `tokenreviews.authentication.k8s.io`,
/// which the `system:auth-delegator` ClusterRole grants. Each call is a request to the API
/// server, so this is the fallback, not the default.
pub struct TokenReviewAuthenticator {
    client: reqwest::Client,
    url: String,
    own_token: PathBuf,
    audience: String,
}

impl TokenReviewAuthenticator {
    /// Reviews tokens for `audience` at the API server `api`, authenticating with the token in
    /// `own_token` and trusting `ca_file`.
    ///
    /// # Errors
    /// A message when the CA file cannot be read or the client cannot be built.
    pub fn new(
        api: &str,
        own_token: PathBuf,
        ca_file: Option<&std::path::Path>,
        audience: impl Into<String>,
        timeout: Duration,
    ) -> Result<Self, String> {
        Ok(Self {
            client: https_client(ca_file, timeout)?,
            url: format!(
                "{}/apis/authentication.k8s.io/v1/tokenreviews",
                api.trim_end_matches('/')
            ),
            own_token,
            audience: audience.into(),
        })
    }

    /// Reviews tokens in the pod's own cluster.
    ///
    /// # Errors
    /// As [`TokenReviewAuthenticator::new`].
    pub fn in_cluster(audience: impl Into<String>, timeout: Duration) -> Result<Self, String> {
        Self::new(
            IN_CLUSTER_API,
            PathBuf::from(IN_CLUSTER_TOKEN),
            Some(std::path::Path::new(IN_CLUSTER_CA)),
            audience,
            timeout,
        )
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Review<'a> {
    api_version: &'static str,
    kind: &'static str,
    spec: ReviewSpec<'a>,
}

#[derive(Serialize)]
struct ReviewSpec<'a> {
    token: &'a str,
    audiences: [&'a str; 1],
}

#[derive(Deserialize)]
struct ReviewResponse {
    status: Option<ReviewStatus>,
}

#[derive(Deserialize)]
struct ReviewStatus {
    #[serde(default)]
    authenticated: bool,
    user: Option<ReviewUser>,
    #[serde(default)]
    audiences: Vec<String>,
}

#[derive(Deserialize)]
struct ReviewUser {
    username: String,
}

/// What a review answer proves, as [`Authenticator::authenticate`] returns it.
fn judge(response: ReviewResponse, audience: &str) -> Result<Principal, AuthError> {
    let status = response
        .status
        .ok_or_else(|| AuthError::Unavailable("the review has no status".to_owned()))?;
    if !status.authenticated {
        return Err(AuthError::Invalid("the API server refused it".to_owned()));
    }
    // An API server that does not support audiences echoes none; one that does lists ours.
    if !status.audiences.is_empty() && !status.audiences.iter().any(|a| a == audience) {
        return Err(AuthError::Invalid("not for this audience".to_owned()));
    }
    match status.user {
        Some(user) if !user.username.is_empty() => Ok(Principal::new(user.username)),
        _ => Err(AuthError::Invalid("the review names no user".to_owned())),
    }
}

#[async_trait]
impl Authenticator for TokenReviewAuthenticator {
    async fn authenticate(&self, token: &str) -> Result<Principal, AuthError> {
        let review = Review {
            api_version: "authentication.k8s.io/v1",
            kind: "TokenReview",
            spec: ReviewSpec {
                token,
                audiences: [&self.audience],
            },
        };
        let response = self
            .client
            .post(&self.url)
            .bearer_auth(read_token_file(&self.own_token).await?)
            .json(&review)
            .send()
            .await
            .map_err(|e| AuthError::Unavailable(format!("token review: {e}")))?;
        let status = response.status();
        if !status.is_success() {
            return Err(AuthError::Unavailable(format!("token review: {status}")));
        }
        let body: ReviewResponse = response
            .json()
            .await
            .map_err(|e| AuthError::Unavailable(format!("token review: {e}")))?;
        judge(body, &self.audience)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn answer(json: &str) -> ReviewResponse {
        serde_json::from_str(json).expect("a review answer")
    }

    #[test]
    fn a_review_proves_the_user_for_the_audience() {
        let ok = answer(
            r#"{"status":{"authenticated":true,"audiences":["tabula"],
                "user":{"username":"system:serviceaccount:billing:worker"}}}"#,
        );
        assert_eq!(
            judge(ok, "tabula"),
            Ok(Principal::new("system:serviceaccount:billing:worker"))
        );
        let other = answer(
            r#"{"status":{"authenticated":true,"audiences":["api"],"user":{"username":"u"}}}"#,
        );
        assert!(matches!(judge(other, "tabula"), Err(AuthError::Invalid(_))));
        let refused = answer(r#"{"status":{"authenticated":false}}"#);
        assert!(matches!(
            judge(refused, "tabula"),
            Err(AuthError::Invalid(_))
        ));
        assert!(matches!(
            judge(answer("{}"), "tabula"),
            Err(AuthError::Unavailable(_))
        ));
    }
}
