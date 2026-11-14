//! Fetching the tokens requests to the cache are authenticated with.

use core::time::Duration;
use std::time::{SystemTime, UNIX_EPOCH};

use reqwest::StatusCode;
use sub60_endpoints::Endpoint;
use sub60_endpoints::api::auth_github_actions_token;
use sub60_endpoints::body::{Json, WithMessage};
use sub60_endpoints::response::{
    Decode,
    DecodeError,
    Statuses,
    WithStatus,
    WithStatusOf,
};

use crate::context;
use crate::real_cache::{ResponseBodySuffix, read_response};
use crate::token::{InvalidTokenError, Token};

const API_ORIGIN: &str = "https://api.sub60.dev";

/// How long to wait before each retry of an exchange that failed for a reason
/// that might be transient.
const EXCHANGE_RETRY_DELAYS: [Duration; 3] =
    [Duration::from_secs(1), Duration::from_secs(2), Duration::from_secs(4)];

#[derive(Clone)]
pub(crate) enum RealTokenFetcher {
    /// A token given by the user.
    Token(Token),

    /// The tokens the API gives in exchange for the OIDC tokens of the GitHub
    /// Actions job the daemon runs in.
    GitHubActions(GitHubActions),
}

#[derive(Debug, clap::Args)]
pub(crate) struct RealTokenFetcherArgs {
    /// The token to push store paths with. If unset, the GitHub Actions job's
    /// OIDC tokens are exchanged for the cache's tokens.
    #[arg(long, env = "SUB60_CACHE_TOKEN", hide_env_values = true)]
    token: Option<Token>,
    #[arg(long, env = "ACTIONS_ID_TOKEN_REQUEST_URL")]
    oidc_token_request_url: Option<url::Url>,
    #[arg(
        long,
        env = "ACTIONS_ID_TOKEN_REQUEST_TOKEN",
        hide_env_values = true
    )]
    oidc_token_request_token: Option<String>,
}

#[derive(Clone)]
pub(crate) struct GitHubActions {
    client: reqwest::Client,

    /// The URL the job's OIDC tokens are requested from.
    oidc_token_request_url: url::Url,

    /// The bearer token authenticating requests for the job's OIDC tokens.
    oidc_token_request_token: String,
}

#[derive(Debug, derive_more::Display, cauchy::Error)]
pub(crate) enum NewRealTokenFetcherError {
    #[display("couldn't build HTTP client")]
    BuildHttpClient(#[source] reqwest::Error),
    #[display(
        "no token to push store paths with: set the `token` input, or give \
         the job the `id-token: write` permission"
    )]
    NoToken,
}

#[derive(Debug, derive_more::Display, cauchy::Error)]
pub(crate) enum FetchTokenError {
    #[display("couldn't request the job's OIDC token")]
    RequestOidcToken(#[source] reqwest::Error),
    #[display(
        "unexpected response requesting the job's OIDC token: {status}{body}",
        body = ResponseBodySuffix(body),
    )]
    OidcTokenResponse { status: StatusCode, body: String },
    #[display("couldn't parse the job's OIDC token")]
    ParseOidcToken(#[source] serde_json::Error),
    #[display("couldn't exchange the job's OIDC token for a token")]
    Exchange(#[source] reqwest::Error),
    #[display(
        "unexpected response exchanging the job's OIDC token: {status}{body}",
        body = ResponseBodySuffix(body),
    )]
    ExchangeResponse { status: StatusCode, body: String },
    #[display("the API refused to exchange the job's OIDC token: {_0}")]
    Rejected(auth_github_actions_token::Error),
    #[display("couldn't decode the response exchanging the job's OIDC token")]
    DecodeExchange(#[source] DecodeError),
    #[display("the cache gave an invalid token")]
    InvalidToken(#[source] InvalidTokenError),
}

/// The body of a successful response to a request for a job's OIDC token.
#[derive(serde::Deserialize)]
struct OidcTokenResponseBody {
    value: String,
}

impl RealTokenFetcher {
    pub(crate) fn new(
        args: &RealTokenFetcherArgs,
    ) -> Result<Self, NewRealTokenFetcherError> {
        match args {
            RealTokenFetcherArgs { token: Some(token), .. } => {
                Ok(Self::Token(token.clone()))
            },
            RealTokenFetcherArgs {
                oidc_token_request_url: Some(url),
                oidc_token_request_token: Some(token),
                ..
            } => Ok(Self::GitHubActions(GitHubActions {
                client: reqwest::Client::builder()
                    .build()
                    .map_err(NewRealTokenFetcherError::BuildHttpClient)?,
                oidc_token_request_url: url.clone(),
                oidc_token_request_token: token.clone(),
            })),
            _ => Err(NewRealTokenFetcherError::NoToken),
        }
    }
}

impl context::TokenFetcher for RealTokenFetcher {
    type Error = FetchTokenError;

    async fn fetch(&self) -> Result<(Token, Option<Duration>), Self::Error> {
        match self {
            Self::Token(token) => Ok((token.clone(), None)),
            Self::GitHubActions(github_actions) => github_actions
                .fetch()
                .await
                .map(|(token, expires_in)| (token, Some(expires_in))),
        }
    }
}

impl GitHubActions {
    async fn fetch(&self) -> Result<(Token, Duration), FetchTokenError> {
        let mut retry_delays = EXCHANGE_RETRY_DELAYS.into_iter();

        let response = loop {
            match self.exchange().await {
                Ok(response) => break response,
                Err(err) if err.is_transient() => match retry_delays.next() {
                    Some(delay) => tokio::time::sleep(delay).await,
                    None => return Err(err),
                },
                Err(err) => return Err(err),
            }
        };

        let token =
            response.token.parse().map_err(FetchTokenError::InvalidToken)?;

        let expires_at = Duration::from(response.expires_at);

        Ok((token, expires_at.saturating_sub(unix_ts())))
    }

    /// Requests the job's OIDC token, and exchanges it for one of the cache's.
    async fn exchange(
        &self,
    ) -> Result<auth_github_actions_token::Response, FetchTokenError> {
        let mut oidc_token_url = self.oidc_token_request_url.clone();
        oidc_token_url.query_pairs_mut().append_pair("audience", API_ORIGIN);

        let response = self
            .client
            .get(oidc_token_url)
            .bearer_auth(&self.oidc_token_request_token)
            .send()
            .await
            .map_err(FetchTokenError::RequestOidcToken)?;

        let status = response.status();

        let body =
            response.text().await.map_err(FetchTokenError::RequestOidcToken)?;

        if !status.is_success() {
            return Err(FetchTokenError::OidcTokenResponse { status, body });
        }

        let oidc_token = serde_json::from_str::<OidcTokenResponseBody>(&body)
            .map_err(FetchTokenError::ParseOidcToken)?
            .value;

        let exchange_url = format!(
            "{API_ORIGIN}{}",
            auth_github_actions_token::Endpoint::PATH
        );

        let response = self
            .client
            .post(exchange_url)
            .json(&auth_github_actions_token::Request { token: oidc_token })
            .send()
            .await
            .map_err(FetchTokenError::Exchange)?;

        let (parts, body) =
            read_response(response).await.map_err(FetchTokenError::Exchange)?;

        match Result::<
            <auth_github_actions_token::Endpoint as Endpoint>::Response,
            <auth_github_actions_token::Endpoint as Endpoint>::Error,
        >::decode(&parts, &body)
        {
            Ok(Ok(WithStatus(Json(response)))) => Ok(response),
            Ok(Err(WithStatusOf(Json(WithMessage(error))))) => {
                Err(FetchTokenError::Rejected(error))
            },
            Err(DecodeError::Status(status)) => {
                Err(FetchTokenError::ExchangeResponse {
                    status,
                    body: String::from_utf8_lossy(&body).into_owned(),
                })
            },
            Err(err) => Err(FetchTokenError::DecodeExchange(err)),
        }
    }
}

impl FetchTokenError {
    /// Whether trying again might succeed.
    fn is_transient(&self) -> bool {
        match self {
            Self::RequestOidcToken(_) | Self::Exchange(_) => true,
            Self::OidcTokenResponse { status, .. }
            | Self::ExchangeResponse { status, .. } => {
                status.is_server_error()
                    || *status == StatusCode::TOO_MANY_REQUESTS
            },
            Self::Rejected(error) => error.status().is_server_error(),
            Self::ParseOidcToken(_)
            | Self::DecodeExchange(_)
            | Self::InvalidToken(_) => false,
        }
    }
}

fn unix_ts() -> Duration {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("we're past the UNIX epoch")
}
