use core::convert::Infallible;
use core::marker::PhantomData;
use core::time::Duration;
use core::{fmt, mem};

use bytes::Bytes;
use http::response::Parts;
use http::{Method, StatusCode, header};
use sub60_endpoint::{
    AuthScheme,
    Body,
    Decode,
    DecodeError,
    Encode,
    EncodedBody,
    Endpoint,
    PathParams,
    Response,
};

use crate::token::SharedToken;

pub(crate) trait ClientExt {
    fn endpoint<E>(
        &self,
        origin: &str,
        path: E::Head,
        body: E::Body,
    ) -> Request<E>
    where
        E: Endpoint<
                Head: PathParams,
                Body: Body<Repr: Encode<Bytes, Output = EncodedBody<Bytes>>>,
            >,
    {
        self.endpoint_with_encoded_body::<E>(
            origin,
            path,
            E::Body::body_repr().encode(body),
        )
    }

    fn endpoint_with_encoded_body<E: Endpoint<Head: PathParams>>(
        &self,
        origin: &str,
        path: E::Head,
        body: EncodedBody<Bytes>,
    ) -> Request<E>;
}

pub(crate) trait RequestBuilderExt {
    fn authenticate(self, scheme: AuthScheme, token: &SharedToken) -> Self;

    /// Retries transport errors, 5xx and 429 responses. The request body must
    /// be replayable.
    async fn send_with_retries(self) -> reqwest::Result<reqwest::Response>;
}

pub(crate) struct Request<E> {
    builder: reqwest::RequestBuilder,
    endpoint: PhantomData<E>,
}

pub(crate) enum RequestError<E> {
    Http {
        method: Method,
        source: reqwest::Error,
    },
    Decode {
        method: Method,
        url: url::Url,
        source: DecodeError,
    },
    Response {
        method: Method,
        url: url::Url,
        status: StatusCode,
        body: String,
        error: Option<E>,
    },
}

pub(crate) struct ResponseBodySuffix<'a>(pub(crate) &'a str);

impl<E: Endpoint> Request<E> {
    pub(crate) fn authenticate(mut self, token: &SharedToken) -> Self {
        self.builder = self.builder.authenticate(E::AUTH_SCHEME, token);
        self
    }
}

impl<E, T, Err> Request<E>
where
    E: Endpoint<Response = Result<T, Err>>,
    Result<T, Err>: Response<Repr: Decode<Bytes, Head = Parts>>,
{
    pub(crate) async fn send(self) -> Result<T, RequestError<Err>> {
        Self::decode(self.builder.send().await).await
    }

    pub(crate) async fn send_with_retries(
        self,
    ) -> Result<T, RequestError<Err>> {
        Self::decode(self.builder.send_with_retries().await).await
    }

    async fn decode(
        response: reqwest::Result<reqwest::Response>,
    ) -> Result<T, RequestError<Err>> {
        let http_error =
            |source| RequestError::Http { method: E::METHOD, source };
        let mut response = response.map_err(http_error)?;
        let url = response.url().clone();

        let (mut parts, ()) = http::Response::new(()).into_parts();
        parts.status = response.status();
        parts.headers = mem::take(response.headers_mut());
        let body = response.bytes().await.map_err(http_error)?;

        let decoded = E::Response::response_repr()
            .select(&parts)
            .decode(body.clone(), |bytes| async { Ok::<_, Infallible>(bytes) })
            .await;

        let error = match decoded {
            Ok(Ok(value)) => return Ok(value),
            Ok(Err(error)) => Some(error),
            Err(DecodeError::Status(_)) => None,
            Err(source) => {
                return Err(RequestError::Decode {
                    method: E::METHOD,
                    url,
                    source,
                });
            },
        };

        Err(RequestError::Response {
            method: E::METHOD,
            url,
            status: parts.status,
            body: String::from_utf8_lossy(&body).into_owned(),
            error,
        })
    }
}

impl ClientExt for reqwest::Client {
    fn endpoint_with_encoded_body<E: Endpoint<Head: PathParams>>(
        &self,
        origin: &str,
        path: E::Head,
        body: EncodedBody<Bytes>,
    ) -> Request<E> {
        let mut url = origin.to_owned();
        path.write_path(&mut url);

        let mut builder = self.request(E::METHOD, url);
        if let Some(content) = body {
            builder = builder
                .header(header::CONTENT_TYPE, content.media_type)
                .body(content.value);
        }

        Request { builder, endpoint: PhantomData }
    }
}

impl RequestBuilderExt for reqwest::RequestBuilder {
    fn authenticate(self, scheme: AuthScheme, token: &SharedToken) -> Self {
        let token = token.read();

        match scheme {
            AuthScheme::Basic => self.basic_auth("sub60", Some(token.as_str())),
            AuthScheme::Bearer => self.bearer_auth(token.as_str()),
        }
    }

    async fn send_with_retries(self) -> reqwest::Result<reqwest::Response> {
        let mut retry_delays = [1, 2, 4].map(Duration::from_secs).into_iter();
        let mut request = self;

        loop {
            let next_request =
                request.try_clone().expect("the request's body isn't a stream");

            let result = request.send().await;

            let is_transient = match &result {
                Ok(response) => {
                    response.status().is_server_error()
                        || response.status() == StatusCode::TOO_MANY_REQUESTS
                },
                // Every error sending a request is a transport error, except
                // building it.
                Err(err) => !err.is_builder(),
            };

            match retry_delays.next() {
                Some(delay) if is_transient => tokio::time::sleep(delay).await,
                _ => return result,
            }

            request = next_request;
        }
    }
}

impl fmt::Display for ResponseBodySuffix<'_> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            Ok(())
        } else {
            write!(formatter, ": {}", self.0)
        }
    }
}
