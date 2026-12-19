use core::num::{NonZeroU16, NonZeroU64};
use core::pin::pin;
use core::str::FromStr;
use core::time::Duration;
use std::collections::VecDeque;
use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::{Bytes, BytesMut};
use futures::AsyncRead;
use http::{Method, StatusCode, header};
use nix_types::{NarFileName, NarInfo, NarInfoFileName, StoreHash};
use smallvec::SmallVec;
use sub60_endpoint::{Content, DecodeError};
use sub60_endpoints_cache::nar_get::NarBody;
use sub60_endpoints_cache::{
    CachePath,
    missing_narinfos,
    nar_multiparts,
    nar_multiparts_complete,
    nar_multiparts_parts,
    nar_put,
    narinfo_put,
};
use sub60_types::{AccountName, CacheName, Etag};

use crate::async_read_ext::AsyncReadExt;
use crate::client::{
    ClientExt,
    RequestBuilderExt,
    RequestError,
    ResponseBodySuffix,
};
use crate::context;
use crate::protocol::StoreDir;
use crate::run::{CACHE_ORIGIN, RunArgs};
use crate::token::SharedToken;

#[derive(Clone)]
pub(crate) struct RealCache {
    origin: String,
    path: CachePath,
    client: reqwest::Client,
}

#[derive(Debug, clap::Args)]
pub(crate) struct RealCacheRunArgs {
    #[arg(long)]
    pub(crate) account: AccountName,
    #[arg(long)]
    pub(crate) cache: CacheName,
}

#[derive(Debug, derive_more::Display, cauchy::Error)]
pub(crate) enum RealCacheConnectError {
    #[display("couldn't build HTTP client")]
    BuildHttpClient(#[source] reqwest::Error),
}

#[derive(Debug, derive_more::Display, cauchy::Error)]
pub(crate) enum CacheRequestError {
    #[display("couldn't parse Etag")]
    ParseEtag(#[source] QuotedFromStrError<<Etag as FromStr>::Err>),
    #[display("invalid {header} header from {method} {url}")]
    InvalidResponseHeader {
        method: Method,
        url: url::Url,
        header: header::HeaderName,
        #[source]
        source: header::ToStrError,
    },
    #[display("cache didn't return an upload URL for part {_0}")]
    MissingPartUrl(NonZeroU16),
    #[display("missing {header} header from {method} {url}")]
    MissingResponseHeader {
        method: Method,
        url: url::Url,
        header: header::HeaderName,
    },
    #[display("couldn't decode the response from {method} {url}")]
    DecodeResponse {
        method: Method,
        url: url::Url,
        #[source]
        source: DecodeError,
    },
    #[display("couldn't read NAR bytes")]
    ReadNar(#[source] io::Error),
    #[display("HTTP {method} request failed")]
    HttpRequest {
        method: Method,
        #[source]
        source: reqwest::Error,
    },
    #[display("NAR upload has too many multipart parts")]
    TooManyNarParts,
    #[display(
        "unexpected response from {method} {url}: {status}{body}",
        body = ResponseBodySuffix(body),
    )]
    UnexpectedResponse {
        method: Method,
        status: StatusCode,
        url: url::Url,
        body: String,
    },
}

#[derive(Debug, derive_more::Display, cauchy::Error)]
pub(crate) enum QuotedFromStrError<T> {
    #[display("value must be wrapped in double quotes")]
    MissingQuotes,
    #[display("invalid quoted value")]
    Inner(#[source] T),
}

struct Quoted<T>(T);

impl RealCache {
    pub(crate) fn new(args: &RunArgs) -> Result<Self, RealCacheConnectError> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .read_timeout(Duration::from_mins(2))
            .build()
            .map_err(RealCacheConnectError::BuildHttpClient)?;

        Ok(Self {
            origin: CACHE_ORIGIN.to_owned(),
            path: args.cache_path(),
            client,
        })
    }

    async fn upload_nar_part(
        &self,
        url: url::Url,
        part_bytes: Bytes,
    ) -> Result<Etag, CacheRequestError> {
        let response = self
            .client
            .put(url.clone())
            .body(part_bytes)
            .send_with_retries()
            .await
            .map_err(|source| CacheRequestError::HttpRequest {
                method: Method::PUT,
                source,
            })?;

        if !response.status().is_success() {
            return Err(CacheRequestError::unexpected_s3_response(
                response,
                Method::PUT,
                url,
            )
            .await);
        }

        let etag = response.headers().get(header::ETAG).ok_or_else(|| {
            CacheRequestError::MissingResponseHeader {
                method: Method::PUT,
                url: url.clone(),
                header: header::ETAG,
            }
        })?;

        etag.to_str()
            .map_err(|source| CacheRequestError::InvalidResponseHeader {
                method: Method::PUT,
                url: url.clone(),
                header: header::ETAG,
                source,
            })?
            .parse::<Quoted<Etag>>()
            .map(|Quoted(etag)| etag)
            .map_err(CacheRequestError::ParseEtag)
    }

    async fn upload_nar_parts(
        &self,
        token: &SharedToken,
        nar_size: NonZeroU64,
        upload: &nar_multiparts::Response,
        nar_bytes: impl AsyncRead + Send + 'static,
    ) -> Result<SmallVec<[Etag; 8]>, CacheRequestError> {
        let part_size = upload.part_size.get() as usize;

        // The cache only gives out URLs for the parts the NAR's size has.
        let num_parts = u16::try_from(
            nar_size.get().div_ceil(upload.part_size.get().into()),
        )
        .map_err(|_| CacheRequestError::TooManyNarParts)?;

        let mut part_urls =
            upload.parts_urls.iter().cloned().collect::<VecDeque<_>>();

        let mut urls_expiration_ts = upload.expiration_ts;

        let mut nar_bytes = pin!(nar_bytes);
        let mut etags = SmallVec::new();
        let mut part_bytes_buf = BytesMut::zeroed(part_size);

        for part_number in (1..=num_parts).filter_map(NonZeroU16::new) {
            let now = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .expect("we're past the UNIX epoch");

            // Discard the current upload URLs if they're past their expiration
            // timestamp, with some safety buffer to account for clock skew and
            // network delay.
            if now + Duration::from_secs(10) >= urls_expiration_ts.into() {
                part_urls.clear();
            }

            if part_urls.is_empty() {
                let part_numbers = (part_number.get()..=num_parts)
                    .take(4)
                    .filter_map(NonZeroU16::new)
                    .collect();

                let path = nar_multiparts_parts::Path {
                    cache: self.path.clone(),
                    upload_id: upload.upload_id.clone(),
                };
                let body = nar_multiparts_parts::Request { part_numbers };

                let parts = self
                    .client
                    .endpoint::<nar_multiparts_parts::Endpoint>(
                        &self.origin,
                        path,
                        body,
                    )
                    .authenticate(token)
                    .send_with_retries()
                    .await?;

                part_urls.extend(parts.urls);
                urls_expiration_ts = parts.expiration_ts;
            }

            let part_url = part_urls
                .pop_front()
                .ok_or(CacheRequestError::MissingPartUrl(part_number))?;

            let num_read = nar_bytes
                .as_mut()
                .try_fill(&mut part_bytes_buf[..])
                .await
                .map_err(CacheRequestError::ReadNar)?;

            part_bytes_buf.truncate(num_read);

            let part_bytes = part_bytes_buf.freeze();

            let etag =
                self.upload_nar_part(part_url, part_bytes.clone()).await?;

            etags.push(etag);

            part_bytes_buf = part_bytes
                .try_into_mut()
                .unwrap_or_else(|_| BytesMut::zeroed(part_size));
        }

        Ok(etags)
    }
}

impl CacheRequestError {
    async fn unexpected_response(
        response: reqwest::Response,
        method: Method,
        url: url::Url,
    ) -> Self {
        CacheRequestError::UnexpectedResponse {
            method,
            status: response.status(),
            url,
            body: response.text().await.unwrap_or_else(|err| {
                format!("<couldn't read response body: {err}>")
            }),
        }
    }

    /// Like [`Self::unexpected_response()`], for a response from the bucket's
    /// S3 API, whose errors are XML documents of which only the message is
    /// kept.
    async fn unexpected_s3_response(
        response: reqwest::Response,
        method: Method,
        url: url::Url,
    ) -> Self {
        let mut error = Self::unexpected_response(response, method, url).await;

        if let Self::UnexpectedResponse { body, .. } = &mut error
            && let Some(message) = s3_error_message(body)
        {
            *body = message.to_owned();
        }

        error
    }
}

/// Returns the message of the given S3 error document, if it has one.
fn s3_error_message(xml: &str) -> Option<&str> {
    let start = xml.find("<Message>")? + "<Message>".len();
    let len = xml[start..].find("</Message>")?;
    Some(&xml[start..start + len])
}

impl context::Cache for RealCache {
    // The size of the cache's multipart parts.
    const MAX_SINGLE_PART_NAR_SIZE: u64 = 16 * 1024 * 1024;

    type Error = CacheRequestError;

    async fn missing_narinfos(
        &self,
        token: &SharedToken,
        store_hashes: &[StoreHash],
    ) -> Result<Vec<StoreHash>, Self::Error> {
        let mut missing = Vec::new();

        for chunk in store_hashes.chunks(missing_narinfos::MAX_STORE_HASHES) {
            let path = missing_narinfos::Path { cache: self.path.clone() };
            let body = missing_narinfos::Request(
                missing_narinfos::StoreHashes(chunk.to_vec()),
            );

            let missing_narinfos::Response(hashes) = self
                .client
                .endpoint::<missing_narinfos::Endpoint>(
                    &self.origin,
                    path,
                    body,
                )
                .authenticate(token)
                .send_with_retries()
                .await?;

            missing.extend(hashes.0);
        }

        Ok(missing)
    }

    async fn upload_nar_multipart(
        &self,
        token: &SharedToken,
        nar_size: NonZeroU64,
        nar_bytes: impl AsyncRead + Send + 'static,
    ) -> Result<nar_multiparts_complete::Response, Self::Error> {
        let path = nar_multiparts::Path { cache: self.path.clone() };
        let body = nar_multiparts::Request { file_size: nar_size };

        let upload = self
            .client
            .endpoint::<nar_multiparts::Endpoint>(&self.origin, path, body)
            .authenticate(token)
            .send_with_retries()
            .await?;

        let etags =
            self.upload_nar_parts(token, nar_size, &upload, nar_bytes).await?;

        let path = nar_multiparts_complete::Path {
            cache: self.path.clone(),
            upload_id: upload.upload_id,
        };
        let body = nar_multiparts_complete::Request { etags };

        self.client
            .endpoint::<nar_multiparts_complete::Endpoint>(
                &self.origin,
                path,
                body,
            )
            .authenticate(token)
            .send_with_retries()
            .await
            .map_err(Into::into)
    }

    async fn upload_nar_single_part(
        &self,
        token: &SharedToken,
        nar_file_name: NarFileName,
        nar_bytes: Vec<u8>,
    ) -> Result<u64, Self::Error> {
        let nar_size = nar_bytes.len() as u64;
        let path = nar_put::Path { cache: self.path.clone(), nar_file_name };
        let body = NarBody(Bytes::from(nar_bytes));

        let response = self
            .client
            .endpoint::<nar_put::Endpoint<Bytes>>(&self.origin, path, body)
            .authenticate(token)
            .send_with_retries()
            .await?;

        Ok(match response {
            nar_put::Response::Created => nar_size,
            nar_put::Response::AlreadyExists => 0,
        })
    }

    async fn upload_narinfo(
        &self,
        token: &SharedToken,
        narinfo_filename: NarInfoFileName,
        narinfo: NarInfo<(), StoreDir>,
    ) -> Result<u64, Self::Error> {
        let path = narinfo_put::Path {
            cache: self.path.clone(),
            narinfo_file_name: narinfo_filename,
        };

        // We serialize the NARInfo here because NarInfoBody assumes /nix/store
        // and we need to preserve the actual store path.
        let body = narinfo.with_url("").to_string();
        let size = body.len() as u64;
        let body = Content {
            media_type: "text/x-nix-narinfo",
            value: Bytes::from(body),
        };
        let response = self
            .client
            .endpoint_with_encoded_body::<narinfo_put::Endpoint>(
                &self.origin,
                path,
                Some(body),
            )
            .authenticate(token)
            .send_with_retries()
            .await?;

        Ok(match response {
            narinfo_put::Response::Created => size,
            narinfo_put::Response::AlreadyExists => 0,
        })
    }
}

impl From<RequestError<StatusCode>> for CacheRequestError {
    fn from(error: RequestError<StatusCode>) -> Self {
        match error {
            RequestError::Http { method, source } => {
                Self::HttpRequest { method, source }
            },
            RequestError::Decode { method, url, source } => {
                Self::DecodeResponse { method, url, source }
            },
            RequestError::Response { method, url, status, body, .. } => {
                Self::UnexpectedResponse { method, url, status, body }
            },
        }
    }
}

impl<T: FromStr> FromStr for Quoted<T> {
    type Err = QuotedFromStrError<T::Err>;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        s.strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .ok_or(QuotedFromStrError::MissingQuotes)?
            .parse()
            .map(Self)
            .map_err(QuotedFromStrError::Inner)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{self, AtomicUsize};

    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::TcpListener;

    use super::*;
    use crate::context::Cache as _;
    use crate::tokio::Tokio;

    /// The response a test server gives to a connection, or `None` to close it
    /// without responding.
    type TestResponse = Option<(&'static str, &'static str)>;

    /// Starts a server that gives the given responses, one per connection and
    /// in order, and returns the cache it serves, and the number of
    /// connections it accepted.
    async fn serve(
        responses: Vec<TestResponse>,
    ) -> (RealCache, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let num_connections = Arc::new(AtomicUsize::new(0));

        let num_accepted = num_connections.clone();
        tokio::spawn(async move {
            for response in responses {
                let (mut socket, _) = listener.accept().await.unwrap();
                num_accepted.fetch_add(1, atomic::Ordering::Relaxed);
                let mut request = [0; 4096];
                let _ = socket.read(&mut request).await;
                if let Some((status, body)) = response {
                    let response = format!(
                        "HTTP/1.1 {status}\r\nContent-Type: text/plain; \
                         charset=utf-8\r\nContent-Length: {}\r\nConnection: \
                         close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                }
                let _ = socket.shutdown().await;
            }
        });

        let cache = RealCache {
            origin: format!("http://{addr}"),
            path: CachePath {
                account: "namespace".parse().unwrap(),
                cache: "cache".parse().unwrap(),
            },
            client: reqwest::Client::new(),
        };

        (cache, num_connections)
    }

    fn token() -> SharedToken {
        SharedToken::new("token".parse().unwrap())
    }

    fn store_hash() -> StoreHash {
        "00000000000000000000000000000000".parse().unwrap()
    }

    #[test]
    fn dropped_connections_are_retried() {
        Tokio::new().block_on(async {
            let (cache, num_connections) = serve(vec![
                None,
                Some(("200 OK", "00000000000000000000000000000000\n")),
            ])
            .await;

            let missing = cache
                .missing_narinfos(&token(), &[store_hash()])
                .await
                .unwrap();

            assert_eq!(missing, [store_hash()]);
            assert_eq!(num_connections.load(atomic::Ordering::Relaxed), 2);
        });
    }

    #[test]
    fn server_errors_are_retried() {
        Tokio::new().block_on(async {
            let (cache, num_connections) = serve(vec![
                Some(("503 Service Unavailable", "")),
                Some(("200 OK", "")),
            ])
            .await;

            let missing = cache
                .missing_narinfos(&token(), &[store_hash()])
                .await
                .unwrap();

            assert!(missing.is_empty());
            assert_eq!(num_connections.load(atomic::Ordering::Relaxed), 2);
        });
    }

    #[test]
    fn client_errors_are_not_retried() {
        Tokio::new().block_on(async {
            let (cache, num_connections) = serve(vec![
                Some(("400 Bad Request", "invalid hash")),
                Some(("200 OK", "")),
            ])
            .await;

            let result =
                cache.missing_narinfos(&token(), &[store_hash()]).await;

            assert!(matches!(
                result,
                Err(CacheRequestError::UnexpectedResponse {
                    status: StatusCode::BAD_REQUEST,
                    body,
                    ..
                }) if body == "invalid hash"
            ));
            assert_eq!(num_connections.load(atomic::Ordering::Relaxed), 1);
        });
    }

    #[test]
    fn s3_error_message_is_extracted() {
        let xml = "<?xml version=\"1.0\" \
                   encoding=\"UTF-8\"?><Error><Code>InternalError</\
                   Code><Message>We encountered an internal error. Please try \
                   again.</Message></Error>";

        assert_eq!(
            s3_error_message(xml),
            Some("We encountered an internal error. Please try again.")
        );

        assert_eq!(s3_error_message("not an S3 error"), None);
    }
}
