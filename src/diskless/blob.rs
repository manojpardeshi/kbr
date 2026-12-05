#[path = "cache.rs"]
mod cache;
use bytes::Bytes;
use futures_util::{StreamExt, TryStreamExt, stream};
use object_store::azure::{MicrosoftAzure, MicrosoftAzureBuilder};
use object_store::path::Path;
use object_store::{ClientOptions, ObjectStore, ObjectStoreExt, PutMode, PutOptions, RetryConfig};
use std::env;
use std::io;
use std::ops::Range;
use std::time::Duration;
use tokio::runtime::{Builder, Runtime};
use url::Url;

const EMULATOR_ACCOUNT: &str = "devstoreaccount1";
// This is Azurite's public development key.
const EMULATOR_KEY: &str =
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==";
const EMULATOR_ENDPOINT: &str = "http://127.0.0.1:10000/devstoreaccount1";
const DEFAULT_CACHE_BYTES: usize = 64 * 1024 * 1024;
const OPERATION_TIMEOUT: Duration = Duration::from_secs(15);

pub struct Blob {
    store: MicrosoftAzure,
    cache: std::sync::Mutex<cache::Cache>,
    read_concurrency: usize,
    runtime: Runtime,
    identity: String,
}

impl Blob {
    pub fn open() -> io::Result<Self> {
        Self::open_with(|name| match env::var(name) {
            Ok(value) => Ok(Some(value)),
            Err(env::VarError::NotPresent) => Ok(None),
            Err(env::VarError::NotUnicode(_)) => Err(invalid(format!("{name} must be UTF-8"))),
        })
    }

    fn open_with(read: impl Fn(&str) -> io::Result<Option<String>>) -> io::Result<Self> {
        let required = |name| {
            read(name)?
                .filter(|value| !value.is_empty())
                .ok_or_else(|| invalid(format!("{name} is required")))
        };
        let cache_bytes = read("KAFKA_BLOB_CACHE_BYTES")?.map_or(Ok(DEFAULT_CACHE_BYTES), |v| {
            v.parse::<usize>()
                .map_err(|_| invalid("KAFKA_BLOB_CACHE_BYTES must be a nonnegative integer"))
        })?;
        let read_concurrency = read("KAFKA_BLOB_READ_CONCURRENCY")?.map_or(Ok(4), |v| {
            v.parse::<usize>()
                .ok()
                .filter(|n| (1..=16).contains(n))
                .ok_or_else(|| invalid("KAFKA_BLOB_READ_CONCURRENCY must be 1..16"))
        })?;
        let emulator = match read("KAFKA_AZURE_USE_EMULATOR")?.as_deref() {
            None | Some("false") => false,
            Some("true") => true,
            _ => return Err(invalid("KAFKA_AZURE_USE_EMULATOR must be true or false")),
        };
        let container = required("KAFKA_AZURE_CONTAINER")?;
        if !(3..=63).contains(&container.len())
            || !container
                .split('-')
                .all(|part| !part.is_empty() && lower_alphanumeric(part))
        {
            return Err(invalid(
                "KAFKA_AZURE_CONTAINER must be a valid Azure container name",
            ));
        }

        let (endpoint, account) = if emulator {
            (
                read("KAFKA_AZURE_ENDPOINT")?.unwrap_or_else(|| EMULATOR_ENDPOINT.to_owned()),
                EMULATOR_ACCOUNT.to_owned(),
            )
        } else {
            (
                required("KAFKA_AZURE_ENDPOINT")?,
                required("KAFKA_AZURE_ACCOUNT")?,
            )
        };
        if !(3..=24).contains(&account.len()) || !lower_alphanumeric(&account) {
            return Err(invalid(
                "KAFKA_AZURE_ACCOUNT must be a valid Azure storage account name",
            ));
        }
        let endpoint = validate_endpoint(&endpoint, emulator)?;

        let client_options = ClientOptions::new()
            .with_allow_http(emulator)
            .with_connect_timeout(Duration::from_secs(5))
            .with_timeout(OPERATION_TIMEOUT);
        let builder = configure_credentials(
            MicrosoftAzureBuilder::new(),
            &read,
            emulator,
            &account,
            &endpoint,
        )?;
        let store = builder
            .with_account(&account)
            .with_container_name(&container)
            .with_endpoint(endpoint.clone())
            .with_client_options(client_options)
            .with_retry(RetryConfig {
                max_retries: 1,
                ..Default::default()
            })
            .build()
            .map_err(|_| invalid("invalid Azure Blob client configuration"))?;
        let runtime = Builder::new_current_thread().enable_all().build()?;
        Ok(Self {
            store,
            cache: std::sync::Mutex::new(cache::Cache::new(cache_bytes)),
            read_concurrency,
            runtime,
            identity: format!("azure:{account}:{endpoint}/{container}"),
        })
    }

    pub fn identity(&self) -> String {
        self.identity.clone()
    }

    pub fn put_new(&self, key: &str, data: &[u8]) -> io::Result<()> {
        self.put_packed(key, Bytes::copy_from_slice(data))
    }

    pub fn put_packed(&self, key: &str, data: Bytes) -> io::Result<()> {
        let path = blob_path(key)?;
        self.runtime.block_on(async {
            let timer = crate::metrics::Operation::BlobPut.start();
            let put = self.store.put_opts(
                &path,
                data.clone().into(),
                PutOptions::from(PutMode::Create),
            );
            tokio::time::timeout(OPERATION_TIMEOUT, put)
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "Azure Blob upload timed out")
                })?
                .map_err(|error| match error {
                    object_store::Error::Precondition { .. } => io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "Azure Blob object already exists",
                    ),
                    error => map_error(error, "Azure Blob upload failed"),
                })?;
            drop(timer);
            self.cache.lock().unwrap().insert(key, 0, data);
            Ok(())
        })
    }

    pub fn get_range(&self, key: &str, start: u64, size: u64) -> io::Result<Vec<u8>> {
        self.range_bytes(key, start, size)
            .map(|bytes| bytes.to_vec())
    }

    pub fn cached_range(&self, key: &str, start: u64, size: u64) -> Option<Bytes> {
        self.cache.lock().unwrap().get(key, start, size)
    }

    pub fn range_bytes(&self, key: &str, start: u64, size: u64) -> io::Result<Bytes> {
        let end = start
            .checked_add(size)
            .ok_or_else(|| invalid("invalid Blob range"))?;
        self.runtime.block_on(self.read_range(key, start..end))
    }

    /// Perform up to the configured number of range reads at once and deliver
    /// each result, with its caller-supplied metadata, in input order.
    pub fn visit_ranges<'a, T>(
        &self,
        ranges: impl Iterator<Item = (&'a str, Range<u64>, T)>,
        mut visit: impl FnMut(T, Bytes) -> io::Result<()>,
    ) -> io::Result<()> {
        self.runtime.block_on(async {
            let reads = stream::iter(ranges.map(|(key, range, metadata)| async move {
                self.read_range(key, range)
                    .await
                    .map(|data| (metadata, data))
            }))
            .buffered(self.read_concurrency);
            futures_util::pin_mut!(reads);
            while let Some((metadata, data)) = reads.try_next().await? {
                visit(metadata, data)?;
            }
            Ok(())
        })
    }

    async fn read_range(&self, key: &str, range: Range<u64>) -> io::Result<Bytes> {
        let start = range.start;
        let size = range
            .end
            .checked_sub(start)
            .ok_or_else(|| invalid("invalid Blob range"))?;
        if let Some(data) = self.cached_range(key, start, size) {
            return Ok(data);
        }
        let path = blob_path(key)?;
        let timer = crate::metrics::Operation::BlobReadRange.start();
        let data = tokio::time::timeout(OPERATION_TIMEOUT, self.store.get_range(&path, range))
            .await
            .map_err(|_| {
                io::Error::new(io::ErrorKind::TimedOut, "Azure Blob range read timed out")
            })?
            .map_err(|error| map_error(error, "Azure Blob range read failed"))?;
        drop(timer);
        if data.len() as u64 != size {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated Blob range",
            ));
        }
        self.cache.lock().unwrap().insert(key, start, data.clone());
        Ok(data)
    }

    // Process the provider's paginated stream without buffering a container listing.
    pub fn visit_prefix(
        &self,
        prefix: &str,
        mut visit: impl FnMut(&str) -> io::Result<()>,
    ) -> io::Result<()> {
        let path = blob_path(prefix)?;
        let mut objects = self.store.list(Some(&path));
        while let Some(item) = self
            .runtime
            .block_on(async { tokio::time::timeout(OPERATION_TIMEOUT, objects.try_next()).await })
            .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Azure Blob listing timed out"))?
            .map_err(|error| map_error(error, "Azure Blob listing failed"))?
        {
            visit(item.location.as_ref())?;
        }
        Ok(())
    }

    pub fn delete(&self, key: &str) -> io::Result<()> {
        self.delete_if_exists(key).map(|_| ())
    }

    pub(crate) fn delete_if_exists(&self, key: &str) -> io::Result<bool> {
        let path = blob_path(key)?;
        self.runtime.block_on(async {
            match tokio::time::timeout(OPERATION_TIMEOUT, self.store.delete(&path)).await {
                Ok(Ok(())) => Ok(true),
                Ok(Err(object_store::Error::NotFound { .. })) => Ok(false),
                Ok(Err(error)) => Err(map_error(error, "Azure Blob deletion failed")),
                Err(_) => Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "Azure Blob deletion timed out",
                )),
            }
        })
    }

    pub fn get(&self, key: &str) -> io::Result<Vec<u8>> {
        let path = blob_path(key)?;
        self.runtime.block_on(async {
            let read = async { self.store.get(&path).await?.bytes().await };
            let data = tokio::time::timeout(OPERATION_TIMEOUT, read)
                .await
                .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "Azure Blob read timed out"))?
                .map_err(|error| map_error(error, "Azure Blob read failed"))?;
            Ok(data.to_vec())
        })
    }
}

fn lower_alphanumeric(value: &str) -> bool {
    value
        .bytes()
        .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
}

fn configure_credentials(
    builder: MicrosoftAzureBuilder,
    read: impl Fn(&str) -> io::Result<Option<String>>,
    emulator: bool,
    account: &str,
    endpoint: &str,
) -> io::Result<MicrosoftAzureBuilder> {
    let mode = read("KAFKA_AZURE_AUTH")?;
    let client_id = read("KAFKA_AZURE_CLIENT_ID")?;
    match mode.as_deref().unwrap_or("access-key") {
        "managed-identity" => {
            if emulator || read("KAFKA_AZURE_ACCESS_KEY")?.is_some() {
                return Err(invalid(
                    "managed identity requires Azure Blob with KAFKA_AZURE_ACCESS_KEY unset",
                ));
            }
            // A storage bearer token is valid beyond one account. Send it only
            // to that account's canonical public-Azure Blob endpoint.
            if endpoint != format!("https://{account}.blob.core.windows.net") {
                return Err(invalid(
                    "managed identity requires the account's https://ACCOUNT.blob.core.windows.net endpoint",
                ));
            }
            // No shared key, SAS or service principal is supplied to the SDK.
            // Its IMDS provider selects the VM identity, optionally by client ID.
            match client_id {
                None => Ok(builder),
                Some(id) => {
                    let id = uuid::Uuid::parse_str(&id)
                        .map_err(|_| invalid("invalid managed identity client ID"))?;
                    Ok(builder.with_client_id(id.to_string()))
                }
            }
        }
        "access-key" => {
            if client_id.is_some() {
                return Err(invalid(
                    "KAFKA_AZURE_CLIENT_ID requires managed-identity authentication",
                ));
            }
            let key = if emulator {
                EMULATOR_KEY.to_owned()
            } else {
                read("KAFKA_AZURE_ACCESS_KEY")?
                    .filter(|key| !key.is_empty())
                    .ok_or_else(|| invalid("KAFKA_AZURE_ACCESS_KEY is required"))?
            };
            Ok(builder.with_access_key(key))
        }
        _ => Err(invalid(
            "KAFKA_AZURE_AUTH must be access-key or managed-identity",
        )),
    }
}

fn validate_endpoint(value: &str, emulator: bool) -> io::Result<String> {
    let invalid_endpoint = || {
        invalid(if emulator {
            "KAFKA_AZURE_ENDPOINT must be an HTTP(S) URL ending in /devstoreaccount1"
        } else {
            "KAFKA_AZURE_ENDPOINT must be an HTTPS Azure Blob service URL"
        })
    };
    let endpoint = Url::parse(value).map_err(|_| invalid_endpoint())?;
    let scheme_allowed = endpoint.scheme() == "https" || (emulator && endpoint.scheme() == "http");
    let expected_path = if emulator { "/devstoreaccount1" } else { "" };
    if !scheme_allowed
        || endpoint.host().is_none()
        || !endpoint.username().is_empty()
        || endpoint.password().is_some()
        || endpoint.query().is_some()
        || endpoint.fragment().is_some()
        || endpoint.path().trim_end_matches('/') != expected_path
        || value.chars().any(char::is_control)
    {
        return Err(invalid_endpoint());
    }
    Ok(endpoint.as_str().trim_end_matches('/').to_owned())
}

fn blob_path(key: &str) -> io::Result<Path> {
    let path = Path::parse(key).map_err(|_| invalid("invalid Azure Blob object key"))?;
    if key.is_empty() || path.as_ref() != key {
        return Err(invalid("invalid Azure Blob object key"));
    }
    Ok(path)
}

fn invalid(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message.into())
}

fn map_error(error: object_store::Error, message: &'static str) -> io::Error {
    // Provider diagnostics can include request and response details. Keep them out of broker logs.
    match error {
        object_store::Error::AlreadyExists { .. } => io::Error::new(
            io::ErrorKind::AlreadyExists,
            "Azure Blob object already exists",
        ),
        object_store::Error::NotFound { .. } => io::Error::new(
            io::ErrorKind::NotFound,
            "Azure Blob object or container was not found",
        ),
        object_store::Error::PermissionDenied { .. }
        | object_store::Error::Unauthenticated { .. } => io::Error::new(
            io::ErrorKind::PermissionDenied,
            "Azure Blob authentication or authorization failed",
        ),
        object_store::Error::Generic { source, .. } => {
            use object_store::client::{HttpError, HttpErrorKind};
            let mut cause: &(dyn std::error::Error + 'static) = &*source;
            let kind = loop {
                if let Some(http) = cause.downcast_ref::<HttpError>() {
                    break match http.kind() {
                        HttpErrorKind::Timeout => io::ErrorKind::TimedOut,
                        HttpErrorKind::Connect
                        | HttpErrorKind::Interrupted
                        | HttpErrorKind::Request => io::ErrorKind::WouldBlock,
                        _ => io::ErrorKind::Other,
                    };
                }
                match cause.source() {
                    Some(inner) => cause = inner,
                    None => break io::ErrorKind::Other,
                }
            };
            io::Error::new(kind, message)
        }
        _ => io::Error::other(message),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upload_transport_failures_preserve_retry_kinds_without_logging_details() {
        use object_store::client::{HttpError, HttpErrorKind};
        for (provider, expected) in [
            (HttpErrorKind::Timeout, io::ErrorKind::TimedOut),
            (HttpErrorKind::Connect, io::ErrorKind::WouldBlock),
            (HttpErrorKind::Decode, io::ErrorKind::Other),
        ] {
            let provider = object_store::Error::Generic {
                store: "Azure",
                source: Box::new(HttpError::new(
                    provider,
                    io::Error::other("private details"),
                )),
            };
            let error = map_error(provider, "upload failed");
            assert_eq!(error.kind(), expected);
            assert_eq!(error.to_string(), "upload failed");
        }
    }

    #[test]
    fn emulator_identity_includes_custom_endpoint_and_container() -> io::Result<()> {
        let blob = Blob::open_with(|name| {
            Ok(match name {
                "KAFKA_AZURE_USE_EMULATOR" => Some("true"),
                "KAFKA_AZURE_ENDPOINT" => Some("http://LOCALHOST:29641/devstoreaccount1/"),
                "KAFKA_AZURE_CONTAINER" => Some("kafka-blobs"),
                _ => None,
            }
            .map(str::to_owned))
        })?;
        assert_eq!(blob.read_concurrency, 4);
        assert_eq!(
            blob.identity(),
            "azure:devstoreaccount1:http://localhost:29641/devstoreaccount1/kafka-blobs"
        );
        Ok(())
    }

    #[test]
    fn invalid_read_concurrency_is_rejected() {
        for value in ["0", "17", "-1", "four"] {
            let result = Blob::open_with(|key| {
                Ok((key == "KAFKA_BLOB_READ_CONCURRENCY").then(|| value.to_owned()))
            });
            assert_eq!(
                result.err().unwrap().to_string(),
                "KAFKA_BLOB_READ_CONCURRENCY must be 1..16"
            );
        }
    }

    #[test]
    fn vm_identity_requests_a_storage_token_without_an_account_key() {
        use object_store::azure::AzureCredential;
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;
        const ID: &str = "351a2b11-1671-47a6-a551-80d69ab91f3e";
        let imds = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://{}/metadata/identity/oauth2/token",
            imds.local_addr().unwrap()
        );
        let server = std::thread::spawn(move || {
            for user_assigned in [false, true] {
                let (mut client, _) = imds.accept().unwrap();
                let mut lines = BufReader::new(&client).lines().map(Result::unwrap);
                let first = lines.next().unwrap();
                let target = first.split_whitespace().nth(1).unwrap();
                let uri = Url::parse(&format!("http://localhost{target}")).unwrap();
                let params: std::collections::HashMap<_, _> = uri.query_pairs().collect();
                assert_eq!(
                    params["resource"].trim_end_matches('/'),
                    "https://storage.azure.com"
                );
                assert_eq!(
                    params.get("client_id").map(|s| s.as_ref()),
                    user_assigned.then_some(ID)
                );
                assert!(
                    lines
                        .take_while(|s| !s.is_empty())
                        .any(|s| s.eq_ignore_ascii_case("metadata: true"))
                );
                let body = r#"{"access_token":"fixture-token","expires_on":"4102444800"}"#;
                write!(
                    client,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        for user_assigned in [false, true] {
            let config = |key: &str| {
                Ok(match key {
                    "KAFKA_AZURE_AUTH" => Some("managed-identity".to_owned()),
                    "KAFKA_AZURE_CLIENT_ID" if user_assigned => Some(ID.to_owned()),
                    _ => None,
                })
            };
            let builder = MicrosoftAzureBuilder::new().with_msi_endpoint(&url);
            let store = configure_credentials(
                builder,
                config,
                false,
                "example",
                "https://example.blob.core.windows.net",
            )
            .unwrap()
            .with_account("example")
            .with_container_name("test")
            .build()
            .unwrap();
            let runtime = Builder::new_current_thread().enable_all().build().unwrap();
            let token = runtime
                .block_on(store.credentials().get_credential())
                .unwrap();
            assert!(
                matches!(token.as_ref(), AzureCredential::BearerToken(t) if t == "fixture-token")
            );
        }
        server.join().unwrap();
    }

    #[test]
    fn managed_identity_requires_its_account_endpoint_and_excludes_shared_keys() {
        for (emulator, shared_key, endpoint) in [
            (true, false, "https://example.blob.core.windows.net"),
            (false, true, "https://example.blob.core.windows.net"),
            (false, false, "https://different.blob.core.windows.net"),
        ] {
            let read = |key: &str| {
                Ok(match key {
                    "KAFKA_AZURE_AUTH" => Some("managed-identity".to_owned()),
                    "KAFKA_AZURE_ACCESS_KEY" if shared_key => Some("fixture".to_owned()),
                    _ => None,
                })
            };
            assert!(
                configure_credentials(
                    MicrosoftAzureBuilder::new(),
                    read,
                    emulator,
                    "example",
                    endpoint
                )
                .is_err()
            );
        }
    }

    #[test]
    fn production_rejects_plain_http_and_endpoint_credentials() {
        for endpoint in [
            "http://account.blob.core.windows.net",
            "https://account.blob.core.windows.net/?sig=secret-value",
            "https://user:secret-value@account.blob.core.windows.net",
        ] {
            let error = validate_endpoint(endpoint, false).unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            assert!(!error.to_string().contains("secret-value"));
        }
    }

    #[test]
    #[ignore = "requires a precreated Azure Blob container configured via KAFKA_AZURE_*"]
    fn provider_preserves_existing_blob_on_conflict() -> io::Result<()> {
        let blob = Blob::open()?;
        let key = format!("provider-test/{}", uuid::Uuid::new_v4());
        assert_eq!(blob.get(&key).unwrap_err().kind(), io::ErrorKind::NotFound);
        blob.put_new(&key, b"first")?;
        assert_eq!(
            blob.put_new(&key, b"second").unwrap_err().kind(),
            io::ErrorKind::AlreadyExists,
        );
        assert_eq!(blob.get(&key)?, b"first");
        let path = blob_path(&key)?;
        blob.runtime.block_on(async {
            blob.store
                .delete(&path)
                .await
                .map_err(|error| map_error(error, "Azure Blob test cleanup failed"))
        })
    }
}

#[cfg(test)]
#[path = "range_read_tests.rs"]
mod range_read_tests;
