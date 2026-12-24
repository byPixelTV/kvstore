#![doc = include_str!("../README.md")]

use std::time::Duration;

use serde::{Serialize, de::DeserializeOwned};
use tonic::metadata::{Ascii, MetadataValue};
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response};

pub use tonic::transport::{Certificate, ClientTlsConfig, Identity};
pub use tonic::{Code, Status, Streaming};

mod proto {
    tonic::include_proto!("kvstore.v1");
}

use proto::kv_store_client::KvStoreClient as RpcClient;
pub use proto::{
    BatchWriteOperation, BatchWriteResult, DeleteResponse, GetResponse, HeadResponse,
    ReadConsistency, ScanResponse, SetResponse, TransactionCheck, TransactionRequest,
    TransactionResponse, WatchResponse, scan_response, transaction_check,
};
use proto::{
    BatchWriteRequest, DeleteRequest, GetRequest, HeadRequest, ScanRequest, SetRequest,
    WatchRequest,
};

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("KVStore endpoint must be an https:// or http:// URL with a host and no path or query")]
    InvalidEndpoint,
    #[error("KVStore TLS settings require an https:// endpoint")]
    TlsWithPlaintext,
    #[error("invalid KVStore API key for an authorization header")]
    InvalidApiKey,
    #[error("KVStore transport error: {0}")]
    Transport(#[from] tonic::transport::Error),
    #[error(transparent)]
    Rpc(#[from] Status),
    #[error("invalid KVStore JSON: {0}")]
    Json(#[from] serde_json::Error),
}

pub struct ClientOptions {
    /// Bearer API key. An empty value is treated as absent.
    pub api_key: Option<String>,
    /// Custom trust roots or a client identity for HTTPS.
    /// The default uses the public WebPKI roots.
    pub tls: Option<ClientTlsConfig>,
    /// Timeout for establishing the connection.
    pub connect_timeout: Duration,
    /// Deadline sent with unary RPCs. Scan and Watch streams have no deadline.
    pub request_timeout: Duration,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            api_key: None,
            tls: None,
            connect_timeout: Duration::from_secs(5),
            request_timeout: Duration::from_secs(5),
        }
    }
}

/// A resume position scoped to one endpoint and watch filter.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Cursor {
    /// A standalone or single-Raft revision.
    Revision(u64),
    /// An opaque sharded cursor.
    Vector(String),
}

impl Cursor {
    pub fn from_head(head: &HeadResponse) -> Self {
        Self::from_position(&head.cursor, head.revision)
    }

    /// Extract the position from a scan checkpoint. Use it after the scan completes.
    pub fn from_scan(frame: &ScanResponse) -> Option<Self> {
        frame
            .checkpoint
            .then(|| Self::from_position(&frame.cursor, frame.snapshot_revision))
    }

    /// Extract the position from a data event or checkpoint.
    pub fn from_change(change: &WatchResponse) -> Self {
        Self::from_position(&change.cursor, change.revision)
    }

    fn from_position(vector: &str, revision: u64) -> Self {
        if vector.is_empty() {
            Self::Revision(revision)
        } else {
            Self::Vector(vector.to_owned())
        }
    }
}

/// Reports whether replay requires a fresh namespace scan.
pub fn needs_rescan(status: &Status) -> bool {
    matches!(status.code(), Code::OutOfRange | Code::FailedPrecondition)
}

/// An async KVStore client. Clones share a connection.
#[derive(Clone)]
pub struct Client {
    rpc: RpcClient<Channel>,
    authorization: Option<MetadataValue<Ascii>>,
    request_timeout: Duration,
}

impl Client {
    /// Connect to a standalone server, a single Raft group, or a sharded router.
    pub async fn connect(target: &str, options: ClientOptions) -> Result<Self, Error> {
        let endpoint =
            Endpoint::from_shared(target.to_owned()).map_err(|_| Error::InvalidEndpoint)?;
        let uri = endpoint.uri();
        if uri
            .authority()
            .is_none_or(|authority| authority.host().is_empty() || authority.as_str().contains('@'))
            || !matches!(uri.path(), "" | "/")
            || uri.query().is_some()
        {
            return Err(Error::InvalidEndpoint);
        }

        let endpoint = match uri.scheme_str() {
            Some("https") => endpoint.tls_config(
                options
                    .tls
                    .unwrap_or_else(|| ClientTlsConfig::new().with_webpki_roots())
                    .timeout(options.connect_timeout),
            )?,
            Some("http") if options.tls.is_none() => endpoint,
            Some("http") => return Err(Error::TlsWithPlaintext),
            _ => return Err(Error::InvalidEndpoint),
        };

        let authorization = options
            .api_key
            .filter(|key| !key.is_empty())
            .map(|key| {
                let mut value: MetadataValue<Ascii> = format!("Bearer {key}")
                    .parse()
                    .map_err(|_| Error::InvalidApiKey)?;
                value.set_sensitive(true);
                Ok::<_, Error>(value)
            })
            .transpose()?;
        let channel = endpoint
            .connect_timeout(options.connect_timeout)
            .connect()
            .await?;
        Ok(Self {
            rpc: RpcClient::new(channel),
            authorization,
            request_timeout: options.request_timeout,
        })
    }

    /// Read the current value with strong consistency.
    pub async fn get(&self, namespace: &str, key: &str) -> Result<GetResponse, Status> {
        self.read(namespace, key, ReadConsistency::Strong).await
    }

    pub async fn read(
        &self,
        namespace: &str,
        key: &str,
        consistency: ReadConsistency,
    ) -> Result<GetResponse, Status> {
        let request = self.unary(GetRequest {
            namespace: namespace.into(),
            key: key.into(),
            consistency: consistency.into(),
        });
        self.rpc
            .clone()
            .get(request)
            .await
            .map(Response::into_inner)
    }

    /// Write a value. Expiration is an absolute Unix timestamp in milliseconds.
    /// Pass zero to store a persistent value.
    pub async fn set(
        &self,
        namespace: &str,
        key: &str,
        value: impl Into<Vec<u8>>,
        expires_at_unix_ms: i64,
    ) -> Result<SetResponse, Status> {
        let request = self.unary(SetRequest {
            namespace: namespace.into(),
            key: key.into(),
            value: value.into(),
            expires_at_unix_ms,
        });
        self.rpc
            .clone()
            .set(request)
            .await
            .map(Response::into_inner)
    }

    pub async fn delete(&self, namespace: &str, key: &str) -> Result<DeleteResponse, Status> {
        let request = self.unary(DeleteRequest {
            namespace: namespace.into(),
            key: key.into(),
        });
        self.rpc
            .clone()
            .delete(request)
            .await
            .map(Response::into_inner)
    }

    /// Return per-operation outcomes in request order. A transport failure may
    /// leave the outcome unknown. A batch spanning shards may commit partially.
    pub async fn batch_write(
        &self,
        operations: Vec<BatchWriteOperation>,
    ) -> Result<Vec<BatchWriteResult>, Status> {
        let request = self.unary(BatchWriteRequest { operations });
        let response = self.rpc.clone().batch_write(request).await?;
        Ok(response.into_inner().results)
    }

    /// Commit conditional writes atomically. After an ambiguous transport failure,
    /// repeat the exact request with the same request ID to resolve its outcome.
    pub async fn transact(
        &self,
        request: TransactionRequest,
    ) -> Result<TransactionResponse, Status> {
        self.rpc
            .clone()
            .transact(self.unary(request))
            .await
            .map(Response::into_inner)
    }

    /// Read a UTF-8 JSON value. `None` represents an absent or expired record.
    pub async fn get_json<T: DeserializeOwned>(
        &self,
        namespace: &str,
        key: &str,
    ) -> Result<Option<T>, Error> {
        let record = self.get(namespace, key).await?;
        if record.found {
            Ok(Some(serde_json::from_slice(&record.value)?))
        } else {
            Ok(None)
        }
    }

    /// Store a value as UTF-8 JSON.
    pub async fn set_json<T: Serialize + ?Sized>(
        &self,
        namespace: &str,
        key: &str,
        value: &T,
        expires_at_unix_ms: i64,
    ) -> Result<SetResponse, Error> {
        let bytes = serde_json::to_vec(value)?;
        Ok(self.set(namespace, key, bytes, expires_at_unix_ms).await?)
    }

    pub async fn head(&self) -> Result<HeadResponse, Status> {
        let request = self.unary(HeadRequest {
            use_vector_cursor: true,
        });
        self.rpc
            .clone()
            .head(request)
            .await
            .map(Response::into_inner)
    }

    /// Scan a namespace and receive its snapshot checkpoint.
    pub async fn scan(&self, namespace: &str) -> Result<Streaming<ScanResponse>, Status> {
        self.scan_with_options(namespace, false).await
    }

    /// Request key and revision batches when `key_revisions_only` is enabled.
    /// Older servers may return full records.
    pub async fn scan_with_options(
        &self,
        namespace: &str,
        key_revisions_only: bool,
    ) -> Result<Streaming<ScanResponse>, Status> {
        let request = self.request(ScanRequest {
            namespace: namespace.into(),
            use_vector_cursor: true,
            key_revisions_only,
        });
        self.rpc
            .clone()
            .scan(request)
            .await
            .map(Response::into_inner)
    }

    /// Replay changes after a cursor and then follow new writes. With `None`,
    /// start at the current head. An empty key watches the entire namespace.
    /// Drop the returned stream to cancel the watch.
    pub async fn watch(
        &self,
        namespace: &str,
        key: &str,
        after: Option<Cursor>,
    ) -> Result<Streaming<WatchResponse>, Status> {
        let after = match after {
            Some(cursor) => cursor,
            None => Cursor::from_head(&self.head().await?),
        };
        let (after_revision, cursor) = match after {
            Cursor::Revision(revision) => (revision, String::new()),
            Cursor::Vector(vector) => (0, vector),
        };
        let request = self.request(WatchRequest {
            namespace: namespace.into(),
            key: key.into(),
            after_revision,
            cursor,
            use_vector_cursor: true,
        });
        self.rpc
            .clone()
            .watch(request)
            .await
            .map(Response::into_inner)
    }

    fn request<T>(&self, message: T) -> Request<T> {
        let mut request = Request::new(message);
        if let Some(authorization) = &self.authorization {
            request
                .metadata_mut()
                .insert("authorization", authorization.clone());
        }
        request
    }

    fn unary<T>(&self, message: T) -> Request<T> {
        let mut request = self.request(message);
        request.set_timeout(self.request_timeout);
        request
    }
}
