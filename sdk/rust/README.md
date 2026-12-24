# bypixel-kvstore

Async Rust client for [ByPixel KVStore](https://github.com/byPixelTV/kvstore). It uses Tokio
and requires Rust 1.88 or later.

```sh
cargo add bypixel-kvstore
cargo add tokio --features macros,rt
```

```rust,no_run
use bypixel_kvstore::{Client, ClientOptions};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = Client::connect(
        "https://kv.example.com:50051",
        ClientOptions {
            api_key: std::env::var("KVSTORE_API_KEY").ok(),
            ..ClientOptions::default()
        },
    )
    .await?;

    client.set_json("players", "alice", &["archer", "mage"], 0).await?;
    let roles: Option<Vec<String>> = client.get_json("players", "alice").await?;
    println!("{roles:?}");
    Ok(())
}
```

Use the router endpoint in a sharded deployment. HTTPS uses public WebPKI roots by default.
Supply `ClientOptions::tls` with `ClientTlsConfig` to use a private CA or client certificate.
Supply an explicit `http://` URL for local plaintext. `get` and `set` read and write raw bytes.
Expiration timestamps are absolute Unix milliseconds. Zero means the value persists.

`watch(namespace, key, None)` starts at the current head. Pass an empty key to follow the
entire namespace. Read frames with `stream.message().await?`. Save `Cursor::from_change`
after processing each frame, including checkpoints, and pass it back on reconnect.
If `needs_rescan` returns true for a watch error, rebuild from a completed `scan` and resume
from its checkpoint. The checkpoint may be the first or the last frame. Dropping the stream
cancels it.

`batch_write` returns the status of each operation in request order. For atomic writes
conditioned on revisions or values, use `transact`. If a transaction's outcome is uncertain
after a transport failure, resolve it by repeating the exact request with the same request ID.
