# KVStore Dashboard

The SvelteKit dashboard runs as a separate Bun service. It connects to a standalone KVStore server or router over gRPC using the same API key registry and namespace grants as [kvctl](../deploy/kvctl.md). It requires the `kvstore.v1.Console` service and authenticated access. The default development server without API keys cannot sign you in.

## Run locally

Use Bun 1.4.5. From the repository root, run

```sh
cd dashboard
bun install --frozen-lockfile --ignore-scripts
bun run dev
```

Open the local address printed by Vite. For production, run `bun run build` and `bun run start` from the dashboard directory. The server reads the checked-in definitions under [api/proto/kvstore/v1](../api/proto/kvstore/v1) at startup. The Docker image includes them.

Enter the server hostname or IP as seen **from the dashboard**, the gRPC port (usually `50051`), TLS mode and your API key. Use **No TLS** only on a trusted private network. To connect to a server on the Docker Desktop host from a dashboard container, use `host.docker.internal` and ensure the server listens on a reachable interface.

With **TLS** selected, open **Custom CA and mutual TLS** to upload a PEM CA for this connection or a client certificate and matching private key together. An uploaded CA overrides `KVSTORE_TLS_CA`. Sign in with the hostname on the server certificate. These files go to the dashboard process, so only submit them over HTTPS or loopback to a dashboard you trust.

## Docker Compose

For an [authenticated standalone server](../README.md#authenticated-standalone), combine the two Compose files. The dashboard listens on loopback. Sign in at [localhost:3000](http://localhost:3000) with host `kvstore`, port `50051`, **No TLS** and your API key. The server initializes the key from `KVSTORE_API_KEY` only on the first start with a new registry.

```sh
docker compose -f compose.solo.yml -f compose.dashboard.yml up -d
```

Releases build `ghcr.io/bypixeltv/kvstore-dashboard` with the same version tags as KVStore, including `latest` for stable releases and `nightly` for snapshots. Use `KVSTORE_DASHBOARD_IMAGE` to select an image and `KVSTORE_DASHBOARD_PORT` to change the host port. To build from this checkout, run the following from the repository root.

```sh
docker build -f dashboard/Dockerfile -t kvstore-dashboard:local .
KVSTORE_DASHBOARD_IMAGE=kvstore-dashboard:local docker compose -f compose.solo.yml -f compose.dashboard.yml up -d
```

## Deployment

Restrict dashboard access to trusted users, for example through a VPN. The login form can initiate connections to hosts reachable from the dashboard process. Use HTTPS for remote browser access. Keep response buffering off for the `/watch` event stream.

| Environment variable | Purpose |
| --- | --- |
| `ORIGIN` | Browser-facing origin including scheme and port. Set this behind a proxy. The Compose overlay uses `KVSTORE_DASHBOARD_ORIGIN`, defaulting to `http://localhost:3000`. |
| `HOST`, `PORT` | Bind address and port for the production server. Defaults are `0.0.0.0` and `3000`. |
| `KVSTORE_TLS_CA` | Optional PEM content for a private server CA. Otherwise Bun uses its default trust store. |
| `BODY_SIZE_LIMIT` | Maximum HTTP request size. The container uses `3M`. KVStore transaction size limits still apply. |

The browser receives an HTTP-only, SameSite Strict cookie. The dashboard holds API keys and connections in memory for up to eight hours. Signing out or restarting the process ends a session. Use one replica or sticky sessions.

## Using the console

- **Records** starts with 25 keys. Load more to expand the list or page through it. Substring search is case-sensitive and scans the namespace. Each page starts a new scan, so concurrent writes can shift results. Use **Exact key** for a direct strong read or press `/` to filter just the loaded keys without regard to case.
- **Add record** creates a key. The plus button beside Namespaces creates a namespace with its first record. Enter text, validated JSON, hex or padded Base64. Select a key to edit the original value or preview it as text, formatted JSON or a hex dump. Clear the expiration to persist a record, choose UTC or use a duration such as `1h15m` or a future RFC3339 timestamp.
- **Save** and **Delete** check the revision for read/write users. If a record changes after you opened it, reload before editing again. The `set` command, batch writes and write-only operations can overwrite existing records without a revision check.
- **Watch** shows the newest 500 changes in a namespace or for one exact key. It stays connected across console views. Reconnecting starts from the new head. Refresh Records to see changes made while disconnected.
- **Cluster** shows the current and oldest available revisions or the multi-shard cursor, plus expiration support. Press `R` to refresh.
- **Access keys** requires the manage grant. Enter one namespace per line or a JSON array. A blank list grants data permissions across all namespaces. Manage applies to the whole registry. Copy each generated secret when it appears. Revoking your own key signs you out and requires typing its name. Keep a second manager key for recovery.

## Bulk delete

Check namespaces in the sidebar, click **Delete (N)** and confirm with **Delete**. The dialog opens immediately. **Cancel** sends no request. The header checkbox selects or clears the visible namespaces. Searching keeps earlier selections, including hidden ones. Selected names are literal, even if they contain wildcard characters.

Select rows, search for keys, or open **Bulk delete** in the sidebar. Choose selected records, all matching search results across pages, a key pattern, a whole namespace, or all records in matching namespaces. Patterns match the entire name. A wildcard `cache:*` matches any suffix and `?` matches one character. RE2 mode accepts patterns such as `cache:(dev|test)`.

Selected rows use their displayed revisions directly. For other scopes the dashboard starts scanning after confirmation. Updated KVStore servers return keys and revisions in batches without sending values. Older servers return full records. The scan covers all pages. Keys written after a namespace scan begins may remain. There is no permanent namespace tombstone. Both read and write grants are required.

Each transaction checks revisions and deletes up to 4,096 records, subject to encoded size limits. **Only each individual transaction is atomic.** If a record changes or expires, its transaction aborts and the dashboard stops. Earlier transactions stay committed. If the connection fails, check the records before retrying because the last transaction may have committed.

## Batch write

Batch previews expire in five minutes. Each new batch preview replaces the previous one in the same session, including other tabs.

Open **Batch write** and enter a JSON array of 1–128 operations with up to 192 KiB of combined values. The selected namespace is the default. Review the operations and choose **Apply batch**. Each shard applies its own batch independently. Inspect the result of each operation before retrying. Relative TTLs start at confirmation.

```json
[
  { "key": "welcome", "value": "hello", "ttl": "15m" },
  { "namespace": "players", "key": "avatar", "hex": "00ff" },
  { "key": "obsolete", "delete": true }
]
```

## Keyboard controls

Use **Commands**, `Ctrl+K`, `:` or `?` to open the palette. Tab and arrow keys complete commands, namespaces and loaded keys. Use JSON double quotes for names with escapes. Shortcuts stay inactive while typing in fields.

| Shortcut | Action |
| --- | --- |
| `1` / `2` / `3` / `4` | Records, Watch, Cluster, Access keys |
| `N` / `G` / `/` / `M` | Choose namespace, get exact key, filter loaded keys, load more |
| `↑` / `↓`, `K` / `J`, Home / End | Select a row |
| Enter / `E` / `V` | Open record, edit, preview value |
| `S` / `D` / `B` | Set a value, delete the selected key, batch write |
| `W` / `X` | Start a watch, stop it in Watch |
| `C` / `D` in Access keys | Create or revoke an API key |
| `R` / `Q` | Refresh or sign out |

The palette supports `use`, `get`, `set`, `delete`, `watch [key]`, `stop`, `batch`, `bulk`, `head`, `keys`, `create-key`, `revoke-key`, `refresh` and `quit`. Commands respect the signed-in key's grants.

## Verification

The CI job runs Svelte checks, builds the production app, tests it in Chromium against a temporary KVStore instance and starts the Docker image. Run the browser tests from the repository root with

```sh
go build -o ./bin/kvstore-dashboard-test ./cmd/kvstore
cd dashboard
bun install --frozen-lockfile --ignore-scripts
bun run check
bun run build
bun --bun playwright install chromium --only-shell
KVSTORE_TEST_BINARY="$PWD/../bin/kvstore-dashboard-test" bun run test:integration
```
