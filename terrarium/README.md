# Terrarium (Unified Daemon)

`terrarium` runs Capensis, Helix, Trifolium, and Cordata inside one Go process on one SQLite database, one Jetstream connection, and one authenticated owner session.

## Why run one process

Running the four daemons separately duplicates Jetstream decoding, owner follow scans, owner list-item inventories, and follower verification across overlapping accounts. On small VPS or single-node k3s hosts, the unified binary shares work across subsystems:

- **One follow verifier for Helix and Trifolium**: Each relevant follow is stored once in `edges(actor, rkey, target)` with `record_checks` freshness and shared `follower_blocks`. If an account follows both X and Y, one verification per follow updates both Helix lists and every Trifolium overlap cluster. A delete event removes that record immediately across all affected lists.
- **Diff-based Capensis PDS scans**: Persists `pds_roster` and diffs each complete `listRepos` scan against it. Unchanged scans create zero verification jobs and zero SQLite writes. A failed page never counts as a departure.
- **Quiet-post backoff for Cordata**: Unchanged posts back off exponentially from `--post-rescan-interval` (5m) up to `--max-post-rescan-interval` (2h), cache confirmed-absent Constellation backlinks for 6 hours, reuse the verified owner-follow set, and wake immediately when the owner follows someone on Jetstream.
- **Batched SQLite writes and commit backpressure**: Jetstream frames commit in bounded batches (up to 256 events / 500ms, flushing immediately on owner follows and syncs). A shared `WritePacer` monitors SQLite commit latency and yields background discovery and PDS roster scans when commits slow down.
- **Global removal priority and independent per-list retries**: Removals (owner exclusions, unfollows, blocks, PDS departures) run ahead of additions across every managed list. Each list keeps its own retry backoff so a failing write on one list cannot stall the others.
- **Preserved list AT URIs**: Generates the exact same list AT URIs, descriptions, mention facets, and icons as standalone Capensis, Helix, Trifolium, and Cordata. Existing list subscribers stay intact when migrating under the same owner.

## Run

Set `TERRARIUM_IDENTIFIER` and `TERRARIUM_APP_PASSWORD` for the list owner. Configure any combination of PDSes, Helix accounts, Trifolium clusters, and Cordata posts.

```sh
nix run .#terrarium -- \
  --database=/data/terrarium.sqlite \
  --pds=https://pds.example \
  --helix-account=first.example,second.example \
  --trifolium-clusters='{"default":{"accounts":["first.example","second.example"],"threshold":2}}' \
  --post='https://bsky.app/profile/bsky.app/post/3mzyk34ho4c27'
```

You can also pass `--config=/path/to/terrarium.json`. Flags override `TERRARIUM_` environment variables, which override config file values.

## Deploy to Kubernetes

```sh
helm upgrade --install terrarium ./terrarium/charts/terrarium \
  --set identifier=you.example.com \
  --set existingSecret=terrarium \
  --set 'pds={https://pds.example}' \
  --set 'helixAccounts={first.example,second.example}' \
  --set 'posts={at://did:example:author/app.bsky.feed.post/key}'
```

Enable `analytics.enabled=true` to expose `/api/v1/clusters`, `/api/v1/target-labels`, and `/api/v1/preview` for the Terrarium dashboard.

## Migrating from standalone daemons

Because every list AT URI matches the standalone daemon that created it, you can cut over under the same owner account without losing subscribers:

1. Scale down the standalone deployments so only one process writes to the owner's repository.
2. Start `terrarium` with the same owner credentials, PDSes, Helix accounts (including any custom `--helix-list` or `--pds-list` bindings), Trifolium clusters, and Cordata posts.
3. On startup, `terrarium` walks the owner's `app.bsky.graph.listitem` collection once, guards existing remote members with `audit_wait` until verification completes, and keeps still-eligible members in place without delete/re-add churn.

## Metrics

Set `--metrics-address=:9090` to expose Prometheus metrics at `/metrics`, including:

- `terrarium_sqlite_transaction_seconds`
- `terrarium_backpressure_yields_total`
- `terrarium_verification_hints_total`
- `terrarium_verification_pages_total`
- `terrarium_pds_checks_total`
- `terrarium_verification_{fresh,continuation,hint,pds}_oldest_seconds`
- `terrarium_members_added_total` and `terrarium_members_removed_total`
