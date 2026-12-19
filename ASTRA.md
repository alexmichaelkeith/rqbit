# Astra torrent engine

The changes below apply to `openpvr/astra-20261219` from `1bc0e477`.
Switching the OpenPVR dependency is a separate integration step. AI assistance
for the branch was provided by Codex.

When upgrading a Rust embedder, start with `SessionOptions::default()`
and override the fields the application owns. A program that opens no
listener must set `listen: None` explicitly. Existing exhaustive struct
literals may need new fields. Preserve the application's bind device,
resolver, proxy and TLS provider configuration. The application controls
when a library item may be removed.

## Session lifecycle

Call `Session::stop().await` before cancelling the session's parent token.
Pausing, removing and stopping a torrent give its tracker up to two seconds
for a final announce. Shutdown runs these stops concurrently. A complete
seed started with existing files does not announce a new completion.
Tracker `left` reflects verified content across the entire torrent, including
unselected files. The CLI drains the session on normal completion and
the first shutdown signal. A second Unix shutdown signal forces exit.

One monitor owns the HTTP and UDP
[BEP 12 tracker tiers](https://www.bittorrent.org/beps/bep_0012.html).
An announce list takes precedence over the fallback announce URL.
The monitor shuffles each tier and promotes working URLs. A
[private torrent](https://www.bittorrent.org/beps/bep_0027.html) stays
on the successful tracker until it fails. A switch retires the previous
tracker's connections and rejects
stale referrals. A private torrent never adds session trackers or contacts
DHT, local discovery or peer exchange once metadata is available. A bare
magnet cannot describe a torrent's private flag before metadata resolution.
Set `AddTorrentOptions.tracker_only_metadata` or the add query parameter
`tracker_only_metadata=true` for a potentially private magnet. The lookup
then uses only the magnet's trackers.
[BEP 9 metadata requests](https://www.bittorrent.org/beps/bep_0009.html)
run on at most eight peers, respecting any lower peer cap. Each peer has
at most eight outstanding blocks.
Failure to make progress within the peer read timeout frees a slot.

Confirm that the tracker permits rqbit before use. The default peer identity
and HTTP agent still identify rqbit. A tracker URL
may contain a passkey. Avoid logging the original torrent, URLs, or a
magnet derived from them. UDP announces include the encoded path and
query using [BEP 41](https://www.bittorrent.org/beps/bep_0041.html). UDP
does not encrypt these fields. HTTP tracker redirects stay on the original
origin. When possible, use HTTPS trackers.

Use `ManagedTorrent::transfer_totals()` or `TorrentStats.all_time` for lifetime
peer payload counters. The older `TorrentStats.uploaded_bytes` covers the
current live interval. JSON and PostgreSQL stores periodically checkpoint
the totals and update them at pause and shutdown. Embedders managing their
own state can set `AddTorrentOptions.initial_transfer_totals`. Feed only the
previously saved totals into the next add. For session totals including
removed torrents use `Session::transfer_totals()` or `GET /stats` and read
`all_time`. Each snapshot uses `uploaded_bytes` and `downloaded_bytes`.
Lifetime counters include late and duplicate blocks. Verified progress
counts only verified pieces. A crash can lose traffic since the latest
checkpoint, normally at most one minute.

With JSON persistence and `SessionOptions.fastresume`, a clean stop can skip
all payload reads on the next start. It records the digest of the bitfield
and swarm identifier and the verified file stamps. Startup consumes this
record before downloading. A missing record, changed bitfield or changed file
stamp triggers a full check. The fast path assumes trusted session storage
and reliable filesystem metadata. Use an explicit integrity check to verify
file contents independently of those stamps. If saved torrent metadata is
missing or malformed, the JSON store leaves that entry offline. Restore
the original torrent file in the session directory before restarting.

For applications that manage their own database, keep a single pair of
counters and a seed clock per torrent. Restore these when reattaching a
handle. The values come from `handle.transfer_totals()` and
`handle.seed_stats().elapsed_ms`.

```rust
use librqbit::{AddTorrentOptions, TransferTotals};

fn resume_options(totals: TransferTotals, seed_ms: u64) -> AddTorrentOptions {
    AddTorrentOptions {
        initial_transfer_totals: totals,
        initial_seed_time_ms: seed_ms,
        tracker_only_metadata: true,
        ..Default::default()
    }
}
```

## Networking and scheduling

Default session options listen on TCP and uTP on the same port, requesting
both address families. A failed UDP bind allows TCP to continue. The CLI
can disable uTP with `--disable-utp-listen`. Use
`listen: None` to disable both. Automatic port forwarding stays off by
default in the library. Set `SessionOptions.encryption` to `Off`, `Preferred`
or `Required` from `EncryptionPolicy`. The CLI uses `--encryption` with
lowercase values. Preferred negotiates MSE first and reconnects with
plaintext on failure. Required rejects plaintext. MSE is a legacy peer
obfuscation protocol. It provides no peer authentication and has no effect
on tracker traffic or the advertised client identity.

A SOCKS5 proxy disables direct listeners, UDP trackers, holepunching, DHT
and local discovery. Combining a proxy and an interface bind fails at
startup. Use `socks5h` for remote HTTP hostname resolution. Allow and block
lists accept IPv4 or IPv6 single addresses, ranges, CIDR and ipfilter.dat
entries in plain or gzip files. Rules apply to metadata and payload peers.
A block takes precedence over an allow.

Three regular upload slots rank interested peers every ten seconds by recent
download rate while leeching and upload rate while seeding. A fourth optimistic
slot rotates every thirty seconds. Ordinary downloads start with a random
piece and use availability counts for subsequent picks. In the last sixteen
assigned pieces a second peer can race unfinished blocks. Caller requests and
stream lookahead run ahead of ordinary picking. Disabling background
completion suppresses ordinary picking and its endgame fallback.

Use `ManagedTorrent::limits()` and `set_limits(TorrentLimits)` for changes
during a session. A lower peer cap blocks admissions until the active count
falls below the cap. Zero blocks all new peers. Rates are bytes per second
and apply in addition to session limits. Pause and unpause retain the live
configuration. JSON and PostgreSQL checkpoint explicit limits. Use
`clear_limits()` to return to the session peer default and remove both
per-torrent rate caps. A new rate bucket allows a burst of one second
or one 16 KiB block, whichever is larger.

## Tracker and limit endpoints

The embedded API uses a torrent ID or its wire hash in place of `{id}`.
Mutating routes require a writable HTTP server.

- `GET /torrents/{id}/limits` reads the torrent limits. POST the complete
  object to the same URL, for example
  `{"peer_limit":32,"upload_bps":32768,"download_bps":null}`.
- `POST /torrents/{id}/scrape` requests one swarm from the active tracker.
  The response contains counts when available. A missing value represents
  an unknown count. The operation is explicit and never polls in the
  background.
- `GET /torrents/{id}/stats/v1` includes `all_time` and `trackers`. Each
  report carries a sanitized endpoint, counts, warning and failure. Reports
  appear after an announce attempt. Use zero-based `tier` and `position`
  to distinguish trackers at one origin. These reflect the monitor input
  before shuffling. The current registration has `active: true`. A paused
  torrent retains reports and has no active registration. Keep full
  tracker URLs out of dashboards and logs.
- `GET /torrents/{id}/peer_stats?state=live` includes a `connection`
  object for each live peer with payload encryption, direction, choke and
  interest flags, availability, pending requests and recent rates.
- `POST /torrents/{id}/reannounce` schedules a tracker refresh, subject
  to the minimum interval.
- `POST /torrents/{id}/tracker_tiers` takes an array of URL arrays for
  a public torrent. Use `null` to restore the original. Private torrents
  cannot replace their tracker list. The Rust `tracker_tiers()` accessor
  contains full URLs, which may include private data.
- `GET /torrents/activity_limits` reads the session queue. A POST replaces
  the settings. Both `max_downloads` and `max_seeds` accept a count,
  including zero. Omitted or null values are unlimited. The scheduler
  prioritizes active readers and requested pieces, then torrent IDs.
  `queued` in the stats distinguishes a waiting torrent from an explicit
  user pause.
- `GET /torrents/{id}/seed_limits` and POST use `max_ratio`,
  `max_seconds` and `max_idle_seconds`. Each limit accepts a positive
  value or null. Time limits use whole seconds. The first reached pauses
  the torrent. Retrieve `seeding` in stats for active time, inactivity
  and the last limit reached. Time advances while actively seeding and
  stops during a download for a viewer. The ratio uses lifetime download
  bytes as its denominator, falling back to payload size for imported
  seeds without a download history.
- `GET /torrents/{id}/labels` reads a category and tags. POST replaces
  them, for example `{"category":"Series","tags":["HD"]}`.
- `GET /torrents/seed_rules` reads inherited limits. POST replaces them,
  for example `{"categories":{"Series":{"max_ratio":2}},"trackers":{}}`.
  Supply session rules at startup. Explicit per-torrent limits win, then
  an exact category, then the first exact hostname in tracker tier order.
  POST `{}` to the torrent's seed limits endpoint to resume inheritance.
  These limits are ceilings. Keep them disabled if the application enforces
  tracker minimums that must be met before stopping.
- `GET /torrents/{id}/file_priorities` returns the file levels in
  metadata order, including padding. POST replaces the full array.
  Valid levels are `low`, `normal`, `high` and `maximum`. Choosing
  which files to download remains a separate operation.

## Storage

The filesystem backend supports moving a torrent and renaming a local file
without changing its metadata, swarm identity or handle. Use
`ManagedTorrent::file_path(index)` and `output_folder()` to resolve actual
paths. `GET /torrents/{id}/storage` also reports the current paths and
a pending destination. A padding index has no physical file.

- Send `{"sub_folder":"video/finished"}` to `POST /torrents/{id}/move`.
  HTTP destinations are under the session root. `Session::move_storage`
  takes an absolute directory from a trusted Rust caller.
- Send `{"file_idx":0,"relative_path":"movie.mkv"}` to
  `POST /torrents/{id}/rename` to change a relative disk path.
- Add `incomplete_folder=pending` to the torrent add query to stage under
  a hash-named directory until the nonempty file selection verifies. The
  default writes directly to the final directory. An occupied destination
  blocks the move. The verified payload remains available for recovery.
  A failure after installation can leave a second copy. Check both locations
  before cleaning up.
- Add `preallocate=true` to the add query to reserve space when extending
  selected files. A failure stops initialization. Existing files at the
  expected length stay unchanged.
- `POST /torrents/{id}/recheck` schedules full verification. Wait for
  initialization to finish. The default filesystem backend reopens paths,
  so a replacement at the same name is checked.

## Resource limits

`SessionOptions.max_open_files` on Unix sets the number of idle filesystem
descriptors to cache across torrents. Active reads and writes may keep
additional handles. The default retains a dedicated handle for each file.
The CLI flag is `--max-open-files`. The Unix backend rejects symlinks in
the payload path, and checks file identity when reopening an evicted file.

With the `storage_middleware` feature, construct a single
`SharedWriteCache::new(bytes)` from
`librqbit::storage::middleware::write_through_cache`, call
`pool.wrap(FilesystemStorageFactory::default()).boxed()` with
`StorageFactoryExt` in scope and pass it in `default_storage_factory`.
The cache holds successful writes up to a shared payload budget. Index
metadata is extra. Unwritten ranges still come from disk. Use
`pool.stats()` for occupancy, hits, misses and evictions. The CLI enables
this cache with `--write-cache-mib`, default zero. The original
`WriteThroughCacheStorageFactory::new` retains a separate budget per torrent.

## Protocol support

`TorrentMetadata::parse` validates the
[BEP 52](https://www.bittorrent.org/beps/bep_0052.html) info dictionary, file tree
and piece layers. Use `v2_info_hash()` for the full SHA-256 identifier and
`payload_length()` for data bytes excluding alignment. Hybrid payloads
must satisfy both digests. The session maps both identities to one handle
and negotiates a v2 response only with consenting hybrid peers. Magnet
discovery supports `btmh` and peer hash exchange. The tracker monitor uses
the primary identity. Keep both identifiers mapped to one set of counters.

Use `create_torrent_v2` with a `spawn_utils::BlockingSpawner` or `Session::create_and_serve_torrent_with_format`
with `TorrentFormat::V2` or `TorrentFormat::Hybrid` to create torrents.
The CLI accepts `rqbit share --format v2` or `--format hybrid`. When creation
is enabled, `POST /torrents/create?format=v2` also accepts `format=hybrid`.
Omitting the format retains the previous creation behavior.

Public torrents may request
[BEP 55 relays](https://www.bittorrent.org/beps/bep_0055.html) for uTP
when local policy allows.
Tests cover local messages and state transitions. Connectivity through a
specific NAT depends on the network. A completed selection with missing
unselected data uses the [partial-seed state](https://www.bittorrent.org/beps/bep_0021.html)
and reports the remaining bytes. HTTP announces use the `paused` event
while partially seeding. UDP has no equivalent event.

[BEP 19 HTTP mirrors](https://www.bittorrent.org/beps/bep_0019.html)
are opt-in via `SessionOptions.web_seed_origins` or
repeated `--web-seed-origin` options. Each entry trusts an entire origin,
regardless of its path. Use dedicated origins. The client refuses redirects,
ignores private torrent mirrors, and requires HTTPS under `Required`.
The mirrors share one virtual peer in the picker and rate limiter.

## Local verification

The loopback benchmark uses three local seeds and two downloaders. Each
downloader receives 8 MiB per round. It uses TCP with discovery disabled,
and checks the bytes before accepting each result. Run the same harness
and toolchain on both revisions and compare medians across the three
rounds. Unoptimized development builds are sensitive to crypto costs.
Cargo profile settings in this workspace do not apply when another
workspace builds the library as a dependency.

```sh
cargo test -p librqbit --test loopback_swarm -- --ignored --nocapture
cargo test -p librqbit --features storage_middleware,http-api --lib -- tracker_lifecycle magnet_metadata peer_recovery activity storage_edits
cargo test -p librqbit-tracker-comms --lib -- port_tests
cargo test -p rqbit --no-default-features --features default-tls,write_cache --test graceful_shutdown
```
