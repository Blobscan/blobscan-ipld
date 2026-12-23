# Operations Guide

## Prerequisites

| Requirement | Notes |
|-------------|-------|
| Go 1.26+ | `go version` to check |
| IPFS node (Kubo) | Running locally or remotely; API must be reachable |
| Ethereum Beacon Node | REST API enabled (Lighthouse, Prysm, Teku, Nimbus, Lodestar). **Requires `--custody-group-count=64`+** post-PeerDAS — see [Beacon node requirements (PeerDAS)](#beacon-node-requirements-peerdas) below |
| Ethereum Execution Node | JSON-RPC API — optional; needed to populate `txHash` and `blockNumber` in `BlobMetadata` (not yet wired) |
| Disk space | ~3.5 GiB per 1000 epochs of mainnet blob data (128 KiB × avg blobs/epoch) |

> **Execution Layer node — current status:** `beacon.FetchEpochInput` accepts an optional `ELClient`
> interface to enrich each blob with `txHash`, `blockNumber`, and the EL `blockHash`. The generator
> currently passes `nil`, so **those fields are always empty** in the generated DAG. To enable EL
> enrichment, implement the `beacon.ELClient` interface and wire it into `generator.processEpoch`.

---

## Beacon node requirements (PeerDAS)

Since the Ethereum **PeerDAS upgrade (EIP-7594)**, regular beacon nodes no
longer custody all blob data — they only hold a subset of *data columns*.
The `/eth/v1/beacon/blob_sidecars/{slot}` endpoint requires the node to
custody **at least 64** data columns in order to reconstruct and serve full blob sidecars.

blobscan-ipld uses this endpoint, so **the beacon node must custody at least
64 data columns** (i.e. `--custody-group-count=64` or higher). Without this,
the beacon node returns HTTP 503 and blobscan-ipld will abort with:

```
beacon node does not custody enough data columns to serve blob sidecars (PeerDAS);
reconfigure it with --custody-group-count=64 or higher (or equivalent for your client)
```

Setting 128 makes the node a full supernode (all groups); 64 is the minimum
required to serve the blob sidecars endpoint.

### Client-specific flags

| Client | Flag (minimum) | Flag (full supernode) |
|-----------|----------------|----------------------|
| Lighthouse | `--custody-group-count 64` | `--custody-group-count 128` |
| Prysm | `--custody-group-count=64` | `--custody-group-count=128` |
| Teku | `--p2p-custody-group-count=64` | `--p2p-custody-group-count=128` |
| Lodestar | `--chain.custodyGroupCount 64` | `--chain.custodyGroupCount 128` |
| Nimbus | `--custody-group-count=64` | `--custody-group-count=128` |

> **Resource impact:** higher custody group counts increase bandwidth and
> disk usage. 64 is the minimum for blobscan-ipld; 128 (full supernode)
> makes the node custody all data columns on the network.

---

## Docker Compose (recommended)

The repository ships with two Compose files that start PostgreSQL, an IPFS
(Kubo) node, and `blobscan-ipld` in a single command. No local Go toolchain or
manual IPFS setup is required.

### Quick start

```bash
cp .env.example .env
# Edit .env — set POSTGRES_PASSWORD and the beacon RPC URL for your network
```

**.env variables:**

| Variable | Description |
|----------|-------------|
| `POSTGRES_PASSWORD` | Password for the `blobscan` PostgreSQL user |
| `MAINNET_BEACON_RPC` | Beacon node REST API URL for mainnet |
| `SEPOLIA_BEACON_RPC` | Beacon node REST API URL for Sepolia |

**Mainnet:**

```bash
docker compose up -d
```

**Sepolia:**

```bash
docker compose -f docker-compose.sepolia.yml up -d
```

The correct `start_epoch` for each network is applied automatically — no
config file changes needed.

### Useful commands

```bash
# Open a PostgreSQL shell (Sepolia)
docker compose -f docker-compose.sepolia.yml exec postgres psql -U blobscan -d ipld_sepolia

# Open a PostgreSQL shell (mainnet)
docker compose exec postgres psql -U blobscan -d ipld_mainnet

# Follow generator logs
docker compose -f docker-compose.sepolia.yml logs -f blobscan-ipld

# Check container status
docker compose -f docker-compose.sepolia.yml ps
```

### Ports exposed on localhost

| Service | Port | Protocol |
|---------|------|----------|
| blobscan-ipld HTTP push API | `8080` | HTTP |
| IPFS API | `5001` | HTTP |
| IPFS gateway | `8081` | HTTP |
| IPFS swarm | `4001` | TCP/UDP |

### Exposing the IPFS API on additional interfaces (e.g. VPN/Tailscale)

By default the IPFS API (port 5001) is bound only to `127.0.0.1`. To expose
it on an additional interface — for example a Tailscale/VPN IP so a
Kubernetes pod can reach it via a subnet router — set `IPFS_API_EXTRA_BIND`
in `.env`:

```ini
IPFS_API_EXTRA_BIND=100.100.100.1:5001:5001
```

This adds a second `ports` entry in the Compose file alongside the existing
`127.0.0.1:5001:5001` binding. Recreate the IPFS container to apply it:

```bash
docker compose up -d --force-recreate ipfs
```

> **Warning — reboots:** Docker starts `restart: always` containers as soon as
> the daemon is up, which is often *before* Tailscale/the VPN has assigned the
> extra bind IP. The port bind then fails and the container can end up running
> with **no network at all** (see
> [IPFS node has no network after reboot](#ipfs-node-has-no-network-after-a-reboot-network-is-unreachable)).
> Allow binding to not-yet-present addresses on the host to avoid it:
>
> ```bash
> echo 'net.ipv4.ip_nonlocal_bind=1' | sudo tee /etc/sysctl.d/99-nonlocal-bind.conf
> sudo sysctl --system
> ```

#### Allow non-localhost API clients (Kubo access control)

Kubo silently drops connections from non-`127.0.0.1` origins unless
`API.HTTPHeaders.Access-Control-Allow-Origin` is configured. After adding
the extra bind, run once on the host:

```bash
docker exec $(docker ps -qf name=ipfs) ipfs config --json \
  API.HTTPHeaders.Access-Control-Allow-Origin \
  '["http://100.100.100.1:5001", "http://127.0.0.1:5001"]'
docker restart $(docker ps -qf name=ipfs)
```

> **Note:** This writes into the `ipfs_data` volume, so it survives container
> recreation but must be re-applied if the volume is wiped and re-initialised.

### Migrating volumes to another machine

To transfer your PostgreSQL, IPFS, and application data to another machine:

#### On the source machine:

```bash
# Create backup directory
mkdir -p ~/docker-volumes-backup

# Export volumes using docker-compose
docker-compose run --rm -v ~/docker-volumes-backup:/backup postgres \
  tar czf /backup/postgres_data.tar.gz -C /var/lib/postgresql/data .

docker-compose run --rm -v ~/docker-volumes-backup:/backup ipfs \
  tar czf /backup/ipfs_data.tar.gz -C /data/ipfs .

docker-compose run --rm -v ~/docker-volumes-backup:/backup blobscan-ipld \
  tar czf /backup/blobscan_data.tar.gz -C /data .

docker-compose run --rm -v ~/docker-volumes-backup:/backup blobscan-ipld \
  tar czf /backup/blobscan_car.tar.gz -C /car .

# Verify exports
ls -lh ~/docker-volumes-backup/
```

#### Transfer to the destination machine:

```bash
# Copy backups and docker-compose files
scp -r ~/docker-volumes-backup user@dest-machine:/path/to/blobscan-ipld/
scp docker-compose*.yml user@dest-machine:/path/to/blobscan-ipld/
```

#### On the destination machine:

```bash
cd /path/to/blobscan-ipld

# Create empty volumes first
docker-compose up -d
docker-compose down

# Import the data
docker-compose run --rm -v ~/docker-volumes-backup:/backup postgres \
  tar xzf /backup/postgres_data.tar.gz -C /var/lib/postgresql/data

docker-compose run --rm -v ~/docker-volumes-backup:/backup ipfs \
  tar xzf /backup/ipfs_data.tar.gz -C /data/ipfs

docker-compose run --rm -v ~/docker-volumes-backup:/backup blobscan-ipld \
  tar xzf /backup/blobscan_data.tar.gz -C /data

docker-compose run --rm -v ~/docker-volumes-backup:/backup blobscan-ipld \
  tar xzf /backup/blobscan_car.tar.gz -C /car

# Start services with restored data
docker-compose up -d
docker-compose ps
```

This exports all four volumes (`postgres_data`, `ipfs_data`, `blobscan_data`,
`blobscan_car`) as compressed tarballs, transfers them to the new machine,
and restores them into fresh volumes before startup.

### Docker Hub

Pre-built images are published to `blossomlabs/blobscan-ipld` on Docker Hub on
every push to `master` and for every version tag. To use them instead of
building locally:

```yaml
# in docker-compose.yml, replace `build: .` with:
image: blossomlabs/blobscan-ipld:latest
```

Tags follow the pattern `latest`, `master`, `sha-<short>`, and `<semver>` for
tagged releases.

---

## IPFS node setup (Kubo + Pebble)

Kubo (the reference IPFS implementation) supports pluggable datastores. For
blob-heavy workloads, **Pebble** is strongly recommended over both the
default `flatfs` and the legacy `badgerds` plugin. Pebble is CockroachDB's
production-grade LSM-tree key/value store (a RocksDB-style engine written in
Go), exposed to Kubo as the `pebbleds` plugin.

### Why Pebble (vs. the default `flatfs`)

`flatfs` stores every IPFS block as an individual file in a sharded
directory tree. That model breaks down quickly at the scale this indexer
produces (millions of ~128 KiB blob blocks per network). Pebble packs the
same data into a small number of large SST files and gives you, in addition:

- **Far higher write throughput.** Pebble's LSM-tree absorbs the generator's
  steady stream of block writes in batched, sequential I/O. `flatfs` issues
  one `open`/`write`/`fsync`/`close` syscall per block — orders of magnitude
  more filesystem work for the same payload.
- **No million-files problem.** `flatfs` pressures the filesystem with
  millions of small files: inode exhaustion, slow directory listings, slow
  backups/rsync, and a metadata cache that no longer fits in RAM. Pebble
  stores blocks inside a handful of large SST files, so the filesystem only
  sees a few dozen entries no matter how many blocks you've indexed.
- **Much smaller on-disk footprint per block.** `flatfs` pays a full
  filesystem-block (typically 4 KiB) of overhead for every IPFS block plus
  per-file inode/metadata cost. Pebble amortises both across SSTs.
- **Continuous background compaction with no manual tuning.** Pebble
  auto-tunes its level structure and compacts in the background. Read and
  write amplification stay bounded as the repo grows into the tens of GiB —
  there is no equivalent of "the directory got too big" with `flatfs`.
- **Configurable block cache for read-heavy queries.** `flatfs` relies
  entirely on the OS page cache. Pebble exposes a dedicated block cache
  (`cacheSize`) you can size for the indexer's hot set, so repeated reads
  of recent epochs stay in memory.
- **Crash-safe with fast recovery.** The Pebble WAL guarantees durability;
  recovery is a short log replay rather than a full directory rescan.
- **Faster shutdown and startup.** No per-file `fsync` storms on shutdown;
  no directory-walk cost on startup.

### Why Pebble (vs. `badgerds`)

`badgerds` is also an LSM-tree, so it shares Pebble's broad advantages over
`flatfs`. The reasons to prefer Pebble specifically:

- **Actively maintained and the supported choice in Kubo.** `badgerds` has
  been deprecated in Kubo and is no longer recommended for new deployments;
  `pebbleds` is the maintained replacement. Picking it now avoids a forced
  datastore change later.
- **More predictable write latency under sustained load.** Badger's
  value-log architecture introduces periodic GC pauses that can stall writes
  on a continuously-ingesting indexer. Pebble's level-based compaction is
  smoother and avoids the value-log step entirely.
- **No value-log GC to tune.** Badger requires periodic `RunValueLogGC` to
  reclaim space in its value log; if it's skipped, on-disk size drifts
  upward. Pebble reclaims space automatically as part of normal compaction.
- **Lower steady-state memory footprint** for the same hot-set size, with
  Pebble's block cache giving finer control over the memory/read-hit-rate
  trade-off than Badger's table/value caches.
- **Faster, more reliable crash recovery.** Long-running `badgerds` repos
  are prone to slow index rebuilds (and occasional corruption) after an
  unclean shutdown. Pebble's WAL replay is short and well-tested.
- **Smaller, simpler on-disk format.** Pebble does not split data between an
  SST tree and a separate value log, which keeps backups and disk-usage
  accounting straightforward.

### Docker Compose users

The Compose files in this repo apply the `server,pebbleds` Kubo profiles
automatically on first init via `IPFS_PROFILE`. No manual steps are required
for a fresh deployment — skip to [Initial setup](#initial-setup).

> **Note:** Kubo profiles are only applied when the repo is *first*
> initialised. Use a fresh data volume so the `pebbleds` profile takes effect.

#### Enabling Kubo logging

To debug IPFS uploads or inspect incoming requests, enable Kubo's structured
logging by adding environment variables to the `ipfs` service in `docker-compose.yml`:

```yaml
ipfs:
  image: ipfs/kubo:v0.43.2
  environment:
    IPFS_PROFILE: "server,pebbleds"
    GOLOG_LOG_LEVEL: "info"  # or "debug" for verbose output
```

Log levels:
- `info` — General activity, including HTTP API requests to port 5001
- `debug` — Very detailed, includes request/response bodies (verbose)
- `warn` — Only warnings and errors

View logs after startup:
```bash
docker-compose logs ipfs -f
```

#### Checking what Kubo has indexed

To see what blocks Kubo has stored so far:

```bash
# Total repository size and block count
docker-compose exec ipfs ipfs repo stat

# List all content hashes currently stored
docker-compose exec ipfs ipfs refs local

# Count total blocks
docker-compose exec ipfs ipfs refs local | wc -l

# See pinned content
docker-compose exec ipfs ipfs pin ls
```

Run these commands before and after uploads to verify that new data is being
stored in Kubo.

### 1. Install Kubo with Pebble support

The `pebbleds` plugin ships in the default Kubo build from v0.31.0 onward —
no custom build is required. Download a release from
<https://github.com/ipfs/kubo/releases>:

```bash
wget https://github.com/ipfs/kubo/releases/download/v0.43.2/kubo_v0.43.2_linux-amd64.tar.gz
tar -xzf kubo_v0.43.2_linux-amd64.tar.gz
sudo bash kubo/install.sh
ipfs version
```

Verify the plugin is available:

```bash
ipfs plugin ls
# Should include: pebbleds (datastore)
```

### 2. Initialise the IPFS repo with Pebble

Apply the `server` and `pebbleds` profiles at init time:

```bash
ipfs init --profile=server,pebbleds
```

This produces a `Datastore.Spec` section like:

```json
"Datastore": {
  "StorageMax": "10GB",
  "StorageGCWatermark": 90,
  "GCPeriod": "1h",
  "Spec": {
    "mounts": [
      {
        "child": {
          "path": "pebbleds",
          "type": "pebbleds"
        },
        "mountpoint": "/blocks",
        "prefix": "pebble.datastore",
        "type": "measure"
      },
      {
        "child": {
          "compression": "none",
          "path": "datastore",
          "type": "levelds"
        },
        "mountpoint": "/",
        "prefix": "leveldb.datastore",
        "type": "measure"
      }
    ],
    "type": "mount"
  },
  "HashOnRead": false,
  "BloomFilterSize": 0
}
```

Raise `StorageMax` to match the disk you've allocated (e.g. `8TB` for archival mainnet).

### 3. Configure the API and Gateway (optional)

Edit `~/.ipfs/config` to bind the API and gateway to the addresses expected
by the generator:

```json
"Addresses": {
  "API": "/ip4/127.0.0.1/tcp/5001",
  "Gateway": "/ip4/127.0.0.1/tcp/8080",
  "Swarm": [
    "/ip4/0.0.0.0/tcp/4001",
    "/ip6/::/tcp/4001"
  ]
}
```

### 4. Tune Pebble for large block workloads (optional)

The `pebbleds` plugin works well out of the box. Pebble auto-tunes most
parameters from the workload, so manual tuning is rarely needed. The few knobs
exposed by Kubo can be set in `Datastore.Spec.mounts[0].child`:

```json
{
  "path": "pebbleds",
  "type": "pebbleds",
  "cacheSize": 1073741824,
  "formatMajorVersion": 0,
  "disableWAL": false
}
```

| Parameter | Value | Rationale |
|-----------|-------|-----------|
| `cacheSize` | `1073741824` (1 GiB) | Larger block cache improves read hit rate for hot epochs |
| `disableWAL` | `false` | Keep crash safety on; the generator's pipeline already batches writes |
| `formatMajorVersion` | `0` | Use the latest format Pebble supports; bump only on advice from Pebble release notes |

For most deployments leaving the defaults is fine.

### 5. Configure storage limits (StorageMax)

The `StorageMax` setting in Kubo's config controls the maximum size of stored
blocks before garbage collection is triggered. It's configured when the repo is
first initialised and stored in `~/.ipfs/config`:

```json
"Datastore": {
  "StorageMax": "8TB",
  "StorageGCWatermark": 90,
  "GCPeriod": "1h"
}
```

**You can change `StorageMax` at any time** — edit the config file and restart
Kubo, no repo reinitialization needed.

#### Checking and editing StorageMax

Check the current value:

```bash
docker-compose exec ipfs ipfs config Datastore.StorageMax
```

Change it using `ipfs config`:

```bash
docker-compose exec ipfs ipfs config Datastore.StorageMax 8TB

# Restart Kubo to apply the change
docker-compose restart ipfs
```

#### Recommended values

| Use case | StorageMax |
|----------|-----------|
| Testing / Sepolia | `20GB` |
| Mainnet (small history) | `100GB` |
| **Blob archival (recommended)** | **`8TB` or higher** |

`StorageMax` is not a hard limit — Kubo will write beyond it if needed, but
triggers automatic garbage collection when exceeded. Setting it too low causes
frequent GC; setting it high gives Kubo more breathing room before cleanup.

> **For blob archival:** Since blobs are immutable and indexed forever, set
> `StorageMax` to match your available disk space (e.g., `8TB`). Garbage
> collection is wasteful — Kubo would trigger GC once full, delete pinned blocks,
> and re-download them from peers on next access. Instead, allocate enough disk
> to store the entire blob history without GC, then pin everything permanently
> with `ipfs pin add`.

#### Decreasing StorageMax

If you decrease `StorageMax` below the current repo size, Kubo will **delete
blocks** via garbage collection on next startup to bring the repo under the new
limit. **This is destructive** — blocks that are not pinned will be lost.

To safely decrease `StorageMax`:
1. Ensure all important blocks are pinned: `ipfs pin add -r <CID>`
2. Edit the config and decrease `StorageMax`
3. Restart Kubo — it will run GC and delete unpinned blocks until under the limit
4. Verify with `ipfs repo stat` that the new size is respected

For blob archival, **never decrease `StorageMax` below your indexed data size**.
Keep it set to your full disk capacity to avoid accidental data loss.

### 6. Start the IPFS daemon

```bash
ipfs daemon --migrate=true
```

`--migrate=true` automatically runs any pending repo migrations on startup.

For production, run as a systemd service:

```ini
[Unit]
Description=IPFS Daemon (Kubo)
After=network.target

[Service]
ExecStart=/usr/local/bin/ipfs daemon --migrate=true
Restart=on-failure
RestartSec=5s
User=ipfs
Environment=IPFS_PATH=/var/lib/ipfs
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
```

```bash
sudo systemctl enable --now ipfs
```

### 7. Verify the API is reachable

```bash
curl -s http://127.0.0.1:5001/api/v0/id | jq .ID
# → "12D3KooW..."
```

This is the address you set in `ipfs.api_addr` in the generator config.

### 8. Create an IPNS key (optional)

Only needed if you want to publish the `NetworkRoot` under a stable IPNS name:

```bash
ipfs key gen --type=ed25519 blobscan-mainnet
# → k51qzi5uqu5d...
```

### Pebble maintenance

```bash
# Run garbage collection manually (removes unreferenced blocks)
ipfs repo gc

# Check repo size
ipfs repo stat
```

Pebble runs background compactions continuously; there is no manual
compaction command to invoke. If repo size grows unexpectedly, check for
unreferenced blocks with `ipfs repo gc` and review pinned roots.

---

## Initial setup

> Before running the generator, complete the [IPFS node setup](#ipfs-node-setup-kubo--pebble)
> section above. The IPNS key is created in step 8 of that section.

### 1. Create storage directories

The generator creates directories automatically, but you can pre-create them
with the right permissions:

```bash
mkdir -p /var/lib/blobscan-ipld/mainnet/car
```

### 2. Set environment variables

Copy the example and edit the required values:

```bash
cp .env.example .env
```

Minimum required variables:

```bash
NETWORK_NAME=mainnet
MAINNET_BEACON_RPC=http://localhost:5052
IPFS_API_ADDR=/ip4/127.0.0.1/tcp/5001
DATA_DIR=/var/lib/blobscan-ipld/mainnet
POSTGRES_DSN=postgres://user:pass@localhost:5432/blobscan  # optional
```

### 4. Build

```bash
go build ./cmd/blobscan-ipld
```

---

## Running the generator

### Continuous mode (normal operation)

```bash
./blobscan-ipld run
```

The generator:
1. Resumes from `MAX(epoch)` in PostgreSQL (or state file if no DB).
2. Polls the beacon node every `poll_interval` (default 12 s).
3. For each new finalized epoch: fetches blobs, builds the DAG, uploads to
   IPFS, saves to DB, rebuilds `NetworkRoot`.

Logs are written to stderr in structured text format. Use `-log-level debug`
for verbose output including per-block operations and IPFS upload/pin progress
(`IPFS upload complete`, `ipfs: recursive pin starting/complete`).

### Graceful shutdown

Send `SIGINT` (Ctrl-C) or `SIGTERM`. The generator finishes the current epoch
and exits cleanly. The state file is always consistent on exit.

### Running as a systemd service

```ini
[Unit]
Description=Blobscan IPLD DAG Generator
After=network.target ipfs.service

[Service]
EnvironmentFile=/etc/blobscan-ipld/mainnet.env
ExecStart=/usr/local/bin/blobscan-ipld run
Restart=on-failure
RestartSec=10s
User=blobscan
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
```

---

## Summary

The `summary` subcommand prints a human-readable overview of what has been
indexed without requiring any manual SQL queries.

```bash
# Default: epoch count, blob count, data size, time range, cursors
./blobscan-ipld summary

# Full detail: all flags enabled
./blobscan-ipld summary -gaps -top 10 -monthly -check-ipfs
```

**Example output:**

```
── blobscan-ipld summary ── sepolia ─────────────────────────────────────
  Epochs           1,234  [132608 → 133841]  (no gaps)
  Blobs            28,456  (avg 23.1/epoch · peak 347 in epoch 133500)
  Data size        3.62 GiB  (avg 3.0 MiB/epoch)
  Time             2024-01-15T12:00:00Z → 2024-03-20T14:24:00Z  (65 days)
  Cursors          live=133841  backfill=133750
  IPFS node        12D3Koo...  (kubo/0.29.0/...)
  IPFS storage     3.58 GiB / 500.0 GiB  (0.7% used · 1,234,567 objects)
  IPFS epochs      use -check-ipfs to verify upload status
```

### Flags

| Flag | Description |
|------|-------------|
| `-check-ipfs` | Check each epoch node CID against the IPFS node. Reports how many epoch nodes are present and lists any missing ones (up to 10). Progress is printed to stderr while running. |
| `-gaps` | List all contiguous ranges of missing epochs within the indexed range. |
| `-top N` | Show the N epochs with the highest blob count as a table (epoch, blobs, size, time). |
| `-monthly` | Show a month-by-month breakdown of indexed epochs, blobs, and data size. |

The `IPFS node` and `IPFS storage` rows are always shown when the IPFS API is reachable — they query `/api/v0/id` and `/api/v0/repo/stat` respectively and display the peer ID, agent version, repo size, storage cap, and object count.

**`-check-ipfs` detail:**

```
  IPFS epochs      1,231/1,234 epoch nodes present  (99.8%)
                   missing: 132900 · 133100 · 133500
```

By default the check asks the node about each epoch root with one keyed
`pin/ls?arg=<cid>&type=recursive` across a worker pool (never for the whole pin
set, which times out on a node with millions of pins). This works because epoch
roots are pinned on upload (`IPFS_PIN_ON_ADD`, on by default). If the lookups
fail or pinning is disabled, it falls back to one `block/stat` per epoch. If an
epoch node is present its blob blocks were also uploaded in the same batch, so
this is a reliable proxy for overall IPFS upload completeness. Use `backfill-ipfs` to recover missing epochs.

**`-gaps` detail:**

```
── Epoch gaps (3 ranges · 15 epochs missing) ────────────────────────────
  132900 → 132905  (6 epochs)
  133100           (1 epoch)
  133500 → 133508  (9 epochs)
```

**`-monthly` detail:**

```
── Monthly breakdown ─────────────────────────────────────────────────────
  MONTH       EPOCHS       BLOBS       SIZE
  2024-01        234       5,432    696 MiB
  2024-02        310       7,210    924 MiB
  2024-03        690      15,814   2.00 GiB
```

---

## Database health check (health-check)

`health-check` analyzes the database for corruption — both the symptoms we have
hit in production and a broader family of invariant violations — and tells you
which command fixes each. It is **read-only** (no writes, no beacon, no IPFS for
the default tiers) and safe to run anytime, including on a live system or from
cron.

```bash
blobscan-ipld health-check            # tiers 0+1 (default)
blobscan-ipld health-check -tier 0    # SQL invariants only (instant)
blobscan-ipld health-check -tier 1 -samples 20
```

### What it checks, by tier

**Tier 0 — SQL invariants (instant, pure aggregate queries):**

| Check | Severity | Meaning |
|-------|----------|---------|
| `blob_count match` | FAIL | `ipld_epochs.blob_count` ≠ actual `ipld_blobs` row count (either direction). The original `blob_count=0` corruption is a special case. Fixed by `repair-epochs`. |
| `size_bytes match` | WARN | `ipld_epochs.size_bytes` ≠ SUM of blob sizes. `size_bytes` is approximate, so this is informational. |
| `network match` | FAIL | Blobs whose `network` differs from their epoch's `network` (possible because the epoch PK is global). |
| `orphan blobs` | FAIL | Blobs with no matching `(epoch, network)` epoch row. |
| `blob_index` | FAIL/WARN | Duplicate `blob_index` within an epoch (FAIL) or non-contiguous indices (WARN). |
| `epoch gaps` | WARN | Missing epoch ranges (data not indexed yet, not corruption). |
| `cursors` | WARN | Live/backfill cursor inversions vs. max epoch. |

**Tier 1 — offline CID recompute (CPU-only, no network):**

| Check | Severity | Meaning |
|-------|----------|---------|
| `meta_cid recompute` | FAIL | Recomputes each blob's `meta_cid` from its DB fields (`StoreBlobMetadata`) and compares to the stored value. This catches the **wrong-`meta_cid` corruption that `repair-epochs` cannot** (it trusts the DB). Fixed by `backfill-ipfs`. |
| `epoch root recompute` | FAIL | Rebuilds each epoch root CID from DB rows (`BuildEpochNode`) and compares to `ipld_epochs.cid`. Root mismatches **not** explained by an underlying `meta_cid` mismatch are reported separately (pure root corruption). |

Tier 1 cannot verify `data_cid` (the hash of the raw blob bytes, which aren't in
the DB) — it only checks well-formedness. True `data_cid` verification requires
re-fetching from the beacon, i.e. `backfill-ipfs`.

### Output and exit codes

Each check prints `PASS` / `WARN` / `FAIL` with a count and a few example
epochs, followed by a **Suggested remediation** block with the exact commands to
run. Skipped higher tiers are shown explicitly.

```
── blobscan-ipld summary ── mainnet health-check ──────────────────────────
── Tier 0  SQL invariants ─────────────────────────────────────────────────
  blob_count match FAIL   2 epochs (stored≠actual)  e.g. 453420 · 453424
  size_bytes match PASS
  network match    PASS
  orphan blobs     PASS
  blob_index       PASS
  epoch gaps       WARN   1 range · 40 epochs missing
  cursors          PASS
── Tier 1  offline CID recompute ──────────────────────────────────────────
  meta_cid recompute   FAIL   2 blobs wrong in 2 epochs  e.g. 453420 · 453424
  epoch root recompute FAIL   2 epochs (all correlate with meta_cid)
── Suggested remediation ──────────────────────────────────────────────────
  blobscan-ipld repair-epochs        # fix 2 blob_count mismatches
  blobscan-ipld backfill-ipfs -from 453420 -to 453420   # re-fetch & self-heal CIDs
  blobscan-ipld backfill-ipfs -from 453424 -to 453424   # re-fetch & self-heal CIDs
```

Exit codes: **0** = no FAIL (WARN allowed, so cron can treat WARN as healthy),
**2** = at least one FAIL, **1** = operational error (e.g. DB unreachable).

### Recommended workflow

1. `health-check` — see what's wrong and which remedy each issue needs.
2. `repair-epochs` — fix `blob_count` mismatches (rebuild from DB rows).
3. `backfill-ipfs -from X -to Y` — for epochs flagged by Tier 1 (wrong CIDs) or
   missing data; it re-fetches real beacon data, recomputes CIDs, and self-heals
   both the blob and epoch rows.
4. `health-check` again — confirm everything is `PASS`.

> `repair-epochs` only fixes `blob_count` and trusts the DB's stored CIDs, so it
> cannot detect or repair wrong-CID corruption. That is exactly what Tier 1 of
> `health-check` finds and what `backfill-ipfs` repairs.

---

## Uploading historical epochs to IPFS (backfill-ipfs)

If the indexer was previously run with `IPFS_SKIP_UPLOAD=true` (or without an
IPFS node configured), the DB contains correct CIDs but the actual IPLD blocks
were never uploaded to IPFS. Use the `backfill-ipfs` subcommand to recover:

```bash
# Upload all epochs stored in the DB
./blobscan-ipld backfill-ipfs

# Upload a specific range only
./blobscan-ipld backfill-ipfs -from 269568 -to 270000
```

**Requirements:**
- `IPFS_SKIP_UPLOAD` must be unset or `false` (an IPFS node must be reachable).
- `storage.postgres_dsn` must be set.
- `network.beacon_rpc` must be set — blob data is re-fetched from the beacon
  node because the raw 128 KiB bytes were never persisted locally.

**How it works:**

For each epoch in the range the command:
1. Loads blob metadata (commitment, CIDs, slot, etc.) from the DB.
2. Re-fetches the raw blob sidecars from the beacon node.
3. Re-runs the full `ProcessBlob` pipeline to produce `DataCID` and `MetaCID`.
4. **Compares freshly-computed CIDs against the DB values** — any mismatch is
   logged as an error (`backfill-ipfs: DataCID mismatch` / `MetaCID mismatch`).
   Upload continues with the newly-computed blocks and the DB is updated.
5. Uploads all blocks (blob data, blob metadata, epoch node, HAMT if any) to IPFS.
6. Updates the epoch row in the DB (idempotent).
7. Rebuilds `NetworkRoot` once at the end.

A single beacon RPC error on one epoch is logged and skipped; the rest of the
run continues. Use `-log-level debug` to see per-block IPFS upload progress.

**IPFS upload errors are retried indefinitely** (with `poll_interval` between
attempts) rather than skipping the epoch. This handles transient failures such
as the IPFS container being temporarily unreachable (e.g. Docker DNS not yet
resolving `ipfs` during startup). Because `block/put` is idempotent on Kubo,
resuming a partially-uploaded epoch is safe. The retry loop exits as soon as the
upload succeeds or the process receives a shutdown signal (SIGINT/SIGTERM).

**Beacon node custody window:**

Standard beacon nodes only retain blob sidecars for ~18 days (4096 epochs). For
epochs older than that, you need a beacon node configured as an archival node or
one that fetches blob history from a provider that retains full history.
Set the `network.beacon_rpc` to such an endpoint before running `backfill-ipfs`.

---

## Exporting blob CID references (export-blob-refs)

The `export-blob-refs` subcommand exports all blob CID references from the
local DB as a file that can be directly imported into blobscan's
`blob_data_storage_reference` table. Both CSV and PostgreSQL binary COPY
formats are supported.

```bash
# Export all blobs to a CSV file
./blobscan-ipld export-blob-refs -out /tmp/refs.csv

# Export in binary format (faster import, ~30% less I/O)
./blobscan-ipld export-blob-refs -binary -out /tmp/refs.bin

# Export a specific epoch range to stdout
./blobscan-ipld export-blob-refs -from 269568 -to 270000
```

**Flags:**

| Flag | Description |
|------|-------------|
| `-from N` | First epoch to export (default: 0) |
| `-to N` | Last epoch to export (default: max epoch in DB) |
| `-out PATH` | Output file path (default: stdout) |
| `-meta` | Include `meta_reference` column in output (default: off) |
| `-binary` | Write PostgreSQL binary COPY format instead of CSV (faster import) |

**Requirements:**
- `POSTGRES_DSN` must be set.

**Output formats:**

*CSV (default):* Three columns, with an optional fourth when `-meta` is set.

```
blob_hash,storage,data_reference
0x01ab…,ipfs,bafyrei…
```

*Binary (`-binary`):* PostgreSQL binary COPY format. Smaller files and
significantly faster import because Postgres skips CSV parsing and index
maintenance can be deferred. Use this for large exports (hundreds of MB+).

**Importing into blobscan:**

After the export finishes, the command prints ready-to-use `\copy` and
upsert instructions to **stderr**, adapted to the chosen format and flags.

CSV import:

```bash
psql "$BLOBSCAN_DATABASE_URL" -c "\copy blob_data_storage_reference(blob_hash, storage, data_reference) FROM '/tmp/refs.csv' WITH (FORMAT csv, HEADER true)"
```

Binary import (faster):

```bash
psql "$BLOBSCAN_DATABASE_URL" -c "\copy blob_data_storage_reference(blob_hash, storage, data_reference) FROM '/tmp/refs.bin' WITH (FORMAT binary)"
```

Upsert via a temp staging table (binary example):

```sql
CREATE TEMP TABLE staging (LIKE blob_data_storage_reference INCLUDING ALL);
\copy staging(blob_hash, storage, data_reference) FROM '/tmp/refs.bin' WITH (FORMAT binary);
INSERT INTO blob_data_storage_reference(blob_hash, storage, data_reference)
SELECT blob_hash, storage, data_reference FROM staging
ON CONFLICT (blob_hash, storage) DO UPDATE SET
  data_reference = EXCLUDED.data_reference;
```

**Performance tip for large imports:** drop indexes on `blob_data_storage_reference`
before loading and rebuild them after. This avoids per-row index maintenance:

```sql
-- Before import
DROP INDEX IF EXISTS <index_name>;

-- After import
CREATE INDEX <index_name> ON blob_data_storage_reference (...);
```

---

## Case study: migrating ~20M blob refs into a blobscan DB on Kubernetes

In July 2026 the full mainnet index built on a standalone server
(187,015 epochs / 20,090,012 blobs / 2.4 TiB of blob data on IPFS) was imported
into the staging blobscan instance running on Kubernetes (CloudNativePG
cluster on DigitalOcean). This section records the exact steps that worked,
and — equally important — the approaches that failed, so the production
import can skip the dead ends.

### Final working procedure

**1. Export in binary COPY format on the source machine:**

```bash
docker compose -f docker-compose.all.yml run --rm mainnet \
  export-blob-refs -binary -out /car/all_refs.bin
# 19,839,937 rows → 2.7 GB
```

**2. Ship the file via S3-compatible storage + presigned URL.**
Direct paths into the cluster all failed for a GB-scale file (see
"Difficulties" below). What worked: upload to S3, generate a
presigned URL, download from inside the cluster:

```bash
s3cmd put all_refs.bin s3://bucket/all_refs.bin
s3cmd signurl s3://bucket/all_refs.bin +86400
```

**3. Load and merge from a Kubernetes Job.**
Run the import as a `Job` (not `kubectl exec` — see difficulties), using the
CNPG **superuser** credentials from the `<cluster>-superuser` secret. The
job downloads the file, `\COPY`s it into a persistent staging table, and
merges it into `blob_data_storage_reference`:

```sh
# inside a postgres:17-alpine Job container
wget -q -O /tmp/refs.bin "<presigned-url>"

psql -h <cluster>-rw -U postgres -d <blobscan_db> <<'SQL'
CREATE TABLE refs_stage (
  blob_hash      TEXT NOT NULL,
  storage        TEXT NOT NULL,
  data_reference TEXT NOT NULL
);
SQL

psql -h <cluster>-rw -U postgres -d <blobscan_db> \
  -c "\COPY refs_stage FROM '/tmp/refs.bin' WITH (FORMAT BINARY)"

psql -h <cluster>-rw -U postgres -d <blobscan_db> <<'SQL'
CREATE INDEX IF NOT EXISTS refs_stage_blob_hash_idx ON refs_stage(blob_hash);

-- Big work_mem: the 20M x 20M hash join runs in a few batches instead of
-- spilling hundreds of temp files (default work_mem is 4MB).
SET work_mem = '256MB';
-- Skip per-row FK trigger checks; the JOIN already guarantees the parent
-- blob row exists. Requires superuser.
SET session_replication_role = replica;
-- Keep autovacuum from competing for I/O during the load.
ALTER TABLE blob_data_storage_reference SET (autovacuum_enabled = false);

-- ORDER BY is the critical line: sorted input walks the target PK btree
-- (blob_hash, storage) with locality instead of ~19M random cold-page
-- reads on network-attached storage.
INSERT INTO blob_data_storage_reference (blob_hash, storage, data_reference)
SELECT r.blob_hash, r.storage::blob_storage, r.data_reference
FROM refs_stage r
INNER JOIN blob b ON b.versioned_hash = r.blob_hash
ORDER BY r.blob_hash
ON CONFLICT DO NOTHING;

ALTER TABLE blob_data_storage_reference SET (autovacuum_enabled = true);
ANALYZE blob_data_storage_reference;
SQL
```

Result: `INSERT 0 19827501` in ~50 minutes (16 GB of WAL). Total IPFS refs
after the merge: 20,133,248.

**4. Clean up:** `DROP TABLE refs_stage;` (reclaims ~5 GB incl. index) and
delete the Job.

### Monitoring progress

The INSERT is a single transaction — `SELECT COUNT(*)` on the target table
does **not** move until commit, which makes a healthy load look stuck.
Track WAL generation instead (take the baseline LSN when the job starts):

```sql
SELECT pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), '<baseline_lsn>'));
```

Steady growth (~0.5 GB/min in this run) means rows are flowing. Also watch
`pg_stat_activity`: `wait_event = DataFileRead` is fine; `Lock /
transactionid` or `Lock / relation` means a stale session is in the way.

### Difficulties encountered (read before the production run)

1. **`kubectl cp` and `kubectl exec` stdin streaming cannot move GB-scale
   files.** Both ride the API server's websocket and died repeatedly with
   `websocket: close 1006 (abnormal closure)` after a few hundred MB.
   `kubectl port-forward` + local `psql \COPY` also dropped mid-transfer.
   Hence the S3 + presigned URL detour — a plain in-cluster HTTP download
   is not throttled by the API server at all.

2. **CNPG pods have a read-only root filesystem.** `/tmp` in the postgres
   pod is not writable; the only writable paths are the data and WAL
   volumes. Downloading into a separate Job pod sidesteps this entirely.

3. **Deleting a Kubernetes Job does NOT kill its Postgres backend.** Every
   aborted attempt left its `INSERT` session running server-side, holding
   locks that blocked the next attempt (`Lock / transactionid`). Always
   check `pg_stat_activity` after deleting a job and
   `pg_terminate_backend()` leftovers before retrying.

4. **Use the right enum cast.** Prisma maps the `BlobStorage` enum to a
   lowercase Postgres type: the cast is `storage::blob_storage`, not
   `storage::"BlobStorage"` (the latter fails with *type "BlobStorage" does
   not exist*).

5. **The app role cannot bypass FK triggers.** `SET session_replication_role
   = replica` and `ALTER TABLE ... DISABLE TRIGGER ALL` both fail with
   *permission denied* as the `blobscan` role. Use the CNPG superuser
   (secret `<cluster>-superuser`, user `postgres`).

6. **Stale planner stats hid the real workload.** `pg_stat_user_tables`
   claimed `blob` had ~1M rows; it actually had ~20M (the staging blobscan
   had long been fully indexed via its own indexer with google refs). The
   merge was therefore a 19.8M-row insert, not a 300K one — which changes
   every tuning decision. `EXPLAIN` (whose estimates come from a different,
   fresher path) revealed the true row count.

7. **The actual bottleneck was random btree I/O, not the join.** With
   `shared_buffers = 128MB` and a multi-GB PK index on the target table,
   inserting rows in hash order means a cold random page read per row from
   network-attached storage (weeks at the observed rate). A correlated
   `EXISTS` subquery, a plain hash join, and FK-trigger disabling all
   failed to fix it because none of them addressed insertion order.
   **`ORDER BY r.blob_hash` on the INSERT was the fix** — plus
   `work_mem = '256MB'` so the preceding hash join didn't spill into
   hundreds of temp-file batches.

8. **Temp spill filled the data volume.** The first hash-join attempt died
   with *No space left on device*: with 4MB `work_mem` the join spilled
   multi-GB temp files onto a data volume that was already 91% full. The
   volume was resized 60 → 100Gi (`databases/values/staging-db.yaml` in
   blobscan-infra, applied with `helmfile apply`; DigitalOcean expands PVCs
   online, no pod restart).

9. **The WAL volume resize turned out to be unnecessary.** We preemptively
   grew it 10 → 30Gi fearing 16 GB of WAL from one transaction, but CNPG
   archives and recycles WAL segments continuously — usage peaked around
   ~15% (4 GB) even while 16 GB of WAL flowed through. The volume that
   actually needs headroom is the **data** volume: temp spill files plus
   the target table roughly doubling (8 → ~16 GB with its indexes).

### Follow-on: promoting the `ipfs` refs from staging → production (2026-07-23)

The July import above loaded the full IPFS ref set into the **staging**
blobscan DB (`blobscan_mainnet_staging`). Promoting those `storage='ipfs'`
rows into **production** (`blobscan_mainnet_prod`) is a different shape of
transfer with one big simplification and a couple of new wrinkles.

**Key simplification — skip S3 entirely.** Both DBs are CNPG clusters in the
*same* Kubernetes cluster (namespaces `staging` and `mainnet`), so a Job pod
can reach both primaries over ClusterIP. The whole S3 / presigned-URL detour
(needed only because the July source was an external server) is unnecessary —
stream pod-to-pod with a single piped `\copy`, no file ever touching disk:

```sh
# inside a postgres:17-alpine Job in the mainnet namespace
SRC=postgresql://postgres:***@blobscan-staging-db-cluster-rw.staging.svc:5432/blobscan_mainnet_staging
DST=postgresql://postgres:***@blobscan-mainnet-db-cluster-rw.mainnet.svc:5432/blobscan_mainnet_prod

# 1. stream only the ipfs rows into a persistent staging table (BINARY, no disk)
psql "$SRC" -c "\copy (SELECT blob_hash, storage::text, data_reference FROM blob_data_storage_reference WHERE storage='ipfs') TO STDOUT (FORMAT binary)" \
| psql "$DST" -c "\copy refs_stage FROM STDIN (FORMAT binary)"

# 2. same tuned merge as the case study (superuser, ORDER BY pk, DO NOTHING)
psql "$DST" <<'SQL'
CREATE INDEX IF NOT EXISTS refs_stage_blob_hash_idx ON refs_stage(blob_hash);
SET work_mem = '256MB';
SET session_replication_role = replica;
ALTER TABLE blob_data_storage_reference SET (autovacuum_enabled = false);
INSERT INTO blob_data_storage_reference (blob_hash, storage, data_reference)
SELECT r.blob_hash, r.storage::blob_storage, r.data_reference
FROM refs_stage r
INNER JOIN blob b ON b.versioned_hash = r.blob_hash
ORDER BY r.blob_hash
ON CONFLICT (blob_hash, storage) DO NOTHING;
ALTER TABLE blob_data_storage_reference SET (autovacuum_enabled = true);
ANALYZE blob_data_storage_reference;
SQL
```

Result: streamed **20,748,315** rows pod-to-pod in ~90 s; the merge committed
`INSERT 0 20200521` (the rest were `DO NOTHING` skips — hashes prod already
had) in ~55 min / ~21 GB WAL. Prod `ipfs` refs: 547,185 → **20,749,328**.

**New wrinkles vs. the case study:**

1. **Cross-namespace secret.** The Job runs in `mainnet` but needs the
   *staging* cluster's superuser password, and k8s secrets don't cross
   namespaces. Copy it into the mainnet namespace first (delete it after):
   ```bash
   kubectl -n staging get secret blobscan-staging-db-cluster-superuser \
     -o jsonpath='{.data.password}' | base64 -d   # → copy into a mainnet-ns secret
   ```
2. **The merge runs longer than the July 50 min.** The production target
   table already held ~21M rows (`google` + `weavevm` + `ipfs`) sharing the
   `(blob_hash, storage)` PK btree, so the sorted-insert walk touches a much
   larger, colder index than staging's near-empty table did. ~55 min here.
   Still `IO/DataFileRead`, still healthy — just longer.
3. **A post-load autovacuum blocks the verification `COUNT(*)`.** As soon as
   the Job re-enables autovacuum, a ~15-min `VACUUM blob_data_storage_reference`
   runs to set the visibility map on 20M new pages, and it starves a full-scan
   `count(*)` of I/O (the planner uses a parallel **seq scan**, not the storage
   index, for `storage='ipfs'`). Don't fight it — the Job's own in-transaction
   verify (`dst ipfs rows(after)=…`) already prints the authoritative count at
   commit, before the vacuum starts. Cross-check with `pg_class.reltuples`
   instead of a live count if you need a number while the vacuum runs.
4. **Set `backoffLimit: 0`.** Same reason as case-study gotcha #3 — an
   auto-retried Job would spawn a second `INSERT` that blocks on the first's
   locks. On a clean exit no backend is left behind; if you *do* abort, check
   `pg_stat_activity` for leftover `refs_stage`/`INSERT` sessions and
   `pg_terminate_backend()` them before retrying.

The count drifting up slightly between copy and verify (staging had
20,748,315; prod ended at 20,749,328) is just the live prod indexer writing
new `ipfs` refs during the ~55-min run — expected for a point-in-time bulk
copy.

---

## Backfilling historical epochs

Use the `epoch` subcommand to process a single epoch and exit. This is useful for:
- Filling gaps in the DAG after a downtime.
- Testing the pipeline with a specific epoch.
- Debugging a problematic epoch.

```bash
# Process epoch 300000 only
./blobscan-ipld -n 300000 epoch
```

To backfill a range of epochs, set `GENERATOR_START_EPOCH` and run in
continuous mode with `GENERATOR_SKIP_EXISTING_EPOCHS=false`. The generator will process
all epochs from `start_epoch` to the current finalized epoch before entering
the normal poll loop.

```yaml
generator:
  # start_epoch defaults to 269568 on mainnet; override only if needed
  skip_existing_epochs: false
```

---

## Working with CAR files

### File naming

CAR files are written to:
```
<storage.car_dir>/<network>/<firstEpoch>-<lastEpoch>.car
```

Example: `/var/lib/blobscan-ipld/mainnet/car/mainnet/0-999.car`

### Importing a CAR file into IPFS

```bash
ipfs dag import mainnet/0-999.car
```

This adds all blocks from the CAR file to your local IPFS node without
pinning them. To also pin:

```bash
ipfs dag import mainnet/269568.car
ipfs pin add -r <EpochNodeCID>
```

### Verifying a CAR file

```bash
# Check the CAR header and list roots
ipfs-car inspect mainnet/269568.car
```

The `car.VerifyCARRoot` function in `car/exporter.go` can be called
programmatically to check that a CAR file's root CID matches the expected
`EpochNode` CID stored in PostgreSQL (`ipld_epochs.cid`).

### Sharing CAR files

CAR files are self-contained and can be distributed via any file transfer
mechanism (HTTP, BitTorrent, S3, etc.). Recipients can import them directly
into their IPFS node without needing to contact the original generator.

---

## Pinning strategies

Each epoch produces one independently-pinnable CID. There is no mutable root
or IPNS pointer — the source of truth for epoch CIDs is the PostgreSQL
`ipld_epochs` table.

> **There is no automatic sync.** IPFS pins are static — pinning a CID today
> does not cause new epochs to be pinned as the generator runs. To keep a
> replica up to date, you must run the pin command periodically (e.g. via
> cron) or run your own generator instance.

### Pin a single epoch

```bash
# Look up the CID from the database:
# SELECT cid FROM ipld_epochs WHERE epoch = 269568;

ipfs pin add -r <EpochNodeCID>
```

### Pin all epochs for a network (batch)

The `pin-existing` subcommand pins every epoch root in the DB that is not
already pinned. Use it once after upgrading to the pinning-on-by-default build
to protect epochs uploaded earlier (their blocks are in the datastore but
unpinned, so `ipfs repo gc` could collect them):

```bash
blobscan-ipld pin-existing            # pin all not-yet-pinned epoch roots
blobscan-ipld pin-existing -dry-run   # report counts without pinning
```

It asks the node about each epoch root with one keyed `pin/ls?arg=<cid>&type=recursive`
(`-check-workers`, default 8), never for the whole pin set: that call times out on a node with
millions of pins and is the work that has taken Kubo to the OOM killer. If the node cannot be
asked the command **stops with exit 1 and prints no count**; an earlier version carried on
with an empty set and reported `already_pinned=0` whatever was pinned (2026-12-22, on a node
with ~29M pins). Epochs with no root yet (an empty `cid`, a placeholder row) are skipped and counted as
`without_root`; `unparseable_cids` is only for a non-empty CID that does not parse. Measured
on mainnet (2026-12-23, node at ~1000% CPU): ~33 roots/s at 4 workers, **~200/s at 16
(189,405 roots in 14 min 51 s)**; the node is latency-bound, so raise `-check-workers`.
It skips already-pinned epochs, then pins the rest in parallel, retrying transient
failures. It only pins roots already present on the node — it does **not**
re-upload missing data; use `backfill-ipfs` for that.

Recursive `pin/add` is heavier than a block upload (Kubo walks the DAG), so it
runs at a gentler default concurrency and is **not** bound by `IPFS_TIMEOUT`.
Progress (`pinning: N/M (P%, F failed, I incomplete)`) prints to stderr. Flags:

| Flag | Default | Description |
|------|---------|-------------|
| `-workers N` | `4` | Parallel `pin/add` requests. Raise cautiously; too many recursive pins saturate the node. |
| `-verify-dag` | off | **Read-only.** For every epoch root (pinned or not: completeness does not depend on it, so the pin scan is skipped), walk its DAG with `refs -r --unique --offline` and list the epochs with a block missing from the local repo; pins nothing and exits (0 all complete, **2** some incomplete, 1 the node could not be asked, with no count). A root stored with `block/put?pin=true` is pinned recursively **without Kubo walking its DAG**, so `already_pinned` does not prove the blobs under it are in the repo; this does. Fix an incomplete epoch with `backfill-ipfs`. |
| `-verify-workers N` | `4` | With `-verify-dag`: parallel DAG walks. Each reads ~2 blocks per blob of the epoch (~300 for a normal epoch); keep it low on a busy node. |
| `-verify-sample N` | `0` | With `-verify-dag`: check only N random roots (0 = all). Use it first to measure the rate. |
| `-verify-from E`, `-verify-to E` | `0` (open) | With `-verify-dag`: only roots of epochs in `[E, E]` (inclusive). Splits a full check into chunks so a pod restart loses one chunk, not hours; the same range always gives the same roots. |
| `-pin-timeout D` | `2m` | Per-pin timeout; a pin exceeding it is retried. |
| `-retries N` | `2` | Retry attempts per epoch on transient failure. |
| `-limit N` | `0` | Attempt only the first N not-yet-pinned epochs (0 = all). Useful for reproducing a failure quickly. |
| `-dry-run` | `false` | Report counts without pinning. |

The run is resumable: any epochs that still fail after retries are listed in a
final warning (with the first error surfaced as a sample), and re-running
`pin-existing` skips everything already pinned and retries only the rest.

**Incomplete vs. failed.** Before each recursive pin, `pin-existing` runs an
offline `VerifyLocal` preflight (`refs -r ... offline=true`). If a child block
is missing from the local datastore the recursive pin would only hang fetching
it over bitswap until `-pin-timeout` fires — and retrying never helps, because
nothing changes between attempts. Such epochs are reported separately as
**incomplete** (not *failed*) and skipped immediately. They will keep showing up
on every re-run until the data is restored:

```
WARN some epochs have an incomplete local DAG; re-running won't help — re-upload them ...
  count=14 first=[453411 453412 ...]
```

To fix them, re-upload the listed epochs so the missing blocks are rewritten,
then pin:

```bash
blobscan-ipld backfill-ipfs -from 453411 -to 453429   # rewrite missing blocks
blobscan-ipld pin-existing                            # now the pins succeed
```

A genuinely *failed* (not incomplete) epoch is a transient error (slow node,
timeout); those are retried within the run and clear on a plain re-run. The
process exits non-zero if any epoch is left failed **or** incomplete.

Equivalent shell one-liner, if you prefer driving Kubo directly:

```bash
# Generate pin commands from the database and execute them:
psql "$DSN" -t -c "SELECT cid FROM ipld_epochs WHERE network = 'mainnet' ORDER BY epoch" \
  | xargs -I{} ipfs pin add -r {}
```

### Pin new epochs periodically (cron)

To keep a replica pinned as new epochs are processed, run a cron job that pins
any epochs not yet pinned locally:

```bash
#!/usr/bin/env bash
# pin-new-epochs.sh — run every few minutes via cron
DSN="postgres://user:password@localhost:5432/blobscan"

psql "$DSN" -t -A -c \
  "SELECT cid FROM ipld_epochs WHERE network = 'mainnet' ORDER BY epoch" \
| while read cid; do
    ipfs pin add -r "$cid" 2>/dev/null && echo "pinned $cid"
  done
```

`ipfs pin add` is idempotent — already-pinned CIDs are skipped instantly.

### Unpin an epoch

```bash
ipfs pin rm <EpochNodeCID>
ipfs repo gc
```

---

## Monitoring

The generator logs structured key-value pairs to stderr with visual symbols for clarity. Key log lines:

| Event | Symbol | Level | Key fields |
|-------|--------|-------|-----------|
| Startup banner | — | `INFO` | Engine initialization message |
| Beacon network verified | ✓ | `INFO` | Network name |
| State backend loaded | ✓ | `INFO` | Backend type and path |
| Genesis time loaded | ✓ | `INFO` | Network genesis timestamp |
| Parallel processing enabled | ┌─ | `INFO` | Live and backfill cursors |
| Live processing started | ▶ | `INFO` | Network, poll interval |
| New finalized epochs | ▲ | `INFO` | Count and epoch range |
| Backfill started | ⟲ | `INFO` | Epoch range, total count |
| Epoch built (live) | ● | `INFO` | `cid`, `rpc_requests`, blob count |
| Epoch built (backfill) | ■ | `INFO` | `cid`, `rpc_requests`, blob count |
| IPFS upload disabled | ⊘ | `INFO` | — |
| IPFS upload complete | — | `DEBUG` | `epoch`, `blocks` |
| IPFS recursive pin starting | — | `DEBUG` | `cid` |
| IPFS recursive pin complete | — | `DEBUG` | `cid`, `elapsed` |
| No new finalized epochs | — | `DEBUG` | Finalized epoch, cursor |
| Any processing error | ✗ | `ERROR` | Error details |

**RPC Request Counting:** The `rpc_requests` field in epoch-built logs shows the cumulative count of all HTTP requests made to the beacon node since startup. This includes:
- Finality checkpoints (1 per live tick + 1 startup)
- Blob sidecars (32 per epoch processed)
- Network verification (1 startup)
- Genesis time fetch (1 startup)

This counter is useful for tracking and comparing with your billing dashboard if you use a remote RPC provider.

### Example log output

```
time=2024-03-15T10:00:00Z level=INFO msg="
╔═══════════════════════════════════════════════════════════╗
║                  blobscan-ipld engine                    ║
║         Building IPLD DAGs from Ethereum blobs           ║
╚═══════════════════════════════════════════════════════════╝"
time=2024-03-15T10:00:01Z level=INFO msg="✓ Beacon network verified" network=mainnet
time=2024-03-15T10:00:01Z level=INFO msg="✓ Genesis time loaded" genesis_time=2020-12-01T12:00:23Z
time=2024-03-15T10:00:01Z level=INFO msg="▶ Live processing started [mainnet] — polling every 12s"
time=2024-03-15T10:00:02Z level=INFO msg="▲ 33 epochs finalized [269568 .. 269600]"
time=2024-03-15T10:00:02Z level=INFO msg="● Epoch 269568 built [28 blobs]" cid=bafyreid... rpc_requests=35
time=2024-03-15T10:00:03Z level=INFO msg="● Epoch 269569 built [31 blobs]" cid=bafyreia... rpc_requests=68
time=2024-03-15T10:00:04Z level=INFO msg="⟲ Backfill: 100 epochs [134500 → 134599]"
time=2024-03-15T10:00:05Z level=INFO msg="■ Epoch 134500 built [45 blobs]" cid=bafyreif... rpc_requests=3235
...
```

Note: `rpc_requests` shows cumulative request count since startup.

### Metrics

In `serve` mode the API exposes a Prometheus endpoint at `GET /metrics` on the
`GENERATOR_API_LISTEN` address (`:8080` by default). No extra configuration is
required. The endpoint is unauthenticated — restrict it at the ingress /
reverse-proxy layer if the API is publicly exposed.

Two kinds of series are exported:

**Live in-process instruments** (updated by the pipeline; reset on restart):

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `blobscanipld_blobs_processed_total` | counter | `network`, `source` | Blobs processed. `source` = `live`, `backfill`, `push`, `backfill-ipfs`. |
| `blobscanipld_epochs_processed_total` | counter | `network`, `source`, `result` | Epochs processed. `result` = `built`, `empty`, `skipped`, `failed`. |
| `blobscanipld_epoch_build_duration_seconds` | histogram | `network` | Time to fetch and build an EpochNode (excludes IPFS upload). |
| `blobscanipld_ipfs_upload_duration_seconds` | histogram | — | Time to upload one blockstore (epoch or blob) to IPFS. |
| `blobscanipld_ipfs_blocks_uploaded_total` | counter | — | Total IPLD blocks uploaded to IPFS. |
| `blobscanipld_ipfs_pin_total` | counter | `result` | Pin attempts. `result` = `ok`, `failed`, `skipped`. |
| `blobscanipld_network_root_rebuild_duration_seconds` | histogram | — | Time to rebuild and upload the NetworkRoot. |
| `blobscanipld_http_request_duration_seconds` | histogram | `method`, `path`, `status` | API request latency. `path` is the matched route (unknown paths collapse to `other`). |

**Scrape-time gauges** (queried on every scrape; reflect durable state and survive restarts):

| Metric | Type | Labels | Meaning |
|--------|------|--------|---------|
| `blobscanipld_epochs_indexed` | gauge | `network` | Epochs stored in the database. |
| `blobscanipld_empty_epochs` | gauge | `network` | Indexed epochs whose stored `blob_count` is zero. **Includes epochs not finalized yet** (their count stays 0 until `finalize-epoch`), so it overstates truly empty epochs: use `epochs_without_root` for the backlog. |
| `blobscanipld_epochs_without_root` | gauge | `network` | Epochs that have blobs but no EpochNode root yet (`cid = ''`; `finalize-epoch` has not run for them). Every such row has blobs, since the first blob inserted creates it (300 of 300 sampled on mainnet, 2026-12-23). Steady state is 1 to 3, the epochs still receiving blobs; mainnet had 38,824 in the push mode, which nothing finalizes. They are protected only by the pin of each blob, not by a root. |
| `blobscanipld_oldest_epoch_without_root` | gauge | `network` | Lowest such epoch; 0 when there is none. |
| `blobscanipld_blobs_indexed_total` | gauge | `network` | Total blobs indexed. |
| `blobscanipld_indexed_size_bytes` | gauge | `network` | Approximate total indexed blob-data size. |
| `blobscanipld_first_epoch` / `blobscanipld_last_epoch` | gauge | `network` | Lowest / highest indexed epoch. |
| `blobscanipld_epoch_gap_count` | gauge | `network` | Missing epochs between first and last indexed. |
| `blobscanipld_live_cursor` / `blobscanipld_backfill_cursor` | gauge | `network` | Live / backfill processing cursors. |
| `blobscanipld_ipfs_repo_size_bytes` | gauge | — | IPFS repository size. |
| `blobscanipld_ipfs_storage_max_bytes` | gauge | — | IPFS configured maximum storage. |
| `blobscanipld_beacon_rpc_requests_total` | counter | — | Cumulative RPC requests to the beacon node (same value as the `rpc_requests` log field). |
| `blobscanipld_beacon_rpc_429_total` | counter | — | HTTP 429 (rate-limited) responses from the beacon node. |
| `blobscanipld_scrape_db_up` / `blobscanipld_scrape_ipfs_up` | gauge | — | `1` if that backend was reachable during the last scrape, else `0`. The DB / IPFS / beacon series above are omitted when the corresponding backend is disabled or unreachable. |

The standard Go runtime (`go_*`) and process (`process_*`) collectors are also
exported.

Sample Prometheus scrape config:

```yaml
scrape_configs:
  - job_name: blobscan-ipld
    static_configs:
      - targets: ["blobscan-ipld:8080"]
```

---

## Upgrading

The state format is stable (both DB and file). To upgrade the binary:

1. Stop the running generator (`SIGTERM`).
2. Replace the binary.
3. Restart — it will resume from the last processed epoch.

If the IPLD node format changes (e.g. new fields added to `EpochNode`), the
CIDs of previously-built nodes will differ. In that case you must either:
- Accept that old and new ranges use different schemas (they remain valid IPLD).
- Re-process historical epochs with `skip_existing_epochs: false` and
  `start_epoch: 0` to rebuild the entire DAG with the new format.

## Troubleshooting

### `repair-epochs` / generator appears stuck after "IPFS upload complete"

Symptom: the process logs `IPFS upload complete` for an epoch and then makes no
further progress for a long time, while the Kubo daemon shows continuous
`dht/RtRefreshManager` and `failed to identify peer` activity.

Cause: after uploading blocks, the generator issues a **recursive pin**
(`pin/add?recursive=true`). A recursive pin walks the whole DAG and will block
trying to fetch any child block that is missing from the local datastore — over
bitswap/DHT, potentially indefinitely if no reachable peer has it. The daemon's
DHT/identify warnings are it trying (and failing) to find that block on the
network. This is not a hang in our code; it is the pin waiting on the network.

Why a block can be missing during **repair specifically**: `repair-epochs`
reconstructs the epoch node from the DB *without loading blob data*
(`reconstructFromDB` sets `Data: nil`, keeping only the precomputed `DataCID`).
So the repair upload writes the epoch root, blob **metadata**, and index nodes —
but **not the blob data blocks**. The recursive pin then expects every `DataCID`
to already be on the node. For epochs that were corrupted with `blob_count=0`,
the original failure that zeroed the count often also skipped the data upload,
so the data block is neither local nor on the network → the pin hangs forever.

What protects against it (current code):
- Before pinning, `uploadAndPin` calls `VerifyLocal` — `refs -r` with
  `offline=true` — to confirm the whole DAG is present locally. If any block is
  missing it logs `skipping pin: epoch DAG not fully present locally` naming the
  CID and moves on, instead of hanging. Both verify and pin are bounded by a 30s
  context timeout.
- **`repair-epochs` integrity guard (strict by default):** because repair
  rebuilds from DB metadata without re-fetching blob data, it cannot tell when
  that metadata is itself wrong — it would compute and persist a *wrong* epoch
  root (observed on epochs whose stored `meta_cid`/`size_bytes` was corrupt).
  After uploading, repair now runs `VerifyLocal` on the rebuilt root and, if any
  block is unresolved, **fails the epoch instead of saving a bad root**, with:
  `integrity check failed (DB metadata likely wrong or blob data missing) — run
  backfill-ipfs ...`. Pass `-no-verify` to restore the old trust-the-DB
  behavior. The proper fix for a flagged epoch is `backfill-ipfs`, which
  re-fetches real beacon data, recomputes CIDs, and self-heals the DB rows.
- `SaveEpoch` in the repair loop runs on a context detached from cancellation
  (`context.WithoutCancel`), so a Ctrl+C during the best-effort pin can no
  longer poison the durable `blob_count` fix (previously this surfaced as
  `save epoch: context canceled` and `repaired=0`).
- The IPFS client logs `ipfs: recursive pin starting` / `... complete` with
  elapsed time (INFO), and `ipfs: block upload starting/complete` (DEBUG). If
  you see "starting" with no "complete", the pin is the culprit.

To diagnose:
```bash
# Confirm the daemon is alive (API only accepts POST; a GET returns 405 — that
# is NOT an outage):
docker compose exec mainnet sh -c \
  'wget -qO- --post-data= http://ipfs:5001/api/v0/version'

# Watch recursive-pin timing live (rebuild the image first if needed):
docker compose logs -f mainnet | grep "recursive pin"

# Find the exact block the daemon is waiting on from the network right now:
docker compose exec ipfs ipfs bitswap wantlist

# Walk an epoch root locally; the first CID it cannot resolve is the missing one
# (replace with the cid from the "pin epoch failed" log):
docker compose exec ipfs ipfs refs -r --offline <epoch-root-cid>

# Cross-check the epoch's blob data CIDs in Postgres:
docker compose exec mainnet sh -c 'psql "$POSTGRES_DSN" -t -A -c \
  "SELECT blob_index, data_cid FROM ipld_blobs WHERE network='\''mainnet'\'' AND epoch=<N>;"'
```

Fixes:
- Rebuild/redeploy so the running binary has the verify-before-pin guard.
- If the missing block is a blob **data** block, the data was never uploaded for
  that epoch. Re-upload it (e.g. `backfill-ipfs` for the epoch range, which
  fetches blob data and uploads it) so the data block exists locally; then
  `repair-epochs` can pin successfully.
- If you do not want pins to wait on the network at all, pin offline or disable
  `pin_on_add` and pin separately (see [Pinning strategies](#pinning-strategies)).

### IPFS node has no network after a reboot ("network is unreachable")

Symptoms — Kubo logs flood with DNS/dial failures and bootstrap gives up,
while the container still reports `healthy` (the `ipfs id` healthcheck does not
need the network):

```
WARN swarm2 Failed to resolve addr {"addr": "/dnsaddr/bootstrap.libp2p.io",
  "err": {"Err":"dial udp 1.1.1.1:53: connect: network is unreachable", ...}}
ERROR cmd/ipfs failed to bootstrap (no peers found): consider updating Bootstrap or Peering section of your config
```

"network is unreachable" (rather than a timeout) means the container has no
route out at all — it is not a DNS, Kubo config or peer problem.

Diagnose on the host:

```bash
# Empty "{}" = the container is not attached to any Docker network
docker inspect -f '{{json .NetworkSettings.Networks}}' blobscan-ipld-ipfs-1

# Why the network setup failed at boot
journalctl -b -u docker --no-pager | grep -iE 'failed to (start|bind|set up)'
```

Root cause seen on `tango` (2026-11-06): after a host reboot Docker started the
ipfs container before Tailscale was up. The `IPFS_API_EXTRA_BIND` port
(`100.90.1.2:5001`, the `tailscale0` address) could not be bound yet:

```
failed to set up container networking: driver failed programming external
connectivity on endpoint blobscan-ipld-ipfs-1: failed to bind host port
100.90.1.2:5001/tcp: cannot assign requested address
```

The container was then started again and came up attached to no network (loopback only).
Host networking, IP forwarding and Docker's nftables rules were all fine.

Fix (once the bind IP exists — check with `ip -br addr | grep tailscale0`):

```bash
docker compose up -d --force-recreate ipfs   # data lives in the volume; safe
```

Prevent it on the next reboot — let Docker bind addresses that are not yet
assigned:

```bash
echo 'net.ipv4.ip_nonlocal_bind=1' | sudo tee /etc/sysctl.d/99-nonlocal-bind.conf
sudo sysctl --system
```

Ordering `docker.service` after `tailscaled.service` (systemd drop-in with
`After=`/`Wants=tailscaled.service`) is an alternative, but less reliable:
tailscaled can be running before the IP is actually assigned.
