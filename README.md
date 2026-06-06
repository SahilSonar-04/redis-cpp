# Redis Clone — C++23

A from-scratch, production-grade Redis-compatible server written in C++23, built as part of the [CodeCrafters "Build Your Own Redis"](https://codecrafters.io/challenges/redis) challenge. The server speaks the Redis Serialization Protocol (RESP), handles concurrent clients, replicates to replicas, and persists data to disk — covering most of what makes Redis useful in production.

---

## What's Implemented

### Core Protocol — RESP Parser & Encoder
- Full RESP2 parser supporting inline commands, bulk strings, and arrays
- Encoders for every response type: simple strings, bulk strings, null bulk strings, integers, arrays, null arrays, and errors
- Inline command support (e.g. bare `PING` without framing)

### Key-Value Store
- `SET` / `GET` with optional `EX` (seconds) and `PX` (milliseconds) TTL
- `INCR` with integer overflow detection
- `KEYS *` for key enumeration
- `TYPE` for key type introspection
- Lazy expiry — keys are evicted on access once their TTL elapses

### Lists
- `RPUSH`, `LPUSH`, `LRANGE`, `LLEN`, `LPOP` (single and count variants)
- `BLPOP` — blocking pop with configurable timeout; unblocks instantly when another client pushes to the watched key

### Sorted Sets (ZSet)
- `ZADD`, `ZRANK`, `ZRANGE`, `ZCARD`, `ZSCORE`, `ZREM`
- Members kept sorted by score at all times using in-place sort after each mutation

### Streams
- `XADD` with auto-generated IDs (`*`), partial IDs (`ms-*`), and explicit IDs; rejects out-of-order or zero IDs
- `XRANGE` with `-` / `+` boundary shorthands
- `XREAD` with both non-blocking and blocking (`BLOCK`) variants; supports `$` to read only new entries

### Pub/Sub
- `SUBSCRIBE`, `UNSUBSCRIBE`, `PUBLISH`
- Clients entering subscribed mode are gated — only pub/sub commands are accepted
- Fan-out delivery to all subscribers of a channel

### Transactions (MULTI/EXEC)
- `MULTI` / `EXEC` / `DISCARD` — commands queued and executed atomically
- `WATCH` / `UNWATCH` — optimistic locking; if a watched key is modified by another client before `EXEC`, the transaction aborts with a null-array response
- `DISCARD` clears watched keys, resetting the optimistic lock state
- Version-based dirty tracking (`key_versions` map) rather than a simple boolean flag, making it correct across nested watch scenarios

### Geospatial
- `GEOADD`, `GEOPOS`, `GEODIST`, `GEOSEARCH`
- Coordinates encoded to 52-bit geohash integers via interleaved bit (Morton code) encoding
- Haversine formula for great-circle distance; supports `m`, `km`, `mi`, `ft` units

### Authentication & ACL
- `AUTH` command with SHA-256 password hashing (via embedded PicoSHA2)
- `ACL WHOAMI`, `ACL GETUSER`, `ACL SETUSER` for runtime user management
- `nopass` mode (default) and password-protected mode
- Auth gate on every command — unauthenticated clients get `NOAUTH` errors

### Replication
- Master/replica architecture via `--replicaof` flag
- Full handshake: `PING` → `REPLCONF listening-port` → `REPLCONF capa psync2` → `PSYNC`
- RDB snapshot transfer on initial sync (empty RDB baseline)
- Write propagation — every `SET` on master is forwarded to all replicas in RESP format
- `REPLCONF ACK` / `WAIT` for replica offset tracking and synchronization confirmation

### RDB Persistence
- Loads binary RDB files on startup; parses the key-value section including `0xFC` (ms expiry) and `0xFD` (second expiry) prefixes
- Skips expired keys during load

### AOF (Append-Only File) Persistence
- Enabled via `--appendonly yes`; configurable directory, filename, and fsync policy (`always` / `everysec`)
- On startup: reads the manifest file to find the active incremental AOF (type `i`), then replays every RESP command in order to restore state
- Only write commands (`SET` and variants) are logged — read-only commands (`GET`, `PING`, `ECHO`, `CONFIG GET`, etc.) are filtered out
- Manifest file created automatically if absent; directory created with `std::filesystem`

### Concurrency Model
- One thread per client (`std::thread` + detach)
- Single global mutex protecting all shared state — straightforward to reason about, no lock-order bugs
- Race-condition-free client initialization: `authenticated_clients` entry is set under the lock before the client's first command is processed

### CONFIG
- `CONFIG GET` for `dir`, `dbfilename`, `appendonly`, `appenddirname`, `appendfilename`, `appendfsync`

---

## Architecture

```
main.cpp          — arg parsing, AOF/RDB setup, accept loop
server.cpp        — per-client dispatch (all command routing lives here)
commands.cpp      — execute_command(): SET / GET / INCR core logic + AOF write + replication fanout
store.cpp/h       — all global state (kv_store, expiry, lists, zsets, streams, pub/sub, tx, auth, replication config)
persistence.cpp   — load_rdb(), load_aof() for startup recovery
replication.cpp   — connect_to_master(), apply_replica_command()
resp.cpp          — RESP encoder/decoder, send_resp()
geo.cpp           — geohash encode/decode, haversine distance
utils.cpp         — current_time_ms(), score_to_string(), sha256(), to_upper()
```

---

## Build & Run

**Requirements:** CMake 3.13+, vcpkg, a C++23-capable compiler (GCC 13+ or Clang 16+)

```bash
cmake -B build -S . -DCMAKE_TOOLCHAIN_FILE=${VCPKG_ROOT}/scripts/buildsystems/vcpkg.cmake
cmake --build ./build
./build/server --port 6379
```

Or with all options:

```bash
./build/server \
  --port 6379 \
  --dir /var/lib/redis \
  --dbfilename dump.rdb \
  --appendonly yes \
  --appenddirname appendonlydir \
  --appendfilename appendonly.aof \
  --appendfsync always \
  --replicaof 127.0.0.1 6380
```

Compatible with `redis-cli` — connect normally:

```bash
redis-cli -p 6379 SET foo bar
redis-cli -p 6379 GET foo
```

---

## Technical Highlights

- **Zero external dependencies** beyond ASIO (for threading primitives) and the vendored single-header PicoSHA2 — no Boost, no protobuf, no frameworks
- **RESP self-framing** used consistently for both client protocol and AOF replay, eliminating a separate file format
- **Optimistic locking** implemented correctly using per-key version counters rather than a single dirty bit, handling the case where `DISCARD` must reset watch state without incorrectly aborting a subsequent `MULTI`
- **Morton code geohashing** — coordinates encoded as interleaved 52-bit integers, matching Redis's geospatial encoding, enabling range queries over a sorted set
- **AOF manifest** pattern mirrors real Redis: the server reads a manifest to find which file to replay, not a hardcoded path — making filename rotation possible without code changes