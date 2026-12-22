# pg vs pgx Benchmarks

Compares Baf's `github.com/twharmon/pg` driver against Go's `github.com/jackc/pgx/v5` (`v5.13.0`).

## Quick Start

Run against the built-in PG v3 wire-protocol mock server (zero external setup, isolates driver + codec + pool overhead over loopback TCP):

```bash
./bench/run.sh
```

Run against an existing PostgreSQL instance (seeds `pg_bench_users` with 1,000 rows unless `--skip-seed` is passed):

```bash
PGHOST=127.0.0.1 PGPORT=5432 PGUSER=postgres PGPASSWORD=secret PGDATABASE=postgres \
    ./bench/run.sh --postgres
```

Run against an ephemeral PostgreSQL container via `podman`:

```bash
./bench/run.sh --podman
```

Override compiler or benchmark settings with env vars / flags:

```bash
BAF_BIN=/path/to/baf ./bench/run.sh --iters 5000 --warmup 200 --pool-max 8 --cases query_1row,prep_1row,pool_1row_c8
```

## Drivers Compared

- **`baf`**: `github.com/twharmon/pg` (default per-connection statement cache, binary format for supported OIDs, and compile-time struct decoding via `query<T>()`), compiled with `baf build --optimized --cpu native`.
- **`pgx-exec`**: `pgx/v5` with `QueryExecModeExec` (extended protocol, unnamed statement, text format, caches disabled).
- **`pgx-default`**: `pgx/v5` default (`QueryExecModeCacheStatement`: automatic statement cache + binary format for known OIDs).

## Cases

| Case | Description | Notes |
| --- | --- | --- |
| `ping` | `conn.ping()` / `conn.Ping(ctx)` | Both send simple empty query `;`. |
| `exec_update` | `UPDATE pg_bench_users SET score = $1, active = $2 WHERE id = $3` | 3 typed params (`float8`, `bool`, `int8`), parses `CommandTag`. |
| `query_1row` | Single-row `SELECT` (5 cols incl. nullable `text`) | Auto-cached on `baf` and `pgx-default`; uncached on `pgx-exec`. |
| `prep_1row` | Explicitly prepared single-row `SELECT` | Binary result format on both `baf` and `pgx`. |
| `query_100rows` | 100-row `SELECT` (`500` cols/iter) | Auto-cached on `baf` and `pgx-default`; uncached on `pgx-exec`. |
| `prep_100rows` | Prepared 100-row `SELECT` | Binary result format on both `baf` and `pgx`. |
| `prep_1000rows` | Prepared 1,000-row `SELECT` (`5,000` cols/iter) | Streaming row decode and allocation/GC pressure. |
| `tx_exec` | `BEGIN` + `UPDATE` + `COMMIT` | Transaction round-trip overhead. |
| `pool_1row_c1` | Pooled 1-row `SELECT`, 1 worker | Pool acquire/release overhead. |
| `pool_1row_c8` | Pooled 1-row `SELECT`, 8 workers, `max_conns=8` | Concurrent throughput without contention. |
| `pool_1row_c32` | Pooled 1-row `SELECT`, 32 workers, `max_conns=8` | Pool contention behavior (FIFO waiter queue vs `puddle`). |
| `connect_close` | Fresh TCP connect + startup + `Terminate` + close | Handshake, SCRAM-SHA-256 auth (real Postgres), and teardown overhead. |

All row-returning cases compute a commutative checksum across every decoded column so the runner verifies `baf`, `pgx-exec`, and `pgx-default` decoded identical results.

## Compiler Note

`github.com/twharmon/pg` uses generic enums (`pub type Nullable<T> enum`) and fallible push iterators. `bench/run.sh` uses `$BAF_BIN` if set, otherwise `baf` on `PATH` if it can check the repo, otherwise `../baf/build/compiler/baf` with matching `BAF_STD_DIR` and `BAF_RUNTIME_LIB`.
