# duckdb-spanner

Rust DuckDB extension for querying Google Cloud Spanner databases.

## Build & Test

```sh
cargo check                    # type-check
cargo test --features static-extension # unit tests + integration tests (requires Docker)
cargo test --features static-extension test_name           # run a single test by name substring
cargo build --release --features loadable-extension  # build loadable extension (.so/.dylib)
```

### SQLLogicTest (extension-ci-tools)

Requires Docker (Colima on macOS) for the Spanner emulator. `make test_release` starts the emulator, seeds the test database (`tests/setup_sqllogic_db.sh`), and runs `test/sql/*.test`.

Normal, debug, offline and PEG runs share `scripts/run_sqllogictest_checked.py`: a file parser error fails the gate even when the upstream runner exits zero. Do not bypass this guard when collecting acceptance evidence.

```sh
make configure                 # venv + duckdb_sqllogictest-python (once)
make release test_release      # build extension + emulator + seed + test/sql/*.test
make test                      # alias for test_release
make test_debug                # debug build + tests
```

On macOS with Colima, set `DOCKER_HOST=unix://$HOME/.colima/default/docker.sock` if Docker is not on the default socket.

Tests live in `test/sql/` (SQLLogicTest format): `spanner_smoke.test`, `spanner_query.test`, `spanner_scan.test`, `spanner_scalars.test`, `spanner_params.test`, `spanner_tables.test`, `spanner_replacement_scan.test`, `spanner_ddl.test`, `spanner_copy.test`, `spanner_variant.test`, `spanner_table_sql.test`. The runner loads the built extension via `--external-extension build/release/spanner.duckdb_extension`. Use `require spanner` in tests to load it. Emulator tests use `SPANNER_EMULATOR_HOST` (default `localhost:9010`) and `SET allow_extensions_metadata_mismatch=true` when loading via `--external-extension`.

**Run shared-emulator tests serially.** Only one of `make test`, `make test_release`, or `make test_debug` should hit the shared Spanner emulator at a time; concurrent runs cause flaky `Session not found` errors. Rust integration tests use testcontainers-managed emulators and can run independently. For a clean slate: `make emulator-stop && make emulator-start`.

### Rust integration tests

Integration tests use testcontainers to spin up a Spanner emulator.
Docker (Colima on macOS) must be running. `RUST_TEST_THREADS=4` is set in `.cargo/config.toml`.

## Architecture

- **Table functions**: `spanner_query` (SQL), `spanner_query_plan` (read-only PLAN), `spanner_scan` (Read API), experimental `spanner_table_sql` (GoogleSQL SQL with narrow native INT64 filter pushdown), `spanner_ddl`/`spanner_ddl_async`, `spanner_operations`, `spanner_tables`
- **Scalar functions**: `spanner_value`, `spanner_typed`, `spanner_params`, `interval_to_iso8601` (native v2 scalar callback; replaces former SQL macros)
- **COPY TO**: `FORMAT spanner` via DuckDB Copy Function C API
- **Config options**: registered via DuckDB Config Options C API (`src/config.rs`)
- **SQL macros**: `src/macros.sql` (loaded at extension init)
- Native C API v2 entrypoint through exact-pinned `duckdb-neo` in `src/lib.rs`; public Context settings are copied into owned bind snapshots. No private BindInfo/vector layout casts.
- `register_spanner_extension(&Extension)` registers config first, then COPY/scalars/table functions/macros, with replacement scan last. Config duplicates reject retries after partial initialization; v2 macro registration has no batch rollback and temporary user macros may shadow extension names.

## Google Cloud Rust client

`Cargo.toml` depends on the official `googleapis/google-cloud-rust` Spanner crates.
Partitioned reads and queries use the official partition APIs in `src/query.rs` and `src/scan.rs`; no local client fork is required.

The upstream crates are currently consumed from a pinned git revision. Keep all `google-cloud-*` crate revisions aligned when updating them.

### Updating the pinned revision

1. Replace the revision on every direct `google-cloud-*` dependency sourced from `googleapis/google-cloud-rust` in `Cargo.toml`; do not mix revisions.
2. Run `cargo check` to refresh `Cargo.lock`, then run `make check-google-cloud-rust`. The guard checks the direct revision alignment and the normal dependency graph for every target, rejecting `aws-lc-rs` and `aws-lc-sys` so the Windows MinGW artifact remains buildable.
3. Run `cargo fmt --check`, `cargo test --features static-extension --lib`, and `cargo clippy --features loadable-extension`.
4. Run `make configure release test_release` and `cargo test --features static-extension --test integration_test` serially because both use the Spanner emulator.
5. Before merging, verify the distribution pipeline's platform-artifact matrix, including Windows MinGW, and both emulator jobs (`SQLLogicTest` and `Rust integration tests`).

## Test infrastructure

`tests/spanemuboost/mod.rs` is a Rust port of [apstndb/spanemuboost](https://github.com/apstndb/spanemuboost).
Design separates emulator (container + instance) from database creation:

- `SpanEmuBoost` = container + instance (shared across all tests)
- `SpanEmuDatabase` = individual database (via `create_database`)

Tests use separate databases for isolation:
- `get_gsql_db()` / `get_pg_db()` -- read-only tests (pre-created tables + seed data)
- `get_gsql_ddl_db()` / `get_pg_ddl_db()` -- DDL tests (empty, no schema conflicts)
- `get_pg_copy_db()` -- PG COPY TO tests

Both GoogleSQL and PostgreSQL dialect databases coexist on the same emulator instance.

## Dialect support

Supports both GoogleSQL and PostgreSQL dialect (auto-detected from Spanner metadata).
PG table names cannot start with `pg_` prefix.

## Experimental DuckDB 2 C API v2 migration

The native backend is `duckdb-neo =0.20001.0`, engine 2.0.1. Existing 1.5.6 and 2.0.0 artifacts remain ABI-incompatible; never relabel them. Rust tests use `--features static-extension` to invoke the same v2 entrypoint through DuckDB's static descriptor. The classic duckdb-rs dev dependency is only a client driving those tests. Loadable builds use `--features loadable-extension`; these two features are mutually exclusive. Check both production and test modes:

```sh
cargo clippy --lib --features loadable-extension -- -D warnings
cargo clippy --all-targets --features static-extension -- -D warnings
cargo test --features static-extension --lib
cargo test --features static-extension --test integration_test
```

COPY's Spanner row commit cap is `mutation_batch_size` (1..80000, default 1000). Generic engine `BATCH_SIZE` is a separate hint and cannot be read by format bind. Decode engine-retained input and commit bounded windows only in flush; batch/finalize must not commit. Preserve earlier-confirmed rows and unknown-final-batch outcome errors. v2 uses PEG by default; `make test_peg_parser` is a checked mirror profile, not a second parser or a call to the removed activation procedure.
