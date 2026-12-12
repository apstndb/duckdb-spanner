# duckdb-spanner

A DuckDB extension for querying [Google Cloud Spanner](https://cloud.google.com/spanner) databases directly from DuckDB.

> **Experimental**: This extension is under active development. The API (function signatures, named parameters, configuration) may change without notice between versions. Do not depend on backward compatibility.

Both **GoogleSQL** and **PostgreSQL** dialect databases are supported transparently. Dialect detection is automatic on normal endpoints. When an older or custom endpoint does not support `INFORMATION_SCHEMA.DATABASE_OPTIONS`, pass `dialect := 'googlesql'` or `dialect := 'postgresql'` to `spanner_scan` or `spanner_tables`, or `dialect 'googlesql'` / `dialect 'postgresql'` to `COPY ... FORMAT spanner`.

## Prerequisites

- [Rust](https://rustup.rs/) 1.91 or later
- [DuckDB](https://duckdb.org/docs/installation/) CLI (for running the extension)
- Python 3 (for `make extension` metadata appending)
- Make
- `cargo-sweep` (recommended for cleaning stale build artifacts)

On macOS, prefer the bottled Homebrew binary:

```bash
brew install cargo-sweep
```

## Known Issues and Limitations

The `0.5.0-alpha.4` development version targets DuckDB 2.0.1. The extension ABI and Rust API remain experimental.

- This experimental branch targets exact DuckDB `v2.0.1` through
  `duckdb-neo =0.20001.0` and its native C API v2 entrypoint. Configuration,
  SQLLogicTest hosts and distribution metadata use that exact engine version.
  Rebuild for 2.0.1. Artifacts for 1.5.6 or 2.0.0 cannot be relabeled.
  The Google Cloud Spanner client is pinned to version 0.35.0 from the
  upstream `release-20261111` revision.

- Configuration access and result writes use public factory/context/value APIs;
  callback contexts are never retained. Bind copies settings, endpoint/TLS
  material and input values into owned snapshots, so a later `SET` does not
  alter an already prepared execution. The only handwritten production `unsafe`
  is the static descriptor registration used for embedded testing.

- Three explicit v2 compatibility differences apply. The Spanner commit row
  cap in COPY is now `mutation_batch_size` (default 1000, range 1..80000).
  Generic DuckDB `BATCH_SIZE` is an engine hint consumed before format bind;
  it is not the Spanner cap. There is no public entrypoint catalog query for
  preflighting existing temporary user macros, which may shadow these names.
  Native registrations also persist after a caller SQL `ROLLBACK`; load the
  extension outside application transactions. Macro registration is sequential
  rather than rollback-capable as a batch:
  a later initialization failure can leave earlier registrations. Config options
  register first, so retry fails deterministically instead of completing over
  a partial surface. Replacement scan is installed last.

- The Rust registration API is now
  `register_spanner_extension(&duckdb_neo::extension::Extension)`.
  `register_static_extension()` (feature `static-extension`) initializes that
  same v2 entrypoint before opening an embedded database. The old raw database
  and connection registration API and private handle casts are removed.

- Native results remain the default, including Spanner JSON mapped to DuckDB `JSON`.
  The explicit `spanner_query_variant` and `spanner_scan_variant` table macros cast
  native columns to `VARIANT` in DuckDB; no private vector writer is involved.
  This representation intentionally merges JSON null and SQL NULL and does not
  preserve all original type metadata. See [optional VARIANT results](#optional-variant-results).
  The Rust binding still cannot decode raw VARIANT columns directly; Rust callers
  should cast selected values to a supported native type before reading them.

- DuckDB `GEOMETRY` remains unmapped because no current Spanner result type requires it.

- GoogleSQL `DATETIME` is unsupported until the Spanner data-plane API exposes a lossless type representation. It is never silently mapped to `STRING`.

- Spanner enforces [database roles](https://cloud.google.com/spanner/docs/fgac-about).
  See [Database roles and request tags](#database-roles-and-request-tags) for session scope,
  prepared statements and restrictions on Admin operations.

- Each result stream must match its bound schema, including empty results and
  individual partitions. SQL queries check all remote columns. Scans check the
  requested columns in projection order. A mismatch fails without a serial retry.
  If a new Spanner type is unsupported, use a remote query with
  `CAST(column AS STRING)` when the source dialect supports that conversion.
  DuckDB appends suffixes to repeated names in query results and STRUCT fields,
  comparing names without regard to ASCII case. For example, `v, v, v_1` becomes
  `v, v_2, v_1`. Values remain positional. Use explicit aliases when possible.

- INTERVAL results also accept three-group text such as `P1-2 3 4:5:6.123456`
  for compatibility. A recording RPC test exercises this through the pinned SDK.
  The test does not establish that managed Spanner emits this spelling.

- `COPY TO ... FORMAT spanner` supports scalar columns, DuckDB LIST/ARRAY source columns mapped to Spanner ARRAY targets, and DuckDB STRUCT source columns mapped to Spanner JSON targets.

- Nested ARRAY results, including ARRAY fields inside `ARRAY<STRUCT<...>>`, reserve child-vector storage explicitly and can exceed DuckDB's standard vector size up to the 64 MiB flattened-result budget.

- Results are streamed via an internal channel. Memory usage is bounded regardless of result set size.

- `parallelism_mode` controls the [partitioned API](https://cloud.google.com/spanner/docs/reads#read_data_in_parallel) (required for Data Boost). `auto` falls back to a single non-partitioned query/read only when partitioned execution fails **before any row is delivered**; `required` propagates every partition error; `off` skips partition APIs entirely. Partitions are executed concurrently, each with its own session from the pool.

- `COPY TO ... FORMAT spanner` commits each `mutation_batch_size` chunk independently; a mid-COPY failure leaves earlier batches committed. Use idempotent write modes (e.g. `insert_or_update`) when retrying.

- Empty string options such as `project := ''` generally count as absent. An explicit empty `database_role` is an error. `database_path` cannot be combined with `project`/`instance`/`database` named parameters.

## Installation

### Build from Source

Clone the repository with submodules:

```bash
git clone --recurse-submodules https://github.com/apstndb/duckdb-spanner.git
cd duckdb-spanner
```

Build the extension with metadata (recommended):

```bash
make extension
```

Or build with cargo directly (without extension metadata):

```bash
cargo build --features loadable-extension --release
```

The built extension is `spanner.duckdb_extension` (via `make extension`) or `target/release/libduckdb_spanner.dylib` (macOS) / `libduckdb_spanner.so` (Linux).

### Published Release Assets

Release assets are promoted from one successful `main` distribution run at the
exact annotated release-tag commit. Dispatch the **Stage Release Assets**
workflow at that tag ref, providing the tag and source run ID. The workflow
requires its dispatch ref, tag, source run, and empty draft release to agree on
that commit, smoke-loads five platform artifacts on matching native DuckDB
`v2.0.1` runners, packages each verified binary as the sole canonical member of
a platform ZIP, generates `SHA256SUMS` for those archives, and attaches them to
the draft. Before upload, it creates GitHub/Sigstore build-provenance
attestations for the six final ZIPs and `SHA256SUMS`. These attestations bind the
published bytes to this staging workflow; they do not create a GitHub artifact
storage record and do not turn the contained binary into a DuckDB-signed
extension. Storage records are intentionally disabled because this flow
publishes GitHub release assets rather than pushing OCI images. The additional
`windows_amd64_mingw` artifact is best-effort, matching
[DuckDB's upstream support tier](https://duckdb.org/docs/stable/dev/building/overview#platforms-with-best-effort-support).
GitHub's Windows runner and Python DuckDB wheel use the incompatible MSVC
platform, so CI validates the MinGW artifact's metadata and PE import table
instead. Release staging fails if it gains an unreviewed DLL dependency or a
dynamic MinGW runtime dependency. Publish the release only after the staging
workflow and draft inspection succeed. Published assets are never rebuilt or
replaced by a release event; releases created outside this flow receive no
automatic assets.

Each platform archive includes its target platform in the asset name, for
example `spanner-v2.0.1-linux_amd64.zip`. Every archive contains exactly one
file named `spanner.duckdb_extension`. Keep that canonical filename when
extracting it: DuckDB derives the extension initialization symbol from the
filename. Verify the ZIP against `SHA256SUMS`, extract it into an empty
directory, and load that sole member without renaming it.

Verify a downloaded release ZIP's GitHub provenance against this repository:

```bash
gh attestation verify --repo apstndb/duckdb-spanner spanner-v2.0.1-linux_amd64.zip
```

This provenance attestation is separate from DuckDB extension signing. The
extension remains unsigned and must still be loaded with DuckDB's unsigned
extension opt-in described below.

### Loading the Extension

This is an unsigned extension, so DuckDB must be started with the `-unsigned` flag:

```bash
duckdb -unsigned
```

Then load the extension:

```sql
LOAD 'path/to/spanner.duckdb_extension';
```

Or set the option programmatically before loading:

```sql
SET allow_unsigned_extensions = true;
LOAD 'path/to/spanner.duckdb_extension';
```

For a quick build-and-launch workflow:

```bash
make duckdb
```

`make duckdb` requires `DUCKDB_BIN` to report DuckDB `v2.0.1` and loads the extension into that CLI. Use `DUCKDB_BIN=/path/to/duckdb make duckdb` to select a specific CLI. `DUCKDB_VERSION=v2.0.1` is accepted as an explicit metadata value; other versions fail before the extension is built.

### Authentication

This extension uses [Application Default Credentials (ADC)](https://cloud.google.com/docs/authentication/application-default-credentials).
For local development with end-user credentials, install the [Google Cloud SDK](https://cloud.google.com/sdk) and run:

```bash
gcloud auth application-default login
```

Connection targets use an `endpoint_mode` profile. The default profile uses the official Spanner endpoint with ADC and the SDK's default TLS. The other profiles are:

| Mode | Credentials and transport | Endpoint source |
|------|---------------------------|-----------------|
| `default` | ADC and default TLS | SDK default; no `endpoint` |
| `emulator` | Anonymous and plaintext by default | `endpoint`, or `SPANNER_EMULATOR_HOST` |
| `custom` | ADC and HTTPS | Required `endpoint` |
| `omni` | Anonymous and HTTPS by default; explicit `http://` is allowed | Required `endpoint` |

With no explicit `endpoint_mode`, an `endpoint` or `SPANNER_EMULATOR_HOST` selects `emulator`. This preserves endpoint-only compatibility. In emulator mode, an explicit `endpoint` takes precedence over `SPANNER_EMULATOR_HOST`.

For emulator access, no authentication is required. Either set the environment variable or pass `endpoint` directly:

```bash
export SPANNER_EMULATOR_HOST=localhost:9010
```

Use `endpoint_mode := 'emulator'` when the profile should be explicit. `custom` requires an HTTPS endpoint and ADC. `omni` selects the official client's Omni instance type and uses anonymous credentials and HTTPS unless its endpoint explicitly starts with `http://`. Explicit non-emulator modes (`default`, `custom`, and `omni`) reject `SPANNER_EMULATOR_HOST`; unset it before selecting one. Omni HTTPS uses default trust unless the experimental [custom TLS settings](#omni-custom-tls) are supplied.

`admin_endpoint` (or `spanner_admin_endpoint`) overrides the admin endpoint used by DDL and operation helpers. Emulator mode preserves the data endpoint's scheme and maps the conventional data port `9010` to `9020`; custom and Omni modes use the data endpoint for admin requests by default. Custom admin requests use ADC and HTTPS, while Omni admin requests are anonymous and use the data endpoint's scheme. An explicit admin endpoint must use HTTPS for authenticated `default` and `custom` profiles. Real Spanner uses its authenticated Database Admin client when no emulator admin endpoint applies.

## Getting Started

### Configure the Database

Set session-level defaults so you don't need to specify the database on every query:

```sql
SET spanner_project = 'myproj';
SET spanner_instance = 'myinst';
SET spanner_database = 'mydb';
```

Or use a full resource path:

```sql
SET spanner_database_path = 'projects/myproj/instances/myinst/databases/mydb';
```

### Run a SQL Query

```sql
SELECT * FROM spanner_query('SELECT Id, Name FROM Users WHERE Age > 20');
```

### Read a Table

```sql
SELECT * FROM spanner_scan('Users');
```

### Explicit Database Path

You can also pass the database path directly as a named parameter:

```sql
SELECT * FROM spanner_query(
    'SELECT Id, Name FROM Users',
    database_path := 'projects/myproj/instances/myinst/databases/mydb'
);

-- Or use individual components (overrides config defaults)
SELECT * FROM spanner_scan(
    'Users',
    project := 'myproj',
    instance := 'myinst',
    database := 'mydb'
);
```

### With the Spanner Emulator

```bash
export SPANNER_EMULATOR_HOST=localhost:9010
```

```sql
-- endpoint is inferred from SPANNER_EMULATOR_HOST
SET spanner_database_path = 'projects/test/instances/test/databases/test';
SELECT * FROM spanner_query('SELECT * FROM Users');

-- Or make the emulator profile explicit
SELECT * FROM spanner_query(
    'SELECT * FROM Users',
    database_path := 'projects/test/instances/test/databases/test',
    endpoint_mode := 'emulator',
    endpoint := 'localhost:9010'
);
```

For a custom authenticated endpoint:

```sql
SELECT * FROM spanner_query(
    'SELECT * FROM Users',
    database_path := 'projects/p/instances/i/databases/d',
    endpoint_mode := 'custom',
    endpoint := 'spanner.example.com:443'
);
```

For Spanner Omni, select the Omni connection profile explicitly. DDL and operation
helpers use the same endpoint unless `admin_endpoint` is provided:

```sql
SET spanner_database_path = 'projects/p/instances/i/databases/d';
SET spanner_endpoint_mode = 'omni';
SET spanner_endpoint = 'omni.example.com:443';

SELECT * FROM spanner_query('SELECT * FROM Users');
```

Repository CI does not provision a Spanner Omni deployment. Before production
rollout, validate query and DDL operations against the target deployment,
including its system trust-store and TLS configuration.

### Omni custom TLS

Experimental session settings enable private CA trust and mutual TLS for Omni
**data RPCs** (query, Read API scan, metadata and COPY):

```sql
SET spanner_endpoint_mode = 'omni';
SET spanner_endpoint = 'https://omni.example:443';
SET spanner_tls_root_ca_file = '/path/to/ca.pem';
SET spanner_tls_client_cert_file = '/path/to/client-chain.pem';
SET spanner_tls_client_key_file = '/path/to/client-key.pem';
SET spanner_tls_server_name = 'omni.example';
```

All four settings default to empty/unset. The client certificate/key are a pair;
the root CA and server-name override are independently optional. A custom CA
bundle replaces the SDK's default roots rather than adding to them. The override
sets TLS verification/SNI; it does not disable verification or change the RPC
target. Any custom TLS setting requires an Omni HTTPS profile. Clear the settings
before switching to a cloud/custom/emulator target.

At bind, the extension loads local regular PEM files (at most 1 MiB each), parses
certificates/keys and proves that the client key matches its certificate before
cache lookup. Invalid material, missing files and incomplete pairs fail as SQL
errors. Cache identity uses public certificate/trust fingerprints and server name,
not file paths or private-key bytes/digests. Files are not reread by an already
bound statement: rebind/reprepare to apply rotation. In-flight clients retain the
old snapshot. Private keys remain in memory through the SDK transport; no secure
erasure guarantee is made. Filesystem latency is outside the network timeout.

The pinned DatabaseAdmin REST client does not use the data client's TLS config.
DDL and operation helpers therefore reject a custom-TLS profile before Admin
cache/network access, including when `admin_endpoint` is explicitly supplied.
There is no default-trust or plaintext fallback. Admin custom TLS needs a separate
supported transport implementation.

CI exercises the public extension over locally generated TLS/mTLS gRPC servers;
it does not provision an actual Omni deployment or establish deployment support.

## Table Functions

### `spanner_query`

Runs arbitrary Spanner SQL. Implemented as a [table macro](https://duckdb.org/docs/sql/statements/create_macro.html#table-macros) that wraps `spanner_query_raw`, accepting a STRUCT for `params` and automatically converting it to JSON.

```sql
SELECT * FROM spanner_query(
    'SELECT * FROM Users WHERE Age > @min_age',
    params := {'min_age': 21::BIGINT},
    exact_staleness_secs := 10,
    parallelism_mode := 'required',
    use_data_boost := true
);
```

### `spanner_scan`

Reads a table using the Spanner Read API. Pass points with `keys` and bounded ranges
with `key_ranges`. Spanner reads their union once per matching row. By default a
range includes its start and excludes its end.

```sql
SELECT Name FROM spanner_scan('Users', keys := [1, 9],
    key_ranges := [{'start': 20, 'end': 30, 'end_closed': true}]);
SELECT * FROM spanner_scan('Orders', keys := [{'Tenant': 7, 'OrderId': 42}]);
```

Use native DuckDB values matching the Spanner key types. A composite point or
range endpoint requires a STRUCT with every primary-key column by its catalog
name. Field order in DuckDB can differ from key order in Spanner. A NULL key
component can match a nullable key column. Omitting both selectors or passing
outer NULLs reads the whole table. An explicit empty list selects zero rows
unless the other selector supplies points or ranges. Explicit selectors apply
to primary keys. A secondary index can still be scanned on its own.

```sql
SELECT * FROM spanner_scan('Users', index := 'UsersByName');
```

### Experimental `spanner_query_plan`

Request the Spanner optimizer plan without executing a normal query or
collecting a runtime profile. For example, with a database configured:

```sql
SELECT plan_available, node_count, plan_json
FROM spanner_query_plan('SELECT Id FROM Users WHERE Id = @p',
                        params := '{"p":3}', rpc_attempt_timeout_ms := 5000);
```

The function sends a single-use read-only PLAN request. It accepts connection
options, `database_role`, `request_tag`, `priority`, a JSON parameter string (including `spanner_params` output)
and the per-attempt timeout. It returns one row. If Spanner omits the plan,
`plan_available` is false and both other columns are NULL. A present but
empty plan has zero nodes. `plan_json` is VARCHAR containing the SDK's JSON
representation. An RPC or stream error fails the statement.

### Experimental `spanner_table_sql`

Reads a GoogleSQL table through a single streaming SQL query and lets DuckDB
push a limited set of filters into Spanner. It accepts a raw `table` or
`schema.table` name; names are quoted as identifiers, and filter values are
sent as typed parameters.

```sql
SELECT Name
FROM spanner_table_sql('Users')
WHERE Age > 21::BIGINT;

-- Disable remote filtering for comparison or troubleshooting.
SELECT Name
FROM spanner_table_sql('Users', filter_pushdown := false)
WHERE Age > 21::BIGINT;
```

DuckDB can offer `=`, `>` and `IN` predicates on direct GoogleSQL `INT64`
columns with non-NULL `BIGINT` constants. For example, `WHERE TenantId = 1
AND Id IN (1, 3, 7)` can use both columns in the remote query. The limit is
12 constants per offered list and 64 distinct columns per scan. DuckDB can
fold constants, rewrite lists or keep a predicate local. Accepted predicates
are combined with `AND`. Remaining predicates run locally. Remote errors propagate,
including after a predicate was accepted. There is no unfiltered fallback.

Connection options and session defaults, `database_role`, `request_tag`,
`dialect`, `priority`, the four timestamp
bound options, `rpc_attempt_timeout_ms` and `spanner_stream_idle_timeout_secs` work as for `spanner_scan`.
An explicitly selected or detected PostgreSQL database is rejected. This source
does not accept `index`, partitioning, Data Boost or arbitrary SQL/parameter
options. It requests all discovered columns remotely and converts only the
projected output locally. It makes no promise about Spanner index selection or
performance improvement. `spanner_scan` continues to use the Read API, and
replacement scans continue to resolve to `spanner_scan`.

The native v2 filter contract removes accepted conditions from DuckDB's local
filter, so acceptance is deliberately narrow. Each bound scan owns its filter
state; prepared executions are rebound when the engine cannot reuse the plan.
The complete result metadata must match the discovered column names, order and
types before any rows or a successful empty result are published, including
columns removed from the local projection by accepted filters.
The shared streaming path cancels remote work when its result is dropped or its
idle timeout expires. The public callback API provides no separate safe
connection-interrupt handle. Unsupported or malformed remote schema metadata
fails closed, including the `STRING(0)` view metadata returned by some emulator
versions. These are experimental capability limits, not a stability guarantee.

### Optional VARIANT results

The experimental `spanner_query_variant` and `spanner_scan_variant` accept the same options as
`spanner_query` and `spanner_scan`, respectively. They preserve column names/order
and cast every result column to DuckDB `VARIANT`, including parsed JSON. Query
`params` still accepts a native STRUCT. Scans still use the Spanner Read API.

```sql
SELECT Id::BIGINT, Payload.customer::VARCHAR
FROM spanner_query_variant('SELECT Id, Payload FROM Events');

SELECT Id::BIGINT, StringCol::VARCHAR
FROM spanner_scan_variant('ScalarTypes', parallelism_mode := 'off');
```

This opt-in changes SQL semantics: JSON `null` and SQL NULL both test as NULL,
including nested positions. `IS NULL` and `COUNT(value)` may therefore change.
Null members/array positions remain present, but their original categories
cannot be recovered. Typed NULL subtypes and complete declared container schemas
are not carried by the value alone. JSON-looking STRING values remain strings.
Use native results when preserving these distinctions is required.

DuckDB may also promote native operands to VARIANT when combining them with
VARIANT values in `CASE`, `COALESCE`, or set operations. Cast/extract explicitly
when the combined expression needs a particular native type.

On DuckDB 2.0.1, both `value::JSON` and `to_json(value)` serialize VARIANT
objects/arrays as JSON. A standalone VARIANT null serializes as SQL NULL,
including when it came from JSON `null`; serialization cannot recover its origin.

For selective conversion or JSON exclusion, use explicit projection:

```sql
SELECT COLUMNS(* EXCLUDE (Payload))::VARIANT, Payload
FROM spanner_query('SELECT Id, Payload FROM Events');
```

Keep an entire JSON-bearing ARRAY/STRUCT column native when preserving nested
null distinctions. `Payload::VARCHAR::VARIANT` is an alternative that stores JSON
as opaque text, requiring explicit parsing before object access. Neither recipe
is an implicit extension setting.

These are output wrappers; scalar parameter helpers and `COPY ... FORMAT spanner`
do not infer Spanner types from VARIANT. Cast to explicitly known native types or
use native results for writes. Export compatibility also depends on the value:
DuckDB 2.0.1 cannot export an INTERVAL-valued VARIANT as Parquet VARIANT.

### Replacement Scan

When session-level database defaults are configured, quoted table names with the `spanner:` prefix are rewritten to `spanner_scan`.

```sql
SET spanner_database_path = 'projects/p/instances/i/databases/d';
SELECT * FROM "spanner:Users";
```

Replacement scans intentionally support only the table name. Use `spanner_scan(...)` directly when you need options such as `index`, timestamp bounds, priority, or Data Boost.

### `spanner_tables`

Lists Spanner base tables from `INFORMATION_SCHEMA.TABLES`. Each row contains
`table_schema`, `table_name`, `table_type`, and `parent_table_name`; the parent
is `NULL` for non-interleaved tables and views. The zero-argument form preserves
the base-table-only result set. Use `table_type := 'VIEW'` to list views.
It accepts the same database identification parameters and config defaults as `spanner_query` and `spanner_scan`.

```sql
SELECT * FROM spanner_tables();

-- Filters are applied by Spanner before rows are returned to DuckDB.
SELECT * FROM spanner_tables(
    table_type := 'VIEW',
    schema := 'public',
    table_name := 'active_users'
);

-- Override automatic discovery for an older or custom endpoint.
SELECT * FROM spanner_tables(dialect := 'googlesql');
```

### Foreground Timeout Contract

Active foreground callbacks use finite defaults so DuckDB does not silently
wait forever for a stalled Spanner endpoint.

- Query/scan schema planning, `spanner_tables` discovery, COPY client setup,
  and COPY target-schema discovery each have a 60-second bound. Client creation
  also retains its existing 15-second connection bound.
- `spanner_query` and `spanner_scan` streams default to a 900-second (15-minute)
  idle bound per next-batch request. Set `spanner_stream_idle_timeout_secs` from
  `1` through `31536000` seconds to override it, or set it to `0` to disable the
  stream idle timeout. This is an idle policy, not a statement-wide deadline.

Set `spanner_rpc_attempt_timeout_ms` for a session or pass
`rpc_attempt_timeout_ms` on a query, plan, scan or `spanner_table_sql` call. The deadline applies separately
to query PLAN, partition planning, each partition's execution, and serial
reads or queries (including an automatic fallback). Catalog discovery and
transaction creation retain their existing bounds. SDK retries can span more
than one attempt. The next-batch idle timer remains independent.

For `spanner_query` and `spanner_scan`, DuckDB can request progress for
each execution. Completed partitions each contribute one unit, with a final
unit for draining buffered rows. This does not estimate the number of rows
or the time remaining. Serial reads report completion only at end of stream.

An expired foreground wait returns a timeout error and cancels the submitted
runtime work; it is never reported as a clean end of stream. Disabling the idle
timer does not alter producer errors or an already-latched timeout. DDL keeps
its documented operation policy below, and each COPY write batch keeps the
existing bounded transaction retry policy because a timeout there can leave a
commit outcome unknown.

### Config Options

Session-level defaults can be set via `SET` statements. These are used when the corresponding named parameter is not specified.

| Config Option | Type | Description |
|---------------|------|-------------|
| `spanner_project` | VARCHAR | Default Google Cloud project ID |
| `spanner_instance` | VARCHAR | Default Spanner instance ID |
| `spanner_database` | VARCHAR | Default Spanner database ID |
| `spanner_database_role` | VARCHAR | Default role for Spanner data sessions, including COPY |
| `spanner_database_path` | VARCHAR | Default full database resource path (`projects/P/instances/I/databases/D`) |
| `spanner_endpoint` | VARCHAR | Default gRPC endpoint |
| `spanner_endpoint_mode` | VARCHAR | Default connection profile: `default`, `emulator`, `custom`, or `omni` |
| `spanner_admin_endpoint` | VARCHAR | Default admin endpoint for DDL/operations; mode determines credentials and default scheme |
| `spanner_tls_root_ca_file` | VARCHAR | Experimental Omni HTTPS root CA bundle PEM file |
| `spanner_tls_client_cert_file` | VARCHAR | Experimental Omni mTLS client certificate chain PEM file |
| `spanner_tls_client_key_file` | VARCHAR | Experimental Omni mTLS private key PEM file; paired with the client certificate |
| `spanner_tls_server_name` | VARCHAR | Experimental Omni TLS verification/SNI name override |
| `spanner_stream_idle_timeout_secs` | BIGINT | Per-next-batch query/scan idle timeout in seconds (default `900`, `0` disables, maximum `31536000`) |
| `spanner_rpc_attempt_timeout_ms` | BIGINT | Per-attempt query/read RPC timeout in milliseconds (default `0` uses SDK defaults, maximum `31536000000`) |

### Database Resolution

The database is resolved in the following order (first match wins):

1. **`project`/`instance`/`database` named args** (mixed with config fallback for omitted components) — if any component is specified via named arg, all three must resolve or an error is raised
2. **`database_path` named arg** — full resource path
3. **`spanner_project`/`spanner_instance`/`spanner_database` config** — session-level component defaults
4. **`spanner_database_path` config** — session-level full resource path default

Named args override config values for each individual component. For example:

```sql
SET spanner_project = 'myproj';
SET spanner_instance = 'myinst';
SET spanner_database = 'default_db';

-- Uses myproj/myinst/default_db
SELECT * FROM spanner_query('SELECT 1');

-- Overrides just the database component
SELECT * FROM spanner_query('SELECT 1', database := 'other_db');
```

### Database roles and request tags

Use a database role to select the permissions for a Spanner session. Use a
request tag to identify a workload in Spanner statistics.

```sql
SET spanner_database_role = 'analytics_reader';
SELECT * FROM spanner_query('SELECT Id FROM Singers', request_tag := 'app=etl,step=read');
SELECT * FROM spanner_scan('Singers', database_role := 'report_reader');
RESET spanner_database_role;
```

The named `database_role` overrides the setting for `spanner_query`, `spanner_scan`,
their VARIANT wrappers, `spanner_query_plan`, `spanner_table_sql` and `spanner_tables`.
A NULL named argument inherits the setting. SET rejects NULL and empty strings
without changing the previous role. Use RESET to clear it. An explicit role must be nonempty
and contain no control characters or surrounding whitespace. COPY and replacement
scans use the setting. DDL and operation listing use the Admin service and reject
an active role. Database clients and dialect discovery are cached separately for
each role. A prepared statement retains the role and tag from binding. Prepare it
again after changing the setting to use the new role.

Pass `request_tag` on queries, scans, VARIANT wrappers, query plans and SQL
tables. Use up to 50 printable ASCII characters. NULL and empty tags are
omitted. Keep personal data and secrets out of tags. Query PLAN and execution,
including partition execution and serial fallback, carry the tag. Internal
table schema lookups, partition creation and COPY do not use it.

### Named Parameters

Named parameters are inspired by BigQuery's [`EXTERNAL_QUERY`](https://cloud.google.com/bigquery/docs/reference/standard-sql/federated_query_functions#external_query) and [`CloudSpannerProperties`](https://cloud.google.com/bigquery/docs/reference/bigqueryconnection/rest/v1/projects.locations.connections#CloudSpannerProperties).

Both functions accept the following named parameters:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `database_path` | VARCHAR | (config) | Full database resource path (`projects/P/instances/I/databases/D`) |
| `project` | VARCHAR | (config) | Google Cloud project ID |
| `instance` | VARCHAR | (config) | Spanner instance ID |
| `database` | VARCHAR | (config) | Spanner database ID |
| `endpoint` | VARCHAR | (config) | Profile endpoint; emulator uses plaintext by default, custom uses HTTPS with ADC, and Omni uses HTTPS by default |
| `endpoint_mode` | VARCHAR | (config) | `default`, `emulator`, `custom`, or `omni`; without it, `endpoint`/`SPANNER_EMULATOR_HOST` selects `emulator` |
| `parallelism_mode` | VARCHAR | `off` | `'auto'` (pre-row fallback), `'required'` (no fallback), or `'off'` (single API only) |
| `use_parallelism` | BOOLEAN | `false` | Legacy compatibility option: `true` maps to `'auto'`, `false` maps to `'off'` |
| `use_data_boost` | BOOLEAN | `false` | Enable [Data Boost](https://cloud.google.com/spanner/docs/databoost/databoost-overview); requires `parallelism_mode := 'required'` |
| `max_parallelism` | INTEGER | (default) | Positive partition-count hint and local partition-worker cap |
| `exact_staleness_secs` | BIGINT | | Read at an exact staleness (seconds ago) |
| `max_staleness_secs` | BIGINT | | Read with bounded staleness (at most N seconds ago) |
| `read_timestamp` | VARCHAR | | Read at a specific timestamp ([RFC 3339](https://datatracker.ietf.org/doc/html/rfc3339), e.g., `'2024-01-15T10:30:00Z'`) |
| `min_read_timestamp` | VARCHAR | | Read at a timestamp no earlier than this ([RFC 3339](https://datatracker.ietf.org/doc/html/rfc3339)) |
| `rpc_attempt_timeout_ms` | BIGINT | (config) | Per-attempt query/read RPC deadline in milliseconds. Zero selects the SDK default. |
| `database_role` | VARCHAR | (config) | Spanner session creator role |
| `request_tag` | VARCHAR | | Request tag for Spanner statistics |
| `priority` | VARCHAR | | Request priority: `'low'`, `'medium'`, or `'high'` |

At most one timestamp bound parameter can be specified. If none is set, Spanner uses a [strong read](https://cloud.google.com/spanner/docs/timestamp-bounds#strong) (the default).

When both `parallelism_mode` and `use_parallelism` are supplied, `parallelism_mode` takes precedence. `use_data_boost := true` requires `parallelism_mode := 'required'`, so Data Boost never falls back to a non-Data-Boost request. `max_parallelism` must be positive and requires a partitioned mode; it limits both Spanner's partition-count hint and local concurrent partition execution. `parallelism_mode := 'off'` uses the single query/read API.

`spanner_query` additionally accepts:

| Parameter | Type | Description |
|-----------|------|-------------|
| `params` | STRUCT | Query parameters (see [Query Parameters](#query-parameters)) |

`spanner_scan` additionally accepts:

| Parameter | Type | Description |
|-----------|------|-------------|
| `index` | VARCHAR | Secondary index name to use for the read |
| `keys` | LIST or ARRAY | Individual scalar or named STRUCT primary keys |
| `key_ranges` | LIST or ARRAY of STRUCT | Full `start` and `end` keys, optional BOOLEAN `start_closed` (default true) and `end_closed` (default false) |
| `dialect` | VARCHAR | Database dialect: `'googlesql'` or `'postgresql'` (auto-detected if omitted) |

`spanner_tables` accepts the same `dialect` parameter. An explicit value bypasses metadata discovery; invalid values fail rather than falling back to a guess.

### `spanner_ddl`

Executes a DDL statement synchronously and waits for completion.

```sql
SELECT * FROM spanner_ddl('CREATE TABLE Users (Id INT64 NOT NULL, Name STRING(MAX)) PRIMARY KEY (Id)');
```

To batch multiple statements into a single `UpdateDatabaseDdl` request (as Spanner
natively supports), pass a `LIST<VARCHAR>` with `statements := [...]`:

```sql
SELECT * FROM spanner_ddl(statements := [
    'ALTER TABLE Users ADD COLUMN Email STRING(MAX)',
    'ALTER TABLE Users ADD COLUMN Age INT64'
]);
```

The statements are sent as one Spanner longrunning operation. Spanner applies
the DDL statements in order and returns operation-level success or failure; it
does not guarantee transactional rollback of earlier completed statements in a
batch.

Returns one row with `operation_name` (VARCHAR), `done` (BOOLEAN), and `duration_secs` (DOUBLE).

### `spanner_ddl_async`

Submits a DDL statement, or a `statements := [...]` batch like `spanner_ddl`,
and returns immediately without waiting for completion.

```sql
SELECT * FROM spanner_ddl_async('CREATE INDEX UsersByName ON Users(Name)');
```

Returns one row with `operation_name` (VARCHAR) and `done` (BOOLEAN).

### `spanner_operations`

Lists DDL operations for a database.

On real Spanner this uses the Database Admin `ListDatabaseOperations` API with normal authenticated admin clients. On the emulator it falls back to the generic `google.longrunning.Operations/ListOperations` API because the emulator does not implement `ListDatabaseOperations`.

```sql
SELECT * FROM spanner_operations();
```

Returns rows with `name` (VARCHAR), `done` (BOOLEAN), `metadata_type` (VARCHAR), `error_code` (INTEGER), and `error_message` (VARCHAR). `error_code`/`error_message` are NULL unless the operation finished with an error.

An optional `filter` parameter can be used:

```sql
SELECT * FROM spanner_operations(filter := 'done=true');
```

All DDL functions accept the same database identification parameters as `spanner_query` and the following endpoint parameters:

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `endpoint` | VARCHAR | (config) | Data endpoint; its interpretation follows `endpoint_mode` |
| `endpoint_mode` | VARCHAR | (config) | `default`, `emulator`, `custom`, or `omni` |
| `admin_endpoint` | VARCHAR | (config) | Override the mode-derived admin endpoint for DDL and operation helpers |

See [Authentication](#authentication) for admin credentials, schemes, and emulator port mapping.

#### DDL and operation timeout contract

DDL/admin waits use fixed, finite defaults:

- Admin client and connection setup is bounded to 15 seconds. Completed clients retain the eight most recently used endpoint identities. At most four distinct endpoint identities may initialize concurrently; another unique endpoint fails fast at admission, while callers for an endpoint already in flight join its single shared initialization.
- Each admin HTTP/RPC attempt, including response-body reads, is bounded to 30 seconds. Retryable read-only requests and real Spanner RPCs are limited to 10 attempts and 60 seconds total, with bounded exponential backoff and jitter. For real DDL submission, HTTP 408, HTTP 429, every HTTP 5xx response, and no-status timeout/I/O/transport failures are ambiguous; other HTTP 4xx responses fail immediately with their status/body context.
- `spanner_ddl` has a 30-minute overall deadline covering client setup, submission, and operation polling. This matches the [Google Cloud Workflows Spanner `updateDdl` default](https://docs.cloud.google.com/workflows/docs/reference/googleapis/spanner/v1/projects.instances.databases/updateDdl). Some [schema updates can take hours](https://docs.cloud.google.com/spanner/docs/schema-updates#schema-update-performance); use `spanner_ddl_async` and inspect `spanner_operations` when a longer server-side operation is expected.
- `spanner_ddl_async` is bounded only through submission; the returned server-side operation continues independently.
- `spanner_operations` has a 2-minute whole-list deadline, a 1,000-page limit, and rejects repeated/cyclic page tokens.

DDL submissions carry a unique operation ID and report its deterministic operation name in correlated errors. For real Spanner, an ambiguous final submission error triggers one operation lookup; a found operation is returned, while a failed lookup reports an explicit ambiguous outcome instead of hiding the uncertainty. The emulator can mutate schema before registering `operationId`, so its PATCH is retried only after a definitive pre-acceptance schema-contention rejection. Emulator timeouts, transport failures, HTTP 429, and every HTTP 5xx response trigger one deterministic operation lookup and are never followed by another PATCH; if the lookup fails, the error identifies the ambiguous operation and preserves both failure details. A polling deadline error names the elapsed bound; reaching it does not cancel an already-submitted Spanner operation.

The pinned native v2 callback Context does not expose the current query's interruption state. These waits therefore cannot react immediately to a client interruption request; the extension does not use unsafe private DuckDB access, and every wait remains bounded by the limits above.

### `COPY TO` (Write to Spanner)

Write data to Spanner tables using the `COPY` statement with `FORMAT spanner`.

```sql
COPY my_table TO 'SpannerTable' (FORMAT spanner);
```

Options:

| Option | Type | Default | Description |
|--------|------|---------|-------------|
| `database_path` | VARCHAR | (config) | Full database resource path |
| `project` | VARCHAR | (config) | Google Cloud project ID |
| `instance` | VARCHAR | (config) | Spanner instance ID |
| `database` | VARCHAR | (config) | Spanner database ID |
| `endpoint` | VARCHAR | (config) | Profile endpoint; emulator is plaintext by default, custom is HTTPS with ADC, and Omni is HTTPS by default |
| `endpoint_mode` | VARCHAR | (config) | `default`, `emulator`, `custom`, or `omni` |
| `dialect` | VARCHAR | (auto-detected) | Database dialect: `'googlesql'` or `'postgresql'`; bypasses metadata discovery |
| `mode` | VARCHAR | `insert_or_update` | Mutation mode: `insert`, `update`, `insert_or_update`, or `replace` |
| `transaction_tag` | VARCHAR | (none) | Tag each write transaction with up to 50 printable ASCII characters |
| `commit_priority` | VARCHAR | (service default) | Priority for the write transaction (`low`, `medium` or `high`) |
| `commit_stats` | BOOLEAN | `false` | Request a server mutation count and include it in the COPY diagnostic |
| `write_timeout_ms` | VARCHAR | `0` | Shared writing deadline in milliseconds (0 disables it, maximum 31536000000) |
| `mutation_batch_size` | VARCHAR | `1000` | Maximum rows per Spanner commit (1 to 80,000) |
| `columns` | VARCHAR[] | (none) | Target Spanner column names in source-column order |

`mutation_batch_size` must be between 1 and 80,000. The upper bound matches Spanner's absolute mutations-per-commit ceiling, not a generally safe row count: each affected cell and secondary index entry counts toward that ceiling. Wide or indexed tables need a lower value. The mutation buffer grows with actual input rather than reserving the requested size up front.

For example, `write_timeout_ms '30000'` gives the writing phase a 30-second
budget after setup. This includes time between batches. The extension checks
the deadline before sending each batch and stops waiting for an in-flight
commit when it expires. It cannot roll back confirmed batches or determine
whether an in-flight commit succeeded. Check the destination before retrying.

**An interrupt can arrive after writes have started.** A mutex serializes
flushes for a single COPY even with multiple DuckDB workers. A flush can
contain several Spanner batches. DuckDB 2.0.1 does not expose the interrupt
flag to the flush callback, so even later batches in that flush can commit
before DuckDB reports `Interrupted`. The write deadline is independent of
the interrupt. Check the target rows before replaying an interrupted COPY.

Add `RETURN_STATS` to the COPY options to return DuckDB's statistics row.
Its `count` is the number of input mutations in confirmed commits, including
repeated upserts. An empty COPY returns zero. DuckDB reports `file_size_bytes`
as zero for the remote destination.

With `commit_stats true`, the extension adds `confirmed_batches` and
`mutation_count` to the success message on stderr or to a flush error.
Only acknowledged commits contribute. Writing one row can affect several
cells and index entries. If any confirmed commit lacks a usable count, the
total is `unavailable`. The `RETURN_STATS` result stays the same.

The SDK applies `transaction_tag` and `commit_priority` to Begin and Commit
for every batch, including retries. NULL options use the defaults. An empty
tag is omitted. Avoid sensitive information in tags. Spanner
[removes leading underscores](https://docs.cloud.google.com/spanner/docs/reference/rest/v1/RequestOptions)
from tags, so avoid them to keep labels distinct in statistics.

Each batch commits independently and can be smaller than the cap. A flush
error reports `rows_written` for confirmed commits. A cancellation or
deadline can leave the final batch's write outcome unknown. The default
`insert_or_update` mode is idempotent and remains the safest choice when
retrying after a partial failure.

Within one batch, the SDK's replay-protected Commit RPC retries transient failures for up to three attempts, with a 30-second retry-policy threshold and a 30-second timeout for each attempt. An explicit Spanner `ABORTED` result retries the whole replay-protected transaction up to five attempts. Its 60-second total-time setting stops scheduling another transaction after the threshold is observed between attempts; it is not a hard wall-clock deadline for an already-running Begin or Commit RPC. When a retry budget is exhausted, or a cancellation, deadline, transport, or service error can leave the result uncertain, COPY reports the batch's write outcome as unknown rather than starting another transaction. The emulator's definitive schema-registration race retains its existing bounded retry and is not reported as ambiguous. Write errors report the attempted batch size, its COPY row range, and the number of rows confirmed before that batch.

The file path argument specifies the target Spanner table name. Source columns are mapped to the table's **writable** Spanner columns by position. Generated columns (`INFORMATION_SCHEMA.IS_GENERATED != 'NEVER'`) are computed by Spanner and reject writes, so they are excluded from the target column list — the source column count must match the number of non-generated columns, not the total column count.

When source order differs from the target table, use the native DuckDB list-valued `columns` option. Names are matched case-insensitively, must be unique, and must name exactly one writable target column per source column:

```sql
COPY (SELECT source_value, source_id, source_name) TO 'Users' (
    FORMAT spanner,
    columns ['Value', 'Id', 'Name']
);
```

DuckDB's COPY C API exposes source types but not automatically discovered source aliases, so aliases cannot currently drive mapping automatically. Use `columns [...]` whenever source aliases or ordering differ from the writable Spanner columns.

`COPY TO ... FORMAT spanner` supports scalar columns, DuckDB LIST/ARRAY source columns mapped to Spanner ARRAY targets, and DuckDB STRUCT source columns mapped to Spanner JSON targets.

Two source/target combinations are rejected before the first mutation is created:

- DuckDB `INTERVAL` source values are unsupported. Spanner `INTERVAL` is a query-only type and cannot be stored in table columns, while DuckDB's physical interval domain is also wider than Spanner's interval domain. To preserve an interval as text, select `interval_to_iso8601(column)` and copy the resulting `VARCHAR` to a Spanner `STRING` column.
- DuckDB `FLOAT` or `DOUBLE` source values mapped to Spanner `NUMERIC` (also inside `ARRAY`) are rejected. Binary floating-point values cannot be guaranteed to fit the target's exact precision and scale without rounding, and non-finite values are not valid `NUMERIC` values. Cast the source explicitly to an appropriate DuckDB `DECIMAL` type after choosing the desired rounding and overflow policy.

These conversions are not delegated to Spanner, and COPY does not implicitly round or stringify floating-point values.

```sql
-- Write query results to a Spanner table
COPY (SELECT Id, Name, Age FROM source_data) TO 'Users' (FORMAT spanner);

-- Attribute each write transaction and request the server mutation count
COPY my_table TO 'Users' (
    FORMAT spanner, transaction_tag 'app=etl,op=sync',
    commit_priority 'low', commit_stats true, RETURN_STATS
);

-- Specify mutation mode
COPY my_table TO 'Users' (FORMAT spanner, mode 'insert');

-- With explicit database path
COPY my_table TO 'Users' (
    FORMAT spanner,
    database_path 'projects/p/instances/i/databases/d',
    dialect 'googlesql'
);
```

## Query Parameters

The `params` argument of `spanner_query` is a STRUCT. `spanner_params()` converts that STRUCT into the JSON object accepted by `spanner_query_raw`. `spanner_value()` and `spanner_typed()` return envelope JSON text; nesting either helper inside the STRUCT stores that text as `STRING`.

### `spanner_value(val)` -- Auto-Detect Type

Infers the Spanner type from DuckDB's `typeof()` and converts the value to a Spanner-compatible format.

```sql
spanner_value(42::BIGINT)                           -- {"value":42,"type":"INT64"}
spanner_value('2024-01-15'::DATE)                   -- {"value":"2024-01-15","type":"DATE"}
spanner_value('\xDEAD'::BLOB)                       -- {"value":"3kFE","type":"BYTES"}
spanner_value('2024-06-15T10:30:00Z'::TIMESTAMPTZ)  -- {"value":"2024-06-15T10:30:00.000000Z","type":"TIMESTAMP"}
spanner_value(json('{"active":true}'))              -- {"$duckdb_spanner_json_format":"json-text-v1","type":"JSON","value":"{\"active\":true}"}
spanner_value(NULL::BIGINT)                         -- {"value":null,"type":"INT64"}
```

See [DuckDB to Spanner type mapping](#duckdb-to-spanner-query-parameters) for the full conversion table.

### `spanner_typed(val, type_name)` -- Explicit Type

For cases where auto-detection is insufficient, specify the Spanner type name directly.
The type name is validated when the query binds its parameters; an unknown or
malformed name returns an error and is never silently sent as `STRING`. A NULL
type name returns SQL NULL for every value, including `INTERVAL`. Use a
non-NULL type name for an INTERVAL envelope, and
`spanner_typed(NULL::INTERVAL, 'INTERVAL')` for a typed NULL interval.

```sql
spanner_typed(NULL, 'INT64')    -- {"value":null,"type":"INT64"}
spanner_typed('abc', 'STRING')  -- {"value":"abc","type":"STRING"}
```

### GoogleSQL PROTO and ENUM parameters

Use the fully qualified type name from the database's proto bundle. PROTO
takes standard base64 for serialized message bytes (the empty string encodes
an empty message). ENUM takes a signed 32-bit numeric enum value. Arrays
preserve element type names, NULL elements and empty lists. A typed SQL NULL
is distinct from an empty message or an empty array.

```sql
SELECT * FROM spanner_query_raw('SELECT @message, @status', params := json_object(
    'message', spanner_typed(from_hex('0801'), 'PROTO<example.Message>')::JSON,
    'status', spanner_typed(1, 'ENUM<example.Status>')::JSON
)::VARCHAR);
```

### Plain Values

`spanner_params()` derives each parameter type from the STRUCT field's DuckDB type. Pass native values:

```sql
params := {'id': 42::BIGINT, 'name': 'Alice', 'ids': [1, 2], 'missing': NULL::BIGINT, 'payload': json('{"a":1}')}
```

`VARCHAR`, `BOOLEAN`, `FLOAT`, and `DOUBLE` fields are sent as explicit Spanner types. A `VARCHAR` field is always `STRING` (`{"type":"STRING","value":"..."}`), including text that looks like a parameter envelope. Spanner infers an untyped value as `INT64` when the SQL expression has no type, so these values have to carry their type. Integers remain plain JSON numbers, which Spanner infers as `INT64`. Nesting `spanner_value()` or `spanner_typed()` inside the STRUCT stores that helper text as `STRING` instead of applying the envelope. `spanner_query` accepts a STRUCT, not the helper's JSON string. To place helper JSON into a hand-built params object for `spanner_query_raw`, cast it to JSON:

```sql
json_object('x', spanner_typed(json('"abc"'), 'STRING')::JSON)
```

DECIMAL and wide integer fields are preserved as typed NUMERIC strings, and non-finite FLOAT/DOUBLE fields as typed special values, because those values cannot be represented safely as plain JSON numbers. The output is a Spanner parameter transport envelope, not a plain JSON mirror of the input STRUCT. An untyped SQL `NULL` has no lossless Spanner type. Cast it (`NULL::BIGINT`) or build an envelope with `spanner_typed(NULL, 'TYPE')` and pass that envelope through `spanner_query_raw`. `spanner_value()` rejects an untyped SQL `NULL`.

## Type Mapping

### DuckDB to Spanner (Query Parameters)

`spanner_value()` maps DuckDB types to Spanner types. Values are serialized as JSON internally:

| DuckDB Type | Spanner Type | JSON Value |
|-------------|-------------|------------|
| BOOLEAN | BOOL | boolean |
| TINYINT, SMALLINT, INTEGER, BIGINT | INT64 | number |
| FLOAT | FLOAT32 | number, or `"NaN"`/`"Infinity"`/`"-Infinity"` |
| DOUBLE | FLOAT64 | number, or `"NaN"`/`"Infinity"`/`"-Infinity"` |
| VARCHAR | STRING | string |
| DATE | DATE | string |
| TIMESTAMP, TIMESTAMP_S, TIMESTAMP_MS | TIMESTAMP | string (UTC RFC 3339, up to microsecond precision) |
| TIMESTAMP_NS | TIMESTAMP | string (UTC RFC 3339, nanosecond precision) |
| TIMESTAMP WITH TIME ZONE | TIMESTAMP | string (normalized to UTC, RFC 3339) |
| BLOB | BYTES | string (base64 encoded) |
| HUGEINT, UHUGEINT, UBIGINT, DECIMAL | NUMERIC | string (preserves the source digits; accepted range depends on the database dialect) |
| UUID | UUID | string |
| INTERVAL | INTERVAL | string (ISO 8601 duration) |
| JSON | JSON | tagged canonical JSON text (preserves JSON strings and JSON `null` distinctly from SQL `NULL`) |
| TIME | STRING | string (`HH:MM:SS.ffffff`) |
| TIME_NS | STRING | string (`HH:MM:SS.nnnnnnnnn`) |
| BIT | BYTES | string (base64 of the same bytes as `CAST(bit AS BLOB)`; DuckDB's padding header is omitted) |
| T[] | ARRAY\<T\> | JSON array (elements follow scalar conversion rules) |

The `$duckdb_spanner_json_format` field versions the parameter envelope, not
the JSON payload. JSON object keys remain unrestricted; untagged low-level JSON
envelopes keep their existing pre-serialized-string/structural-value behavior.

`TIMESTAMP_NS` preserves nanoseconds in the outbound Spanner parameter. Positive and negative `TIMESTAMP_NS` infinity are rejected instead of being formatted as the finite timestamps at the nanosecond range boundary. Spanner
`TIMESTAMP` query results map to DuckDB `TIMESTAMP WITH TIME ZONE`, whose current
conversion path has microsecond precision, so a nanosecond round trip truncates
the final three fractional digits.

NUMERIC bounds are enforced by Spanner after the target database dialect is
known. GoogleSQL NUMERIC has precision 38 and scale 9; PostgreSQL-dialect
NUMERIC supports arbitrary precision up to Spanner's documented limits. For
arbitrary-precision values in GoogleSQL, use an explicit STRING target.

`spanner_value()` also supports array types:

```sql
spanner_value([1, 2, 3])             -- {"value":[1,2,3],"type":"ARRAY<INT64>"}
spanner_value(['a', 'b'])            -- {"value":["a","b"],"type":"ARRAY<STRING>"}
spanner_value([true, false])         -- {"value":[true,false],"type":"ARRAY<BOOL>"}
```

STRUCT values and nested LIST/ARRAY element types are not supported. A top-level
LIST or ARRAY of a supported scalar is accepted by both `spanner_value()` and
`spanner_params()`.

### Spanner to DuckDB (Query Results)

| Spanner Type | DuckDB Type |
|-------------|-------------|
| BOOL | BOOLEAN |
| INT64 | BIGINT |
| FLOAT32 | FLOAT |
| FLOAT64 | DOUBLE |
| NUMERIC (GoogleSQL) | DECIMAL(38,9) |
| numeric (PostgreSQL) | VARCHAR |
| STRING | VARCHAR |
| JSON | VARCHAR (aliased as JSON) |
| BYTES | BLOB |
| DATE | DATE |
| TIMESTAMP | TIMESTAMP WITH TIME ZONE |
| UUID | UUID |
| INTERVAL | INTERVAL |
| ARRAY\<T\> | LIST(T) |
| STRUCT\<...\> | STRUCT(...) |
| PROTO | BLOB |
| ENUM | BIGINT |

GoogleSQL `NUMERIC` uses the compatible fixed `DECIMAL(38,9)` representation.
PostgreSQL `numeric` is returned as its exact string representation because it
can be `NaN` or exceed DuckDB DECIMAL's 38-digit precision and 9-digit scale.
Cast those VARCHAR results explicitly when a value fits the desired DuckDB
DECIMAL type.

Spanner `INTERVAL` values can carry nanosecond fractional seconds. DuckDB
`INTERVAL` stores microseconds, so inbound conversion truncates the final three
fractional digits toward zero, matching the inbound `TIMESTAMP` precision
policy described above.

## Testing

### SQLLogicTest (primary)

Use Python 3.13 for the test environment (for example, `make configure PYTHON_BIN=python3.13`).
The amd64 jobs use Spanner Emulator 1.5.61. Its image is amd64-only, so
native arm64 tests use 1.5.60. Both images are pinned by digest.

Extension CI SQLLogicTest files live in `test/sql/`. `make test` (alias for `make test_release`) builds the loadable extension, starts or reuses the Spanner emulator, seeds the test database (`tests/setup_sqllogic_db.sh`), and runs all `test/sql/*.test` files.

```bash
make configure          # once: venv + duckdb_sqllogictest-python
make release test_release
make test               # alias for test_release
```

Requires Docker (Colima on macOS). Emulator tests use `SPANNER_EMULATOR_HOST` (default `localhost:9010`).

`make test_peg_parser` runs a checked mirror of the full SQLLogicTest suite on
exact DuckDB `v2.0.1`, which uses PEG by default. It does not call the removed
1.x activation procedure or claim two-parser coverage. `make test_duckdb_compatibility`
verifies both load orders with exact-version core `autocomplete` in fresh
processes, then verifies rejection of the 2.0.1 artifact by exact 1.5.6 and 2.0.0 hosts
without metadata-mismatch opt-in.

Community Extensions builds can set `DUCKDB_SPANNER_OFFLINE_TESTS=1` through
their descriptor's `test_config`. This keeps the standard `make test_release`
entrypoint but runs only `spanner_smoke.test`, which verifies extension loading
without Docker or a Spanner emulator. Project CI continues to run the complete
emulator-backed suite with this variable unset.

### Rust Integration Tests

Rust integration tests use testcontainers to start the emulator automatically. You only need a running Docker daemon:

```bash
cargo test --features static-extension
```

`.cargo/config.toml` sets `RUST_TEST_THREADS=4` to keep Docker/testcontainers resource usage bounded during concurrent test runs.

### Library-Mode Tests

Rust integration tests use the static descriptor to invoke the same v2 entrypoint and production callbacks as the loadable artifact. The classic duckdb-rs dev dependency only drives SQL as an embedded client.

### Owned Rust parameters with v2

Use Neo's owned `Value` objects and `ValueInput::Struct`, `List`, and `Array`
constructors with declared child types. Typed NULL and empty lists keep their
parameter types. `PreparedStatement::execute` retains its own snapshot before
lazy execution, so the caller can drop the original value. For remote queries,
pass the owned STRUCT to `spanner_query(..., params := $p)`; the macro still
requires STRUCT rather than a serialized JSON string. Existing low-level
`spanner_query_raw(..., params := ...)` retains the explicit JSON protocol.

The offline example prints the resulting transport object without credentials
or a Spanner connection:

```sh
cargo run --features static-extension --example owned_parameters
```

The static mode must link the exact DuckDB 2.0.1 engine; repository tests and this
example obtain it from the bundled dev dependency. `loadable-extension` and
`static-extension` are mutually exclusive build modes. The classic driver's
incomplete composite `Value::data_type` path is not used for these parameters.

### Cleaning Stale Build Artifacts

This repository includes `cargo-sweep`-based cleanup targets for large debug builds:

```bash
# Build the debug loadable extension first, then sweep artifacts older than 3 days
make build-sweep

# Preview artifacts older than 3 days
make sweep-dry-run

# Delete artifacts older than 3 days
make sweep
```

Override the retention window with `SWEEP_DAYS`:

```bash
make sweep SWEEP_DAYS=7
```

## Advanced

### `spanner_query_raw` -- Low-Level Table Function

The underlying table function that `spanner_query` wraps. Use this when:

- You have a pre-built JSON string for `params` (e.g., from application code)
- Table macro expansion causes issues in your client library or tooling

```sql
SELECT * FROM spanner_query_raw(
    'SELECT * FROM Users WHERE Age > @min_age',
    database_path := 'projects/myproj/instances/myinst/databases/mydb',
    params := '{"min_age": {"value": 21, "type": "INT64"}}'
);
```

The `params` parameter is a VARCHAR containing a JSON object. Use `spanner_params()` to build it from a STRUCT:

```sql
SELECT * FROM spanner_query_raw(
    'SELECT * FROM Users WHERE Age > @min_age',
    params := spanner_params({'min_age': 21::BIGINT})
);
```

### Registered Names

This extension registers the following names into the global DuckDB namespace.

**Table functions and macros:**

| Name | Kind | Description |
|------|------|-------------|
| `spanner_query` | table macro | Wraps `spanner_query_raw` with ergonomic params (see [Table Functions](#table-functions)) |
| `spanner_query_raw` | table function | Execute Spanner SQL (see [Low-Level Table Function](#spanner_query_raw----low-level-table-function)) |
| `spanner_scan` | table function | Read a Spanner table (see [Table Functions](#table-functions)) |
| `spanner_query_plan` | table function | Experimental single-use Spanner PLAN request and optional JSON plan |
| `spanner_table_sql` | table function | Experimental GoogleSQL table source with typed INT64 filter pushdown |
| `spanner_tables` | table function | List Spanner tables or views from `INFORMATION_SCHEMA.TABLES` |
| `"spanner:Table"` | replacement scan | Shorthand for `spanner_scan('Table')` using configured session defaults |
| `spanner_ddl` | table macro | Execute DDL synchronously (see [`spanner_ddl`](#spanner_ddl)) |
| `spanner_ddl_async` | table macro | Submit DDL asynchronously (see [`spanner_ddl_async`](#spanner_ddl_async)) |
| `spanner_operations` | table macro | List DDL operations (see [`spanner_operations`](#spanner_operations)) |
| `spanner` | copy function | Write to Spanner via `COPY TO` (see [`COPY TO`](#copy-to-write-to-spanner)) |
| `spanner_value(val)` | scalar function | Auto-detect Spanner type from DuckDB type (see [Query Parameters](#query-parameters)) |
| `spanner_typed(val, type_name)` | scalar function | Explicit Spanner type wrapper (see [Query Parameters](#query-parameters)) |
| `spanner_params(s)` | scalar function | Convert a STRUCT to a JSON params string for `spanner_query_raw` |
| `interval_to_iso8601(i)` | scalar function | Convert a DuckDB INTERVAL to an ISO 8601 duration string (e.g., `'P1Y3M'`, `'PT2H30M'`) |

**Config options** (see [Config Options](#config-options)):

| Name | Type | Description |
|------|------|-------------|
| `spanner_project` | VARCHAR | Default Google Cloud project ID |
| `spanner_instance` | VARCHAR | Default Spanner instance ID |
| `spanner_database` | VARCHAR | Default Spanner database ID |
| `spanner_database_role` | VARCHAR | Default role for Spanner data sessions, including COPY |
| `spanner_database_path` | VARCHAR | Default full database resource path |
| `spanner_endpoint` | VARCHAR | Default gRPC endpoint |
| `spanner_endpoint_mode` | VARCHAR | Default connection profile |
| `spanner_admin_endpoint` | VARCHAR | Default admin endpoint for DDL/operations |
| `spanner_tls_root_ca_file` | VARCHAR | Experimental Omni HTTPS root CA PEM file |
| `spanner_tls_client_cert_file` | VARCHAR | Experimental Omni mTLS certificate chain PEM file |
| `spanner_tls_client_key_file` | VARCHAR | Experimental Omni mTLS private key PEM file |
| `spanner_tls_server_name` | VARCHAR | Experimental Omni verification/SNI name override |
| `spanner_stream_idle_timeout_secs` | BIGINT | Query/scan idle timeout seconds (default `900`, `0` disables, maximum `31536000`) |
| `spanner_rpc_attempt_timeout_ms` | BIGINT | Per-attempt query/read RPC timeout in milliseconds (default `0` uses SDK defaults, maximum `31536000000`) |

### Convenience Macro Pattern

With config options, convenience macros are often unnecessary. Just set your defaults once:

```sql
SET spanner_project = 'myproj';
SET spanner_instance = 'myinst';
SET spanner_database = 'mydb';
SET spanner_endpoint_mode = 'emulator';
SET spanner_endpoint = 'localhost:9010';

SELECT * FROM spanner_query('SELECT * FROM Users');
SELECT * FROM spanner_query(
    'SELECT * FROM Users WHERE Age > @min',
    params := {'min': 21::BIGINT}
);
```

If you need a reusable macro that overrides specific config values:

```sql
CREATE MACRO my_query(
    sql, params := NULL, use_parallelism := NULL, parallelism_mode := NULL,
    use_data_boost := NULL, max_parallelism := NULL,
    exact_staleness_secs := NULL, max_staleness_secs := NULL,
    read_timestamp := NULL, min_read_timestamp := NULL,
    endpoint_mode := NULL,
    priority := NULL
) AS TABLE
SELECT * FROM spanner_query(
    sql,
    database_path := 'projects/myproj/instances/myinst/databases/mydb',
    endpoint_mode := endpoint_mode,
    endpoint := 'localhost:9010',
    params := params,
    use_parallelism := use_parallelism,
    parallelism_mode := parallelism_mode,
    use_data_boost := use_data_boost,
    max_parallelism := max_parallelism,
    exact_staleness_secs := exact_staleness_secs,
    max_staleness_secs := max_staleness_secs,
    read_timestamp := read_timestamp,
    min_read_timestamp := min_read_timestamp,
    priority := priority
);
```
