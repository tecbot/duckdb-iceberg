# DuckDB extension for Apache Iceberg

This repository contains DuckDB's Apache Iceberg extension. It adds support for reading and writing Iceberg tables, inspecting Iceberg metadata, and attaching Iceberg REST catalogs.

User-facing documentation is available on the [Iceberg extension page](https://duckdb.org/docs/extensions/iceberg).

## Custom snapshot summary properties

Use `iceberg_snapshot_properties` to attach application data to each new snapshot.

```sql
SET SESSION iceberg_snapshot_properties = '{"application.transaction-id":"txn-001"}';
INSERT INTO my_catalog.my_schema.my_table VALUES (42);
RESET iceberg_snapshot_properties;
```

The setting belongs to one connection. Its default is `'{}'`. Each `SET` replaces the complete map. `RESET` clears the map. `SET GLOBAL` is rejected. `COMMIT` and `ROLLBACK` do not clear the setting. If you use a connection pool, reset the setting before you return the connection to the pool, including after an error.

The value must be a JSON object with string values. SQL `NULL`, invalid JSON, other JSON types, non-string values, and duplicate keys are rejected. Names are case-sensitive. For example, `Tag` and `tag` are distinct keys. The extension reserves `operation` and all keys in its snapshot metric registry, including metrics that are absent from the current write. A failed `SET` leaves the previous value unchanged.

Each write copies the current properties when it registers a pending snapshot during execution. A prepared statement uses the setting at `EXECUTE`. Later `SET` or `RESET` statements do not change pending snapshots. Two writes in one transaction can use different maps. A commit retry uses the original copy.

The properties and generated metrics are published in the same snapshot summary. They apply to `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `CREATE TABLE AS`, and maintenance actions that create snapshots. They also apply to `COPY ... (FORMAT ICEBERG)`. COPY publishes its table during finalization, so a later SQL rollback does not remove it. Reads, metadata-only operations, and writes that create no snapshot do not publish properties. New snapshots do not inherit custom properties from their parent.

Each `INSERT` creates an append snapshot, including an INSERT that produces zero rows. An empty append writes a new manifest list without adding data files. It does not create an empty manifest. It captures the current snapshot properties and uses the normal append conflict policy. In an explicit transaction, `COMMIT` publishes the snapshot and `ROLLBACK` discards it. Zero-row UPDATE and DELETE operations do not create a snapshot.

These properties do not provide automatic deduplication. If a commit result is unknown, the application must inspect snapshot history before it decides to repeat a write.

## Catalog mutation retries

When `/v1/config` advertises `idempotency-key-lifetime`, catalog mutations send a
UUIDv7 `Idempotency-Key`. Transport retries and an OAuth token refresh reuse the
key. Each separate mutation gets a new key. A restaged commit after a conflict
also gets a new key on DuckDB 2.0. Catalogs without the field retain their existing
request behavior.

The advertised lifetime bounds retries. If the window expires, the operation
reports an unknown outcome and retains files that a commit may have published.
Check the catalog state before submitting a new mutation. The lifetime must be a
positive fixed ISO-8601 duration, using days, hours, minutes, or seconds, with up
to six fractional second digits. Calendar months and years are not supported.

Run the isolated HTTP regression with Python 3.14:

```sh
python test/catalog_idempotency.py --duckdb build/reldebug/duckdb --conflict-retry
```

The test starts its own local server and temporary warehouse. It checks replay
after a response is lost, retryable statuses, dropped connections, authorization,
key lifetime, and preservation of data after an unknown commit outcome. Add
`--avro-extension` and `--iceberg-extension` paths to test loadable binaries.

## Fork build

This branch targets DuckDB `v2.0.1` and uses the Iceberg revision
[`f979b5b28a`](https://github.com/duckdb/duckdb/blob/v2.0.1/.github/config/extensions/iceberg.cmake)
from that release. It retains custom snapshot properties, zero-row INSERT
snapshots, catalog mutation replay, and conservative pruning for invalid UTF-8
string bounds. The build uses upstream schema binding, snapshot references,
manifest error handling, and commit conflict policy.

See [GitHub Releases](https://github.com/tecbot/duckdb-iceberg/releases) for
published artifacts and checksums. Choose an archive for the exact DuckDB
version and platform, verify its checksum, and extract it. Start DuckDB with
unsigned extensions enabled and load the extracted files in this order.

```sql
LOAD '/absolute/path/to/avro.duckdb_extension';
LOAD '/absolute/path/to/iceberg.duckdb_extension';
```

## Tracking written data files

Set `iceberg_store_written_files = true` before a write to collect the data files it
stages in the connection's temporary table `temp.main.iceberg_written_files`.
Each row contains `query_id`, `table`, `file_path`, `record_count`,
`file_size_in_bytes`, `operation`, and `written_at`.

The operation is `INSERT`, `CTAS`, `UPDATE`, `MERGE_INSERT`, `MERGE_UPDATE`,
`COPY_ON_WRITE_DELETE`, or `REWRITE_DATA_FILES`. MERGE's insert and update actions
share a query ID but have separate operation labels. Operations that write no new
data files produce no rows.

`written_at` is a `TIMESTAMPTZ` captured when a batch of files is reported after
staging. Files in the same batch share the timestamp; separate statements within
a transaction capture their own times. Use `query_id` and `file_path` to break
timestamp ties. For example, after enabling tracking and performing writes:

```sql
SELECT query_id, operation, written_at, "table", file_path,
       record_count, file_size_in_bytes
FROM temp.main.iceberg_written_files
WHERE operation IN ('INSERT', 'CTAS')
ORDER BY written_at, query_id, file_path;
```

The `IcebergDataFileWritten` log type exposes the same operation and `written_at`
fields independently of the storage setting. These describe staged files:
rollback removes the temporary table's rows, while logs remain. The temporary
catalog commits before the Iceberg catalog, so a failed Iceberg commit can leave
tracking rows behind; a client requiring committed files must also check that
the write committed successfully.

## Row lineage inside transactions

For format version 3 tables, rows inserted within a transaction have NULL `_row_id`
and `_last_updated_sequence_number` until commit. An UPDATE preserves an already
assigned `_row_id`, including through repeated updates in the same transaction,
but its new `_last_updated_sequence_number` remains NULL until commit. Rows from
before a v2-to-v3 upgrade also retain NULL lineage until a v3 snapshot assigns it.

Each data-changing statement publishes a snapshot at commit. A row inserted and
then updated within one transaction can receive a different `_row_id` in each
of those snapshots: the updates cannot preserve an ID that has not been assigned
yet. After commit, further updates preserve its assigned ID. Use a business key
to identify pending rows, rather than relying on their nullable lineage columns.

## Development setup

Clone the repository with its DuckDB and extension tooling submodules:

```shell
git clone --recurse-submodules https://github.com/duckdb/duckdb-iceberg.git
cd duckdb-iceberg
```

If the repository is already cloned, initialize the submodules with:

```shell
git submodule update --init --recursive
```

### Prerequisites

Building requires a C++ toolchain, CMake, and [vcpkg](https://vcpkg.io/en/getting-started.html). The repository supplies its own vcpkg manifest and ports; pass the vcpkg toolchain file when building.

Catalog-backed tests and test-data generation have additional requirements:

- Python 3 and the packages in `scripts/requirements.txt`
- Java compatible with the selected PySpark runtime
- Docker and Docker Compose for the local REST catalogs
- Git for catalog repositories cloned under `.catalogs/`

The catalog data targets create `.venv-spark4` and install the pinned Python requirements automatically. `make install_requirements` installs those requirements into the currently active Python environment instead.

## Building

Set the vcpkg toolchain path for each invocation or export it in your shell:

```shell
export VCPKG_TOOLCHAIN_PATH=/path/to/vcpkg/scripts/buildsystems/vcpkg.cmake
make debug
```

Common build targets are:

```shell
make debug       # Debug build with assertions and sanitizers
make release     # Optimized release build; also the default `make` target
make reldebug    # Optimized build with debug information
make relassert   # Optimized build with assertions
```

For a release build, the resulting DuckDB shell and loadable extension are:

```text
build/release/duckdb
build/release/extension/iceberg/iceberg.duckdb_extension
```

The top-level `Makefile` delegates standard build, test, and formatting targets to `extension-ci-tools/makefiles/duckdb_extension.Makefile`. It builds Iceberg together with the required test extensions configured in `extension_config.cmake`.

## Running tests

Build the matching configuration before running its tests. The default test target uses the release test binary:

> [!CAUTION]
> Tests are not assumed to be isolated from one another. Catalog-backed tests in particular can mutate shared catalogs, warehouses, schemas, tables, and generated files. Do not run test files or suites concurrently unless you have verified that they use independent resources and cannot affect each other. This includes separate unittest processes, pytest workers such as `pytest-xdist`, and overlapping local or CI jobs.

```shell
make release
make test
```

Other configurations can be tested explicitly:

```shell
make debug
make test_debug

make reldebug
make test_reldebug
```

Use `T` to narrow a Make-based run, or invoke the sqllogictest runner directly:

```shell
make test_debug T=test/sql/local/iceberg_scans/

./build/debug/test/unittest \
  test/sql/local/iceberg_scans/iceberg_scan.test
```

Run formatting checks and fixes with:

```shell
make format-check
make format-fix
```

## Local REST catalogs

The catalog targets start local services, generate compatible Iceberg test data, and record the selected catalog in `.catalogs/.active_catalog`.

| Catalog | Start services | Start and generate data | Notes |
| --- | --- | --- | --- |
| Apache Iceberg REST fixture | `make fixture` | `make fixture-data` | Uses the Compose setup in `scripts/` |
| Apache Iceberg REST fixture (latest) | `make fixture-latest` | `make fixture-latest-data` | Tracks `apache/iceberg-rest-fixture:latest` in a separate compatibility lane |
| Apache Gravitino | `make gravitino` | `make gravitino-data` | Uses the standalone Gravitino REST server and SeaweedFS Compose setup in `scripts/gravitino/`; may add `seaweedfs` to `/etc/hosts` with `sudo` |
| Lakekeeper | `make lakekeeper` | `make lakekeeper-data` | Clones a pinned revision, applies the repository patch, and may add `seaweedfs` to `/etc/hosts` with `sudo` |
| Nessie | `make nessie` | `make nessie-data` | Uses Nessie's `catalog-auth-s3` Compose setup |
| Apache Polaris | `make polaris` | `make polaris-data` | Clones the `release/1.4.x` branch and uses its RustFS quickstart |
| Test-only v2/v3 mock | `make mock` | Not required | Python standard library and local warehouse; [SQL testing and skip policy](scripts/mock_rest_catalog/README.md) |

Starting a catalog stops the catalog currently named in `.catalogs/.active_catalog`. To stop one explicitly, use `make <catalog>-stop`. Catalog clones, runtime state, and generated data are kept in ignored directories.

To generate only the data needed by one registered generator, pass a pytest `-k` expression through `TEST`:

```shell
TEST=all_types_table make fixture-data
```

The fixture also supports generation for local file-based tests:

```shell
make fixture-data-local
```

### Catalog-backed sqllogictests

Each REST catalog has a config in `test/configs/`. A config initializes credentials and the `my_datalake` attachment, statically loads required extensions, sets `CATALOG_TEST_CONFIG_SETUP`, and lists catalog-specific skips where necessary.

After starting a catalog, resolve its config from `.catalogs/.active_catalog` by running the helper directly:

```shell
./build/debug/test/unittest --order lex \
  "$PWD/test/sql/local/catalog_test_config_setup/*" \
  --test-config "$(scripts/catalog_test_config.sh)"
```

To run one file:

```shell
./build/debug/test/unittest \
  --test-config "$(scripts/catalog_test_config.sh)" \
  test/sql/local/catalog_test_config_setup/catalog_agnostic/create/test_create_table.test
```

`scripts/catalog_test_config.sh` accepts `fixture`, `fixture-latest`, `gravitino`, `lakekeeper`, `nessie`, `polaris`, or `mock`. It reports an error for a missing, empty, local-only, or unknown active-catalog marker.

For the mock, run the catalog-agnostic SQL suite excluding `.test_slow`, with capability flags and skips controlled by `test/configs/mock.json`. You can pass that config directly after `make mock`; see the [mock catalog instructions](scripts/mock_rest_catalog/README.md). It has no Spark generator or Python integration profile. Stop it with `make mock-stop`.

### Catalog-backed Python tests

The Python integration tests also use the active catalog and require a built unittest binary:

```shell
python3 -m pytest -vv test/python \
  --unittest-binary ./build/debug/test/unittest \
  --test-python-verbosity verbose
```

Verbose mode prints the resolved catalog and Spark runtime and explains capability-based skips. Cloud-only tests under `test/python/cloud/` are excluded unless that directory is requested explicitly.

## Test data generation

The generator under `scripts/data_generators/` uses PySpark and Iceberg to populate the active catalog. Generator cases live under `scripts/data_generators/tests/`, and intermediate results are written below `data/generated/intermediates/`.

See [scripts/data_generators/README.md](scripts/data_generators/README.md) for instructions on adding generator cases, catalog connections, skips, and expected failures.

## Acknowledgements

This extension was initially developed as part of a customer project for [RelationalAI](https://relational.ai/), who agreed to open source it. We thank RelationalAI for supporting open source development and enabling us to share the extension with the community.
