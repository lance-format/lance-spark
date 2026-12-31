# Configuration

Spark DSV2 catalog integrates with Lance through [Lance Namespace](https://github.com/lance-format/lance-namespace).

## Spark SQL Extensions

Lance provides SQL extensions that add additional functionality beyond standard Spark SQL. To enable these extensions, configure your Spark application with:

=== "PySpark"
    ```python
    spark = SparkSession.builder \
        .appName("lance-example") \
        .config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-example")
        .config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
        .getOrCreate()
    ```

=== "Java"
    ```java
    SparkSession spark = SparkSession.builder()
        .appName("lance-example")
        .config("spark.sql.extensions", "org.lance.spark.extensions.LanceSparkSessionExtensions")
        .getOrCreate();
    ```

=== "Spark Shell"
    ```shell
    spark-shell \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.extensions=org.lance.spark.extensions.LanceSparkSessionExtensions
    ```

=== "Spark Submit"
    ```shell
    spark-submit \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.extensions=org.lance.spark.extensions.LanceSparkSessionExtensions \
      your-application.jar
    ```

### Features Requiring Extensions

The following features require the Lance Spark SQL extension to be enabled:

- [VECTOR_SEARCH](operations/dql/vector-search.md) - Run vector similarity search through Lance namespace execution
- [SEARCH](operations/dql/search.md) - Run full-text search through Lance namespace execution
- [HYBRID_SEARCH](operations/dql/hybrid-search.md) - Combine vector and full-text search with reciprocal rank fusion
- [Full-Text Search](operations/dql/fts.md) - `lance_match`, `lance_match_phrase`, and `lance_multi_match` SQL functions for querying FTS indexes
- [ADD COLUMNS with backfill](operations/dml/add-columns.md) - Add new columns and backfill existing rows with data
- [UPDATE COLUMNS with backfill](operations/dml/update-columns.md) - Update existing columns using data from a source
- [OPTIMIZE](operations/ddl/optimize.md) - Compact table fragments for improved query performance
- [OPTIMIZE INDEX](operations/ddl/optimize-index.md) - Incrementally maintain a named index
- [VACUUM](operations/ddl/vacuum.md) - Remove old versions and reclaim storage space

## Per-write Transaction Properties

Attach optional string properties to a write using prefixed options:

```python
df.writeTo("lance.default.events").option(
    "transaction_properties.request_id", "example-42"
).option(
    "transaction_properties.application", "import"
).append()
```

Prefixed property names must be non-empty and are normalized to lowercase,
independently of the system locale, following Spark's case-insensitive option
semantics. Values retain their case, Unicode and empty strings.

Alternatively, pass a JSON object through `transaction_properties`. JSON property
names preserve their exact case and may be empty:

```python
df.writeTo("lance.default.events").option(
    "transaction_properties", '{"request_id":"example-42","application":"import"}'
).append()
```

Properties are persisted in the same native transaction as the data change.
They are not table properties, catalog defaults, storage options or read options.
Use one format per write: combining the JSON option and prefixed options is
rejected, even if the JSON object is empty or the property names differ.
Malformed JSON, duplicate JSON keys, ambiguous case-insensitive prefixed names,
and non-string or null property values are rejected before committing. JSON values
also retain their case, Unicode and empty strings. Omitting both forms or passing
`{}` keeps existing metadata-free behavior; a no-op does not gain a metadata-only
commit.

For SQL, use the synchronous JVM API rather than a shared session setting:

```scala
import org.lance.spark.LanceSpark
import scala.collection.JavaConverters._

LanceSpark.executeSql(
  spark,
  "DELETE FROM lance.default.events WHERE expired = true",
  Map("request_id" -> "example-43").asJava)
```

`executeSql` copies the map before planning and binds it to that statement's write
target. Concurrent calls can use the same Spark session without sharing property
maps. It returns after executing the command and does not return a commit receipt
or query results. Supported statements are `INSERT`, `INSERT OVERWRITE`,
`CREATE/REPLACE TABLE AS SELECT`, `UPDATE`, `DELETE`, `MERGE`, and the Lance
`ADD COLUMNS` / `UPDATE COLUMNS` backfill commands, subject to the Spark version's
existing operation support. Backfill commands require the SQL extensions above.
The API uses classic Spark, not Spark Connect.

This includes staged create/replace commits. It excludes schema-only DDL,
index operations, compaction, vacuum, primary-key commands and streaming writes.
Do not configure operation metadata in table properties or catalog/session defaults.

Consumers can inspect each retained native version using `Dataset.checkoutVersion`
and `Dataset.readTransaction`, then read `Transaction.transactionProperties`.
Transaction history may be removed by cleanup, and a transaction's `readVersion`
is not its committed version. Properties provide correlation, not exactly-once
writes or retry deduplication.

!!! warning
    Properties are caller-supplied persisted data. Do not include credentials,
    tokens or sensitive payloads.

## Basic Setup

Configure Spark with the `LanceNamespaceSparkCatalog` by setting the appropriate Spark catalog implementation
and namespace-specific options:

| Parameter                                   | Type   | Required | Description                                                                                                                |
|---------------------------------------------|--------|----------|----------------------------------------------------------------------------------------------------------------------------|
| `spark.sql.catalog.{name}`                  | String | ✓        | Set to `org.lance.spark.LanceNamespaceSparkCatalog`                                                                        |
| `spark.sql.catalog.{name}.impl`             | String | ✓        | Namespace implementation, short name like `dir`, `rest`, `hive3`, `glue` or full Java implementation class                 |
| `spark.sql.catalog.{name}.storage.*`        | -      | ✗        | Lance IO storage options. See [Lance Object Store Guide](https://lance.org/guide/object_store) for all available options.  |
| `spark.sql.catalog.{name}.index_cache_backend` | String | ✗     | Registered native index cache backend URI, for example `moka://?capacity=6442450944`. |
| `spark.sql.catalog.{name}.metadata_cache_backend` | String | ✗  | Registered native metadata cache backend URI, for example `moka://?capacity=1073741824`. |
| `spark.sql.catalog.{name}.single_level_ns`  | Boolean | ✗       | Enable single-level mode with virtual "default" namespace. Default: `false`. See [Note on Namespace Levels](#note-on-namespace-levels). |
| `spark.sql.catalog.{name}.parent`           | String | ✗        | Parent prefix for multi-level namespaces. See [Note on Namespace Levels](#note-on-namespace-levels).                             |
| `spark.sql.catalog.{name}.parent_delimiter` | String | ✗        | Delimiter for parent prefix (default: `.`). See [Note on Namespace Levels](#note-on-namespace-levels).                           |
| `spark.sql.catalog.{name}.executor_credential_refresh` | Boolean | ✗ | Reconstruct namespace clients on executors for scans and [OPTIMIZE](operations/ddl/optimize.md#execution-and-storage-credentials), subject to the namespace implementation's worker policy. Default: `true`. |
| `spark.sql.catalog.{name}.enable_stable_row_ids` | Boolean | ✗ | Enable stable row IDs by default for newly created tables in this catalog. Overridable per table with `TBLPROPERTIES` or `.tableProperty(...)`; existing tables always inherit from the Lance manifest. Accepts `'true'` or `'false'` (case-insensitive, surrounding whitespace ignored); other values are rejected with `IllegalArgumentException`. Default: `false`. |

## Distributed Search

Set `spark.sql.lance.search.distributed.enabled=true` to execute search with Spark tasks instead
of through the namespace server's `queryTable` endpoint. The default is `false`. This flag applies
to both `VECTOR_SEARCH` and full-text search (`lance_match`, `lance_match_phrase`,
`lance_multi_match` and `SEARCH`). It is read from the active Spark session, so it can be set per
query — toggle it with `SET spark.sql.lance.search.distributed.enabled=true` (or
`spark.conf.set(...)`) between statements to choose the route for the next search.

Distributed search opens the Lance dataset from executors, so each executor must have network
access to the backing object store. Storage credentials may come from the configured namespace;
the `executor_credential_refresh` catalog option controls whether executors reconstruct the
namespace client and refresh credentials when opening the dataset.

### VECTOR_SEARCH

The planner creates one task for every selected vector-index segment and one flat-search task for
each unindexed fragment. `bypass_vector_index=true` uses only flat-search tasks, while
`fast_search=true` searches only indexed fragments.

A fragment-restricted scan can only prefilter, so a distributed plan cannot reproduce namespace
execution's default `prefilter=false`, which applies the filter *after* the top k is chosen and
therefore usually returns fewer rows. A filtered distributed search must say `prefilter=true`
explicitly; omitting `prefilter` or setting it to `false` fails during planning rather than
silently changing what the filter means.

`lower_bound` and `upper_bound` are not supported either, because lance-core's Java scanner cannot
apply them yet. Disable `spark.sql.lance.search.distributed.enabled` to run any of these through
the namespace.

### Full-Text Search

The same flag also routes full-text search through Spark tasks. Each task runs a local per-fragment
scan: it opens the committed FTS index segments and scores every matching row. The `ORDER BY
_score DESC LIMIT k` top-k push into `queryTable` is only available on the namespace route, so the
distributed path has no top-k pushdown and evaluates all matches before Spark applies the limit.
See the [FTS Cost Model](operations/dql/fts.md#cost-model).

Because each task scores over the committed index segments it sees, enabling the flag can also
change `_score` values and ranking on a query-capable namespace; see
[Index coverage affects relevance scores](operations/dql/fts.md#index-coverage-affects-relevance-scores).

## Cache Backends

Each Spark catalog owns an isolated Lance `Session`. Select registered native cache backends for
the index and metadata cache independently by setting backend URIs:

```python
spark = SparkSession.builder \
    .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
    .config("spark.sql.catalog.lance.impl", "dir") \
    .config("spark.sql.catalog.lance.root", "/path/to/lance/database") \
    .config(
        "spark.sql.catalog.lance.index_cache_backend",
        "moka://?capacity=6442450944",
    ) \
    .config(
        "spark.sql.catalog.lance.metadata_cache_backend",
        "moka://?capacity=1073741824",
    ) \
    .getOrCreate()
```

`moka` is registered by Lance Core. Other backend kinds must already be registered by the native
Lance runtime packaged with the application. These options select a registered backend; they do
not register a Java cache implementation.

The connector serializes the backend URIs with its read and write options, so driver and executor
JVMs create equivalent process-local sessions. A catalog's session is fixed when that catalog is
first used. To switch backends in one Spark application, configure a second catalog:

```python
spark = SparkSession.builder \
    .config("spark.sql.catalog.memory_lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
    .config("spark.sql.catalog.memory_lance.impl", "dir") \
    .config("spark.sql.catalog.memory_lance.root", "/path/to/lance/database") \
    .config(
        "spark.sql.catalog.memory_lance.index_cache_backend",
        "moka://?capacity=6442450944",
    ) \
    .config("spark.sql.catalog.other_lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
    .config("spark.sql.catalog.other_lance.impl", "dir") \
    .config("spark.sql.catalog.other_lance.root", "/path/to/lance/database") \
    .config(
        "spark.sql.catalog.other_lance.index_cache_backend",
        "other://?option=value",
    ) \
    .getOrCreate()
```

For structured Java SDK configuration, build a `Session` with `CacheBackendConfig` and register it
before the catalog is first used:

```java
import org.lance.CacheBackendConfig;
import org.lance.Session;
import org.lance.spark.LanceRuntime;

Session session = Session.builder()
    .indexCacheBackend(
        CacheBackendConfig.builder("moka")
            .option("capacity", "6442450944")
            .build())
    .metadataCacheBackend(
        CacheBackendConfig.builder("moka")
            .option("capacity", "1073741824")
            .build())
    .build();
LanceRuntime.registerSession("lance", session);
```

Registration transfers session ownership to `LanceRuntime`; do not close it directly. In cluster
mode, programmatic registration must run in every JVM that accesses Lance. Catalog URI options are
recommended when the same configuration should be distributed automatically.

The corresponding environment fallbacks are `LANCE_INDEX_CACHE_BACKEND` and
`LANCE_METADATA_CACHE_BACKEND`. Per-catalog URIs take precedence over environment backend URIs.
Backend URIs take precedence over the legacy `LANCE_INDEX_CACHE_SIZE` and
`LANCE_METADATA_CACHE_SIZE` settings for the same cache tier.

## OpenTelemetry Metrics

Lance Spark can bridge Lance's native Java metrics into the JVM OpenTelemetry
pipeline. Enable it with:

```shell
--conf spark.lance.otel.enabled=true
```

You can also set the JVM system property
`-Dspark.lance.otel.enabled=true`, or set
`LANCE_SPARK_OTEL_ENABLED=true` in each JVM environment. When multiple sources
are set, Spark configuration takes precedence over the JVM system property,
which takes precedence over the environment variable. Values must be `true` or
`false` (case-insensitive); invalid values disable the bridge and produce a
warning.

The bridge uses the OpenTelemetry `GlobalOpenTelemetry` meter provider, so
configure your exporter, resource, and reader with the standard OpenTelemetry
Java SDK settings. Spark driver and executor JVMs are independent processes;
set the Spark conf or environment variable for every process that should emit
Lance metrics.

## Example Namespace Implementations

### Directory Namespace

=== "Scala"
    ```scala
    import org.apache.spark.sql.SparkSession

    val spark = SparkSession.builder()
        .appName("lance-dir-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "dir")
        .config("spark.sql.catalog.lance.root", "/path/to/lance/database")
        .getOrCreate()
    ```

=== "Java"
    ```java
    import org.apache.spark.sql.SparkSession;

    SparkSession spark = SparkSession.builder()
        .appName("lance-dir-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "dir")
        .config("spark.sql.catalog.lance.root", "/path/to/lance/database")
        .getOrCreate();
    ```

=== "Spark Shell"
    ```shell
    spark-shell \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
      --conf spark.sql.catalog.lance.impl=dir \
      --conf spark.sql.catalog.lance.root=/path/to/lance/database
    ```

=== "Spark Submit"
    ```shell
    spark-submit \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
      --conf spark.sql.catalog.lance.impl=dir \
      --conf spark.sql.catalog.lance.root=/path/to/lance/database \
      your-application.jar
    ```

#### Directory Configuration Parameters

| Parameter                       | Required | Description                                        |
|---------------------------------|----------|----------------------------------------------------|
| `spark.sql.catalog.{name}.root` | ✗        | Storage root location (default: current directory) |

Example settings:

=== "Local Storage"
    ```python
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("lance-dir-local-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.root", "/path/to/lance/database") \
        .getOrCreate()
    ```

=== "S3"
    ```python
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("lance-dir-minio-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.root", "s3://bucket-name/lance-data") \
        .config("spark.sql.catalog.lance.storage.access_key_id", "abc") \
        .config("spark.sql.catalog.lance.storage.secret_access_key", "def")
        .config("spark.sql.catalog.lance.storage.session_token", "ghi") \
        .getOrCreate()
    ```

=== "MinIO"
    ```python
    from pyspark.sql import SparkSession

    spark = SparkSession.builder \
        .appName("lance-dir-minio-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.root", "s3://bucket-name/lance-data") \
        .config("spark.sql.catalog.lance.storage.endpoint", "http://minio:9000") \
        .config("spark.sql.catalog.lance.storage.aws_allow_http", "true") \
        .config("spark.sql.catalog.lance.storage.access_key_id", "admin") \
        .config("spark.sql.catalog.lance.storage.secret_access_key", "password") \
        .getOrCreate()
    ```

### REST Namespace

Here we use LanceDB Cloud as an example of the REST namespace:

=== "PySpark"
    ```python
    spark = SparkSession.builder \
        .appName("lance-rest-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "rest") \
        .config("spark.sql.catalog.lance.headers.x-api-key", "your-api-key") \
        .config("spark.sql.catalog.lance.headers.x-lancedb-database", "your-database") \
        .config("spark.sql.catalog.lance.uri", "https://your-database.us-east-1.api.lancedb.com") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-rest-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "rest")
        .config("spark.sql.catalog.lance.headers.x-api-key", "your-api-key")
        .config("spark.sql.catalog.lance.headers.x-lancedb-database", "your-database")
        .config("spark.sql.catalog.lance.uri", "https://your-database.us-east-1.api.lancedb.com")
        .getOrCreate()
    ```

=== "Java"
    ```java
    SparkSession spark = SparkSession.builder()
        .appName("lance-rest-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "rest")
        .config("spark.sql.catalog.lance.headers.x-api-key", "your-api-key")
        .config("spark.sql.catalog.lance.headers.x-lancedb-database", "your-database")
        .config("spark.sql.catalog.lance.uri", "https://your-database.us-east-1.api.lancedb.com")
        .getOrCreate();
    ```

=== "Spark Shell"
    ```shell
    spark-shell \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
      --conf spark.sql.catalog.lance.impl=rest \
      --conf spark.sql.catalog.lance.headers.x-api-key=your-api-key \
      --conf spark.sql.catalog.lance.headers.x-lancedb-database=your-database \
      --conf spark.sql.catalog.lance.uri=https://your-database.us-east-1.api.lancedb.com
    ```

=== "Spark Submit"
    ```shell
    spark-submit \
      --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0 \
      --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
      --conf spark.sql.catalog.lance.impl=rest \
      --conf spark.sql.catalog.lance.headers.x-api-key=your-api-key \
      --conf spark.sql.catalog.lance.headers.x-lancedb-database=your-database \
      --conf spark.sql.catalog.lance.uri=https://your-database.us-east-1.api.lancedb.com \
      your-application.jar
    ```

#### REST Configuration Parameters

| Parameter                            | Required | Description                                                 |
|--------------------------------------|----------|-------------------------------------------------------------|
| `spark.sql.catalog.{name}.uri`       | ✓        | REST API endpoint URL (e.g., `https://api.lancedb.com`)     |
| `spark.sql.catalog.{name}.headers.*` | ✗        | HTTP headers for authentication (e.g., `headers.x-api-key`) |

### Apache Polaris Namespace

[Apache Polaris](https://polaris.apache.org/) registers Lance tables through its Generic Table API.
In `lance.demo.ml.questions`, `lance` is the Spark catalog, `demo` is the Polaris catalog,
`ml` is the namespace, and `questions` is the table.

#### Start a local Polaris catalog

Use Linux with Docker, Java 17, Python 3.11 and curl 7.71 or later. Run the commands in the
same shell. This example uses an in-memory catalog and allows local file storage for testing
only. Spark writes the data on the host. Polaris stores the table location.

```shell
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install pyspark==3.5.5

POLARIS_SECRET=$(python -c 'import secrets; print(secrets.token_hex(16))')
docker run -d --rm --name lance-polaris -p 127.0.0.1:8181:8181 \
  -e POLARIS_BOOTSTRAP_CREDENTIALS=POLARIS,root,"$POLARIS_SECRET" \
  -e polaris.realm-context.realms=POLARIS \
  -e 'polaris.features."ALLOW_INSECURE_STORAGE_TYPES"=true' \
  -e 'polaris.features."SUPPORTED_CATALOG_STORAGE_TYPES"=["FILE"]' \
  -e polaris.readiness.ignore-severe-issues=true \
  -e quarkus.otel.sdk.disabled=true \
  apache/polaris:1.9.1
```

Once Polaris starts, request a token and create the `demo` catalog with a fresh warehouse.

```shell
POLARIS_TOKEN=$(curl -fsS --retry 30 --retry-delay 1 --retry-all-errors \
  -u "root:$POLARIS_SECRET" -d grant_type=client_credentials \
  -d scope=PRINCIPAL_ROLE:ALL http://127.0.0.1:8181/api/catalog/v1/oauth/tokens |
  python -c 'import json, sys; print(json.load(sys.stdin)["access_token"])')
export POLARIS_TOKEN
export WAREHOUSE="file://$(mktemp -d /tmp/lance-polaris.XXXXXXXX)"

curl -fsS http://127.0.0.1:8181/api/management/v1/catalogs \
  -H "Authorization: Bearer $POLARIS_TOKEN" -H 'Content-Type: application/json' \
  -d @- <<EOF
{
  "catalog": {
    "name": "demo",
    "type": "INTERNAL",
    "properties": {"default-base-location": "$WAREHOUSE/"},
    "storageConfigInfo": {"storageType": "FILE", "allowedLocations": ["$WAREHOUSE/"]}
  }
}
EOF
```

#### Write and read a Lance table

Save the following as `polaris_example.py`. Set `endpoint` to the server URL because the
adapter appends `/api/catalog`. Pass the access token without the `Bearer` prefix.
Specify a `LOCATION` under the namespace directory because Polaris can register a generic
table without returning a storage location.

```python
import os

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.master("local[2]")
    .appName("lance-polaris")
    .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
    .config("spark.sql.catalog.lance.impl", "polaris")
    .config("spark.sql.catalog.lance.endpoint", "http://127.0.0.1:8181")
    .config("spark.sql.catalog.lance.auth_token", os.environ["POLARIS_TOKEN"])
    .getOrCreate()
)

spark.sql("CREATE NAMESPACE lance.demo.ml")
spark.sql(f"""
    CREATE TABLE lance.demo.ml.questions (id INT, question STRING)
    USING lance
    LOCATION '{os.environ["WAREHOUSE"]}/ml/questions.lance'
""")
spark.sql("INSERT INTO lance.demo.ml.questions VALUES (1, 'What is Lance?')")
spark.sql("SELECT * FROM lance.demo.ml.questions").show()
spark.stop()
```

Run with both the Spark 3.5 / Scala 2.12 bundle and the separate Polaris namespace adapter.

```shell
spark-submit \
  --packages org.lance:lance-spark-bundle-3.5_2.12:0.9.0,org.lance:lance-namespace-polaris:0.4.2 \
  polaris_example.py
```

The query returns one row with ID `1` and question `What is Lance?`.
Run `docker stop lance-polaris` to discard the catalog. The data remains in `$WAREHOUSE`.

### AWS Glue Namespace

AWS Glue is Amazon's managed metastore service that provides a centralized catalog for your data assets.

=== "PySpark"
    ```python
    spark = SparkSession.builder \
        .appName("lance-glue-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "glue") \
        .config("spark.sql.catalog.lance.region", "us-east-1") \
        .config("spark.sql.catalog.lance.catalog_id", "123456789012") \
        .config("spark.sql.catalog.lance.access_key_id", "your-access-key") \
        .config("spark.sql.catalog.lance.secret_access_key", "your-secret-key") \
        .config("spark.sql.catalog.lance.root", "s3://your-bucket/lance") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-glue-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "glue")
        .config("spark.sql.catalog.lance.region", "us-east-1")
        .config("spark.sql.catalog.lance.catalog_id", "123456789012")
        .config("spark.sql.catalog.lance.access_key_id", "your-access-key")
        .config("spark.sql.catalog.lance.secret_access_key", "your-secret-key")
        .config("spark.sql.catalog.lance.root", "s3://your-bucket/lance")
        .getOrCreate()
    ```

=== "Java"
    ```java
    SparkSession spark = SparkSession.builder()
        .appName("lance-glue-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "glue")
        .config("spark.sql.catalog.lance.region", "us-east-1")
        .config("spark.sql.catalog.lance.catalog_id", "123456789012")
        .config("spark.sql.catalog.lance.access_key_id", "your-access-key")
        .config("spark.sql.catalog.lance.secret_access_key", "your-secret-key")
        .config("spark.sql.catalog.lance.root", "s3://your-bucket/lance")
        .getOrCreate();
    ```

#### Additional Dependencies

Using the Glue namespace requires additional dependencies beyond the main Lance Spark bundle:
- `lance-namespace-glue`: Lance Glue namespace implementation
- AWS Glue related dependencies: The easiest way is to use `software.amazon.awssdk:bundle` which includes all necessary AWS SDK components, though you can specify individual dependencies if preferred

Example with Spark Shell:
```shell
spark-shell \
  --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0,org.lance:lance-namespace-glue:0.4.2,software.amazon.awssdk:bundle:2.20.0 \
  --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
  --conf spark.sql.catalog.lance.impl=glue \
  --conf spark.sql.catalog.lance.root=s3://your-bucket/lance
```

#### Glue Configuration Parameters

| Parameter                                    | Required | Description                                                                                                     |
|----------------------------------------------|----------|-----------------------------------------------------------------------------------------------------------------|
| `spark.sql.catalog.{name}.region`            | ✗        | AWS region for Glue operations (e.g., `us-east-1`). If not specified, derives from the default AWS region chain |
| `spark.sql.catalog.{name}.catalog_id`        | ✗        | Glue catalog ID, defaults to the AWS account ID of the caller                                                   |
| `spark.sql.catalog.{name}.endpoint`          | ✗        | Custom Glue service endpoint for connecting to compatible metastores                                            |
| `spark.sql.catalog.{name}.access_key_id`     | ✗        | AWS access key ID for static credentials                                                                        |
| `spark.sql.catalog.{name}.secret_access_key` | ✗        | AWS secret access key for static credentials                                                                    |
| `spark.sql.catalog.{name}.session_token`     | ✗        | AWS session token for temporary credentials                                                                     |
| `spark.sql.catalog.{name}.root`              | ✗        | Storage root location (e.g., `s3://bucket/path`), defaults to current directory                                 |

### Apache Hive Namespace

Lance supports both Hive 2.x and Hive 3.x metastores for metadata management. Hive namespaces inherit
Spark's Hadoop configuration at catalog initialization. Use `spark.hadoop.*` for global settings and
`spark.sql.catalog.<name>.hadoop.*` for catalog-specific settings. Catalog-specific settings take
precedence and apply only to that catalog. The `hadoop.` prefix is case-insensitive; preserve the original
case of the Hadoop property name after the prefix.

```ini
spark.hadoop.hive.metastore.uris=thrift://global-hms:9083
spark.sql.catalog.lance.hadoop.hive.metastore.uris=thrift://catalog-hms:9083
```

With both settings, the `lance` catalog uses `thrift://catalog-hms:9083`.

Current session settings are also applied before catalog-specific overrides. If no catalog-specific
HMS address is set, you can set it in the session before the catalog is first used:

```sql
SET hive.metastore.uris=thrift://session-hms:9083;
SHOW NAMESPACES IN lance;
```

Changing these settings after the catalog has initialized does not reconfigure its Hive client.

#### Hive 3.x Namespace

=== "PySpark"
    ```python
    spark = SparkSession.builder \
        .appName("lance-hive3-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "hive3") \
        .config("spark.sql.catalog.lance.parent", "hive") \
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083") \
        .config("spark.sql.catalog.lance.client.pool-size", "5") \
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-hive3-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "hive3")
        .config("spark.sql.catalog.lance.parent", "hive")
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083")
        .config("spark.sql.catalog.lance.client.pool-size", "5")
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance")
        .getOrCreate()
    ```

=== "Java"
    ```java
    SparkSession spark = SparkSession.builder()
        .appName("lance-hive3-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "hive3")
        .config("spark.sql.catalog.lance.parent", "hive")
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083")
        .config("spark.sql.catalog.lance.client.pool-size", "5")
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance")
        .getOrCreate();
    ```

#### Hive 2.x Namespace

=== "PySpark"
    ```python
    spark = SparkSession.builder \
        .appName("lance-hive2-example") \
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog") \
        .config("spark.sql.catalog.lance.impl", "hive2") \
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083") \
        .config("spark.sql.catalog.lance.client.pool-size", "3") \
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance") \
        .getOrCreate()
    ```

=== "Scala"
    ```scala
    val spark = SparkSession.builder()
        .appName("lance-hive2-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "hive2")
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083")
        .config("spark.sql.catalog.lance.client.pool-size", "3")
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance")
        .getOrCreate()
    ```

=== "Java"
    ```java
    SparkSession spark = SparkSession.builder()
        .appName("lance-hive2-example")
        .config("spark.sql.catalog.lance", "org.lance.spark.LanceNamespaceSparkCatalog")
        .config("spark.sql.catalog.lance.impl", "hive2")
        .config("spark.sql.catalog.lance.hadoop.hive.metastore.uris", "thrift://metastore:9083")
        .config("spark.sql.catalog.lance.client.pool-size", "3")
        .config("spark.sql.catalog.lance.root", "hdfs://namenode:8020/lance")
        .getOrCreate();
    ```

#### Additional Dependencies

Using Hive namespaces requires additional JARs beyond the main Lance Spark bundle:
- For Hive 2.x: `lance-namespace-hive2`
- For Hive 3.x: `lance-namespace-hive3`

Example with Spark Shell for Hive 3.x:
```shell
spark-shell \
  --packages org.lance:lance-spark-bundle-3.5_2.12:0.4.0,org.lance:lance-namespace-hive3:0.4.2 \
  --conf spark.sql.catalog.lance=org.lance.spark.LanceNamespaceSparkCatalog \
  --conf spark.sql.catalog.lance.impl=hive3 \
  --conf spark.sql.catalog.lance.hadoop.hive.metastore.uris=thrift://metastore:9083 \
  --conf spark.sql.catalog.lance.root=hdfs://namenode:8020/lance
```

#### Hive Configuration Parameters

| Parameter                                   | Required | Description                                                                             |
|---------------------------------------------|----------|-----------------------------------------------------------------------------------------|
| `spark.sql.catalog.{name}.hadoop.*`         | ✗        | Additional Hadoop configuration options, will override the default Hadoop configuration |
| `spark.sql.catalog.{name}.client.pool-size` | ✗        | Connection pool size for metastore clients (default: 3)                                 |
| `spark.sql.catalog.{name}.root`             | ✗        | Storage root location for Lance tables (default: current directory)                     |

## Note on Namespace Levels

Spark provides at least a 3 level hierarchy of **catalog → multi-level namespace → table**.
Most users treat Spark as a 3 level hierarchy with 1 level namespace.

### For Namespaces with Less Than 3 Levels

Some namespace implementations have a flat 2-level hierarchy of **root namespace → table**. The `LanceNamespaceSparkCatalog` provides a configuration `single_level_ns` to enable single-level mode with a virtual "default" namespace.

**DirectoryNamespace**: By default, uses multi-level namespace mode with manifest-based storage. Tables are stored with hash-prefixed paths for better scalability. A table can only be created in a namespace that exists, so create the namespace first.

=== "Multi-level namespace (default, recommended)"
    ```python
    # Default: multi-level namespace mode with manifest-based storage
    spark = SparkSession.builder \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.root", "s3://bucket/lance") \
        .getOrCreate()

    # Create namespaces explicitly, then create tables
    spark.sql("CREATE NAMESPACE lance.mydb")
    spark.sql("CREATE TABLE lance.mydb.users (id INT, name STRING)")
    ```

=== "Single-level with virtual namespace"
    ```python
    # Enable single-level mode for backward compatibility
    spark = SparkSession.builder \
        .config("spark.sql.catalog.lance.impl", "dir") \
        .config("spark.sql.catalog.lance.single_level_ns", "true") \
        .getOrCreate()

    # Use the virtual "default" namespace (no CREATE NAMESPACE needed)
    spark.sql("CREATE TABLE lance.default.users (id INT, name STRING)")
    ```

!!! warning "Names with `$` or `%` can lock out earlier Lance versions"
    Once Lance 15 or later creates, drops or renames a table or namespace in a directory catalog that
    has or gets a name containing `$` or `%`, earlier Lance versions may no longer be able to open the
    catalog, even after that name is gone. Upgrade every client of such a catalog first. A table that
    Lance 14 named ``db.`a$b` `` appears to Lance 15 as `db.a.b`; once every client is upgraded,
    rename it back with ``ALTER TABLE db.a.b RENAME TO db.`a$b` ``.

**RestNamespace**: If `ListNamespaces` returns an error, `single_level_ns=true` is automatically enabled.

### For Namespaces with More Than 3 Levels

Some namespace implementations like Hive3 support more than 3 levels of hierarchy.
For example, Hive3 has a 4 level hierarchy: **root metastore → catalog → database → table**.

To handle this, the `LanceNamespaceSparkCatalog` provides `parent` and `parent_delimiter` configurations which
allow you to specify a parent prefix that gets prepended to all namespace operations.

For example, with Hive3:

- Setting `parent=hive` (using default `parent_delimiter=.`)
- When Spark requests namespace `["database1"]`, it gets transformed to `["hive.database1"]` for the API call
- This allows the 4-level Hive3 structure to work within Spark's 3-level model

The parent configuration effectively "anchors" your Spark catalog at a specific level within the deeper namespace
hierarchy, making the extra levels transparent to Spark users while maintaining compatibility with the underlying
namespace implementation.

## Branch and Tag Read Options

Set `branch` to read the current head of a named branch, or `tag` to read a tagged
snapshot. Specify only one of `branch`, `tag`, or `version`. Branch and tag options
are read-only.

```python
df = spark.read \
    .format("lance") \
    .option("branch", "audit") \
    .load("/path/to/dataset.lance")
```

```python
df = spark.read \
    .format("lance") \
    .option("tag", "release_candidate") \
    .load("/path/to/dataset.lance")

tagged = spark.read.option("tag", "release_candidate").table("lance.db.users")
```

Spark analyzes the current table schema before applying the `version` or `tag` read option.
Select columns compatible with the snapshot; missing columns or incompatible types,
including nested fields, fail during planning. Use SQL `VERSION AS OF 'release_candidate'`
to analyze the query against the historical schema instead.

## Arrow Batch Reads

Set `arrow_batch_reads` to `true` to expose supported scans as Spark `ArrowColumnVector`
batches, so an engine that processes Arrow data, such as Apache Gluten, can take them as Arrow.
This is disabled by default.

```python
df = spark.read \
    .format("lance") \
    .option("arrow_batch_reads", "true") \
    .load("/path/to/dataset.lance")
```

If any selected column is unsupported, the whole scan uses the regular reader. This includes
blob columns and columns holding a blob in a struct or list, JSON columns, `_score`, and Arrow
types Spark cannot read directly, such as unsigned integers or nanosecond timestamps.
`LanceScan.arrowBatchSchema()` reports whether a scan supports Arrow batches;
`LanceScan.withArrowBatches()` turns them on for a planned scan and throws if it does not.

`FixedSizeList` (vector) columns become Arrow `List`s, and `_rowid`, `_rowaddr`, and the row
version columns are exposed as signed 64-bit integers.

Native vectors may be reused on `next()`, while converted vectors are released. Consumers must
copy or transfer data they need to keep before advancing.

## Memory Configuration

Lance Spark uses Arrow for data transfer between native code and Spark, and maintains caches for improved performance.

### Arrow Allocator

Set via environment variable `LANCE_ALLOCATOR_SIZE` (default: unlimited).

Controls the maximum memory allocation for Arrow buffers used in data transfer between Lance native code and Spark.
[Arrow batch reads](#arrow-batch-reads) allocate their buffers from a child of Spark's root allocator instead, so
that a consumer under that root can take them without copying. `LANCE_ALLOCATOR_SIZE` caps that allocator too, as a
separate budget.

| Environment Variable   | Default          | Description                              |
|------------------------|------------------|------------------------------------------|
| `LANCE_ALLOCATOR_SIZE` | `Long.MAX_VALUE` | Arrow allocator size in bytes (global).  |

```bash
export LANCE_ALLOCATOR_SIZE=4294967296  # 4GB
```

### Caching

Lance Spark maintains index and metadata caches to minimize redundant I/O. Cache sizes are configured via environment variables:

| Environment Variable       | Default | Description                      |
|----------------------------|---------|----------------------------------|
| `LANCE_INDEX_CACHE_SIZE`   | 6GB     | Index cache size in bytes.       |
| `LANCE_METADATA_CACHE_SIZE`| 1GB     | Metadata cache size in bytes.    |

For details on how caching works and tuning recommendations, see [Performance Tuning - Caching](performance.md#caching).

## Blob v2 Reads

Lance exposes blob v2 columns as `struct<kind:short, position:long, size:long, blob_id:long, blob_uri:string>`. Descriptor queries do not fetch bytes.

```sql
SELECT id, payload.size, payload.kind FROM lance.ns.tbl;
```

A column is blob v2 when the Arrow field has `ARROW:extension:name = lance.blob.v2`.

SQL filter pushdown is disabled on blob v2 tables; zonemap fragment pruning still runs. See [Blob v2 Writes](#blob-v2-writes) for copying blobs between tables.

## Blob v2 Writes

To write blob v2 columns, set `file_format_version` to `2.2` or higher and
`<column>.lance.encoding = blob` in `TBLPROPERTIES`.

Spark accepts `BINARY` on write. The connector maps that to the Arrow blob write struct at encode time. On read the same columns come back as descriptor structs ([Blob v2 Reads](#blob-v2-reads)).

Copy blobs between Lance tables with a direct column select in `INSERT ... SELECT` or CTAS. See [INSERT INTO](operations/dml/insert-into.md#copying-blob-v2-columns) and [CREATE TABLE](operations/ddl/create-table.md#blob-v2-columns).

```sql
CREATE TABLE lance.mydb.users (
    id INT NOT NULL,
    content BINARY
) USING lance
TBLPROPERTIES (
    'content.lance.encoding' = 'blob',
    'file_format_version' = '2.2'
);
```

With `file_format_version = '2.2'` or higher, blob columns are written using blob v2
encoding and `ARROW:extension:name = lance.blob.v2 metadata`. The `stable` and `next`
release selectors resolve to `2.2` or newer, so they select blob v2 as well.

When neither the table nor the catalog sets `file_format_version`, the table follows
Lance's default version, which is `2.2`, so its blob columns are blob v2. A catalog-level
`file_format_version` is applied first, so a catalog pinned to `2.0`, `2.1` or `legacy`
still produces v1 blob columns.

Creating a table from a schema read back from an existing v1 blob table is the exception:
that schema already carries `lance-encoding:blob = true`, which Lance writes as blob v2
from `2.2` on, so the new table is created at `2.1` and its blob columns stay v1. Pinning a version
of `2.2` or newer for such a schema is rejected — rebuild the column as blob v2 instead.
A schema that mixes v1 and v2 blob columns is rejected as well, because no single file
format version can store both.

With an older version, such as `2.0`, `2.1` or `legacy`, blob columns use the legacy v1
encoding with `lance-encoding:blob = true` metadata. Pin one of those versions to keep a
blob column on v1 and read it back as `BINARY` instead of a descriptor struct.

Blob v2 writes must go through the catalog path. Use SQL DDL with `TBLPROPERTIES`, as
shown above, or use the `DataFrameWriterV2` API:

```python
df.writeTo("lance.ns.users") \
    .tableProperty("content.lance.encoding", "blob") \
    .tableProperty("file_format_version", "2.2") \
    .create()
```

A `file_format_version` write option, such as `.option("file_format_version", "2.1")`, overrides
the table's version for the create. If it is below `2.2` while the blob columns are blob v2, the
create is rejected before any data is written.

Setting only `file_format_version` does not enable blob encoding. Without
`<column>.lance.encoding = blob`, the column is written as plain `BINARY`.
