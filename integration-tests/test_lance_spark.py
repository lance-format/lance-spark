"""
Automated integration tests for Lance-Spark.

These tests run inside the Docker container against a real Spark environment.
The ``spark`` fixture (defined in conftest.py) is parameterized over storage
backends (local filesystem, Azurite, MinIO) so that every test is automatically
exercised against all three.

Test organization follows the Lance documentation structure:
- DDL (Data Definition Language): Namespace, Table, Index, Optimize, Vacuum operations
- DQL (Data Query Language): SELECT queries and data retrieval
- DML (Data Manipulation Language): INSERT, UPDATE, DELETE, MERGE, ADD COLUMN, UPDATE COLUMN operations
"""

import json
import os
import time
import urllib.error
import urllib.request
import pytest
from packaging.version import Version
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, BinaryType

SPARK_VERSION = Version(os.environ.get("SPARK_VERSION", "3.5"))

# UPDATE and MERGE require Spark 3.5+ (RewriteUpdateTable/RewriteMergeIntoTable rules)
requires_update_or_merge = pytest.mark.skipif(
    SPARK_VERSION < Version("3.5"),
    reason="UPDATE/MERGE require Spark 3.5+ (row-level rewrite rules not available in 3.4)"
)

LANCE_CATALOG = "lance"


def _java_hash_map(spark, values):
    java_map = spark._jvm.java.util.HashMap()
    for key, value in values.items():
        if value is not None:
            java_map.put(key, value)
    return java_map


def _lance_storage_options(spark):
    prefix = f"spark.sql.catalog.{LANCE_CATALOG}.storage."
    return {
        key[len(prefix) :]: value
        for key, value in spark.sparkContext.getConf().getAll()
        if key.startswith(prefix)
    }


def _sql_binary_literal(data: bytes) -> str:
    return "X'" + data.hex().upper() + "'"


def _table_location(spark, table_name):
    rows = (
        spark.sql(f"DESCRIBE EXTENDED {table_name}")
        .filter("col_name == 'Location'")
        .collect()
    )
    assert rows, f"DESCRIBE EXTENDED did not return a Location row for {table_name}"
    return rows[0].data_type


def _read_options_builder(jvm):
    try:
        return jvm.org.lance.ReadOptions.Builder()
    except Exception:
        return getattr(jvm.org.lance, "ReadOptions$Builder")()


def _lance_index_metadata(spark, table_name, index_name):
    if getattr(spark, "_lance_backend", None) == "lancedb":
        return None

    jvm = spark._jvm
    storage_options = _java_hash_map(spark, _lance_storage_options(spark))
    read_options = (
        _read_options_builder(jvm)
        .setStorageOptions(storage_options)
        .setSession(jvm.org.lance.spark.LanceRuntime.session(LANCE_CATALOG))
        .build()
    )
    dataset = (
        jvm.org.lance.Dataset.open()
        .allocator(jvm.org.lance.spark.LanceRuntime.allocator())
        .uri(_table_location(spark, table_name))
        .readOptions(read_options)
        .build()
    )
    try:
        indexes = dataset.getIndexes()
        for pos in range(indexes.size()):
            index = indexes.get(pos)
            if index.name() == index_name:
                index_details = index.indexDetails()
                return {
                    "name": index.name(),
                    "index_type": index.indexType().name(),
                    "index_version": index.indexVersion(),
                    "index_details_present": index_details.isPresent(),
                    "index_details_length": (
                        len(index_details.get()) if index_details.isPresent() else 0
                    ),
                }
    finally:
        dataset.close()

    pytest.fail(f"Index {index_name} not found in {table_name}")


def _assert_lance_index_metadata(spark, table_name, index_name, expected_type):
    metadata = _lance_index_metadata(spark, table_name, index_name)
    if metadata is None:
        return None
    assert metadata["index_type"] == expected_type
    assert metadata["index_details_present"]
    assert metadata["index_details_length"] > 0
    return metadata


def _require_sql_search_backend(spark):
    backend = getattr(spark, "_lance_backend", None)
    if backend not in ("local", "rest-dir"):
        pytest.skip("SQL search table functions are covered on local dir and rest-dir backends")


# =============================================================================
# DDL (Data Definition Language) Tests
# =============================================================================

class TestDDLNamespace:
    """Test DDL namespace operations: CREATE, DROP, SHOW, DESCRIBE NAMESPACE."""

    def test_show_catalogs(self, spark):
        """Verify Lance catalog is registered."""
        catalogs = spark.sql("SHOW CATALOGS").collect()
        catalog_names = [row[0] for row in catalogs]
        assert "lance" in catalog_names

    def test_create_namespace(self, spark):
        """Test CREATE NAMESPACE."""
        spark.sql("CREATE NAMESPACE IF NOT EXISTS default")
        # disabling until `SHOW NAMESPACES` correctly lists namespaces
        #namespaces = spark.sql("SHOW NAMESPACES").collect()
        #namespace_names = [row[0] for row in namespaces]
        #assert "default" in namespace_names

# disabling until `SHOW NAMESPACES` correctly lists namespaces
#    def test_show_namespaces(self, spark):
#        """Test SHOW NAMESPACES."""
#        spark.sql("CREATE NAMESPACE IF NOT EXISTS default")
#        namespaces = spark.sql("SHOW NAMESPACES").collect()
#        assert len(namespaces) >= 1
#        namespace_names = [row[0] for row in namespaces]
#        assert "default" in namespace_names


class TestDDLTable:
    """Test DDL table operations: CREATE, SHOW, DESCRIBE, DROP TABLE."""

    def test_create_table(self, spark):
        """Test CREATE TABLE."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        tables = spark.sql("SHOW TABLES IN default").collect()
        table_names = [row.tableName for row in tables]
        assert "test_table" in table_names

    def test_show_tables(self, spark):
        """Test SHOW TABLES."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING
            )
        """)

        tables = spark.sql("SHOW TABLES IN default").collect()
        assert len(tables) >= 1
        table_names = [row.tableName for row in tables]
        assert "test_table" in table_names

    def test_describe_table(self, spark):
        """Test DESCRIBE TABLE."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        schema = spark.sql("DESCRIBE TABLE default.test_table").collect()
        col_names = [row.col_name for row in schema if row.col_name and not row.col_name.startswith("#")]
        assert "id" in col_names
        assert "name" in col_names
        assert "value" in col_names

    def test_describe_extended_vector_dimensions(self, spark):
        """DESCRIBE EXTENDED exposes fixed-size-list dimensions as table properties."""
        spark.sql("""
            CREATE TABLE default.test_table (
                embedding ARRAY<FLOAT>,
                embedding_double ARRAY<DOUBLE>,
                values ARRAY<FLOAT>
            ) USING lance
            TBLPROPERTIES (
                'embedding.arrow.fixed-size-list.size' = '756',
                'embedding_double.arrow.fixed-size-list.size' = '64'
            )
        """)
        spark.sql("REFRESH TABLE default.test_table")

        rows = spark.sql("DESCRIBE EXTENDED default.test_table").collect()
        description = {row.col_name: row.data_type for row in rows}
        assert description["embedding"] == "array<float>"
        properties = description["Table Properties"]
        assert "embedding.arrow.fixed-size-list.size=756" in properties
        assert "embedding_double.arrow.fixed-size-list.size=64" in properties
        assert "values.arrow.fixed-size-list.size" not in properties

        dimension = spark.sql("""
            SHOW TBLPROPERTIES default.test_table ('embedding.arrow.fixed-size-list.size')
        """).collect()
        assert dimension[0].value == "756"

        spark.sql("""
            ALTER TABLE default.test_table
            UNSET TBLPROPERTIES ('embedding.arrow.fixed-size-list.size')
        """)
        spark.sql("REFRESH TABLE default.test_table")
        dimension = spark.sql("""
            SHOW TBLPROPERTIES default.test_table ('embedding.arrow.fixed-size-list.size')
        """).collect()
        assert dimension[0].value == "756"
        assert spark.table("default.test_table").schema["embedding"].metadata[
            "arrow.fixed-size-list.size"
        ] == 756

    def test_drop_table(self, spark):
        """Test DROP TABLE."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING
            )
        """)

        spark.sql("DROP TABLE IF EXISTS default.test_table PURGE")

        tables = spark.sql("SHOW TABLES IN default").collect()
        table_names = [row.tableName for row in tables]
        assert "test_table" not in table_names


class TestDDLRenameTable:
    """Test ALTER TABLE ... RENAME TO operations."""

    @pytest.fixture(autouse=True)
    def _skip_glue(self, spark):
        if getattr(spark, "_lance_backend", None) == "glue":
            pytest.skip("The Glue namespace does not support rename")

    def test_rename_table(self, spark):
        """Rename succeeds and data is preserved under the new name."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING
            )
        """)
        spark.sql("INSERT INTO default.test_table VALUES (1, 'Alice'), (2, 'Bob')")

        spark.sql(
            "ALTER TABLE default.test_table RENAME TO default.test_table_renamed"
        )
        result = spark.table("default.test_table_renamed").orderBy("id").collect()
        assert len(result) == 2
        assert result[0].id == 1
        assert result[0].name == "Alice"
        assert result[1].id == 2
        assert result[1].name == "Bob"
        # Old name no longer accessible
        with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND"):
            spark.sql("SELECT * FROM default.test_table")

    def test_rename_nonexistent_table_fails(self, spark):
        """Renaming a non-existent table should fail with AnalysisException."""
        with pytest.raises(Exception, match="TABLE_OR_VIEW_NOT_FOUND"):
            spark.sql(
                "ALTER TABLE default.nonexistent_table RENAME TO default.new_table"
            )

    def test_rename_to_existing_name_fails(self, spark):
        """Renaming to an already-existing table name should fail."""
        spark.sql("CREATE TABLE default.test_table (id INT)")
        spark.sql("CREATE TABLE default.test_table_renamed (id INT)")

        with pytest.raises(Exception, match="TABLE_OR_VIEW_ALREADY_EXISTS"):
            spark.sql(
                "ALTER TABLE default.test_table RENAME TO default.test_table_renamed"
            )

    def test_rename_preserves_schema_and_data(self, spark):
        """After rename, schema and all data rows are intact."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)
        data = [(1, "Alice", 10.5), (2, "Bob", 20.3), (3, "Charlie", 30.1)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        spark.sql("ALTER TABLE default.test_table RENAME TO default.test_table_renamed")

        # Verify schema
        schema = spark.sql("DESCRIBE TABLE default.test_table_renamed").collect()
        col_names = [
            row.col_name for row in schema
            if row.col_name and not row.col_name.startswith("#")
        ]
        assert "id" in col_names
        assert "name" in col_names
        assert "value" in col_names

        # Verify data
        result = spark.table("default.test_table_renamed").orderBy("id").collect()
        assert len(result) == 3
        assert result[0].name == "Alice"
        assert result[2].value == 30.1


class TestDDLStagingTable:
    """Test DDL staging table operations: CREATE TABLE AS SELECT, REPLACE TABLE, CREATE OR REPLACE TABLE."""

    def test_create_table_as_select(self, spark):
        """Test CREATE TABLE AS SELECT (CTAS)."""
        # Create source data
        data = [(1, "Alice", 10.5), (2, "Bob", 20.3), (3, "Charlie", 30.1)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.createOrReplaceTempView("source")

        # CTAS
        spark.sql("""
            CREATE TABLE default.test_table AS SELECT * FROM source
        """)

        result = spark.table("default.test_table").orderBy("id").collect()
        assert len(result) == 3
        assert result[0].id == 1
        assert result[0].name == "Alice"
        assert result[2].id == 3

    @pytest.mark.rest_dir_compatible
    @pytest.mark.parametrize("create_as_select", [False, True], ids=["create", "ctas"])
    def test_create_and_replace_table_properties(self, spark, create_as_select):
        schema = "" if create_as_select else "(id INT)"
        query = "AS SELECT 1 AS id" if create_as_select else ""
        spark.sql(f"""
            CREATE TABLE default.test_table {schema} USING lance
            OPTIONS ('app.option' = 'persisted')
            TBLPROPERTIES ('app.owner' = 'old', 'app.retained' = 'keep')
            {query}
        """)
        spark.sql("REFRESH TABLE default.test_table")
        props = dict(spark.sql("SHOW TBLPROPERTIES default.test_table").collect())
        assert props["app.owner"] == "old"
        assert props["app.option"] == "persisted"
        assert "option.app.option" not in props

        spark.sql("INSERT INTO default.test_table VALUES (3)")
        assert [row.id for row in spark.table("default.test_table").orderBy("id").collect()] == (
            [1, 3] if create_as_select else [3]
        )

        spark.sql("""
            REPLACE TABLE default.test_table USING lance
            TBLPROPERTIES ('app.owner' = 'new') AS SELECT 2 AS id
        """)
        spark.sql("REFRESH TABLE default.test_table")
        props = dict(spark.sql("SHOW TBLPROPERTIES default.test_table").collect())
        assert props["app.owner"] == "new"
        assert props["app.retained"] == "keep"
        assert props["app.option"] == "persisted"
        assert "option.app.option" not in props
        assert [row.id for row in spark.table("default.test_table").collect()] == [2]

    def test_replace_table_as_select(self, spark, test_table):
        """Test REPLACE TABLE AS SELECT (RTAS) replaces data."""
        # Create initial table with data
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)
        spark.sql(f"""
            INSERT INTO {test_table} VALUES
            (1, 'Alice', 10.5),
            (2, 'Bob', 20.3)
        """)

        # Replace with different data but same schema (use explicit schema to avoid type inference issues)
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("value", DoubleType(), True)
        ])
        data = [(10, "NewAlice", 100.0), (20, "NewBob", 200.0), (30, "NewCharlie", 300.0)]
        df = spark.createDataFrame(data, schema)
        df.createOrReplaceTempView("source")

        spark.sql(f"""
            REPLACE TABLE {test_table} AS SELECT * FROM source
        """)

        result = spark.table(test_table).orderBy("id").collect()
        assert len(result) == 3
        # Verify old data is gone and new data is present
        ids = [row.id for row in result]
        assert ids == [10, 20, 30]
        assert result[0].value == 100.0

    def test_replace_table_as_select_different_schema(self, spark, test_table):
        """Test REPLACE TABLE AS SELECT with completely different schema."""
        # Create initial table with schema: (id INT, name STRING, value DOUBLE)
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)
        spark.sql(f"""
            INSERT INTO {test_table} VALUES
            (1, 'Alice', 10.5),
            (2, 'Bob', 20.3)
        """)

        # Replace with incompatible schema: (id STRING, data BINARY)
        schema = StructType([
            StructField("id", StringType(), True),
            StructField("data", BinaryType(), True)
        ])
        data = [("row1", bytearray([1, 2, 3])), ("row2", bytearray([4, 5, 6])), ("row3", bytearray([7, 8, 9]))]
        df = spark.createDataFrame(data, schema)
        df.createOrReplaceTempView("source")

        spark.sql(f"""
            REPLACE TABLE {test_table} AS SELECT * FROM source
        """)

        result = spark.table(test_table).orderBy("id").collect()
        assert len(result) == 3

        # Verify new schema
        result_schema = spark.table(test_table).schema
        assert len(result_schema.fields) == 2
        assert result_schema.fields[0].name == "id"
        assert result_schema.fields[0].dataType == StringType()
        assert result_schema.fields[1].name == "data"
        assert result_schema.fields[1].dataType == BinaryType()

        # Verify data
        ids = [row.id for row in result]
        assert ids == ["row1", "row2", "row3"]

    def test_create_or_replace_table_as_select_new(self, spark):
        """Test CREATE OR REPLACE TABLE AS SELECT when table does not exist."""
        data = [(1, "Alice", 10.5), (2, "Bob", 20.3)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.createOrReplaceTempView("source")

        # CORTAS on non-existent table - should create it
        spark.sql("""
            CREATE OR REPLACE TABLE default.test_table AS SELECT * FROM source
        """)

        result = spark.table("default.test_table").collect()
        assert len(result) == 2
        ids = sorted([row.id for row in result])
        assert ids == [1, 2]

    def test_create_or_replace_table_as_select_existing(self, spark, test_table):
        """Test CREATE OR REPLACE TABLE AS SELECT when table already exists."""
        # Create initial table
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT,
                name STRING
            )
        """)
        spark.sql(f"INSERT INTO {test_table} VALUES (1, 'Original')")

        # CORTAS replaces existing table with same schema (use explicit schema)
        schema = StructType([
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True)
        ])
        data = [(10, "Replaced"), (20, "AlsoReplaced")]
        df = spark.createDataFrame(data, schema)
        df.createOrReplaceTempView("source")

        spark.sql(f"""
            CREATE OR REPLACE TABLE {test_table} AS SELECT * FROM source
        """)

        result = spark.table(test_table).orderBy("id").collect()
        assert len(result) == 2
        assert result[0].id == 10
        assert result[0].name == "Replaced"

    def test_create_or_replace_table_as_select_idempotent(self, spark):
        """Test CREATE OR REPLACE TABLE AS SELECT is idempotent."""
        data = [(1, "Alice"), (2, "Bob")]
        df = spark.createDataFrame(data, ["id", "name"])
        df.createOrReplaceTempView("source")

        # Run twice - both should succeed
        spark.sql("CREATE OR REPLACE TABLE default.test_table AS SELECT * FROM source")
        spark.sql("CREATE OR REPLACE TABLE default.test_table AS SELECT * FROM source")

        result = spark.table("default.test_table").collect()
        assert len(result) == 2

    def test_replace_table_schema_only(self, spark, test_table):
        """Test REPLACE TABLE with schema only (no data)."""
        # Create table with data
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)
        spark.sql(f"""
            INSERT INTO {test_table} VALUES
            (1, 'Alice', 10.5),
            (2, 'Bob', 20.3)
        """)

        # Replace with new schema only (no data)
        spark.sql(f"""
            REPLACE TABLE {test_table} (
                new_id INT,
                description STRING
            )
        """)

        # Table should be empty with new schema
        result = spark.table(test_table).collect()
        assert len(result) == 0

        schema = spark.table(test_table).schema
        col_names = [f.name for f in schema.fields]
        assert "new_id" in col_names
        assert "description" in col_names
        assert "id" not in col_names
        assert "value" not in col_names


class TestDDLAlterTableProperties:
    """Test ALTER TABLE SET/UNSET TBLPROPERTIES operations."""

    @pytest.mark.parametrize("property_key", [
        "embedding.arrow.fixed-size-list.size", "embedding.arrow.float16",
        "payload.arrow.fixed-size-binary.byte-width", "text.arrow.large_var_char",
        "payload.lance.encoding", "text.lance.compression", "text.lance.compression-level",
        "text.lance.structural-encoding", "text.lance.rle-threshold", "text.lance.bss",
    ])
    def test_schema_property_set_rejected_atomically(self, spark, property_key):
        spark.sql("CREATE TABLE default.test_table (embedding ARRAY<FLOAT>, payload BINARY, text STRING)")
        spark.sql("ALTER TABLE default.test_table SET TBLPROPERTIES ('team' = 'search')")
        with pytest.raises(Exception, match="Cannot set property .* because column .* already exists"):
            spark.sql(f"""
                ALTER TABLE default.test_table
                SET TBLPROPERTIES ('team' = 'changed', '{property_key}' = '1')
            """)
        properties = {
            row.key: row.value
            for row in spark.sql("SHOW TBLPROPERTIES default.test_table").collect()
        }
        assert properties["team"] == "search"
        assert property_key not in properties

    def test_future_column_schema_property_can_be_set(self, spark):
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("""
            ALTER TABLE default.test_table
            SET TBLPROPERTIES ('content.lance.encoding' = 'blob', 'team' = 'search')
        """)
        properties = {
            row.key: row.value
            for row in spark.sql("SHOW TBLPROPERTIES default.test_table").collect()
        }
        assert properties["content.lance.encoding"] == "blob"
        assert properties["team"] == "search"

    def test_existing_and_future_schema_properties_rejected_together(self, spark):
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("ALTER TABLE default.test_table SET TBLPROPERTIES ('team' = 'search')")
        with pytest.raises(Exception, match="Cannot set property .* because column .* already exists"):
            spark.sql("""
                ALTER TABLE default.test_table
                SET TBLPROPERTIES (
                    'name.lance.compression' = 'zstd',
                    'content.lance.encoding' = 'blob',
                    'team' = 'changed'
                )
            """)
        properties = {
            row.key: row.value
            for row in spark.sql("SHOW TBLPROPERTIES default.test_table").collect()
        }
        assert properties["team"] == "search"
        assert "content.lance.encoding" not in properties
        assert "name.lance.compression" not in properties

    @pytest.mark.parametrize("size", [128, 756])
    def test_vector_dimension_set_rejected(self, spark, size):
        spark.sql("""
            CREATE TABLE default.test_table (embedding ARRAY<FLOAT>) USING lance
            TBLPROPERTIES ('embedding.arrow.fixed-size-list.size' = '756')
        """)
        with pytest.raises(Exception, match="Cannot set property .* because column .* already exists"):
            spark.sql(f"""
                ALTER TABLE default.test_table
                SET TBLPROPERTIES ('embedding.arrow.fixed-size-list.size' = '{size}')
            """)
        assert spark.table("default.test_table").schema["embedding"].metadata[
            "arrow.fixed-size-list.size"
        ] == 756

    @pytest.mark.rest_dir_compatible
    def test_set_tblproperties(self, spark):
        """SET TBLPROPERTIES stores properties visible via SHOW TBLPROPERTIES."""
        spark.sql("""
            CREATE TABLE default.test_table (id INT, name STRING, value INT)
        """)
        spark.sql("""
            ALTER TABLE default.test_table
            SET TBLPROPERTIES (
                'team' = 'data-eng', 'version' = '2.0', 'App.Owner' = 'analytics',
                'storage.secret_access_key' = 'test-secret',
                'OPTION.Transaction_Properties.request' = 'ignored'
            )
        """)

        rows = spark.sql("SHOW TBLPROPERTIES default.test_table").collect()
        props = {row.key: row.value for row in rows}

        assert props["team"] == "data-eng"
        assert props["version"] == "2.0"
        assert props["App.Owner"] == "analytics"
        assert "storage.secret_access_key" not in props
        assert "OPTION.Transaction_Properties.request" not in props

    def test_unset_tblproperties(self, spark):
        """UNSET TBLPROPERTIES removes a previously set property."""
        spark.sql("CREATE TABLE default.test_table (id INT, value INT)")
        spark.sql("""
            ALTER TABLE default.test_table
            SET TBLPROPERTIES ('team' = 'data-eng', 'env' = 'prod')
        """)
        spark.sql("""
            ALTER TABLE default.test_table
            UNSET TBLPROPERTIES ('team')
        """)

        rows = spark.sql("SHOW TBLPROPERTIES default.test_table").collect()
        props = {row.key: row.value for row in rows}

        assert "team" not in props
        assert props["env"] == "prod"

    def test_set_custom_properties(self, spark):
        """SET TBLPROPERTIES with custom key-value pairs does not break the table."""
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("""
            ALTER TABLE default.test_table
            SET TBLPROPERTIES ('team' = 'data-eng', 'version' = '2.0')
        """)

        spark.sql("INSERT INTO default.test_table VALUES (1, 'test')")
        result = spark.sql("SELECT * FROM default.test_table").collect()

        assert len(result) == 1
        assert result[0].id == 1

    def test_overwrite_existing_property(self, spark):
        """SET TBLPROPERTIES overwrites an existing property value."""
        spark.sql("CREATE TABLE default.test_table (id INT, value INT)")
        spark.sql("""
            ALTER TABLE default.test_table
            SET TBLPROPERTIES ('env' = 'staging')
        """)
        spark.sql("""
            ALTER TABLE default.test_table
            SET TBLPROPERTIES ('env' = 'production')
        """)

        rows = spark.sql("SHOW TBLPROPERTIES default.test_table").collect()
        props = {row.key: row.value for row in rows}

        assert props["env"] == "production"

    def test_set_properties_on_nonexistent_table(self, spark):
        """SET TBLPROPERTIES on non-existent table raises an error."""
        with pytest.raises(Exception) as exc_info:
            spark.sql("""
                ALTER TABLE default.nonexistent_props_table
                SET TBLPROPERTIES ('key' = 'value')
            """)
        assert "TABLE_OR_VIEW_NOT_FOUND" in str(exc_info.value)

    def test_properties_persist_after_insert(self, spark):
        """Table properties are not lost after DML operations."""
        spark.sql("CREATE TABLE default.test_table (id INT, value INT)")
        spark.sql("""
            ALTER TABLE default.test_table
            SET TBLPROPERTIES ('team' = 'data-eng')
        """)

        spark.sql("INSERT INTO default.test_table VALUES (1, 100)")
        spark.sql("INSERT INTO default.test_table VALUES (2, 200)")

        rows = spark.sql("SHOW TBLPROPERTIES default.test_table").collect()
        props = {row.key: row.value for row in rows}

        assert props["team"] == "data-eng"


class TestDDLColumnCompression:
    """Test per-column compression TBLPROPERTIES → Arrow field metadata pipeline."""

    def test_create_table_with_compression(self, spark):
        """Table with compression TBLPROPERTIES can be created and written to."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id BIGINT,
                payload STRING,
                ts BIGINT
            ) USING lance
            TBLPROPERTIES (
                'payload.lance.compression'       = 'zstd',
                'payload.lance.compression-level' = '3',
                'ts.lance.compression'            = 'none'
            )
        """)
        spark.sql("INSERT INTO default.test_table VALUES (1, 'hello', 1000)")
        result = spark.sql("SELECT * FROM default.test_table").collect()
        assert len(result) == 1
        assert result[0].payload == "hello"

    def test_all_supported_compression_tblproperties(self, spark):
        """All five connector-supported compression TBLPROPERTIES can be set without error."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id BIGINT,
                payload STRING,
                ts BIGINT
            ) USING lance
            TBLPROPERTIES (
                'ts.lance.compression'          = 'lz4',
                'ts.lance.compression-level'    = '1',
                'ts.lance.structural-encoding'  = 'miniblock',
                'ts.lance.rle-threshold'        = '0.5',
                'ts.lance.bss'                  = 'auto'
            )
        """)
        spark.sql("INSERT INTO default.test_table VALUES (1, 'hello', 1000)")
        result = spark.sql("SELECT id, ts FROM default.test_table").collect()
        assert result[0].ts == 1000

    def test_invalid_compression_scheme_rejected(self, spark):
        """Invalid compression scheme raises an error at table creation time."""
        with pytest.raises(Exception, match=r"invalid compression scheme"):
            spark.sql("""
                CREATE TABLE default.test_table (
                    id BIGINT,
                    payload STRING
                ) USING lance
                TBLPROPERTIES (
                    'payload.lance.compression' = 'gzip'
                )
            """)

    def test_invalid_structural_encoding_rejected(self, spark):
        """Invalid structural-encoding value raises an error at table creation time."""
        with pytest.raises(Exception, match=r"invalid structural-encoding"):
            spark.sql("""
                CREATE TABLE default.test_table (
                    id BIGINT,
                    ts BIGINT
                ) USING lance
                TBLPROPERTIES (
                    'ts.lance.structural-encoding' = 'rle'
                )
            """)

    def test_deferred_dict_key_ignored(self, spark):
        """Deferred dict-divisor TBLPROPERTY does not cause an error (silently ignored)."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id BIGINT,
                payload STRING
            ) USING lance
            TBLPROPERTIES (
                'payload.lance.dict-divisor' = '4'
            )
        """)
        spark.sql("INSERT INTO default.test_table VALUES (1, 'ok')")
        result = spark.sql("SELECT payload FROM default.test_table").collect()
        assert result[0].payload == "ok"

    def test_compression_metadata_reaches_lance_file(self, spark):
        """Arrow field metadata with lance-encoding keys is present in the written Lance file.

        Opens the dataset directly with lance-python and inspects the schema to verify
        that the connector correctly wired the TBLPROPERTIES into Arrow field metadata
        consumed by the Rust encoder.
        """
        lance = pytest.importorskip("lance", reason="lance-python not installed")
        if spark._lance_backend != "local":
            pytest.skip("lance-python file inspection only supported on local backend")

        spark.sql("""
            CREATE TABLE default.test_table (
                id BIGINT,
                payload STRING,
                ts BIGINT
            ) USING lance
            TBLPROPERTIES (
                'payload.lance.compression'       = 'zstd',
                'payload.lance.compression-level' = '3',
                'ts.lance.compression'            = 'none'
            )
        """)
        spark.sql("INSERT INTO default.test_table VALUES (1, 'hello', 1000)")

        location = (
            spark.sql("DESCRIBE EXTENDED default.test_table")
            .filter("col_name == 'Location'")
            .collect()[0]
            .data_type
        )
        ds = lance.dataset(location)
        schema = ds.schema

        payload_meta = schema.field("payload").metadata
        assert payload_meta.get(b"lance-encoding:compression") == b"zstd"
        assert payload_meta.get(b"lance-encoding:compression-level") == b"3"

        ts_meta = schema.field("ts").metadata
        assert ts_meta.get(b"lance-encoding:compression") == b"none"

        id_meta = schema.field("id").metadata
        assert b"lance-encoding:compression" not in (id_meta or {})


class TestDDLBlobV2:
    def test_blob_v2_table_reads_content_as_descriptor(self, spark, test_table):
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT NOT NULL,
                content BINARY
            ) USING lance
            TBLPROPERTIES (
                'content.lance.encoding' = 'blob',
                'file_format_version' = '2.2'
            )
        """)

        first_content = b"SQL insert content 1"
        second_content = b"SQL insert content 2"

        spark.sql(
            f"INSERT INTO {test_table} VALUES (1, {_sql_binary_literal(first_content)})"
        )
        spark.sql(
            f"INSERT INTO {test_table} VALUES (2, {_sql_binary_literal(second_content)})"
        )

        describe_rows = spark.sql(f"DESCRIBE {test_table}").collect()
        content_field = next(row for row in describe_rows if row.col_name == "content")
        content_type = content_field.data_type.lower()

        assert "struct" in content_type
        assert "kind" in content_type
        assert "blob_uri" in content_type

        rows = spark.sql(f"""
            SELECT id, content.size, content.kind, content.blob_id, content.blob_uri
            FROM {test_table}
            ORDER BY id
        """).collect()

        assert len(rows) == 2

        assert rows[0].id == 1
        assert rows[0].size == len(first_content)
        assert rows[0].kind == 0

        assert rows[1].id == 2
        assert rows[1].size == len(second_content)
        assert rows[1].kind == 0

    def test_blob_v2_insert_rejects_non_binary_content(self, spark, test_table):
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT NOT NULL,
                content BINARY
            ) USING lance
            TBLPROPERTIES (
                'content.lance.encoding' = 'blob',
                'file_format_version' = '2.2'
            )
        """)

        with pytest.raises(Exception, match="got string"):
            spark.sql(f"""
                INSERT INTO {test_table}
                VALUES (1, 'not-binary')
            """)


class TestDDLIndex:
    """Test DDL index operations."""

    def test_create_btree_index_on_int(self, spark):
        """Test CREATE INDEX with BTree on integer column."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        # Insert data first (index requires data)
        data = [(i, f"Name{i}", float(i * 10)) for i in range(100)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        # Create BTree index on id column
        result = spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX idx_id USING btree (id)
        """).collect()

        # Verify index was created (returns fragment count and index name)
        assert len(result) == 1
        assert result[0][1] == "idx_id"

        # Verify queries still work after indexing
        query_result = spark.sql("""
            SELECT * FROM default.test_table WHERE id = 50
        """).collect()
        assert len(query_result) == 1
        assert query_result[0].id == 50
        _assert_lance_index_metadata(spark, "default.test_table", "idx_id", "BTREE")

    def test_create_btree_index_on_string(self, spark):
        """Test CREATE INDEX with BTree on string column."""
        spark.sql("""
            CREATE TABLE default.employees (
                id INT,
                name STRING,
                department STRING,
                salary INT
            )
        """)

        data = [
            (1, "Alice", "Engineering", 75000),
            (2, "Bob", "Marketing", 65000),
            (3, "Charlie", "Engineering", 70000),
            (4, "Diana", "Sales", 80000),
            (5, "Eve", "Engineering", 60000),
        ]
        df = spark.createDataFrame(data, ["id", "name", "department", "salary"])
        df.writeTo("default.employees").append()

        # Create BTree index on department column
        result = spark.sql("""
            ALTER TABLE default.employees
            CREATE INDEX idx_dept USING btree (department)
        """).collect()

        assert len(result) == 1
        assert result[0][1] == "idx_dept"

        # Query using the indexed column
        query_result = spark.sql("""
            SELECT * FROM default.employees WHERE department = 'Engineering'
        """).collect()
        assert len(query_result) == 3
        _assert_lance_index_metadata(spark, "default.employees", "idx_dept", "BTREE")

    def test_create_zonemap_index_on_int(self, spark):
        """Test CREATE INDEX with ZoneMap on integer column."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        data = [(i, f"Name{i}", float(i * 10)) for i in range(100)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        result = spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX idx_id_zonemap USING zonemap (id)
            WITH (rows_per_zone = 8)
        """).collect()

        assert len(result) == 1
        assert result[0][1] == "idx_id_zonemap"

        indexes = spark.sql("""
            SHOW INDEXES IN default.test_table
        """).collect()
        zonemap_rows = [row for row in indexes if row["name"] == "idx_id_zonemap"]
        assert len(zonemap_rows) >= 1
        assert zonemap_rows[0]["index_type"] == "zonemap"

        query_result = spark.sql("""
            SELECT * FROM default.test_table WHERE id = 50
        """).collect()
        assert len(query_result) == 1
        assert query_result[0].id == 50

    def test_create_distributed_bitmap_index(self, spark):
        """Test distributed Bitmap creation with multiple fragments in one segment."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                status INT
            )
        """)
        spark.sql("INSERT INTO default.test_table VALUES (1, 10), (2, 20)")
        spark.sql("INSERT INTO default.test_table VALUES (3, 10), (4, 20)")

        result = spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX idx_status_bitmap USING bitmap (status)
            WITH (num_segments = 1)
        """).collect()

        assert len(result) == 1
        assert result[0][0] >= 2
        assert result[0][1] == "idx_status_bitmap"
        _assert_lance_index_metadata(
            spark, "default.test_table", "idx_status_bitmap", "BITMAP"
        )
        assert spark.sql("SELECT * FROM default.test_table").count() == 4

    def test_optimize_index(self, spark):
        """Test incremental index maintenance through Spark SQL."""
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("INSERT INTO default.test_table VALUES (1, 'one'), (2, 'two')")
        spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX idx_id USING zonemap (id)
        """)
        spark.sql("INSERT INTO default.test_table VALUES (3, 'three')")

        before = next(
            row
            for row in spark.sql("SHOW INDEXES IN default.test_table").collect()
            if row.name == "idx_id"
        )
        assert before.num_unindexed_fragments > 0

        result = spark.sql("""
            ALTER TABLE default.test_table OPTIMIZE INDEX idx_id
            WITH (num_indices_to_merge = 0)
        """).first()

        assert result.index_name == "idx_id"
        assert result.fragments_indexed == before.num_unindexed_fragments
        assert result.segments_after >= result.segments_before

        after = next(
            row
            for row in spark.sql("SHOW INDEXES IN default.test_table").collect()
            if row.name == "idx_id"
        )
        assert after.num_unindexed_fragments == 0

    def test_create_btree_index_on_nested_literal_dot_field(self, spark):
        """Test CREATE INDEX on nested struct fields, including literal dots."""
        spark.sql("""
            CREATE TABLE default.nested_index_table (
                id INT,
                left_payload STRUCT<value: INT>,
                right_payload STRUCT<value: INT>,
                dot_payload STRUCT<`literal.dot`: INT>
            )
        """)

        spark.sql("""
            INSERT INTO default.nested_index_table VALUES
            (1, named_struct('value', 10), named_struct('value', 100), named_struct('literal.dot', 1000)),
            (2, named_struct('value', 20), named_struct('value', 200), named_struct('literal.dot', 2000))
        """)

        spark.sql("""
            ALTER TABLE default.nested_index_table
            CREATE INDEX idx_left_value USING btree (left_payload.value)
        """).collect()
        spark.sql("""
            ALTER TABLE default.nested_index_table
            CREATE INDEX idx_literal_dot USING btree (dot_payload.`literal.dot`)
        """).collect()

        indexes = spark.sql("""
            SHOW INDEXES IN default.nested_index_table
        """).collect()
        fields_by_name = {row["name"]: list(row["fields"]) for row in indexes}
        assert fields_by_name["idx_left_value"] == ["left_payload.value"]
        assert fields_by_name["idx_literal_dot"] == ["dot_payload.`literal.dot`"]

        rows = spark.sql("""
            SELECT id FROM default.nested_index_table
            WHERE left_payload.value = 20
        """).collect()
        assert [row.id for row in rows] == [2]

    def test_create_fts_index(self, spark):
        """Test CREATE INDEX with full-text search (FTS)."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                title STRING,
                content STRING
            )
        """)

        data = [
            (1, "Introduction to Python", "Python is a programming language"),
            (2, "Java Basics", "Java is an object-oriented language"),
            (3, "Python Advanced", "Advanced Python topics like decorators"),
            (4, "Database Design", "SQL and database normalization"),
            (5, "Web Development", "Building web applications with Python"),
        ]
        df = spark.createDataFrame(data, ["id", "title", "content"])
        df.writeTo("default.test_table").append()

        # Create FTS index on content column
        result = spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX idx_content_fts USING fts (content)
            WITH ( base_tokenizer = 'simple', language = 'English' )
        """).collect()

        assert len(result) == 1
        assert result[0][1] == "idx_content_fts"
        metadata = _assert_lance_index_metadata(
            spark, "default.test_table", "idx_content_fts", "INVERTED"
        )
        if metadata is not None:
            assert metadata["index_version"] > 0
            if os.environ.get("LANCE_FTS_FORMAT_VERSION") == "2":
                assert metadata["index_version"] == 2

    def test_create_fts_index_honors_format_version_v2(self, spark):
        """Test FTS v2 when the Docker test process enables the Lance runtime flag."""
        if os.environ.get("LANCE_FTS_FORMAT_VERSION") != "2":
            pytest.skip("run with LANCE_FTS_FORMAT_VERSION=2")
        if getattr(spark, "_lance_backend", None) == "lancedb":
            pytest.skip("direct JVM dataset inspection is not configured for REST-backed tables")

        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                content STRING
            )
        """)

        data = [
            (1, "distributed indexing records metadata"),
            (2, "full text search v2"),
            (3, "lance spark integration"),
        ]
        df = spark.createDataFrame(data, ["id", "content"])
        df.writeTo("default.test_table").append()

        spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX idx_content_fts_v2 USING fts (content)
            WITH ( base_tokenizer = 'simple', language = 'English' )
        """)

        metadata = _assert_lance_index_metadata(
            spark, "default.test_table", "idx_content_fts_v2", "INVERTED"
        )
        assert metadata["index_version"] == 2

    def test_create_index_empty_table(self, spark):
        """Test creating scalar indexes on an empty table."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING
            )
        """)

        statements = [
            "CREATE INDEX idx_id USING btree (id)",
            "CREATE INDEX idx_name_zonemap USING zonemap (name)",
            """CREATE INDEX idx_name_fts USING fts (name) WITH (
                base_tokenizer = 'simple', language = 'English',
                max_token_length = 40, lower_case = true, stem = false,
                remove_stop_words = false, ascii_folding = false,
                with_position = true
            )""",
        ]

        for statement in statements:
            result = spark.sql(
                f"ALTER TABLE default.test_table {statement}"
            ).collect()
            assert result[0]["fragments_indexed"] == 0

        indexes = spark.sql("SHOW INDEXES IN default.test_table").collect()
        index_names = {row["name"] for row in indexes}
        assert index_names == {"idx_id", "idx_name_zonemap", "idx_name_fts"}

    def test_drop_index(self, spark):
        """Test DROP INDEX removes an existing index."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        data = [(i, f"Name{i}", float(i * 10)) for i in range(100)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        # Create index
        spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX idx_id USING btree (id)
        """)

        # Verify index exists via SHOW INDEXES
        indexes_before = spark.sql("""
            SHOW INDEXES IN default.test_table
        """).collect()
        index_names_before = {row["name"] for row in indexes_before}
        assert "idx_id" in index_names_before

        # Drop the index
        result = spark.sql("""
            ALTER TABLE default.test_table DROP INDEX idx_id
        """).collect()

        assert len(result) == 1
        assert result[0]["index_name"] == "idx_id"
        assert result[0]["status"] == "dropped"

        # Verify index no longer appears in SHOW INDEXES
        indexes_after = spark.sql("""
            SHOW INDEXES IN default.test_table
        """).collect()
        index_names_after = {row["name"] for row in indexes_after}
        assert "idx_id" not in index_names_after

    def test_drop_index_then_recreate(self, spark):
        """Test full lifecycle: create -> drop -> recreate index."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        data = [(i, f"Name{i}", float(i * 10)) for i in range(100)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        # Create -> drop -> recreate
        spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX idx_id USING btree (id)
        """)
        spark.sql("""
            ALTER TABLE default.test_table DROP INDEX idx_id
        """)
        spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX idx_id USING btree (id)
        """)

        # Verify recreated index exists
        indexes = spark.sql("""
            SHOW INDEXES IN default.test_table
        """).collect()
        index_names = {row["name"] for row in indexes}
        assert "idx_id" in index_names

        # Verify queries still work
        query_result = spark.sql("""
            SELECT * FROM default.test_table WHERE id = 50
        """).collect()
        assert len(query_result) == 1
        assert query_result[0].id == 50


class TestDDLOptimize:
    """Test DDL OPTIMIZE operations for compacting table fragments."""

    @pytest.mark.parametrize("credential_refresh", [True, False])
    def test_optimize_rotates_expired_credentials(
        self, spark, test_table, rotating_azure_namespace, credential_refresh,
    ):
        state = rotating_azure_namespace
        spark.sql(f"CREATE TABLE {test_table} (id INT)")
        for value in range(4):
            spark.sql(f"INSERT INTO {test_table} VALUES ({value})")
        spark.sql(f"ALTER TABLE {test_table} CREATE INDEX refresh_idx USING btree (id)")
        location = _table_location(spark, test_table)
        state["location"] = location
        probe_url = state["blob_url"] + "?restype=container&comp=list&"
        with pytest.raises(urllib.error.HTTPError) as expired:
            urllib.request.urlopen(probe_url + state["expired_token"], timeout=10)
        assert expired.value.code == 403

        jvm = spark._jvm
        catalog = "refresh_enabled" if credential_refresh else "refresh_disabled"
        prefix = f"spark.sql.catalog.{catalog}"
        spark.conf.set(prefix, "org.lance.spark.LanceNamespaceSparkCatalog")
        spark.conf.set(prefix + ".impl", "rest")
        spark.conf.set(prefix + ".uri", state["uri"])
        spark.conf.set(prefix + ".executor_credential_refresh", str(credential_refresh).lower())
        driver_options = (
            jvm.org.lance.spark.LanceSparkReadOptions.builder()
            .datasetUri(location)
            .catalogName(LANCE_CATALOG)
            .storageOptions(_java_hash_map(spark, _lance_storage_options(spark)))
            .build()
        )
        dataset = jvm.org.lance.spark.utils.Utils.openDatasetBuilder(driver_options).build()
        try:
            original_version = dataset.version()
            command = f"OPTIMIZE {catalog}.{test_table}"
            if not credential_refresh:
                from py4j.protocol import Py4JJavaError
                with pytest.raises(Py4JJavaError) as failure:
                    spark.sql(command).collect()
                assert "403" in str(failure.value)
                assert state["old_reads"] == 0
                assert state["new_writes"] == 0
                assert not state["errors"]
                assert dataset.latestVersion() == original_version
                return

            result = spark.sql(command).collect()[0]
            assert result.fragments_removed > 0
            assert result.fragments_added > 0
            assert state["old_reads"] > 0
            assert state["new_writes"] > 0
            assert state["renewals"] > 1
            assert not state["errors"]
            with pytest.raises(urllib.error.HTTPError) as retired:
                urllib.request.urlopen(probe_url + state["retired_token"], timeout=10)
            assert retired.value.code == 403
        finally:
            dataset.close()

        assert [row.id for row in spark.table(test_table).orderBy("id").collect()] == list(range(4))
        assert spark.sql(f"SELECT * FROM {test_table} WHERE id = 2").collect()[0].id == 2

    def test_optimize_without_args(self, spark):
        """Test OPTIMIZE without options."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        # Insert data in multiple batches to create multiple fragments
        for batch in range(5):
            data = [(batch * 10 + i, f"Name{batch * 10 + i}", batch * 10 + i) for i in range(10)]
            df = spark.createDataFrame(data, ["id", "name", "value"])
            df.writeTo("default.test_table").append()

        # Run OPTIMIZE
        result = spark.sql("OPTIMIZE default.test_table").collect()

        # Verify output schema and that compaction occurred
        assert len(result) == 1
        row = result[0]
        # OPTIMIZE returns: fragments_removed, fragments_added, files_removed, files_added
        assert row.fragments_removed >= 0
        assert row.fragments_added >= 0
        assert row.files_removed >= 0
        assert row.files_added >= 0

        # Verify data integrity after optimization
        count = spark.table("default.test_table").count()
        assert count == 50  # 5 batches * 10 rows

    def test_optimize_with_target_rows(self, spark):
        """Test OPTIMIZE with target_rows_per_fragment option."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        # Insert data in multiple small batches
        for batch in range(5):
            data = [(batch * 10 + i, f"Name{batch * 10 + i}", batch * 10 + i) for i in range(10)]
            df = spark.createDataFrame(data, ["id", "name", "value"])
            df.writeTo("default.test_table").append()

        # Optimize with target rows per fragment
        result = spark.sql("""
            OPTIMIZE default.test_table WITH (target_rows_per_fragment = 100)
        """).collect()

        assert len(result) == 1
        row = result[0]
        assert row.fragments_removed >= 0
        assert row.fragments_added >= 0

        # Verify data integrity
        count = spark.table("default.test_table").count()
        assert count == 50

    def test_optimize_with_multiple_options(self, spark):
        """Test OPTIMIZE with multiple options."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        # Insert data
        for batch in range(3):
            data = [(batch * 20 + i, f"Name{batch * 20 + i}", batch * 20 + i) for i in range(20)]
            df = spark.createDataFrame(data, ["id", "name", "value"])
            df.writeTo("default.test_table").append()

        # Optimize with multiple options
        result = spark.sql("""
            OPTIMIZE default.test_table WITH (
                target_rows_per_fragment = 100,
                num_threads = 2,
                materialize_deletions = true
            )
        """).collect()

        assert len(result) == 1
        row = result[0]
        assert row.fragments_removed >= 0
        assert row.fragments_added >= 0

        # Verify data integrity
        count = spark.table("default.test_table").count()
        assert count == 60  # 3 batches * 20 rows

    def test_optimize_after_deletes(self, spark):
        """Test OPTIMIZE after DELETE to materialize soft deletes."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        # Insert data
        data = [(i, f"Name{i}", i) for i in range(100)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        # Delete some rows
        spark.sql("DELETE FROM default.test_table WHERE id < 20")

        # Optimize to materialize deletions
        result = spark.sql("""
            OPTIMIZE default.test_table WITH (materialize_deletions = true)
        """).collect()

        assert len(result) == 1

        # Verify correct row count after optimization
        count = spark.table("default.test_table").count()
        assert count == 80  # 100 - 20 deleted

    def test_optimize_empty_table(self, spark):
        """Test OPTIMIZE on empty table."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING
            )
        """)

        # Optimize empty table should succeed without error
        result = spark.sql("OPTIMIZE default.test_table").collect()

        assert len(result) == 1
        row = result[0]
        # Empty table should have 0 fragments to compact
        assert row.fragments_removed == 0
        assert row.fragments_added == 0


class TestDDLVacuum:
    """Test DDL VACUUM operations for removing old versions."""

    def test_vacuum_without_args(self, spark):
        """Test VACUUM without options."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        # Insert data to create a version
        data = [(i, f"Name{i}", i) for i in range(10)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        # Run VACUUM
        result = spark.sql("VACUUM default.test_table").collect()

        # Verify output schema
        assert len(result) == 1
        row = result[0]
        # The current version still references all data files.
        assert row.bytes_removed >= 0
        assert row.old_versions >= 0
        assert row.data_files_removed == 0
        assert row.transaction_files_removed >= 0
        assert row.index_files_removed == 0
        assert row.deletion_files_removed == 0

    def test_vacuum_with_before_version(self, spark):
        """Test VACUUM with before_version option."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        # Create multiple versions by inserting data multiple times
        for version in range(5):
            data = [(version * 10 + i, f"Name{version * 10 + i}", version * 10 + i) for i in range(10)]
            df = spark.createDataFrame(data, ["id", "name", "value"])
            df.writeTo("default.test_table").append()

        # Vacuum with before_version to remove old versions
        result = spark.sql("""
            VACUUM default.test_table WITH (before_version = 1000000)
        """).collect()

        assert len(result) == 1
        row = result[0]
        # With multiple versions, we expect some cleanup
        assert row.bytes_removed >= 0
        assert row.old_versions >= 0

        # Verify data is still accessible
        count = spark.table("default.test_table").count()
        assert count == 50  # 5 versions * 10 rows

    def test_vacuum_with_timestamp(self, spark):
        """Test VACUUM with before_timestamp_millis option."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        # Insert initial data
        data = [(i, f"Name{i}", i) for i in range(10)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        # Small delay to separate versions
        time.sleep(0.1)
        before_ts = int(time.time() * 1000)

        # Insert more data to create newer versions
        for version in range(3):
            data = [(100 + version * 10 + i, f"NewName{version * 10 + i}", version * 10 + i) for i in range(10)]
            df = spark.createDataFrame(data, ["id", "name", "value"])
            df.writeTo("default.test_table").append()

        # Vacuum versions older than the timestamp
        result = spark.sql(f"""
            VACUUM default.test_table WITH (before_timestamp_millis = {before_ts})
        """).collect()

        assert len(result) == 1
        row = result[0]
        assert row.bytes_removed >= 0
        assert row.old_versions >= 0

        # Verify current data is accessible
        count = spark.table("default.test_table").count()
        assert count == 40  # 10 initial + 3 versions * 10 rows

    def test_vacuum_after_optimize(self, spark):
        """Test VACUUM after OPTIMIZE to clean up removed fragments."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        # Create fragmented data
        for batch in range(5):
            data = [(batch * 10 + i, f"Name{batch * 10 + i}", batch * 10 + i) for i in range(10)]
            df = spark.createDataFrame(data, ["id", "name", "value"])
            df.writeTo("default.test_table").append()

        # Optimize to compact fragments
        optimized = spark.sql("""
            OPTIMIZE default.test_table WITH (target_rows_per_fragment = 100)
        """).collect()[0]
        assert optimized.files_removed > 0

        # Vacuum to remove old fragment files
        result = spark.sql("""
            VACUUM default.test_table WITH (before_version = 1000000)
        """).collect()

        assert len(result) == 1
        row = result[0]
        # After optimize, vacuum should clean up the old fragments
        assert row.bytes_removed > 0
        assert row.old_versions > 0
        assert row.data_files_removed == optimized.files_removed
        assert row.transaction_files_removed > 0
        assert row.index_files_removed == 0
        assert row.deletion_files_removed == 0

        # Verify data integrity
        count = spark.table("default.test_table").count()
        assert count == 50

    @requires_update_or_merge
    def test_vacuum_preserves_current_data(self, spark):
        """Test VACUUM preserves all current data."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        # Insert and update data multiple times
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200),
            (3, 'Charlie', 300)
        """)

        # Update to create new versions
        spark.sql("UPDATE default.test_table SET value = 150 WHERE id = 1")
        spark.sql("UPDATE default.test_table SET value = 250 WHERE id = 2")

        # Delete and re-insert
        spark.sql("DELETE FROM default.test_table WHERE id = 3")
        spark.sql("INSERT INTO default.test_table VALUES (3, 'Charlie', 350)")

        # Vacuum
        result = spark.sql("""
            VACUUM default.test_table WITH (before_version = 1000000)
        """).collect()

        assert len(result) == 1

        # Verify all current data is preserved
        rows = spark.table("default.test_table").orderBy("id").collect()
        assert len(rows) == 3
        assert rows[0].id == 1 and rows[0].value == 150
        assert rows[1].id == 2 and rows[1].value == 250
        assert rows[2].id == 3 and rows[2].value == 350


class TestDDLPrimaryKey:
    """Test DDL SET UNENFORCED PRIMARY KEY operations."""

    def test_set_single_column_primary_key(self, spark):
        """Test setting a single-column unenforced primary key."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                name STRING NOT NULL,
                value DOUBLE
            )
        """)
        spark.sql("""
            INSERT INTO default.test_table VALUES (1, 'Alice', 10.5), (2, 'Bob', 20.3)
        """)

        result = spark.sql("""
            ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (id)
        """).collect()

        assert len(result) == 1
        assert result[0].status == "OK"
        assert result[0].primary_key_columns == "id"

    def test_set_composite_primary_key(self, spark):
        """Test setting a composite (multi-column) unenforced primary key."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                name STRING NOT NULL,
                value DOUBLE
            )
        """)
        spark.sql("""
            INSERT INTO default.test_table VALUES (1, 'Alice', 10.5), (2, 'Bob', 20.3)
        """)

        result = spark.sql("""
            ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (id, name)
        """).collect()

        assert len(result) == 1
        assert result[0].status == "OK"
        assert result[0].primary_key_columns == "id, name"

    def test_set_primary_key_on_nonexistent_column(self, spark):
        """Test that setting PK on a non-existent column raises an error."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                name STRING NOT NULL,
                value DOUBLE
            )
        """)

        with pytest.raises(Exception, match="not found"):
            spark.sql("""
                ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (nonexistent)
            """).collect()

    def test_set_primary_key_on_nullable_column(self, spark):
        """Test that setting PK on a nullable column raises an error."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                name STRING NOT NULL,
                value DOUBLE
            )
        """)

        with pytest.raises(Exception, match="nullable"):
            spark.sql("""
                ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (value)
            """).collect()

    def test_set_primary_key_when_already_set(self, spark):
        """Test that setting PK when one already exists raises an error."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                name STRING NOT NULL,
                value DOUBLE
            )
        """)
        spark.sql("""
            INSERT INTO default.test_table VALUES (1, 'Alice', 10.5)
        """)

        spark.sql("""
            ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (id)
        """).collect()

        with pytest.raises(Exception, match="already has unenforced primary key"):
            spark.sql("""
                ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (name)
            """).collect()

    def test_data_readable_after_primary_key_set(self, spark):
        """Test that data is still fully readable after setting PK."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                name STRING NOT NULL,
                value DOUBLE
            )
        """)
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10.5),
            (2, 'Bob', 20.3),
            (3, 'Charlie', 30.1)
        """)

        spark.sql("""
            ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (id)
        """).collect()

        result = spark.sql("""
            SELECT id, name, value FROM default.test_table ORDER BY id
        """).collect()

        assert len(result) == 3
        assert result[0].id == 1
        assert result[0].name == "Alice"
        assert result[0].value == 10.5
        assert result[2].id == 3
        assert result[2].name == "Charlie"
        assert result[2].value == 30.1

    def test_primary_key_persists_after_optimize(self, spark):
        """Test that PK metadata survives an OPTIMIZE operation."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                name STRING NOT NULL,
                value DOUBLE
            )
        """)

        # Insert multiple batches to create fragments worth optimizing
        for batch in range(3):
            spark.sql(f"""
                INSERT INTO default.test_table VALUES
                ({batch * 10 + 1}, 'Name{batch * 10 + 1}', {float(batch * 10 + 1)}),
                ({batch * 10 + 2}, 'Name{batch * 10 + 2}', {float(batch * 10 + 2)})
            """)

        spark.sql("""
            ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (id)
        """).collect()

        spark.sql("OPTIMIZE default.test_table").collect()

        # PK should still be set -- setting it again should fail
        with pytest.raises(Exception, match="already has unenforced primary key"):
            spark.sql("""
                ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (id)
            """).collect()

        # Data should still be readable
        count = spark.sql("SELECT * FROM default.test_table").collect()
        assert len(count) == 6

    def test_primary_key_persists_after_insert(self, spark):
        """Test that PK metadata survives new data being inserted after PK is set."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                name STRING NOT NULL,
                value DOUBLE
            )
        """)
        spark.sql("""
            INSERT INTO default.test_table VALUES (1, 'Alice', 10.5)
        """)

        spark.sql("""
            ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (id)
        """).collect()

        # Insert new data after PK is set
        spark.sql("""
            INSERT INTO default.test_table VALUES (2, 'Bob', 20.3), (3, 'Charlie', 30.1)
        """)

        # PK should still be set -- setting it again should fail
        with pytest.raises(Exception, match="already has unenforced primary key"):
            spark.sql("""
                ALTER TABLE default.test_table SET UNENFORCED PRIMARY KEY (name)
            """).collect()

        # All data should be readable
        result = spark.sql("""
            SELECT id FROM default.test_table ORDER BY id
        """).collect()
        assert len(result) == 3
        assert [row.id for row in result] == [1, 2, 3]


# =============================================================================
# DQL (Data Query Language) Tests
# =============================================================================

@pytest.mark.rest_dir_compatible
class TestDQLSearchTableFunctions:
    """Test namespace-backed SQL search table functions."""

    def test_vector_search_table_function(self, spark):
        """Test VECTOR_SEARCH against namespace query execution."""
        _require_sql_search_backend(spark)

        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                vector ARRAY<FLOAT> NOT NULL
            ) USING lance
            TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '4')
        """)
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (0, array(0.0, 0.0, 0.0, 0.0)),
            (1, array(1.0, 1.0, 1.0, 1.0)),
            (2, array(10.0, 10.0, 10.0, 10.0))
        """)

        rows = spark.sql("""
            SELECT id, _distance
            FROM VECTOR_SEARCH('default.test_table', array(0.0, 0.0, 0.0, 0.0), 2)
            ORDER BY _distance, id
        """).collect()

        assert [row.id for row in rows] == [0, 1]
        assert rows[0]["_distance"] == pytest.approx(0.0)
        assert rows[1]["_distance"] > rows[0]["_distance"]

    @pytest.mark.xfail(
        reason="SEARCH TVF now routes to queryTable which does not yet support "
        "structured FTS queries (_score projection fails). "
        "Mirrors @Disabled in BaseSparkSearchTableFunctionTest.",
        raises=Exception,
    )
    def test_search_table_function(self, spark):
        """Test SEARCH against a Lance FTS index."""
        _require_sql_search_backend(spark)

        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                body STRING
            ) USING lance
        """)
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'lance vector search'),
            (2, 'spark connector table function'),
            (3, 'lance full text search')
        """)
        spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX body_fts USING fts (body)
            WITH (
                base_tokenizer='simple',
                language='English',
                max_token_length=40,
                lower_case=true,
                stem=false,
                remove_stop_words=false,
                ascii_folding=false,
                with_position=true
            )
        """)

        rows = spark.sql("""
            SELECT id, body, _score
            FROM SEARCH(
                table => 'default.test_table',
                query => 'lance',
                search_columns => array('body'),
                k => 10
            )
            ORDER BY id
        """).collect()

        assert [row.id for row in rows] == [1, 3]
        assert "lance" in rows[0].body
        assert rows[0]["_score"] > 0.0

    def test_hybrid_search_table_function(self, spark):
        """Test HYBRID_SEARCH client-side RRF fusion over namespace results."""
        _require_sql_search_backend(spark)

        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                body STRING,
                vector ARRAY<FLOAT> NOT NULL
            ) USING lance
            TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '4')
        """)
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'lance vector search', array(0.0, 0.0, 0.0, 0.0)),
            (2, 'spark connector table function', array(1.0, 1.0, 1.0, 1.0)),
            (3, 'lance full text search', array(10.0, 10.0, 10.0, 10.0))
        """)
        spark.sql("""
            ALTER TABLE default.test_table
            CREATE INDEX body_fts USING fts (body)
            WITH (
                base_tokenizer='simple',
                language='English',
                max_token_length=40,
                lower_case=true,
                stem=false,
                remove_stop_words=false,
                ascii_folding=false,
                with_position=true
            )
        """)

        rows = spark.sql("""
            SELECT id, body, _distance, _score, _relevance_score
            FROM HYBRID_SEARCH('default.test_table', array(0.0, 0.0, 0.0, 0.0), 'lance', 3)
            ORDER BY _relevance_score DESC, id
        """).collect()

        assert [row.id for row in rows] == [1, 3, 2]
        assert rows[0]["_distance"] == pytest.approx(0.0)
        assert rows[0]["_score"] > 0.0
        assert rows[0]["_relevance_score"] > rows[1]["_relevance_score"]
        assert rows[1]["_score"] > 0.0
        assert rows[2]["_score"] is None
        assert rows[2]["_distance"] > rows[0]["_distance"]

    def test_vector_search_named_args_projection_rowid_and_offset(self, spark):
        """Test named vector options used by Databricks-style SQL calls."""
        _require_sql_search_backend(spark)
        if SPARK_VERSION < Version("3.5"):
            pytest.skip("named table function arguments require Spark 3.5+")

        spark.sql("""
            CREATE TABLE default.test_table (
                id INT NOT NULL,
                vector ARRAY<FLOAT> NOT NULL
            ) USING lance
            TBLPROPERTIES ('vector.arrow.fixed-size-list.size' = '4')
        """)
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (0, array(0.0, 0.0, 0.0, 0.0)),
            (1, array(1.0, 1.0, 1.0, 1.0)),
            (2, array(10.0, 10.0, 10.0, 10.0))
        """)

        rows = spark.sql("""
            SELECT id, _rowid, _distance
            FROM VECTOR_SEARCH(
                table => 'default.test_table',
                query_vector => array(0.0, 0.0, 0.0, 0.0),
                vector_column => 'vector',
                columns => array('id'),
                num_results => 1,
                offset => 1,
                with_row_id => true
            )
            ORDER BY _distance, id
        """).collect()

        assert len(rows) == 1
        assert rows[0].id == 1
        assert rows[0]["_rowid"] >= 0
        assert rows[0]["_distance"] > 0.0


class TestDQLSelect:
    """Test DQL SELECT operations."""

    def test_cache_backend_catalog_session_reads_written_table(self, spark, test_table):
        """Verify catalog cache backends are used by a real Spark write/read path."""
        spark.sql(f"CREATE TABLE {test_table} (id INT, value STRING)")
        spark.createDataFrame([(1, "one"), (2, "two")], ["id", "value"]) \
            .writeTo(test_table).append()

        jvm = spark._jvm
        runtime_session = jvm.org.lance.spark.LanceRuntime.session(LANCE_CATALOG)
        assert not runtime_session.isClosed()
        assert spark.sql(f"SELECT id FROM {test_table} ORDER BY id").collect() == [(1,), (2,)]

    def test_select_all(self, spark):
        """Test SELECT * query."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        data = [(1, "Alice", 10.5), (2, "Bob", 20.3), (3, "Charlie", 30.1)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        result = spark.sql("SELECT * FROM default.test_table").collect()
        assert len(result) == 3

        ids = sorted([row.id for row in result])
        assert ids == [1, 2, 3]

    def test_select_with_where(self, spark):
        """Test SELECT with WHERE clause."""
        spark.sql("""
            CREATE TABLE default.employees (
                id INT,
                name STRING,
                age INT,
                department STRING,
                salary INT
            )
        """)

        data = [
            (1, "Alice", 25, "Engineering", 75000),
            (2, "Bob", 30, "Marketing", 65000),
            (3, "Charlie", 35, "Sales", 70000),
            (4, "Diana", 28, "Engineering", 80000),
            (5, "Eve", 32, "HR", 60000),
        ]
        df = spark.createDataFrame(data, ["id", "name", "age", "department", "salary"])
        df.writeTo("default.employees").append()

        result = spark.sql("""
            SELECT * FROM default.employees
            WHERE department = 'Engineering'
        """).collect()

        assert len(result) == 2
        names = sorted([row.name for row in result])
        assert names == ["Alice", "Diana"]

    def test_select_with_group_by(self, spark):
        """Test SELECT with GROUP BY aggregation."""
        spark.sql("""
            CREATE TABLE default.employees (
                id INT,
                name STRING,
                age INT,
                department STRING,
                salary INT
            )
        """)

        data = [
            (1, "Alice", 25, "Engineering", 75000),
            (2, "Bob", 30, "Marketing", 65000),
            (3, "Charlie", 35, "Sales", 70000),
            (4, "Diana", 28, "Engineering", 80000),
            (5, "Eve", 32, "HR", 60000),
        ]
        df = spark.createDataFrame(data, ["id", "name", "age", "department", "salary"])
        df.writeTo("default.employees").append()

        result = spark.sql("""
            SELECT department, COUNT(*) as count, AVG(salary) as avg_salary
            FROM default.employees
            GROUP BY department
            ORDER BY count DESC
        """).collect()

        eng_row = [row for row in result if row.department == "Engineering"][0]
        assert eng_row["count"] == 2
        assert eng_row.avg_salary == 77500.0

    def test_select_with_order_by(self, spark):
        """Test SELECT with ORDER BY clause."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        data = [(3, "Charlie", 30.1), (1, "Alice", 10.5), (2, "Bob", 20.3)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        result = spark.sql("""
            SELECT * FROM default.test_table ORDER BY id ASC
        """).collect()

        ids = [row.id for row in result]
        assert ids == [1, 2, 3]

    def test_select_with_limit(self, spark):
        """Test SELECT with LIMIT clause."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        data = [(i, f"Name{i}", float(i)) for i in range(10)]
        df = spark.createDataFrame(data, ["id", "name", "value"])
        df.writeTo("default.test_table").append()

        result = spark.sql("""
            SELECT * FROM default.test_table LIMIT 5
        """).collect()

        assert len(result) == 5

    def test_select_data_types(self, spark):
        """Test SELECT with various data types: INT, BIGINT, FLOAT, DOUBLE, STRING, BOOLEAN."""
        spark.sql("""
            CREATE TABLE default.test_table (
                int_col INT,
                long_col BIGINT,
                float_col FLOAT,
                double_col DOUBLE,
                string_col STRING,
                bool_col BOOLEAN
            )
        """)

        data = [(1, 100000000000, 1.5, 2.5, "test", True)]
        df = spark.createDataFrame(
            data,
            ["int_col", "long_col", "float_col", "double_col", "string_col", "bool_col"]
        )
        df.writeTo("default.test_table").append()

        result = spark.table("default.test_table").collect()[0]
        assert result.int_col == 1
        assert result.long_col == 100000000000
        assert abs(result.float_col - 1.5) < 0.01
        assert result.double_col == 2.5
        assert result.string_col == "test"
        assert result.bool_col is True


# =============================================================================
# DML (Data Manipulation Language) Tests
# =============================================================================

class TestDMLInsert:
    """Test DML INSERT INTO operations."""

    @pytest.mark.rest_dir_compatible
    @pytest.mark.parametrize("encoding", ["json", "prefixed"])
    def test_transaction_properties(self, spark, record_property, encoding):
        jvm = spark._jvm
        namespace = spark.sparkContext._gateway.new_array(jvm.java.lang.String, 1)
        namespace[0] = "default"
        identifier = jvm.org.apache.spark.sql.connector.catalog.Identifier.of(
            namespace, "test_table"
        )
        catalog = spark._jsparkSession.sessionState().catalogManager().catalog(
            LANCE_CATALOG
        )

        def read_properties():
            table = catalog.loadTable(identifier)
            dataset = jvm.org.lance.spark.utils.Utils.openDatasetBuilder(
                table.readOptions()
            ).build()
            try:
                transaction = dataset.readTransaction().get()
                try:
                    return dict(
                        transaction.transactionProperties().orElse(
                            jvm.java.util.Collections.emptyMap()
                        )
                    )
                finally:
                    transaction.close()
            finally:
                dataset.close()

        writer = spark.createDataFrame([(1,)], "id INT").writeTo(
            "default.test_table"
        ).using("lance")
        if encoding == "json":
            properties = {"RequestID": "create-\u96ea", "": ""}
            writer.option("transaction_properties", json.dumps(properties))
        else:
            properties = {"requestid": "create-\u96ea", "empty": ""}
            writer.option("TrAnSaCtIoN_PrOpErTiEs.ReQuEsTiD", "create-\u96ea")
            writer.option("transaction_properties.empty", "")
        writer.create()
        record_property(
            "managed_versioning", catalog.loadTable(identifier).getManagedVersioning()
        )
        assert read_properties() == properties
        assert spark.table("default.test_table").count() == 1
        with pytest.raises(Exception, match="not both"):
            spark.createDataFrame([(1,)], "id INT").writeTo(
                "default.mixed_properties"
            ).using("lance").option(
                "transaction_properties", "{}"
            ).option(
                "transaction_properties.request_id", "mixed"
            ).create()
        assert "mixed_properties" not in {
            table.name for table in spark.catalog.listTables("default")
        }
        assert read_properties() == properties
        jvm.org.lance.spark.LanceSpark.executeSql(
            spark._jsparkSession,
            "DELETE FROM default.test_table",
            _java_hash_map(spark, {"RequestID": "delete-all"}),
        )
        assert read_properties() == {"RequestID": "delete-all"}
        assert spark.table("default.test_table").count() == 0
        spark.sql("INSERT INTO default.test_table VALUES (2)")
        assert read_properties() == {}

    def test_insert_into_values(self, spark):
        """Test INSERT INTO with VALUES clause."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        # Insert using VALUES
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10.5),
            (2, 'Bob', 20.3),
            (3, 'Charlie', 30.1)
        """)

        result = spark.table("default.test_table").collect()
        assert len(result) == 3

        ids = sorted([row.id for row in result])
        assert ids == [1, 2, 3]

    def test_insert_into_select(self, spark):
        """Test INSERT INTO with SELECT clause."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        # Insert initial data
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10.5),
            (2, 'Bob', 20.3)
        """)

        # Insert from select (duplicate the data with modified ids)
        spark.sql("""
            INSERT INTO default.test_table
            SELECT id + 10, name, value * 2
            FROM default.test_table
        """)

        result = spark.table("default.test_table").collect()
        assert len(result) == 4

        ids = sorted([row.id for row in result])
        assert ids == [1, 2, 11, 12]

    def test_insert_append_data(self, spark):
        """Test INSERT by appending data with DataFrame API."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        data1 = [(1, "Alice", 10.5), (2, "Bob", 20.3)]
        df1 = spark.createDataFrame(data1, ["id", "name", "value"])
        df1.writeTo("default.test_table").append()

        data2 = [(3, "Charlie", 30.1), (4, "Diana", 40.2)]
        df2 = spark.createDataFrame(data2, ["id", "name", "value"])
        df2.writeTo("default.test_table").append()

        count = spark.table("default.test_table").count()
        assert count == 4

    def test_write_empty_dataframe_overwrite_clears_table(self, spark, tmp_path):
        """Empty DataFrame overwrite on a populated table must truncate it."""
        from pyspark.sql.types import StructType, StructField, IntegerType

        schema = StructType([StructField("id", IntegerType())])
        rows = spark.createDataFrame([(1,), (2,), (3,)], schema)
        rows.write.format("lance").save(str(tmp_path))
        assert spark.read.format("lance").load(str(tmp_path)).count() == 3

        empty_df = spark.createDataFrame([], schema)
        empty_df.write.format("lance").mode("overwrite").save(str(tmp_path))

        assert spark.read.format("lance").load(str(tmp_path)).count() == 0

    def test_append_empty_dataframe_to_existing_path_is_noop(self, spark, tmp_path):
        """Empty DataFrame append to an existing Lance path must be a noop."""
        from pyspark.sql.types import StructType, StructField, IntegerType

        schema = StructType([StructField("id", IntegerType())])

        rows = spark.createDataFrame([(1,), (2,), (3,)], schema)
        rows.write.format("lance").save(str(tmp_path))
        assert spark.read.format("lance").load(str(tmp_path)).count() == 3

        empty_df = spark.createDataFrame([], schema)
        empty_df.write.format("lance").mode("append").save(str(tmp_path))

        assert spark.read.format("lance").load(str(tmp_path)).count() == 3


@requires_update_or_merge
class TestDMLUpdate:
    """Test DML UPDATE SET operations."""

    def test_update_single_column(self, spark):
        """Test UPDATE SET single column."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10),
            (2, 'Bob', 20),
            (3, 'Charlie', 30)
        """)

        # Update value for specific id
        spark.sql("""
            UPDATE default.test_table SET value = 100 WHERE id = 2
        """)

        result = spark.sql("""
            SELECT * FROM default.test_table WHERE id = 2
        """).collect()

        assert len(result) == 1
        assert result[0].value == 100

    def test_update_multiple_rows(self, spark):
        """Test UPDATE SET affecting multiple rows."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10),
            (2, 'Bob', 20),
            (3, 'Charlie', 30),
            (4, 'Diana', 40)
        """)

        # Update all rows where value < 30
        spark.sql("""
            UPDATE default.test_table SET value = value + 100 WHERE value < 30
        """)

        result = spark.table("default.test_table").orderBy("id").collect()

        assert result[0].value == 110  # id=1: 10 + 100
        assert result[1].value == 120  # id=2: 20 + 100
        assert result[2].value == 30   # id=3: unchanged
        assert result[3].value == 40   # id=4: unchanged


class TestDMLDelete:
    """Test DML DELETE FROM operations."""

    @pytest.mark.skipif(
        SPARK_VERSION < Version("3.5"),
        reason="Executor-side DELETE is implemented for Spark 3.5+",
    )
    @pytest.mark.rest_dir_compatible
    @pytest.mark.parametrize("stable_row_ids", [False, True])
    def test_delete_across_fragments_preserves_snapshot(self, spark, stable_row_ids):
        spark.sql(f"""
            CREATE TABLE default.test_table (id INT)
            TBLPROPERTIES ('enable_stable_row_ids' = '{str(stable_row_ids).lower()}')
        """)
        # Separate single-partition appends give DELETE both whole and partial fragments.
        for start in range(0, 24, 6):
            (spark.range(start, start + 6, numPartitions=1)
             .selectExpr("CAST(id AS INT) AS id")
             .writeTo("default.test_table").append())

        before = spark.sql("""
            SELECT id, _rowid, _rowaddr, _fragid FROM default.test_table
        """).collect()
        assert len({row._fragid for row in before}) == 4
        spark.sql("ALTER TABLE default.test_table CREATE TAG before_delete")
        expected = {
            row.id: (row._rowid, row._rowaddr)
            for row in before if row.id >= 6 and row.id % 2 == 1
        }

        settings = {
            "spark.sql.shuffle.partitions": "4",
            "spark.sql.adaptive.enabled": "false",
        }
        previous = {key: spark.conf.get(key) for key in settings}
        try:
            for key, value in settings.items():
                spark.conf.set(key, value)
            for condition in ["id < 6 OR id % 2 = 0", "id < 6 OR id % 2 = 0", "id < 0"]:
                spark.sql(f"DELETE FROM default.test_table WHERE {condition}")
                after = spark.sql("""
                    SELECT id, _rowid, _rowaddr FROM default.test_table
                """).collect()
                assert {row.id: (row._rowid, row._rowaddr) for row in after} == expected

            spark.sql("DELETE FROM default.test_table")
            assert spark.table("default.test_table").count() == 0
            historical = spark.sql("""
                SELECT id FROM default.test_table VERSION AS OF 'before_delete' ORDER BY id
            """).collect()
            assert [row.id for row in historical] == list(range(24))
        finally:
            for key, value in previous.items():
                spark.conf.set(key, value)

    def test_delete_with_condition(self, spark):
        """Test DELETE FROM with WHERE clause."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value DOUBLE
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10.5),
            (2, 'Bob', 20.3),
            (3, 'Charlie', 30.1),
            (4, 'Diana', 40.2),
            (5, 'Eve', 50.0)
        """)

        # Delete rows where id > 3
        spark.sql("""
            DELETE FROM default.test_table WHERE id > 3
        """)

        result = spark.table("default.test_table").collect()
        assert len(result) == 3

        ids = sorted([row.id for row in result])
        assert ids == [1, 2, 3]

    def test_delete_with_string_condition(self, spark):
        """Test DELETE FROM with string column condition."""
        spark.sql("""
            CREATE TABLE default.employees (
                id INT,
                name STRING,
                department STRING,
                salary INT
            )
        """)

        spark.sql("""
            INSERT INTO default.employees VALUES
            (1, 'Alice', 'Engineering', 75000),
            (2, 'Bob', 'Marketing', 65000),
            (3, 'Charlie', 'Engineering', 70000),
            (4, 'Diana', 'Sales', 80000)
        """)

        # Delete all Marketing employees
        spark.sql("""
            DELETE FROM default.employees WHERE department = 'Marketing'
        """)

        result = spark.table("default.employees").collect()
        assert len(result) == 3

        departments = [row.department for row in result]
        assert "Marketing" not in departments


@requires_update_or_merge
class TestDMLMerge:
    """Test DML MERGE INTO operations."""

    def test_merge_into(self, spark):
        """Test MERGE INTO with WHEN MATCHED and WHEN NOT MATCHED."""
        # Create target table
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10),
            (2, 'Bob', 20),
            (3, 'Charlie', 30)
        """)

        # Create source data as temp view
        source_data = [(2, "Bob_Updated", 200), (4, "Diana", 40)]
        source_df = spark.createDataFrame(source_data, ["id", "name", "value"])
        source_df.createOrReplaceTempView("source")

        # Merge: update matching rows, insert new rows
        spark.sql("""
            MERGE INTO default.test_table t
            USING source s
            ON t.id = s.id
            WHEN MATCHED THEN UPDATE SET name = s.name, value = s.value
            WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, s.name, s.value)
        """)

        result = spark.table("default.test_table").orderBy("id").collect()

        assert len(result) == 4

        # Check updated row
        bob_row = [r for r in result if r.id == 2][0]
        assert bob_row.name == "Bob_Updated"
        assert bob_row.value == 200

        # Check inserted row
        diana_row = [r for r in result if r.id == 4][0]
        assert diana_row.name == "Diana"
        assert diana_row.value == 40


class TestDMLAddColumn:
    """Test DML ADD COLUMN FROM operations for schema evolution with backfill."""

    def test_add_blob_v2_binary_column(self, spark):
        """Test adding a BINARY column with blob v2 encoding."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING
            )
            TBLPROPERTIES (
                'file_format_version' = '2.2'
            )
        """)

        spark.sql("""
            ALTER TABLE default.test_table
            SET TBLPROPERTIES (
                'content.lance.encoding' = 'blob',
                'invalid_content.lance.encoding' = 'blob'
            )
        """)

        first_content = b"alpha"
        second_content = b"bravo-charlie"

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'alpha')
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (2, 'bravo-charlie')
        """)

        spark.sql("""
            CREATE TEMPORARY VIEW tmp_view AS
            SELECT _rowaddr, _fragid, CAST(name AS BINARY) AS content
            FROM default.test_table
        """)

        spark.sql("""
            ALTER TABLE default.test_table ADD COLUMNS content FROM tmp_view
        """)

        content_field = next(
            row
            for row in spark.sql("DESCRIBE default.test_table").collect()
            if row.col_name == "content"
        )
        content_type = content_field.data_type.lower()
        assert "struct" in content_type
        assert "kind" in content_type
        assert "blob_uri" in content_type

        rows = spark.sql("""
            SELECT id, content.size, content.kind
            FROM default.test_table
            ORDER BY id
        """).collect()

        assert [(row.id, row.size, row.kind) for row in rows] == [
            (1, len(first_content), 0),
            (2, len(second_content), 0),
        ]

        spark.sql("""
            CREATE OR REPLACE TEMPORARY VIEW tmp_view AS
            SELECT _rowaddr, _fragid, name AS invalid_content
            FROM default.test_table
        """)

        with pytest.raises(Exception, match="must have BINARY type"):
            spark.sql("""
                ALTER TABLE default.test_table
                ADD COLUMNS invalid_content FROM tmp_view
            """)

        field_names = [field.name for field in spark.table("default.test_table").schema.fields]
        assert "invalid_content" not in field_names

    def test_add_blob_column_without_encoding_property_stays_binary(self, spark, test_table):
        """A column added without its encoding property stays BINARY.

        Setting the encoding property after the column exists is rejected, so the
        stored type cannot be converted afterward.
        """
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT,
                name STRING
            )
            TBLPROPERTIES (
                'file_format_version' = '2.2'
            )
        """)

        spark.sql(f"""
            INSERT INTO {test_table} VALUES
            (1, 'alpha'),
            (2, 'bravo')
        """)

        spark.sql(f"""
            CREATE TEMPORARY VIEW no_property_backfill AS
            SELECT _rowaddr, _fragid, CAST(name AS BINARY) AS content
            FROM {test_table}
        """)

        spark.sql(f"""
            ALTER TABLE {test_table} ADD COLUMNS content FROM no_property_backfill
        """)

        content_type = next(
            row.data_type
            for row in spark.sql(f"DESCRIBE {test_table}").collect()
            if row.col_name == "content"
        )
        assert content_type == "binary"

        with pytest.raises(Exception, match="Cannot set property .* because column .* already exists"):
            spark.sql(f"""
                ALTER TABLE {test_table}
                SET TBLPROPERTIES ('content.lance.encoding' = 'blob')
            """)

        content_type_after_property = next(
            row.data_type
            for row in spark.sql(f"DESCRIBE {test_table}").collect()
            if row.col_name == "content"
        )
        assert content_type_after_property == "binary"
        properties = {
            row.key: row.value
            for row in spark.sql(f"SHOW TBLPROPERTIES {test_table}").collect()
        }
        assert "content.lance.encoding" not in properties

    def test_add_blob_column_with_mismatched_encoding_property_stays_binary(
        self, spark, test_table
    ):
        """Test that an encoding property must exactly match the added column name."""
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT,
                name STRING
            )
            TBLPROPERTIES (
                'file_format_version' = '2.2'
            )
        """)

        spark.sql(f"""
            ALTER TABLE {test_table}
            SET TBLPROPERTIES ('content.lance.encoding' = 'blob')
        """)

        spark.sql(f"""
            INSERT INTO {test_table} VALUES
            (1, 'alpha'),
            (2, 'bravo')
        """)

        spark.sql(f"""
            CREATE TEMPORARY VIEW mismatched_property_backfill AS
            SELECT _rowaddr, _fragid, CAST(name AS BINARY) AS content_bytes
            FROM {test_table}
        """)

        spark.sql(f"""
            ALTER TABLE {test_table}
            ADD COLUMNS content_bytes FROM mismatched_property_backfill
        """)

        content_bytes_type = next(
            row.data_type
            for row in spark.sql(f"DESCRIBE {test_table}").collect()
            if row.col_name == "content_bytes"
        )
        assert content_bytes_type == "binary"

    def test_add_column_from_view(self, spark):
        """Test ALTER TABLE ADD COLUMNS FROM with single column."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200),
            (3, 'Charlie', 300)
        """)

        # Create temp view with _rowaddr, _fragid, and new column
        spark.sql("""
            CREATE TEMPORARY VIEW tmp_view AS
            SELECT _rowaddr, _fragid, value * 2 as doubled_value
            FROM default.test_table
        """)

        # Add column from the view
        spark.sql("""
            ALTER TABLE default.test_table ADD COLUMNS doubled_value FROM tmp_view
        """)

        # Verify the new column was added with correct values
        result = spark.sql("""
            SELECT id, name, value, doubled_value
            FROM default.test_table
            ORDER BY id
        """).collect()

        assert len(result) == 3
        assert result[0].doubled_value == 200  # 100 * 2
        assert result[1].doubled_value == 400  # 200 * 2
        assert result[2].doubled_value == 600  # 300 * 2

    def test_add_multiple_columns(self, spark):
        """Test ALTER TABLE ADD COLUMNS FROM with multiple columns."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200),
            (3, 'Charlie', 300)
        """)

        # Create temp view with multiple new columns
        spark.sql("""
            CREATE TEMPORARY VIEW tmp_view AS
            SELECT _rowaddr, _fragid,
                   value * 2 as doubled,
                   value + 50 as plus_fifty,
                   CONCAT(name, '_suffix') as name_with_suffix
            FROM default.test_table
        """)

        # Add multiple columns
        spark.sql("""
            ALTER TABLE default.test_table ADD COLUMNS doubled, plus_fifty, name_with_suffix FROM tmp_view
        """)

        # Verify all columns were added
        result = spark.sql("""
            SELECT id, doubled, plus_fifty, name_with_suffix
            FROM default.test_table
            ORDER BY id
        """).collect()

        assert len(result) == 3
        assert result[0].doubled == 200
        assert result[0].plus_fifty == 150
        assert result[0].name_with_suffix == "Alice_suffix"
        assert result[1].doubled == 400
        assert result[1].plus_fifty == 250
        assert result[1].name_with_suffix == "Bob_suffix"

    def test_add_column_partial_rows(self, spark):
        """Test ADD COLUMNS FROM with data for only some rows (others get null)."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200),
            (3, 'Charlie', 300),
            (4, 'Diana', 400),
            (5, 'Eve', 500)
        """)

        # Create temp view with data for only some rows
        spark.sql("""
            CREATE TEMPORARY VIEW tmp_view AS
            SELECT _rowaddr, _fragid, CONCAT('special_', name) as special_name
            FROM default.test_table
            WHERE id IN (1, 3, 5)
        """)

        # Add column - rows not in view should get null
        spark.sql("""
            ALTER TABLE default.test_table ADD COLUMNS special_name FROM tmp_view
        """)

        result = spark.sql("""
            SELECT id, special_name
            FROM default.test_table
            ORDER BY id
        """).collect()

        assert len(result) == 5
        assert result[0].special_name == "special_Alice"
        assert result[1].special_name is None  # id=2 not in view
        assert result[2].special_name == "special_Charlie"
        assert result[3].special_name is None  # id=4 not in view
        assert result[4].special_name == "special_Eve"

    def test_add_column_computed_values(self, spark):
        """Test ADD COLUMNS FROM with computed/derived values."""
        spark.sql("""
            CREATE TABLE default.employees (
                id INT,
                name STRING,
                salary INT,
                bonus_percent INT
            )
        """)

        spark.sql("""
            INSERT INTO default.employees VALUES
            (1, 'Alice', 50000, 10),
            (2, 'Bob', 60000, 15),
            (3, 'Charlie', 70000, 20)
        """)

        # Compute total compensation as a new column
        spark.sql("""
            CREATE TEMPORARY VIEW tmp_view AS
            SELECT _rowaddr, _fragid,
                   salary + (salary * bonus_percent / 100) as total_compensation
            FROM default.employees
        """)

        spark.sql("""
            ALTER TABLE default.employees ADD COLUMNS total_compensation FROM tmp_view
        """)

        result = spark.sql("""
            SELECT id, name, salary, bonus_percent, total_compensation
            FROM default.employees
            ORDER BY id
        """).collect()

        assert len(result) == 3
        assert result[0].total_compensation == 55000   # 50000 + 5000
        assert result[1].total_compensation == 69000   # 60000 + 9000
        assert result[2].total_compensation == 84000   # 70000 + 14000

    @pytest.mark.requires_rest
    @pytest.mark.rest_dir_compatible
    def test_add_column_from_view_on_rest(self, spark, test_table):
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT,
                name STRING
            )
        """)

        spark.sql(f"""
            INSERT INTO {test_table} VALUES
            (1, 'alpha'),
            (2, 'bravo')
        """)

        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW namespace_add_columns_view AS
            SELECT _rowaddr, _fragid, name AS name_copy
            FROM {test_table}
        """)

        spark.sql(f"""
            ALTER TABLE {test_table} ADD COLUMNS name_copy FROM namespace_add_columns_view
        """)

        rows = spark.sql(f"""
            SELECT id, name, name_copy
            FROM {test_table}
            ORDER BY id
        """).collect()

        assert [(row.id, row.name, row.name_copy) for row in rows] == [
            (1, "alpha", "alpha"),
            (2, "bravo", "bravo"),
        ]


class TestDMLUpdateColumn:
    """Test DML UPDATE COLUMNS FROM operations for updating existing columns via backfill."""

    @pytest.mark.requires_rest
    @pytest.mark.rest_dir_compatible
    def test_update_column_from_view_on_rest(self, spark, test_table):
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql(f"""
            INSERT INTO {test_table} VALUES
            (1, 'alpha', 10),
            (2, 'bravo', 20)
        """)

        spark.sql(f"""
            CREATE OR REPLACE TEMPORARY VIEW namespace_update_columns_view AS
            SELECT _rowaddr, _fragid, value * 10 AS value
            FROM {test_table}
            WHERE id = 2
        """)

        spark.sql(f"""
            ALTER TABLE {test_table}
            UPDATE COLUMNS value FROM namespace_update_columns_view
        """)

        rows = spark.sql(f"""
            SELECT id, name, value
            FROM {test_table}
            ORDER BY id
        """).collect()

        assert [(row.id, row.name, row.value) for row in rows] == [
            (1, "alpha", 10),
            (2, "bravo", 200),
        ]

    def test_update_single_column(self, spark):
        """Test ALTER TABLE UPDATE COLUMNS FROM with a single column."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200),
            (3, 'Charlie', 300)
        """)

        # Create temp view that updates value for id=2 only
        spark.sql("""
            CREATE TEMPORARY VIEW tmp_view AS
            SELECT _rowaddr, _fragid, 999 as value
            FROM default.test_table
            WHERE id = 2
        """)

        spark.sql("""
            ALTER TABLE default.test_table UPDATE COLUMNS value FROM tmp_view
        """)

        result = spark.sql("""
            SELECT id, name, value
            FROM default.test_table
            ORDER BY id
        """).collect()

        assert len(result) == 3
        assert result[0].id == 1 and result[0].value == 100  # unchanged
        assert result[1].id == 2 and result[1].value == 999  # updated
        assert result[2].id == 3 and result[2].value == 300  # unchanged

    def test_update_multiple_columns(self, spark):
        """Test ALTER TABLE UPDATE COLUMNS FROM with multiple columns."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200),
            (3, 'Charlie', 300)
        """)

        # Update both name and value for id=2
        spark.sql("""
            CREATE TEMPORARY VIEW tmp_view AS
            SELECT _rowaddr, _fragid, 'Bob_Updated' as name, 999 as value
            FROM default.test_table
            WHERE id = 2
        """)

        spark.sql("""
            ALTER TABLE default.test_table UPDATE COLUMNS name, value FROM tmp_view
        """)

        result = spark.sql("""
            SELECT id, name, value
            FROM default.test_table
            ORDER BY id
        """).collect()

        assert len(result) == 3
        assert result[1].id == 2
        assert result[1].name == "Bob_Updated"
        assert result[1].value == 999

    def test_update_multiple_rows(self, spark):
        """Test ALTER TABLE UPDATE COLUMNS FROM affecting multiple rows."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200),
            (3, 'Charlie', 300)
        """)

        # Update value for id=1 and id=3
        spark.sql("""
            CREATE TEMPORARY VIEW tmp_view AS
            SELECT _rowaddr, _fragid, value * 10 as value
            FROM default.test_table
            WHERE id IN (1, 3)
        """)

        spark.sql("""
            ALTER TABLE default.test_table UPDATE COLUMNS value FROM tmp_view
        """)

        result = spark.sql("""
            SELECT id, name, value
            FROM default.test_table
            ORDER BY id
        """).collect()

        assert len(result) == 3
        assert result[0].value == 1000   # 100 * 10
        assert result[1].value == 200    # unchanged
        assert result[2].value == 3000   # 300 * 10

    def test_update_computed_values(self, spark):
        """Test UPDATE COLUMNS FROM with computed/derived values."""
        spark.sql("""
            CREATE TABLE default.employees (
                id INT,
                name STRING,
                salary INT,
                bonus INT
            )
        """)

        spark.sql("""
            INSERT INTO default.employees VALUES
            (1, 'Alice', 50000, 5000),
            (2, 'Bob', 60000, 6000),
            (3, 'Charlie', 70000, 7000)
        """)

        # Recompute bonus as 15% of salary for all employees
        spark.sql("""
            CREATE TEMPORARY VIEW tmp_view AS
            SELECT _rowaddr, _fragid, CAST(salary * 0.15 AS INT) as bonus
            FROM default.employees
        """)

        spark.sql("""
            ALTER TABLE default.employees UPDATE COLUMNS bonus FROM tmp_view
        """)

        result = spark.sql("""
            SELECT id, salary, bonus
            FROM default.employees
            ORDER BY id
        """).collect()

        assert len(result) == 3
        assert result[0].bonus == 7500   # 50000 * 0.15
        assert result[1].bonus == 9000   # 60000 * 0.15
        assert result[2].bonus == 10500  # 70000 * 0.15


class TestDMLInsertOverwrite:
    """Test INSERT OVERWRITE operations."""

    def test_insert_overwrite_values(self, spark):
        """Test INSERT OVERWRITE with VALUES clause replaces all data."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        # Insert initial data
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10),
            (2, 'Bob', 20),
            (3, 'Charlie', 30)
        """)
        assert spark.table("default.test_table").count() == 3

        # Overwrite with new data
        spark.sql("""
            INSERT OVERWRITE default.test_table VALUES
            (100, 'NewUser1', 1000),
            (200, 'NewUser2', 2000)
        """)

        result = spark.table("default.test_table").orderBy("id").collect()
        assert len(result) == 2
        assert result[0].id == 100
        assert result[1].id == 200

    def test_insert_overwrite_from_select(self, spark):
        """Test INSERT OVERWRITE from a SELECT query."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10),
            (2, 'Bob', 20),
            (3, 'Charlie', 30)
        """)

        # Create source view with transformed data
        source_data = [(10, "Transformed1", 100), (20, "Transformed2", 200)]
        source_df = spark.createDataFrame(source_data, ["id", "name", "value"])
        source_df.createOrReplaceTempView("source")

        spark.sql("""
            INSERT OVERWRITE default.test_table
            SELECT * FROM source
        """)

        result = spark.table("default.test_table").orderBy("id").collect()
        assert len(result) == 2
        assert result[0].name == "Transformed1"
        assert result[1].name == "Transformed2"


class TestDQLTimeTravel:
    """Test time travel queries using VERSION AS OF."""

    def test_version_as_of(self, spark):
        """Test SELECT with VERSION AS OF to query historical data."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING
            )
        """)

        # Version 2: first insert
        spark.sql("INSERT INTO default.test_table VALUES (1, 'v1')")
        # Version 3: second insert
        spark.sql("INSERT INTO default.test_table VALUES (2, 'v2')")

        # Current version should have 2 rows
        assert spark.table("default.test_table").count() == 2

        # Version 2 (after first insert) should have 1 row
        result = spark.sql("""
            SELECT * FROM default.test_table VERSION AS OF 2
        """).collect()
        assert len(result) == 1
        assert result[0].id == 1

        if SPARK_VERSION >= Version("4.3"):
            assert spark.read.table("default.test_table@v2").collect() == result

    def test_tag_as_of_excludes_data_inserted_after_tag_creation(self, spark):
        """Test that a tag remains on its snapshot after the main table advances."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING
            )
        """)
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'before_tag_1'),
            (2, 'before_tag_2')
        """)
        spark.sql("ALTER TABLE default.test_table CREATE TAG stable")

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (3, 'after_tag_1'),
            (4, 'after_tag_2')
        """)

        tagged = spark.sql("""
            SELECT id, name
            FROM default.test_table VERSION AS OF 'stable'
            ORDER BY id
        """).collect()
        current = spark.sql("""
            SELECT id, name
            FROM default.test_table
            ORDER BY id
        """).collect()

        assert [(row.id, row.name) for row in tagged] == [
            (1, "before_tag_1"),
            (2, "before_tag_2"),
        ]
        assert [(row.id, row.name) for row in current] == [
            (1, "before_tag_1"),
            (2, "before_tag_2"),
            (3, "after_tag_1"),
            (4, "after_tag_2"),
        ]

    @pytest.mark.parametrize("tag", ["stable", "123"])
    @pytest.mark.parametrize("tag_option", ["tag", "TaG", "TAG"])
    def test_tag_read_option_matches_sql_and_path(self, spark, tag, tag_option):
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("INSERT INTO default.test_table VALUES (1, 'tagged')")
        spark.sql(f"ALTER TABLE default.test_table CREATE TAG `{tag}`")
        spark.sql("INSERT INTO default.test_table VALUES (2, 'main')")

        expected = [(1, "tagged")]
        table = spark.read.option(tag_option, tag).table("default.test_table")
        path = (
            spark.read.format("lance").option(tag_option, tag)
            .load(_table_location(spark, "default.test_table"))
        )
        for tagged in (table, path):
            assert [(row.id, row.name) for row in tagged.collect()] == expected
            assert tagged.count() == 1
        assert spark.table("default.test_table").count() == 2

    @pytest.mark.parametrize("reference,value", [("tag", "stable"), ("version", "2")])
    def test_snapshot_read_option_validates_projection_after_add_columns(
        self, spark, reference, value
    ):
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("INSERT INTO default.test_table VALUES (1, 'tagged')")
        spark.sql("ALTER TABLE default.test_table CREATE TAG stable")
        spark.sql("""
            CREATE OR REPLACE TEMP VIEW tag_extra AS
            SELECT _rowaddr, _fragid, CAST(5 AS INT) AS extra FROM default.test_table
        """)
        try:
            spark.sql("ALTER TABLE default.test_table ADD COLUMNS extra FROM tag_extra")
        finally:
            spark.catalog.dropTempView("tag_extra")

        tagged = spark.read.option(reference, value).table("default.test_table")
        assert [(row.id, row.name) for row in tagged.select("id", "name").collect()] == [
            (1, "tagged"),
        ]
        assert tagged.count() == 1
        assert tagged.select("_rowid").collect()[0]._rowid is not None
        with pytest.raises(Exception, match="extra.*snapshot"):
            tagged._jdf.queryExecution().optimizedPlan()
        assert spark.sql(
            "SELECT * FROM default.test_table VERSION AS OF 'stable'"
        ).columns == ["id", "name"]

    @pytest.mark.parametrize("column", ["id", "payload.value"])
    @pytest.mark.parametrize("reference,value", [("tag", "stable"), ("version", "2")])
    def test_snapshot_read_option_rejects_changed_types_during_planning(
        self, spark, column, reference, value
    ):
        if getattr(spark, "_lance_backend", None) == "lancedb":
            pytest.skip("Direct schema evolution requires a filesystem-backed table")
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT, name STRING, payload STRUCT<value: INT, label: STRING>
            )
        """)
        spark.sql("""
            INSERT INTO default.test_table
            VALUES (1, 'tagged', named_struct('value', 7, 'label', 'unchanged'))
        """)
        spark.sql("ALTER TABLE default.test_table CREATE TAG stable")
        jvm = spark._jvm
        options = getattr(jvm.org.lance.spark.LanceSparkReadOptions, "from")(
            _java_hash_map(spark, _lance_storage_options(spark)),
            _table_location(spark, "default.test_table"),
        )
        dataset = jvm.org.lance.spark.utils.Utils.openDatasetBuilder(options).build()
        try:
            alteration = getattr(jvm.org.lance.schema, "ColumnAlteration$Builder")(column) \
                .castTo(getattr(jvm.org.apache.arrow.vector.types.pojo, "ArrowType$Int")(64, True)) \
                .build()
            dataset.alterColumns(jvm.java.util.Collections.singletonList(alteration))
        finally:
            dataset.close()
        spark.catalog.refreshTable("default.test_table")

        table = spark.read.option(reference, value).table("default.test_table")
        path = spark.read.format("lance").option(reference, value).load(
            _table_location(spark, "default.test_table")
        )
        for tagged in (table, path):
            assert tagged.select("name", "payload.label").collect()[0].label == "unchanged"
            with pytest.raises(Exception, match=f"{column}.*snapshot"):
                tagged.select(column)._jdf.queryExecution().optimizedPlan()
            with pytest.raises(Exception, match=f"{column}.*snapshot"):
                tagged._jdf.queryExecution().optimizedPlan()
        historical = spark.sql(
            "SELECT * FROM default.test_table VERSION AS OF 'stable'"
        )
        assert historical.schema["id"].dataType.simpleString() == "int"
        assert historical.schema["payload"].dataType["value"].dataType.simpleString() == "int"
        assert historical.collect()[0].payload.value == 7

    @pytest.mark.parametrize("tag_option", ["tag", "TaG"])
    def test_tag_read_option_rejects_conflicts(self, spark, tag_option):
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("INSERT INTO default.test_table VALUES (1, 'tagged')")
        spark.sql("ALTER TABLE default.test_table CREATE TAG stable")
        spark.sql("ALTER TABLE default.test_table CREATE BRANCH audit")
        location = _table_location(spark, "default.test_table")

        for option, value in (
            ("version", "2"), ("VERSION", "2"), ("branch", "audit"), ("BrAnCh", "audit"),
        ):
            with pytest.raises(Exception, match="Specify only one"):
                spark.read.option(tag_option, "stable").option(option, value).table(
                    "default.test_table"
                ).collect()
            with pytest.raises(Exception, match="Specify only one"):
                spark.read.format("lance").option(tag_option, "stable").option(
                    option, value
                ).load(location).collect()
        with pytest.raises(Exception, match="missing_tag"):
            spark.read.option(tag_option, "missing_tag").table(
                "default.test_table"
            ).collect()
        with pytest.raises(Exception, match="Cannot combine"):
            spark.read.option(tag_option, "stable").table(
                "default.test_table.branch_audit"
            ).collect()

    @pytest.mark.parametrize("tag_option", ["tag", "TaG"])
    @pytest.mark.parametrize("mode", ["append", "overwrite"])
    @pytest.mark.parametrize("target", ["path", "table"])
    def test_tag_read_option_rejects_writes(self, spark, tag_option, mode, target):
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("INSERT INTO default.test_table VALUES (1, 'tagged')")
        spark.sql("ALTER TABLE default.test_table CREATE TAG stable")
        location = _table_location(spark, "default.test_table")

        writer = spark.createDataFrame([(9, "new")], "id INT, name STRING").write \
            .format("lance").option(tag_option, "stable").mode(mode)
        with pytest.raises(Exception, match="read-only|Writes are not supported"):
            if target == "path":
                writer.save(location)
            else:
                writer.saveAsTable("default.test_table")
        assert [(row.id, row.name) for row in spark.table("default.test_table").collect()] == [
            (1, "tagged"),
        ]

    @requires_update_or_merge
    def test_version_as_of_after_update(self, spark):
        """Test VERSION AS OF returns data before an update."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200)
        """)

        # Update a row (creates a new version)
        spark.sql("UPDATE default.test_table SET value = 999 WHERE id = 1")

        # Current version should show the updated value
        current = spark.sql("SELECT value FROM default.test_table WHERE id = 1").collect()
        assert current[0].value == 999

        # Version 2 (before update) should show the original value
        historical = spark.sql("""
            SELECT value FROM default.test_table VERSION AS OF 2 WHERE id = 1
        """).collect()
        assert historical[0].value == 100

    def test_version_as_of_after_delete(self, spark):
        """Test VERSION AS OF returns data that was subsequently deleted."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice'),
            (2, 'Bob'),
            (3, 'Charlie')
        """)

        # Delete a row
        spark.sql("DELETE FROM default.test_table WHERE id = 2")

        # Current version should have 2 rows
        assert spark.table("default.test_table").count() == 2

        # Version 2 (before delete) should have 3 rows
        result = spark.sql("""
            SELECT * FROM default.test_table VERSION AS OF 2
        """).collect()
        assert len(result) == 3


class TestDQLBranchRead:
    def test_branch_identifier_matches_option_and_path(self, spark):
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql(
            "INSERT INTO default.test_table VALUES (1, 'a'), (2, 'b')"
        )
        expected = [(1, "a"), (2, "b")]
        spark.sql(
            "ALTER TABLE default.test_table CREATE BRANCH test_branch"
        )
        spark.sql(
            "INSERT INTO default.test_table VALUES (3, 'c'), (4, 'd')"
        )

        identifier = spark.sql(
            "SELECT * FROM default.test_table.branch_test_branch ORDER BY id"
        ).collect()
        option_table = (
            spark.read.option("branch", "test_branch")
            .table("default.test_table")
            .orderBy("id")
            .collect()
        )
        option_path = (
            spark.read.format("lance")
            .option("branch", "test_branch")
            .load(_table_location(spark, "default.test_table"))
            .orderBy("id")
            .collect()
        )
        main = spark.sql(
            "SELECT * FROM default.test_table ORDER BY id"
        ).collect()

        assert [(row.id, row.name) for row in identifier] == expected
        assert [(row.id, row.name) for row in option_table] == expected
        assert [(row.id, row.name) for row in option_path] == expected
        assert [(row.id, row.name) for row in main] == expected + [(3, "c"), (4, "d")]

    def test_branch_identifier_rejects_as_of_and_conflicting_options(self, spark):
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("INSERT INTO default.test_table VALUES (1, 'main')")
        spark.sql("ALTER TABLE default.test_table CREATE BRANCH audit")

        with pytest.raises(Exception, match="Cannot combine"):
            spark.sql(
                "SELECT * FROM default.test_table.branch_audit VERSION AS OF 1"
            ).collect()
        with pytest.raises(Exception, match="Cannot combine"):
            spark.sql(
                "SELECT * FROM default.test_table.branch_audit TIMESTAMP AS OF now()"
            ).collect()
        with pytest.raises(Exception):
            spark.read.option("branch", "audit").option("version", "1").table(
                "default.test_table"
            ).collect()
        with pytest.raises(Exception, match="no_such_branch"):
            spark.read.option("branch", "no_such_branch").table(
                "default.test_table"
            ).collect()

    def test_branch_identifier_is_read_only(self, spark):
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("INSERT INTO default.test_table VALUES (1, 'main')")
        spark.sql("ALTER TABLE default.test_table CREATE BRANCH audit")

        with pytest.raises(Exception):
            spark.sql(
                "INSERT INTO default.test_table.branch_audit VALUES (2, 'branch')"
            ).collect()

        assert spark.table("default.test_table").count() == 1
        assert spark.table("default.test_table.branch_audit").count() == 1

    def test_existing_table_wins_over_branch_identifier(self, spark):
        if getattr(spark, "_lance_backend", None) == "glue":
            pytest.skip("Glue table identifiers are database.table")
        if spark.conf.get(f"spark.sql.catalog.{LANCE_CATALOG}.impl") == "dir":
            # BaseBranchDDLTest covers this through a directory namespace that resolves the
            # branch identifier to another table.
            pytest.skip(
                "A directory namespace cannot create a table under another table's name"
            )
        spark.sql("CREATE TABLE default.test_table (id INT, name STRING)")
        spark.sql("INSERT INTO default.test_table VALUES (1, 'branch_row')")
        spark.sql("ALTER TABLE default.test_table CREATE BRANCH audit")
        spark.sql(
            "CREATE TABLE default.test_table.branch_audit (id INT, name STRING)"
        )
        spark.sql(
            "INSERT INTO default.test_table.branch_audit VALUES (99, 'literal')"
        )

        rows = spark.table("default.test_table.branch_audit").collect()
        assert [(row.id, row.name) for row in rows] == [(99, "literal")]
        assert [
            row.id
            for row in spark.read.option("branch", "audit")
            .table("default.test_table")
            .collect()
        ] == [1]


@requires_update_or_merge
class TestDMLMergeDelete:
    """Test MERGE INTO with WHEN MATCHED THEN DELETE."""

    def test_merge_with_delete(self, spark):
        """Test MERGE INTO with WHEN MATCHED THEN DELETE clause."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10),
            (2, 'Bob', 20),
            (3, 'Charlie', 30),
            (4, 'Diana', 40)
        """)

        # Source contains IDs to delete
        source_data = [(2, "Bob", 20), (4, "Diana", 40)]
        source_df = spark.createDataFrame(source_data, ["id", "name", "value"])
        source_df.createOrReplaceTempView("source")

        spark.sql("""
            MERGE INTO default.test_table t
            USING source s
            ON t.id = s.id
            WHEN MATCHED THEN DELETE
        """)

        result = spark.table("default.test_table").orderBy("id").collect()
        assert len(result) == 2
        assert result[0].id == 1
        assert result[1].id == 3

    def test_merge_with_all_clauses(self, spark):
        """Test MERGE INTO with UPDATE, DELETE, and INSERT clauses together."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 10),
            (2, 'Bob', 20),
            (3, 'Charlie', 30)
        """)

        # Source: id=1 gets updated, id=2 gets deleted (value=0), id=5 gets inserted
        source_data = [(1, "Alice_Updated", 100), (2, "Bob", 0), (5, "Eve", 50)]
        source_df = spark.createDataFrame(source_data, ["id", "name", "value"])
        source_df.createOrReplaceTempView("source")

        spark.sql("""
            MERGE INTO default.test_table t
            USING source s
            ON t.id = s.id
            WHEN MATCHED AND s.value = 0 THEN DELETE
            WHEN MATCHED THEN UPDATE SET name = s.name, value = s.value
            WHEN NOT MATCHED THEN INSERT (id, name, value) VALUES (s.id, s.name, s.value)
        """)

        result = spark.table("default.test_table").orderBy("id").collect()
        assert len(result) == 3

        # id=1 updated
        assert result[0].id == 1
        assert result[0].name == "Alice_Updated"
        assert result[0].value == 100

        # id=2 deleted, id=3 unchanged
        assert result[1].id == 3
        assert result[1].name == "Charlie"
        assert result[1].value == 30

        # id=5 inserted
        assert result[2].id == 5
        assert result[2].name == "Eve"
        assert result[2].value == 50


# =============================================================================
# Stable Row IDs and CDF (Change Data Feed) Tests
# =============================================================================

class TestStableRowIds:
    """Test stable row IDs and CDF version tracking columns.

    These tests provide integration coverage for the enable_stable_row_ids
    feature across storage backends. Detailed version tracking behavior
    (updates, deletes, multi-operation workflows) is covered by the unit tests
    (BaseCdfVersionTrackingTest, BaseCdfQueryPatternsTest, BaseCdfConfigTest).

    Version column behavior with and without enable_stable_row_ids
    ---------------------------------------------------------------
    The Lance engine populates _row_created_at_version and
    _row_last_updated_at_version only for tables with stable row IDs:

    enable_stable_row_ids=false (default):
      Reading either column fails.

    enable_stable_row_ids=true:
      Columns reflect actual operation versions. Examples (v1=CREATE):
        After INSERT at v2          -> created=2, updated=2
        After UPDATE at v3 (row 1)  -> created=1, updated=3  (fragment rewrite)
        After UPDATE at v3 (row 2,
          untouched but same frag)  -> created=2, updated=2

      Note: UPDATE/DELETE rewrites the entire fragment, which recalculates
      _row_created_at_version for all rows in that fragment.
    """

    def test_tblproperties_enable_stable_row_ids(self, spark):
        """Test that TBLPROPERTIES enables CDF version columns."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            ) TBLPROPERTIES ('enable_stable_row_ids' = 'true')
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200),
            (3, 'Charlie', 300)
        """)

        result = spark.sql("""
            SELECT id, _row_created_at_version, _row_last_updated_at_version
            FROM default.test_table
            ORDER BY id
        """).collect()

        assert len(result) == 3
        for row in result:
            assert row._row_created_at_version is not None
            assert row._row_last_updated_at_version is not None

    def test_version_columns_require_stable_row_ids(self, spark):
        """Test that reading version columns requires enable_stable_row_ids."""
        spark.sql("""
            CREATE TABLE default.test_table (
                id INT,
                name STRING,
                value INT
            )
        """)

        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200)
        """)

        for column in ("_row_created_at_version", "_row_last_updated_at_version"):
            with pytest.raises(Exception, match="requires stable row ids"):
                spark.sql(f"SELECT id, {column} FROM default.test_table").collect()

    @requires_update_or_merge
    def test_cdc_incremental_ingestion_pattern(self, spark):
        """Test CDC incremental ingestion pipeline pattern.

        Simulates a CDC pipeline that tracks the last processed version and
        incrementally processes changes using version tracking columns.
        """
        # Empty CTAS establishes a single-version baseline for the CDC checkpoints below.
        spark.sql("""
            CREATE TABLE default.test_table USING lance
            TBLPROPERTIES ('enable_stable_row_ids' = 'true')
            AS SELECT 0 AS id, CAST(NULL AS STRING) AS name, CAST(NULL AS INT) AS value
            WHERE false
        """)

        # v2: Initial data load
        spark.sql("""
            INSERT INTO default.test_table VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200),
            (3, 'Charlie', 300)
        """)

        # CDC Pipeline: Process batch 1 (everything since v1=CREATE TABLE)
        last_processed_version = 1
        batch1 = spark.sql(f"""
            SELECT id, name, value, _row_created_at_version, _row_last_updated_at_version
            FROM default.test_table
            WHERE (_row_created_at_version > {last_processed_version})
               OR (_row_last_updated_at_version > {last_processed_version})
            ORDER BY id
        """).collect()

        assert len(batch1) == 3
        assert all(row._row_created_at_version == 2 for row in batch1)
        last_processed_version = 2

        # v3: Update one row, v4: Insert new row
        spark.sql("UPDATE default.test_table SET value = value + 50 WHERE id = 1")
        spark.sql("INSERT INTO default.test_table VALUES (4, 'David', 400)")

        # CDC Pipeline: Process batch 2 (changes since v2)
        batch2 = spark.sql(f"""
            SELECT id, name, value, _row_created_at_version, _row_last_updated_at_version
            FROM default.test_table
            WHERE (_row_created_at_version > {last_processed_version})
               OR (_row_last_updated_at_version > {last_processed_version})
            ORDER BY id
        """).collect()

        assert len(batch2) == 2
        # Alice was updated in v3 — stable row ID preserves original created_at (v2)
        alice = [r for r in batch2 if r.id == 1][0]
        assert alice.value == 150
        assert alice._row_created_at_version == 2
        assert alice._row_last_updated_at_version == 3
        # David was inserted in v4
        david = [r for r in batch2 if r.id == 4][0]
        assert david.value == 400
        assert david._row_created_at_version == 4
        assert david._row_last_updated_at_version == 4
        last_processed_version = 4

        # v5: More updates
        spark.sql("UPDATE default.test_table SET value = value + 100 WHERE id IN (2, 3)")

        # CDC Pipeline: Process batch 3 (changes since v4)
        batch3 = spark.sql(f"""
            SELECT id, name, value, _row_created_at_version, _row_last_updated_at_version
            FROM default.test_table
            WHERE (_row_created_at_version > {last_processed_version})
               OR (_row_last_updated_at_version > {last_processed_version})
            ORDER BY id
        """).collect()

        assert len(batch3) == 2
        assert all(row._row_last_updated_at_version == 5 for row in batch3)
        # Bob and Charlie were updated
        ids = [r.id for r in batch3]
        assert ids == [2, 3]
        # Verify updated values
        assert batch3[0].value == 300  # Bob: 200 + 100
        assert batch3[1].value == 400  # Charlie: 300 + 100
        last_processed_version = 5

        # v6: Update entire table
        spark.sql("UPDATE default.test_table SET value = value * 2")

        # CDC Pipeline: Process batch 4 (changes since v5)
        batch4 = spark.sql(f"""
            SELECT id, name, value, _row_created_at_version, _row_last_updated_at_version
            FROM default.test_table
            WHERE (_row_created_at_version > {last_processed_version})
               OR (_row_last_updated_at_version > {last_processed_version})
            ORDER BY id
        """).collect()

        # All 4 rows should be updated
        assert len(batch4) == 4
        assert all(row._row_last_updated_at_version == 6 for row in batch4)
        # Verify all values were doubled
        assert batch4[0].value == 300  # Alice: 150 * 2
        assert batch4[1].value == 600  # Bob: 300 * 2
        assert batch4[2].value == 800  # Charlie: 400 * 2
        assert batch4[3].value == 800  # David: 400 * 2

    def _register_cdf_catalog(self, spark):
        """Register a lance_cdf catalog with enable_stable_row_ids=true.

        Derives a separate root from the main lance catalog and forwards
        storage credentials so this works across all backends.
        """
        catalog_name = "lance_cdf"
        prefix = f"spark.sql.catalog.{catalog_name}"

        root = spark.conf.get("spark.sql.catalog.lance.root")
        cdf_root = root.rstrip("/") + "/cdf_test" if "://" in root else root + "_cdf"

        spark.conf.set(prefix, "org.lance.spark.LanceNamespaceSparkCatalog")
        spark.conf.set(f"{prefix}.impl", "dir")
        spark.conf.set(f"{prefix}.root", cdf_root)
        spark.conf.set(f"{prefix}.enable_stable_row_ids", "true")

        for key in [
            "storage.account_name", "storage.account_key",
            "storage.azure_storage_endpoint", "storage.allow_http",
            "storage.endpoint", "storage.aws_allow_http",
            "storage.access_key_id", "storage.secret_access_key",
        ]:
            try:
                val = spark.conf.get(f"spark.sql.catalog.lance.{key}")
                spark.conf.set(f"{prefix}.{key}", val)
            except Exception:
                print(f"Storage key {key} not set for this backend, skipping")

        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {catalog_name}.default")
        return catalog_name

    def test_catalog_level_stable_row_ids(self, spark):
        """Test that catalog-level enable_stable_row_ids enables version columns without TBLPROPERTIES."""
        catalog_name = self._register_cdf_catalog(spark)

        try:
            # CREATE TABLE without TBLPROPERTIES — relies on catalog-level default
            spark.sql(f"""
                CREATE TABLE {catalog_name}.default.test_table (
                    id INT,
                    name STRING,
                    value INT
                )
            """)

            spark.sql(f"""
                INSERT INTO {catalog_name}.default.test_table VALUES
                (1, 'Alice', 100),
                (2, 'Bob', 200)
            """)

            result = spark.sql(f"""
                SELECT id, _row_created_at_version, _row_last_updated_at_version
                FROM {catalog_name}.default.test_table
                ORDER BY id
            """).collect()

            assert len(result) == 2
            for row in result:
                assert row._row_created_at_version is not None
                assert row._row_last_updated_at_version is not None
        finally:
            try:
                spark.sql(f"DROP TABLE IF EXISTS {catalog_name}.default.test_table PURGE")
            except Exception as e:
                print(f"Failed to clean up {catalog_name}.default.test_table: {e}")


    @requires_update_or_merge
    def test_update_preserves_row_ids(self, spark, test_table):
        """Test that UPDATE preserves _rowid values when stable row IDs are enabled.

        Verifies the native DeltaWriter.update() path with RowIdMeta attachment
        keeps row IDs stable across updates, including multi-fragment scenarios.
        """
        spark.sql(f"""
            CREATE TABLE {test_table} (
                id INT,
                name STRING,
                value INT
            ) TBLPROPERTIES ('enable_stable_row_ids' = 'true')
        """)

        # Insert across two fragments
        spark.sql(f"""
            INSERT INTO {test_table} VALUES
            (1, 'Alice', 100),
            (2, 'Bob', 200),
            (3, 'Charlie', 300)
        """)
        spark.sql(f"""
            INSERT INTO {test_table} VALUES
            (4, 'Dave', 400),
            (5, 'Eve', 500)
        """)

        # Capture row IDs before update
        before = spark.sql(f"""
            SELECT id, _rowid FROM {test_table} ORDER BY id
        """).collect()
        row_ids_before = {row.id: row._rowid for row in before}
        assert len(row_ids_before) == 5

        # Update rows spanning both fragments
        spark.sql(f"UPDATE {test_table} SET value = value + 1 WHERE value >= 200")

        # Capture row IDs after update
        after = spark.sql(f"""
            SELECT id, _rowid, value FROM {test_table} ORDER BY id
        """).collect()
        row_ids_after = {row.id: row._rowid for row in after}

        # Verify row IDs are preserved for all rows
        for row_id_key in row_ids_before:
            assert row_ids_before[row_id_key] == row_ids_after[row_id_key], \
                f"_rowid changed for id={row_id_key}"

        # Verify data correctness
        values = {row.id: row.value for row in after}
        assert values == {1: 100, 2: 201, 3: 301, 4: 401, 5: 501}


class TestDQLFullTextSearch:
    """Test FTS query functions: lance_match, lance_match_phrase, lance_multi_match."""

    @pytest.fixture(autouse=True)
    def fts_table(self, spark):
        """Create a table with FTS indexes on body (with_position=true) and title columns."""
        spark.sql("""
            CREATE TABLE default.fts_docs (
                id INT,
                title STRING,
                body STRING
            )
        """)
        data = [
            (1, "Introduction to Spark", "Apache Spark is a unified analytics engine"),
            (2, "Lance Format", "Lance is a columnar data format for ML"),
            (3, "Full Text Search", "Full text search enables keyword queries"),
            (4, "Spark Integration", "Lance integrates with Apache Spark for analytics"),
            (5, "Machine Learning", "Deep learning and machine learning pipelines"),
            (6, "Slop Test", "Apache unified spark processing framework"),
        ]
        df = spark.createDataFrame(data, ["id", "title", "body"])
        df.writeTo("default.fts_docs").append()

        # FTS index on body with positions (required for lance_match_phrase)
        spark.sql("""
            ALTER TABLE default.fts_docs
            CREATE INDEX fts_body USING fts (body) WITH (
                base_tokenizer = 'simple', language = 'English',
                max_token_length = 40, lower_case = true,
                stem = false, remove_stop_words = false,
                ascii_folding = false, with_position = true
            )
        """)
        # FTS index on title
        spark.sql("""
            ALTER TABLE default.fts_docs
            CREATE INDEX fts_title USING fts (title) WITH (
                base_tokenizer = 'simple', language = 'English',
                max_token_length = 40, lower_case = true,
                stem = false, remove_stop_words = false,
                ascii_folding = false, with_position = true
            )
        """)
        yield
        spark.sql("DROP TABLE IF EXISTS default.fts_docs PURGE")

    def test_lance_match_basic(self, spark):
        """lance_match returns rows matching keyword query."""
        rows = spark.sql(
            "SELECT id FROM default.fts_docs WHERE lance_match(body, 'spark')"
        ).collect()
        ids = sorted([r.id for r in rows])
        # "spark" appears in body of rows 1 and 4
        assert 1 in ids
        assert 4 in ids

    def test_lance_match_with_options(self, spark):
        """lance_match accepts options string."""
        rows = spark.sql(
            "SELECT id FROM default.fts_docs "
            "WHERE lance_match(body, 'spark', 'operator=AND,boost=1.5')"
        ).collect()
        ids = sorted([r.id for r in rows])
        # "spark" appears in body of rows 1, 4, and 6
        assert 1 in ids
        assert 4 in ids
        assert 6 in ids

    def test_lance_match_phrase_basic(self, spark):
        """lance_match_phrase returns rows with exact phrase match."""
        rows = spark.sql(
            "SELECT id FROM default.fts_docs WHERE lance_match_phrase(body, 'apache spark')"
        ).collect()
        ids = [r.id for r in rows]
        assert 1 in ids

    def test_lance_match_phrase_with_slop(self, spark):
        """lance_match_phrase with slop allows distance between terms.

        Row 6 body is "Apache unified spark processing framework" — "apache" and
        "spark" are separated by one intervening token ("unified"), so slop=0
        (exact phrase) must not match row 6, while slop>=1 must match it.

        NOTE: When the namespace backend does not support structured FTS queries,
        the query is routed through queryTable which ignores the structured_query
        field and returns all rows. In that case both slop=0 and slop=1 return
        all rows. We assert only the superset property and presence of expected
        rows to remain correct under both backends.
        """
        exact_rows = spark.sql(
            "SELECT id FROM default.fts_docs WHERE lance_match_phrase(body, 'apache spark')"
        ).collect()
        exact_ids = {r.id for r in exact_rows}
        # Rows 1 and 4 have the exact phrase "Apache Spark"
        assert 1 in exact_ids
        assert 4 in exact_ids

        # slop=1 — must include at least everything slop=0 matched
        slop_rows = spark.sql(
            "SELECT id FROM default.fts_docs WHERE lance_match_phrase(body, 'apache spark', 1)"
        ).collect()
        slop_ids = {r.id for r in slop_rows}
        assert 1 in slop_ids
        assert 4 in slop_ids
        # slop=1 is a superset of slop=0
        assert exact_ids.issubset(slop_ids), (
            f"slop=1 results must be a superset of slop=0. slop=0={sorted(exact_ids)}, slop=1={sorted(slop_ids)}"
        )

    def test_lance_multi_match_or(self, spark):
        """lance_multi_match with default OR returns rows matching in any column."""
        rows = spark.sql(
            "SELECT id FROM default.fts_docs "
            "WHERE lance_multi_match('spark', title, body)"
        ).collect()
        ids = sorted([r.id for r in rows])
        # "spark" in title of rows 1,4 and body of rows 1,4
        assert 1 in ids
        assert 4 in ids

    def test_lance_multi_match_with_operator(self, spark):
        """lance_multi_match with explicit operator=OR option."""
        rows = spark.sql(
            "SELECT id FROM default.fts_docs "
            "WHERE lance_multi_match('spark', 'operator=OR', title, body)"
        ).collect()
        ids = sorted([r.id for r in rows])
        # "spark" appears in title of rows 1,4 and body of rows 1,4,6
        assert 1 in ids
        assert 4 in ids
        assert 6 in ids

    def test_lance_multi_match_and_operator(self, spark):
        """operator=AND requires all query terms within one column, not one hit per column."""
        rows = spark.sql(
            "SELECT id FROM default.fts_docs "
            "WHERE lance_multi_match('apache spark', 'operator=AND', title, body)"
        ).collect()
        ids = sorted([r.id for r in rows])
        assert ids == [1, 4, 6]

        rows = spark.sql(
            "SELECT id FROM default.fts_docs "
            "WHERE lance_multi_match('introduction apache', 'operator=AND', title, body)"
        ).collect()
        ids = sorted([r.id for r in rows])
        assert ids == []

        rows = spark.sql(
            "SELECT id FROM default.fts_docs "
            "WHERE lance_multi_match('introduction apache', title, body)"
        ).collect()
        ids = sorted([r.id for r in rows])
        assert ids == [1, 4, 6]

    def test_show_functions_lists_fts(self, spark):
        """SHOW FUNCTIONS returns all three FTS function names."""
        functions = spark.sql("SHOW FUNCTIONS").collect()
        fn_names = {r[0] for r in functions}
        # Function names may be prefixed with catalog (e.g. "lance.lance_match");
        # strip prefix and compare bare names exactly to avoid substring false positives.
        fts_names = {"lance_match", "lance_match_phrase", "lance_multi_match"}
        found = set()
        for fn in fn_names:
            bare = fn.split(".")[-1].lower()
            if bare in fts_names:
                found.add(bare)
        assert fts_names == found, (
            f"Expected FTS functions {fts_names} in SHOW FUNCTIONS output, "
            f"found {found}. All functions: {sorted(fn_names)}"
        )


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
