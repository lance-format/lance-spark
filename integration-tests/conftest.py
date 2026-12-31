"""
Shared fixtures for Lance-Spark integration tests.

Fixtures defined here are available to all test modules under integration-tests/.

The ``spark`` fixture is parameterized over storage backends (local filesystem,
Azurite, MinIO, and optionally Azure Blob Storage or LanceDB Cloud) so that every test is
automatically exercised against all available backends.
"""

import http.client
import json
import os
import socket
import subprocess
import threading
import time
import uuid
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from pyspark.sql import SparkSession


def pytest_configure(config):
    config.addinivalue_line("markers", "requires_rest: test only runs on REST-based backends")
    config.addinivalue_line(
        "markers",
        "rest_dir_compatible: test can run against a local REST namespace backed by dir",
    )


# ---------------------------------------------------------------------------
# Azurite (Azure Blob Storage emulator) configuration
# ---------------------------------------------------------------------------
AZURITE_BLOB_PORT = 10100  # Avoid conflict with Thrift server on 10000
AZURITE_ACCOUNT_NAME = "devstoreaccount1"
AZURITE_ACCOUNT_KEY = (
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsu"
    "Fq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)
AZURITE_CONTAINER = "lance-test"


@pytest.fixture(scope="session")
def azurite(tmp_path_factory):
    """Start Azurite blob service, create the test container, and yield config.

    This fixture is **not** autouse — it only runs when a test explicitly
    depends on it (directly or transitively via the ``spark`` fixture).
    """
    proc = subprocess.Popen(
        [
            "azurite-blob",
            "--blobHost", "0.0.0.0",
            "--blobPort", str(AZURITE_BLOB_PORT),
            "--location", str(tmp_path_factory.mktemp("azurite")),
            "--skipApiVersionCheck",
            "--silent",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    # Poll until the blob service is healthy (up to 30 s).
    # Azurite returns HTTP 400 on the root URL, which is fine — any HTTP
    # response means the server is up.
    blob_url = f"http://127.0.0.1:{AZURITE_BLOB_PORT}"
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            urllib.request.urlopen(blob_url, timeout=1)
            break
        except urllib.error.HTTPError:
            break  # Server is responding (400 from Azurite is expected)
        except (urllib.error.URLError, OSError):
            if proc.poll() is not None:
                raise RuntimeError("azurite-blob exited unexpectedly")
            time.sleep(0.5)
    else:
        _stop_process(proc)
        raise RuntimeError("azurite-blob did not become healthy within 30 s")

    # Create the blob container using the Azure SDK.
    from azure.storage.blob import BlobServiceClient

    conn_str = (
        f"DefaultEndpointsProtocol=http;"
        f"AccountName={AZURITE_ACCOUNT_NAME};"
        f"AccountKey={AZURITE_ACCOUNT_KEY};"
        f"BlobEndpoint=http://127.0.0.1:{AZURITE_BLOB_PORT}/{AZURITE_ACCOUNT_NAME};"
    )
    blob_service = BlobServiceClient.from_connection_string(conn_str)
    blob_service.create_container(AZURITE_CONTAINER)

    yield {
        "account_name": AZURITE_ACCOUNT_NAME,
        "account_key": AZURITE_ACCOUNT_KEY,
        "container": AZURITE_CONTAINER,
        "port": AZURITE_BLOB_PORT,
        "endpoint": f"http://127.0.0.1:{AZURITE_BLOB_PORT}/{AZURITE_ACCOUNT_NAME}",
    }

    _stop_process(proc)


@pytest.fixture
def rotating_azure_namespace(request, spark):
    if spark._lance_backend != "azurite":
        pytest.skip("credential rotation requires Azurite")

    from azure.storage.blob import (
        AccessPolicy, ContainerClient, ContainerSasPermissions, generate_container_sas,
    )

    az = request.getfixturevalue("azurite")
    client = ContainerClient(
        account_url=az["endpoint"],
        container_name=az["container"],
        credential=az["account_key"],
    )
    expiry = datetime.now(timezone.utc) + timedelta(hours=1)
    permissions = ContainerSasPermissions(read=True, write=True, delete=True, list=True)
    policy_ids = [uuid.uuid4().hex, uuid.uuid4().hex]
    policies = {
        policy_id: AccessPolicy(permission=permissions, expiry=expiry)
        for policy_id in policy_ids
    }
    client.set_container_access_policy(policies)
    tokens = [
        generate_container_sas(
            az["account_name"], az["container"], account_key=az["account_key"],
            policy_id=policy_id,
        )
        for policy_id in policy_ids
    ]
    expired_token = generate_container_sas(
        az["account_name"], az["container"], account_key=az["account_key"],
        permission=permissions, expiry=datetime.now(timezone.utc) - timedelta(days=1),
    )
    state = {
        "generation": 0, "renewals": 0, "old_reads": 0, "new_writes": 0,
        "location": None, "expired_token": expired_token, "retired_token": tokens[0],
        "errors": [],
    }
    lock = threading.Lock()
    upstream = urllib.parse.urlsplit(az["endpoint"])

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))))
            if not urllib.parse.urlsplit(self.path).path.endswith("/describe"):
                self.send_error(404)
                return
            with lock:
                options = dict(state["storage_options"])
                if request.get("vend_credentials"):
                    state["renewals"] += 1
                    options["sas_token"] = tokens[state["generation"]]
                else:
                    options["sas_token"] = expired_token
            body = json.dumps({
                "location": state["location"], "storage_options": options,
            }).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def forward(self):
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            headers = dict(self.headers)
            headers["Host"] = upstream.netloc
            connection = http.client.HTTPConnection(upstream.netloc, timeout=30)
            try:
                connection.request(self.command, self.path, body, headers)
                response = connection.getresponse()
                content = response.read()
                if 200 <= response.status < 300:
                    query = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                    signature = query.get("sig")
                    old_signature = urllib.parse.parse_qs(tokens[0])["sig"]
                    new_signature = urllib.parse.parse_qs(tokens[1])["sig"]
                    if ".lance" in urllib.parse.urlsplit(self.path).path:
                        with lock:
                            if self.command == "GET" and signature == old_signature:
                                state["old_reads"] += 1
                                if state["generation"] == 0:
                                    # Revoke after a real data read, not during dataset opening.
                                    client.set_container_access_policy(
                                        {policy_ids[1]: policies[policy_ids[1]]}
                                    )
                                    state["generation"] = 1
                            if self.command == "PUT" and signature == new_signature:
                                state["new_writes"] += 1
                self.send_response(response.status)
                for name, value in response.getheaders():
                    if name.lower() not in ("connection", "transfer-encoding", "content-length"):
                        self.send_header(name, value)
                self.send_header(
                    "Content-Length",
                    response.getheader("Content-Length", "0")
                    if self.command == "HEAD" else str(len(content)),
                )
                self.end_headers()
                if self.command != "HEAD":
                    self.wfile.write(content)
            except Exception as error:
                state["errors"].append(type(error).__name__)
                raise
            finally:
                connection.close()

        do_GET = do_HEAD = do_PUT = do_DELETE = forward

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    state["uri"] = f"http://127.0.0.1:{server.server_port}"
    state["storage_options"] = {
        "account_name": az["account_name"],
        "azure_storage_endpoint": state["uri"] + upstream.path,
        "allow_http": "true",
        "expires_at_millis": "0",
        "refresh_offset_millis": "0",
    }
    state["blob_url"] = f"{state['uri']}{upstream.path}/{az['container']}"
    thread.start()
    try:
        with urllib.request.urlopen(
            state["blob_url"] + "?restype=container&comp=list&" + tokens[0], timeout=10,
        ):
            pass
        yield state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        client.set_container_access_policy({})
        client.close()


# ---------------------------------------------------------------------------
# MinIO (S3-compatible storage) configuration
# ---------------------------------------------------------------------------
MINIO_PORT = 9000
MINIO_CONSOLE_PORT = 9001
MINIO_ROOT_USER = "minioadmin"
MINIO_ROOT_PASSWORD = "minioadmin"
MINIO_BUCKET = "lance-test"


@pytest.fixture(scope="session")
def minio():
    """Start MinIO server, create the test bucket, and yield config.

    This fixture is **not** autouse — it only runs when a test explicitly
    depends on it (directly or transitively via the ``spark`` fixture).
    """
    import os

    env = os.environ.copy()
    env["MINIO_ROOT_USER"] = MINIO_ROOT_USER
    env["MINIO_ROOT_PASSWORD"] = MINIO_ROOT_PASSWORD

    proc = subprocess.Popen(
        [
            "minio", "server", "/tmp/minio-data",
            "--address", f":{MINIO_PORT}",
            "--console-address", f":{MINIO_CONSOLE_PORT}",
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=env,
    )

    # Poll until the MinIO health endpoint responds (up to 30 s).
    health_url = f"http://127.0.0.1:{MINIO_PORT}/minio/health/live"
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        try:
            urllib.request.urlopen(health_url, timeout=1)
            break
        except (urllib.error.URLError, OSError):
            if proc.poll() is not None:
                raise RuntimeError("minio exited unexpectedly")
            time.sleep(0.5)
    else:
        _stop_process(proc)
        raise RuntimeError("minio did not become healthy within 30 s")

    # Create the test bucket using boto3.
    import boto3

    s3 = boto3.client(
        "s3",
        endpoint_url=f"http://127.0.0.1:{MINIO_PORT}",
        aws_access_key_id=MINIO_ROOT_USER,
        aws_secret_access_key=MINIO_ROOT_PASSWORD,
    )
    s3.create_bucket(Bucket=MINIO_BUCKET)

    yield {
        "endpoint": f"http://127.0.0.1:{MINIO_PORT}",
        "access_key": MINIO_ROOT_USER,
        "secret_key": MINIO_ROOT_PASSWORD,
        "bucket": MINIO_BUCKET,
        "port": MINIO_PORT,
    }

    _stop_process(proc)


# ---------------------------------------------------------------------------
# Parameterized Spark session (runs every test against each backend)
# ---------------------------------------------------------------------------
CATALOG = "lance"

# LanceDB Cloud configuration (optional – set env vars to enable)
LANCEDB_DB = os.environ.get("LANCEDB_DB")
LANCEDB_API_KEY = os.environ.get("LANCEDB_API_KEY")
LANCEDB_HOST_OVERRIDE = os.environ.get("LANCEDB_HOST_OVERRIDE")
LANCEDB_REGION = os.environ.get("LANCEDB_REGION", "us-east-1")
LANCE_SPARK_REST_URI = os.environ.get("LANCE_SPARK_REST_URI")
LANCE_SPARK_REST_API_KEY = os.environ.get("LANCE_SPARK_REST_API_KEY")
LANCE_SPARK_REST_DATABASE = os.environ.get("LANCE_SPARK_REST_DATABASE")
LANCE_SPARK_START_REST_DIR = os.environ.get("LANCE_SPARK_START_REST_DIR", "").lower() in (
    "1",
    "true",
    "yes",
)
_TEST_DIR = os.path.dirname(os.path.abspath(__file__))
LANCE_SPARK_DATA_ROOT = os.environ.get(
    "LANCE_SPARK_DATA_ROOT",
    os.path.join(_TEST_DIR, ".data"),
)
LANCE_SPARK_REST_DIR_ROOT = os.environ.get(
    "LANCE_SPARK_REST_DIR_ROOT",
    os.path.join(_TEST_DIR, ".rest-data"),
)
LANCE_SPARK_JARS = os.environ.get("LANCE_SPARK_JARS")
LANCE_SPARK_REST_DIR_PORT = int(os.environ.get("LANCE_SPARK_REST_DIR_PORT") or "10024")
AWS_S3_BUCKET_NAME = os.environ.get("AWS_S3_BUCKET_NAME")
AWS_REGION = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION") or "us-east-1"
AWS_GLUE_CATALOG_ID = os.environ.get("AWS_GLUE_CATALOG_ID")
AWS_GLUE_ENDPOINT = os.environ.get("AWS_GLUE_ENDPOINT")
AWS_ACCESS_KEY_ID = os.environ.get("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.environ.get("AWS_SECRET_ACCESS_KEY")
AWS_SESSION_TOKEN = os.environ.get("AWS_SESSION_TOKEN")
AWS_GLUE_ROOT = os.environ.get("AWS_GLUE_ROOT") or (
    f"s3://{AWS_S3_BUCKET_NAME}/lance_spark_glue_test_{uuid.uuid4().hex[:8]}"
    if AWS_S3_BUCKET_NAME
    else None
)
AZURE_STORAGE_ACCOUNT = os.environ.get("AZURE_STORAGE_ACCOUNT")
AZURE_STORAGE_KEY = os.environ.get("AZURE_STORAGE_KEY")
AZURE_STORAGE_CONTAINER = os.environ.get("AZURE_STORAGE_CONTAINER")
AZURE_TEST_PREFIX = os.environ.get("AZURE_TEST_PREFIX") or (
    f"lance_spark_test_{uuid.uuid4().hex}"
)

_all_backends = ["local", "azurite", "minio"]
if LANCEDB_DB and LANCEDB_API_KEY:
    _all_backends.append("lancedb")
if LANCE_SPARK_REST_URI or LANCE_SPARK_START_REST_DIR:
    _all_backends.append("rest-dir")
if AWS_S3_BUCKET_NAME:
    _all_backends.append("glue")
if AZURE_STORAGE_CONTAINER:
    _all_backends.append("azure")
_backends = os.environ.get("TEST_BACKENDS", ",".join(_all_backends)).split(",")

if "azure" in _backends:
    missing = [
        name for name in (
            "AZURE_STORAGE_ACCOUNT", "AZURE_STORAGE_KEY", "AZURE_STORAGE_CONTAINER",
        )
        if not os.environ.get(name)
    ]
    if missing:
        raise pytest.UsageError(f"Azure backend requires: {', '.join(missing)}")


def pytest_report_header(config):
    lines = [f"lance spark backends: {','.join(_backends)}"]
    if "glue" in _backends:
        lines.append(f"aws glue root: {AWS_GLUE_ROOT}")
        lines.append(f"aws region: {AWS_REGION}")
    if "azure" in _backends:
        lines.append(f"azure root: az://{AZURE_STORAGE_CONTAINER}/{AZURE_TEST_PREFIX}")
    return lines


@pytest.fixture(scope="module", params=_backends)
def spark(request):
    """Create a Spark session configured with Lance catalog.

    Parameterized across storage backends so the full test suite runs against
    each one:

    - **local** – local filesystem at ``LANCE_SPARK_DATA_ROOT`` (default ``integration-tests/.data``)
    - **azurite** – Azure Blob Storage via the Azurite emulator
    - **azure** – real Azure Blob Storage (requires ``AZURE_STORAGE_ACCOUNT``,
      ``AZURE_STORAGE_KEY``, and an existing ``AZURE_STORAGE_CONTAINER``)
    - **minio** – S3-compatible storage via the MinIO emulator
    - **lancedb** – LanceDB Cloud via REST API (requires ``LANCEDB_DB`` and
      ``LANCEDB_API_KEY`` env vars; skipped otherwise)
    - **rest-dir** – local REST namespace backed by a directory namespace
      (requires ``LANCE_SPARK_REST_URI`` and compatible tests)
    - **glue** – AWS Glue Data Catalog with S3 storage (requires
      ``AWS_S3_BUCKET_NAME`` and AWS credentials from the default AWS provider
      chain)
    """
    backend = request.param

    builder = (
        SparkSession.builder
        .appName("LanceSparkTests")
        .master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config(
            f"spark.sql.catalog.{CATALOG}",
            "org.lance.spark.LanceNamespaceSparkCatalog",
        )
        .config(
            "spark.sql.extensions",
            "org.lance.spark.extensions.LanceSparkSessionExtensions",
        )
        .config(
            f"spark.sql.catalog.{CATALOG}.index_cache_backend",
            "moka://?capacity=16777216",
        )
        .config(
            f"spark.sql.catalog.{CATALOG}.metadata_cache_backend",
            "moka://?capacity=8388608",
        )
    )
    if LANCE_SPARK_JARS:
        builder = builder.config("spark.jars", LANCE_SPARK_JARS)

    if backend == "lancedb":
        uri = LANCEDB_HOST_OVERRIDE or (
            f"https://{LANCEDB_DB}.{LANCEDB_REGION}.api.lancedb.com"
        )
        builder = (
            builder
            .config(f"spark.sql.catalog.{CATALOG}.impl", "rest")
            .config(f"spark.sql.catalog.{CATALOG}.uri", uri)
            .config(
                f"spark.sql.catalog.{CATALOG}.headers.x-api-key", LANCEDB_API_KEY,
            )
            .config(
                f"spark.sql.catalog.{CATALOG}.headers.x-lancedb-database", LANCEDB_DB,
            )
        )
    elif backend == "rest-dir":
        rest_dir = request.getfixturevalue("rest_dir_namespace")

        builder = (
            builder
            .config(f"spark.sql.catalog.{CATALOG}.impl", "rest")
            .config(f"spark.sql.catalog.{CATALOG}.uri", rest_dir["uri"])
        )
        if LANCE_SPARK_REST_API_KEY:
            builder = builder.config(
                f"spark.sql.catalog.{CATALOG}.headers.x-api-key",
                LANCE_SPARK_REST_API_KEY,
            )
        if LANCE_SPARK_REST_DATABASE:
            builder = builder.config(
                f"spark.sql.catalog.{CATALOG}.headers.x-lancedb-database",
                LANCE_SPARK_REST_DATABASE,
            )
    elif backend == "glue":
        if not AWS_S3_BUCKET_NAME or not AWS_GLUE_ROOT:
            pytest.skip("AWS_S3_BUCKET_NAME is required for Glue backend")

        builder = (
            builder
            .config(f"spark.sql.catalog.{CATALOG}.impl", "glue")
            .config(f"spark.sql.catalog.{CATALOG}.root", AWS_GLUE_ROOT)
            .config(f"spark.sql.catalog.{CATALOG}.region", AWS_REGION)
            .config(f"spark.sql.catalog.{CATALOG}.storage.region", AWS_REGION)
        )

        if AWS_GLUE_CATALOG_ID:
            builder = builder.config(
                f"spark.sql.catalog.{CATALOG}.catalog_id", AWS_GLUE_CATALOG_ID,
            )
        if AWS_GLUE_ENDPOINT:
            builder = builder.config(
                f"spark.sql.catalog.{CATALOG}.endpoint", AWS_GLUE_ENDPOINT,
            )
        if AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY:
            builder = (
                builder
                .config(f"spark.sql.catalog.{CATALOG}.access_key_id", AWS_ACCESS_KEY_ID)
                .config(f"spark.sql.catalog.{CATALOG}.secret_access_key", AWS_SECRET_ACCESS_KEY)
                .config(f"spark.sql.catalog.{CATALOG}.storage.access_key_id", AWS_ACCESS_KEY_ID)
                .config(f"spark.sql.catalog.{CATALOG}.storage.secret_access_key", AWS_SECRET_ACCESS_KEY)
            )
        if AWS_SESSION_TOKEN:
            builder = (
                builder
                .config(f"spark.sql.catalog.{CATALOG}.session_token", AWS_SESSION_TOKEN)
                .config(f"spark.sql.catalog.{CATALOG}.storage.session_token", AWS_SESSION_TOKEN)
            )
    else:
        builder = builder.config(f"spark.sql.catalog.{CATALOG}.impl", "dir")

        if backend == "local":
            os.makedirs(LANCE_SPARK_DATA_ROOT, exist_ok=True)
            builder = builder.config(
                f"spark.sql.catalog.{CATALOG}.root", LANCE_SPARK_DATA_ROOT,
            )
        elif backend == "azurite":
            az = request.getfixturevalue("azurite")
            builder = (
                builder
                .config(f"spark.sql.catalog.{CATALOG}.root", f"az://{az['container']}")
                .config(f"spark.sql.catalog.{CATALOG}.storage.account_name", az["account_name"])
                .config(f"spark.sql.catalog.{CATALOG}.storage.account_key", az["account_key"])
                .config(
                    f"spark.sql.catalog.{CATALOG}.storage.azure_storage_endpoint", az["endpoint"],
                )
                .config(f"spark.sql.catalog.{CATALOG}.storage.allow_http", "true")
            )
        elif backend == "azure":
            builder = (
                builder
                .config(
                    f"spark.sql.catalog.{CATALOG}.root",
                    f"az://{AZURE_STORAGE_CONTAINER}/{AZURE_TEST_PREFIX}",
                )
                .config(f"spark.sql.catalog.{CATALOG}.storage.account_name", AZURE_STORAGE_ACCOUNT)
                .config(f"spark.sql.catalog.{CATALOG}.storage.account_key", AZURE_STORAGE_KEY)
            )
        elif backend == "minio":
            s3 = request.getfixturevalue("minio")
            builder = (
                builder
                .config(f"spark.sql.catalog.{CATALOG}.root", f"s3://{s3['bucket']}")
                .config(f"spark.sql.catalog.{CATALOG}.storage.endpoint", s3["endpoint"])
                .config(f"spark.sql.catalog.{CATALOG}.storage.aws_allow_http", "true")
                .config(f"spark.sql.catalog.{CATALOG}.storage.access_key_id", s3["access_key"])
                .config(f"spark.sql.catalog.{CATALOG}.storage.secret_access_key", s3["secret_key"])
                .config(f"spark.sql.catalog.{CATALOG}.storage.region", "us-east-1")
            )

    session = builder.getOrCreate()
    session.sql(f"SET spark.sql.defaultCatalog={CATALOG}")
    # Create default namespace for multi-level namespace mode
    session.sql("CREATE NAMESPACE IF NOT EXISTS default")
    # Store backend name for marker-based test skipping
    session._lance_backend = backend
    yield session
    session.stop()


@pytest.fixture(scope="session")
def rest_dir_namespace():
    """Provide a REST namespace backed by the local directory namespace."""
    if not LANCE_SPARK_START_REST_DIR:
        if not LANCE_SPARK_REST_URI:
            pytest.skip("LANCE_SPARK_REST_URI is required for rest-dir backend")
        yield {"uri": LANCE_SPARK_REST_URI}
        return

    os.makedirs(LANCE_SPARK_REST_DIR_ROOT, exist_ok=True)
    uri = LANCE_SPARK_REST_URI or f"http://127.0.0.1:{LANCE_SPARK_REST_DIR_PORT}"
    parsed = urllib.parse.urlparse(uri)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or LANCE_SPARK_REST_DIR_PORT
    log_path = "/tmp/lance-rest-dir-namespace.log"
    test_dir = os.path.dirname(os.path.abspath(__file__))
    spark_home = os.environ.get("SPARK_HOME")
    if not spark_home:
        raise RuntimeError("SPARK_HOME is required to start the REST directory namespace")
    extra_jars = LANCE_SPARK_JARS.replace(",", ":") + ":" if LANCE_SPARK_JARS else ""
    classpath = os.environ.get(
        "LANCE_SPARK_REST_CLASSPATH",
        f"{test_dir}:{extra_jars}{spark_home}/jars/*",
    )

    with open(log_path, "w", encoding="utf-8") as log:
        proc = subprocess.Popen(
            [
                "java",
                "-cp",
                classpath,
                "LanceRestDirNamespaceServer",
                LANCE_SPARK_REST_DIR_ROOT,
                "127.0.0.1",
                str(port),
            ],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            _wait_for_tcp(host, port, proc, "Lance REST directory namespace")
            yield {"uri": uri}
        finally:
            _stop_process(proc)


@pytest.fixture
def test_table(request, spark):
    """Provide a unique table name for each test to avoid isolation issues.

    Usage: def test_foo(spark, test_table):
               spark.sql(f"CREATE TABLE {test_table} ...")
    """
    # Create unique table name from test name (sanitize special chars)
    test_name = request.node.name.replace("[", "_").replace("]", "_").replace("-", "_")
    table_name = f"default.test_{test_name}"

    # Cleanup before test
    spark.sql(f"DROP TABLE IF EXISTS {table_name} PURGE")

    yield table_name

    # Cleanup after test
    spark.sql(f"DROP TABLE IF EXISTS {table_name} PURGE")


@pytest.fixture(autouse=True)
def _skip_by_backend(request, spark):
    """Auto-skip tests marked ``requires_rest`` on non-REST backends."""
    backend = getattr(spark, "_lance_backend", None)
    if backend == "rest-dir" and not request.node.get_closest_marker("rest_dir_compatible"):
        pytest.skip("rest-dir backend is only enabled for compatible tests")
    if request.node.get_closest_marker("requires_rest"):
        if backend not in ("lancedb", "rest-dir"):
            pytest.skip("requires REST-based backend")


@pytest.fixture(autouse=True)
def cleanup_tables(spark):
    """Clean up test tables before and after each test."""
    spark.sql("DROP TABLE IF EXISTS default.test_table PURGE")
    spark.sql("DROP TABLE IF EXISTS default.test_table_renamed PURGE")
    spark.sql("DROP TABLE IF EXISTS default.test_table_new PURGE")
    spark.sql("DROP TABLE IF EXISTS default.nested_index_table PURGE")
    spark.sql("DROP TABLE IF EXISTS default.employees PURGE")
    spark.sql("DROP TABLE IF EXISTS default.test_blob_v2 PURGE")
    spark.sql("DROP TABLE IF EXISTS default.test_blob_v2_bad_insert PURGE")
    spark.sql("DROP TABLE IF EXISTS default.fts_docs PURGE")
    # TODO - reenable once `tableExists` works on Spark 4.0
    #spark.catalog.dropTempView("source") if spark.catalog.tableExists("source") else None
    #spark.catalog.dropTempView("tmp_view") if spark.catalog.tableExists("tmp_view") else None
    spark.catalog.dropTempView("source")
    spark.catalog.dropTempView("tmp_view")
    yield
    spark.sql("DROP TABLE IF EXISTS default.test_table PURGE")
    spark.sql("DROP TABLE IF EXISTS default.test_table_renamed PURGE")
    spark.sql("DROP TABLE IF EXISTS default.test_table_new PURGE")
    spark.sql("DROP TABLE IF EXISTS default.nested_index_table PURGE")
    spark.sql("DROP TABLE IF EXISTS default.employees PURGE")
    spark.sql("DROP TABLE IF EXISTS default.test_blob_v2 PURGE")
    spark.sql("DROP TABLE IF EXISTS default.test_blob_v2_bad_insert PURGE")
    spark.sql("DROP TABLE IF EXISTS default.fts_docs PURGE")
    # TODO - reenable once `tableExists` works on Spark 4.0
    #spark.catalog.dropTempView("source") if spark.catalog.tableExists("source") else None
    #spark.catalog.dropTempView("tmp_view") if spark.catalog.tableExists("tmp_view") else None
    spark.catalog.dropTempView("source")
    spark.catalog.dropTempView("tmp_view")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def _stop_process(proc, timeout=10):
    """Terminate a subprocess gracefully, falling back to SIGKILL on timeout."""
    proc.terminate()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def _wait_for_tcp(host, port, proc, name, timeout=30):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with socket.create_connection((host, port), timeout=1):
                return
        except OSError:
            if proc.poll() is not None:
                raise RuntimeError(f"{name} exited unexpectedly")
            time.sleep(0.5)
    _stop_process(proc)
    raise RuntimeError(f"{name} did not become healthy within {timeout} s")
