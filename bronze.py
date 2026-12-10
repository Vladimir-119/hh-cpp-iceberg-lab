import hashlib
import json
import os
import platform
import sys
from pathlib import Path

import pyiceberg
from pyiceberg.catalog import load_catalog
from pyiceberg.types import StringType
from pyspark.sql import SparkSession


ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "data" / "hh_it_vacancies.csv"
LAKE = ROOT / "lake"
CATALOG = LAKE / "catalog.db"
WAREHOUSE = LAKE / "warehouse"
TABLE = "bronze.vacancies"
EXPECTED_ROWS = 68_770


def main():
    provenance = json.loads((SOURCE.parent / "provenance.json").read_text())
    with SOURCE.open("rb") as source_file:
        checksum = hashlib.file_digest(source_file, "sha256").hexdigest()
    if checksum != provenance["projection_sha256"]:
        raise ValueError(f"Unexpected source SHA-256: {checksum}")

    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName("HW6 vacancies bronze")
        .master("local[4]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    try:
        spark.sparkContext.setLogLevel("ERROR")
        # Spark reads the embedded CSV quotes and keeps the original fields as strings.
        raw = spark.read.csv(
            str(SOURCE),
            header=True,
            inferSchema=False,
            multiLine=True,
            escape='"',
            mode="FAILFAST",
        )
        if raw.columns != provenance["projection_fields"]:
            raise ValueError(f"Unexpected CSV columns: {raw.columns}")

        WAREHOUSE.mkdir(parents=True, exist_ok=True)
        catalog = load_catalog(
            "hw6",
            type="sql",
            uri=f"sqlite:///{CATALOG}",
            warehouse=WAREHOUSE.as_uri(),
        )
        catalog.create_namespace_if_not_exists("bronze")
        if catalog.table_exists(TABLE):
            table = catalog.load_table(TABLE)
        else:
            table = catalog.create_table(
                TABLE,
                schema=raw.limit(0).toArrow().schema,
                properties={"source.csv.sha256": checksum},
            )
        if table.properties.get("source.csv.sha256") != checksum:
            raise ValueError("Existing Bronze table was created for a different source")

        if table.current_snapshot() is None:
            # PyIceberg commits the Arrow data as Parquet files in an Iceberg snapshot.
            rows = raw.toArrow()
            if rows.num_rows != EXPECTED_ROWS:
                raise ValueError(f"Unexpected CSV row count: {rows.num_rows:,}")
            table.append(rows)

        row_count = table.scan().count()
        fields = table.schema().fields
        string_columns = sum(isinstance(field.field_type, StringType) for field in fields)
        file_formats = set(table.inspect.files().column("file_format").to_pylist())
        if row_count != EXPECTED_ROWS or string_columns != len(raw.columns):
            raise ValueError("Unexpected row count or column types after Iceberg readback")
        if file_formats != {"PARQUET"}:
            raise ValueError(f"Unexpected Iceberg file formats: {file_formats}")

        print("HW6 / BRONZE")
        print(f"Machine: {platform.system()} {platform.machine()}")
        print(f"Python: {platform.python_version()}, Spark: {spark.version}, PyIceberg: {pyiceberg.__version__}")
        print(f"Source SHA-256: {checksum}")
        print(f"Catalog: SQLite ({CATALOG.relative_to(ROOT)})")
        print(f"Iceberg table: {TABLE}")
        print(f"Rows read back: {row_count:,}")
        print(f"String columns: {string_columns}/{len(fields)}")
        print(f"Data format: {', '.join(sorted(file_formats))}")
        print(f"Snapshot ID: {table.current_snapshot().snapshot_id}")
        print(f"Metadata: {table.metadata_location}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
