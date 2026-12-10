import csv
import os
from urllib.parse import urlsplit

from pyarrow import fs
from pyiceberg.catalog import load_catalog

from bronze import LAKE, TABLE as BRONZE
from gold import (
    EVIDENCE, SALARY_THRESHOLD, SILVER, SILVER_SNAPSHOT, TABLE as GOLD, TAG,
    local_catalog, money, publish_baseline,
)
from gold_versions import MEDIAN, NEW_THRESHOLD, index_stacks, update_and_compare


BUCKET = "hh6-iceberg"
PREFIX = "warehouse"
REGION = "us-east-1"
CATALOG = LAKE / "rustfs-catalog.db"
OUTPUT = EVIDENCE / "rustfs"
BRONZE_SNAPSHOT = "source.bronze.snapshot-id"


def connect_rustfs():
    endpoint = os.environ.get("HW6_RUSTFS_ENDPOINT", "http://127.0.0.1:19000")
    url = urlsplit(endpoint)
    if url.scheme not in ("http", "https") or not url.netloc or url.path not in ("", "/"):
        raise ValueError("HW6_RUSTFS_ENDPOINT must contain the scheme, host and optional port")

    access = os.environ["RUSTFS_ACCESS_KEY"]
    secret = os.environ["RUSTFS_SECRET_KEY"]
    storage = fs.S3FileSystem(
        endpoint_override=url.netloc, scheme=url.scheme, region=REGION,
        access_key=access, secret_key=secret, force_virtual_addressing=False,
        allow_bucket_creation=True,
    )
    storage.create_dir(BUCKET)
    root = f"s3://{BUCKET}/{PREFIX}"
    catalog = load_catalog(
        "hw6-rustfs", type="sql", uri=f"sqlite:///{CATALOG}",
        warehouse=root,
        **{
            "py-io-impl": "pyiceberg.io.pyarrow.PyArrowFileIO",
            "s3.endpoint": endpoint.rstrip("/"),
            "s3.region": REGION,
            "s3.access-key-id": access,
            "s3.secret-access-key": secret,
            "s3.force-virtual-addressing": "false",
        },
    )
    return catalog, storage, root


def migrate_vacancies(catalog, name, local_table, snapshot_id, properties):
    rows = local_table.scan(snapshot_id=snapshot_id).to_arrow()
    catalog.create_namespace_if_not_exists(name.split(".")[0])
    if not catalog.table_exists(name):
        # Rebuild manifests so all embedded file locations refer to the S3 warehouse.
        with catalog.create_table_transaction(
            name, schema=local_table.schema(), partition_spec=local_table.spec(),
            properties=properties,
        ) as transaction:
            transaction.append(rows)

    result = catalog.load_table(name)
    if result.schema() != local_table.schema() or not result.spec().compatible_with(local_table.spec()):
        raise ValueError(f"{name}: schema or partition spec changed during migration")
    if any(result.properties.get(key) != value for key, value in properties.items()):
        raise ValueError(f"{name}: source properties in RustFS differ")
    if not result.scan().to_arrow().sort_by("id").equals(rows.sort_by("id")):
        raise ValueError(f"{name}: local and RustFS rows differ")
    return result


def evidence_objects(storage, root, layers):
    entries = [
        item for item in storage.get_file_info(fs.FileSelector(f"{BUCKET}/{PREFIX}", recursive=True))
        if item.type == fs.FileType.File
    ]
    objects = {f"s3://{item.path}": item.size for item in entries}
    if not objects:
        raise ValueError("No warehouse objects found in RustFS")

    print("\nHW6 / RUSTFS — S3 OBJECTS")
    print(f"Warehouse: {root}")
    print("Layer | Parquet files | Avro manifests / lists | Metadata JSON")
    for name, table in layers.items():
        prefix = f"{table.location().rstrip('/')}/"
        if not prefix.startswith(f"{root}/"):
            raise ValueError(f"Unexpected table location: {prefix}")
        active = {table.metadata_location}
        for snapshot in table.snapshots():
            active.add(snapshot.manifest_list)
            active.update(manifest.manifest_path for manifest in snapshot.manifests(table.io))
            active.update(table.inspect.files(snapshot_id=snapshot.snapshot_id)["file_path"].to_pylist())
        if not active <= objects.keys() or any(not obj.startswith(prefix) for obj in active):
            raise ValueError(f"{name}: some Iceberg files are missing from the S3 table prefix")

        paths = [location for location in sorted(objects) if location.startswith(prefix)]
        parquet = [location for location in paths if location.endswith(".parquet")]
        avro = [location for location in paths if location.endswith(".avro")]
        metadata = [location for location in paths if location.endswith(".metadata.json")]
        print(f"{name} | {len(parquet)} | {len(avro)} | {len(metadata)}")
        for location in (*parquet[:2], avro[0], table.metadata_location):
            relative = location.removeprefix(f"s3://{BUCKET}/")
            print(f"  {relative} | {objects[location]:,} bytes")

    path = OUTPUT / "05-rustfs-objects.csv"
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(("uri", "bytes"))
        writer.writerows(sorted(objects.items()))
    print(f"All {len(objects)} listed objects: {path.name}")


def verify_gold(local, remote):
    old_local = index_stacks(local.scan().use_ref(TAG).to_arrow())
    old_remote = index_stacks(remote.scan().use_ref(TAG).to_arrow())
    new_local = index_stacks(local.scan().to_arrow())
    new_remote = index_stacks(remote.scan().to_arrow())
    if old_remote != old_local or new_remote != new_local:
        raise ValueError("Local versus RustFS Gold comparison failed")

    print("\nHW6 / RUSTFS — GOLD READBACK")
    print(f"hw3, threshold 30: {len(old_remote):,} rows | local vs RustFS: MATCH")
    print(f"main, threshold 10: {len(new_remote):,} rows | local vs RustFS: MATCH")
    print("Stack | Vacancies | Salary n | hw3 median (RUB) | main median (RUB)")
    for key in ((1, ("c++",)), (2, ("c++", "c/c++")), (3, ("c++", "git", "linux"))):
        old, new = old_remote[key], new_remote[key]
        print(
            f"{' / '.join(key[1])} | {new['vacancy_count']} | {new['salary_count']} | "
            f"{money(old[MEDIAN])} | {money(new[MEDIAN])}"
        )


def main():
    local = local_catalog()
    local_gold = local.load_table(GOLD)
    current = local_gold.current_snapshot()
    if current.summary.additional_properties.get(SALARY_THRESHOLD) != str(NEW_THRESHOLD):
        raise ValueError("Run gold_versions.py to create the local version with threshold 10 first")
    silver_id = int(local_gold.snapshot_by_name(TAG).summary.additional_properties[SILVER_SNAPSHOT])
    local_silver = local.load_table(SILVER)
    local_bronze = local.load_table(BRONZE)
    bronze_id = int(local_silver.properties[BRONZE_SNAPSHOT])

    catalog, storage, root = connect_rustfs()
    OUTPUT.mkdir(parents=True, exist_ok=True)
    bronze = migrate_vacancies(
        catalog, BRONZE, local_bronze, bronze_id,
        {"source.csv.sha256": local_bronze.properties["source.csv.sha256"]},
    )
    bronze_s3_id = bronze.current_snapshot().snapshot_id
    silver = migrate_vacancies(
        catalog, SILVER, local_silver, silver_id, {BRONZE_SNAPSHOT: str(bronze_s3_id)},
    )
    print("HW6 / RUSTFS — TABLES")
    print(f"Catalog: SQLite ({CATALOG.name}) | Warehouse: {root}")
    print(f"{BRONZE}: {bronze.scan().count():,} rows | local vs RustFS: MATCH")
    partition = silver.spec().fields[0]
    source_field = silver.schema().find_field(partition.source_id)
    print(f"{SILVER}: {silver.scan().count():,} rows | local vs RustFS: MATCH")
    for row in sorted(silver.inspect.partitions().to_pylist(), key=lambda row: row["partition"][partition.name]):
        partition_value = row["partition"][partition.name]
        month = partition.transform.to_human_string(source_field.field_type, partition_value)
        print(f"  month(published_date)={month} | {row['record_count']:,} vacancies")

    publish_baseline(catalog, local_gold.scan().use_ref(TAG).to_arrow(), silver.current_snapshot().snapshot_id)
    update_and_compare(catalog, OUTPUT)
    gold = catalog.load_table(GOLD)
    verify_gold(local_gold, gold)
    evidence_objects(storage, root, {BRONZE: bronze, SILVER: silver, GOLD: gold})


if __name__ == "__main__":
    main()

