import csv
import json
import os
import sys
from decimal import Decimal

from pyiceberg.catalog import load_catalog
from pyspark.sql import SparkSession, Window, functions as F

from bronze import CATALOG, ROOT, WAREHOUSE
from silver import TABLE as SILVER


TABLE = "gold.skill_stacks"
TAG = "hw3"
BASELINE_THRESHOLD = 30
SILVER_SNAPSHOT = "source.silver.snapshot-id"
SALARY_THRESHOLD = "median.min-salary-count"
REFERENCE = ROOT / "reference" / "hw3"
EVIDENCE = ROOT / "evidence"
MEDIAN_TYPE = "decimal(20,4)"
GOLD_COLUMNS = (
    "stack_size", "skills", "vacancy_count", "salary_count",
    "median_salary_net_rub", "median_min_salary_count",
)


def spark_session(name):
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName(name)
        .master("local[4]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def local_catalog():
    return load_catalog(
        "hw6", type="sql", uri=f"sqlite:///{CATALOG}", warehouse=WAREHOUSE.as_uri()
    )


def stack_statistics(source):
    salary = ("salary_net_rub", "salary_hw3_net_rur")
    # Skills are sorted and unique per vacancy. Increasing positions yield each stack once.
    singles = source.select("skills", *salary, F.posexplode("skills").alias("i", "skill1"))
    pairs = singles.select(
        "skills", *salary, "i", "skill1",
        F.posexplode(F.slice("skills", F.col("i") + 2, F.size("skills"))).alias("offset", "skill2"),
    ).withColumn("j", F.col("i") + F.col("offset") + 1)
    triples = pairs.withColumn(
        "skill3", F.explode(F.slice("skills", F.col("j") + 2, F.size("skills")))
    )
    observations = (
        singles.select(F.array("skill1").alias("skills"), *salary)
        .unionByName(pairs.select(F.array("skill1", "skill2").alias("skills"), *salary))
        .unionByName(triples.select(F.array("skill1", "skill2", "skill3").alias("skills"), *salary))
    )
    return observations.groupBy("skills").agg(
        F.count("*").alias("vacancy_count"),
        F.count("salary_net_rub").alias("salary_count"),
        F.median("salary_net_rub").cast(MEDIAN_TYPE).alias("net_median"),
        F.count("salary_hw3_net_rur").alias("hw3_salary_count"),
        F.median("salary_hw3_net_rur").cast(MEDIAN_TYPE).alias("hw3_median"),
    ).withColumn("stack_size", F.size("skills"))


def apply_threshold(statistics, threshold):
    return statistics.withColumn(
        "median_salary_net_rub",
        F.when(F.col("salary_count") >= threshold, F.col("net_median")),
    ).withColumn("median_min_salary_count", F.lit(threshold))


def snapshot_properties(silver_snapshot_id, threshold):
    return {
        SILVER_SNAPSHOT: str(silver_snapshot_id),
        SALARY_THRESHOLD: str(threshold),
    }


def verify_hw3(rows, reference):
    by_skill = {tuple(row["skills"]): row for row in rows}
    print("HW6 / GOLD — HW3 RECONCILIATION")
    for size in (1, 2, 3):
        with (REFERENCE / f"counts_k{size}.csv").open(encoding="utf-8-sig", newline="") as stream:
            expected = {tuple(json.loads(row["skills"])): int(row["n"]) for row in csv.DictReader(stream)}
        actual = {
            skills: row["vacancy_count"]
            for skills, row in by_skill.items() if len(skills) == size
        }
        if actual != expected:
            keys = sorted(key for key in actual.keys() | expected.keys() if actual.get(key) != expected.get(key))
            example = keys[0]
            raise ValueError(f"HW3 k={size}: {len(keys)} differences, {example}: {expected.get(example)} -> {actual.get(example)}")
        expected_top = sorted(expected, key=lambda skills: (-expected[skills], skills))[:10]
        actual_top = sorted(expected_top, key=lambda skills: by_skill[skills]["rank"])
        if expected_top != actual_top or [by_skill[key]["rank"] for key in actual_top] != list(range(1, 11)):
            raise ValueError(f"HW3 top-10 order differs for k={size}")
        print(f"k={size} | frequencies: {len(expected):,}/{len(expected):,} MATCH | top-10: MATCH")

    checks = (
        ("skills", "frequency", "salary_n", "median_net_rur"),
        ("base_skills", "base_frequency", "base_salary_n", "base_median_net_rur"),
        ("most_frequent_single", "single_frequency", "single_salary_n", "single_median_net_rur"),
    )
    published_stacks = set()
    for effect in reference["effects"]:
        for skills_field, frequency_field, count_field, median_field in checks:
            skills = tuple(effect[skills_field])
            actual = by_skill[skills]
            expected = (effect[frequency_field], effect[count_field], Decimal(str(effect[median_field])))
            measured = (actual["vacancy_count"], actual["hw3_salary_count"], actual["hw3_median"])
            if expected != measured:
                raise ValueError(f"HW3 salary reconstruction differs for {skills}: {expected} -> {measured}")
            published_stacks.add(skills)

    print(
        f"HW3 salary effects: {len(reference['effects'])} rows MATCH "
        f"({len(published_stacks)} distinct stacks incl. bases)"
    )
    print(f"HW3 used RUR net salaries and min n={reference['min_salary_n']} in its effects.")
    print(f"HW6 replaces the salary policy (tax/FX and DQ) and displays medians at n>={BASELINE_THRESHOLD}.")
    return published_stacks


def money(value):
    if value is None:
        return "NULL"
    return format(value.normalize(), "f")


def export_top10(rows, published_stacks):
    top = sorted(
        (row for row in rows if row["rank"] <= 10),
        key=lambda row: (row["stack_size"], row["rank"]),
    )
    fields = (
        "stack_size", "rank", "skills", "vacancy_count", "hw3_salary_count", "hw3_median",
        "hw3_value_published", "salary_count", "net_median", "median_salary_net_rub",
    )
    EVIDENCE.mkdir(exist_ok=True)
    path = EVIDENCE / "03-gold-top10.csv"
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields, extrasaction="ignore")
        writer.writeheader()
        for row in top:
            writer.writerow({
                **row, "skills": json.dumps(row["skills"], ensure_ascii=False),
                "hw3_value_published": tuple(row["skills"]) in published_stacks,
            })

    print("\nOld rule = reconstructed HW3 salary policy, before display filtering.")
    print(f"Asterisk = salary also present in the published HW3 effects. Threshold: {BASELINE_THRESHOLD}.")
    for size in (1, 2, 3):
        print(f"\nHW6 / GOLD — TOP 10 k={size}")
        print("Rank | Stack | Vacancies | HW3 n / median* | HW6 n / median (RUB)")
        for row in top:
            if row["stack_size"] != size:
                continue
            skills = " / ".join(row["skills"])
            mark = "*" if tuple(row["skills"]) in published_stacks else ""
            print(
                f"{row['rank']:>2} | {skills} | {row['vacancy_count']} | "
                f"{row['hw3_salary_count']} / {money(row['hw3_median'])}{mark} | "
                f"{row['salary_count']} / {money(row['median_salary_net_rub'])}"
            )
    print(f"\nFull comparison, including normalized medians before the cutoff: {path.relative_to(ROOT)}")


def stack_key(row):
    return row["stack_size"], tuple(row["skills"])


def publish_baseline(catalog, data, silver_snapshot_id):
    catalog.create_namespace_if_not_exists("gold")
    if not catalog.table_exists(TABLE):
        with catalog.create_table_transaction(TABLE, schema=data.schema) as transaction:
            transaction.append(data, snapshot_properties=snapshot_properties(silver_snapshot_id, BASELINE_THRESHOLD))

    table = catalog.load_table(TABLE)
    if table.snapshot_by_name(TAG) is None:
        current = table.current_snapshot()
        expected = snapshot_properties(silver_snapshot_id, BASELINE_THRESHOLD)
        actual = current.summary.additional_properties if current else {}
        if any(actual.get(key) != value for key, value in expected.items()):
            raise ValueError("Current Gold snapshot cannot be tagged as the baseline for this Silver snapshot")
        table.manage_snapshots().create_tag(current.snapshot_id, TAG).commit()
        table = catalog.load_table(TABLE)

    tagged = table.snapshot_by_name(TAG)
    if tagged.summary.additional_properties.get(SILVER_SNAPSHOT) != str(silver_snapshot_id):
        raise ValueError("The hw3 tag points to Gold calculated from a different Silver snapshot")
    persisted = table.scan().use_ref(TAG).to_arrow()
    if sorted(persisted.to_pylist(), key=stack_key) != sorted(data.to_pylist(), key=stack_key):
        raise ValueError("The tagged Gold snapshot differs from the verified result")
    print("\nHW6 / GOLD — ICEBERG TAG")
    print(f"Iceberg table: {TABLE}")
    print(f"Silver source snapshot: {silver_snapshot_id}")
    print(f"Tag {TAG} -> snapshot {tagged.snapshot_id}")
    print(f"Median threshold: {BASELINE_THRESHOLD} vacancies with salary")
    print(f"Rows read by tag {TAG}: {persisted.num_rows:,} | MATCH")


def main():
    catalog = local_catalog()
    silver = catalog.load_table(SILVER)
    silver_snapshot = silver.current_snapshot().snapshot_id
    spark = spark_session("HW6 skill stacks gold")
    try:
        source = spark.createDataFrame(silver.scan(snapshot_id=silver_snapshot).to_arrow())
        statistics = stack_statistics(source)
        ranking = Window.partitionBy("stack_size").orderBy(F.desc("vacancy_count"), "skills")
        ranked = apply_threshold(statistics, BASELINE_THRESHOLD).withColumn("rank", F.row_number().over(ranking))
        result = ranked.toArrow()
        entries = result.to_pylist()
        reference = json.loads((REFERENCE / "analysis.json").read_text(encoding="utf-8"))
        published = verify_hw3(entries, reference)
        export_top10(entries, published)
        publish_baseline(catalog, result.select(GOLD_COLUMNS), silver_snapshot)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
