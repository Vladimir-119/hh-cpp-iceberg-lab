import csv
import hashlib
import json
import os
import sys
from collections import Counter
from decimal import Decimal

from pyiceberg.catalog import load_catalog
from pyiceberg.transforms import MonthTransform
from pyspark.sql import SparkSession, functions as F, types as T

from bronze import CATALOG, ROOT, TABLE as BRONZE, WAREHOUSE


TABLE = "silver.cpp_vacancies"
FX = ROOT / "data" / "fx_cbr_2023.csv"
REFERENCE = ROOT / "reference" / "hw3" / "summary.json"
MONTH = "publication_month"
MONEY = "decimal(18,2)"


@F.udf(T.ArrayType(T.StringType()))
def parse_skills(value):
    """Разобрать массив PostgreSQL внутри CSV, включая кавычки и запятые в навыках."""
    if value in (None, "", "{}"):
        return []
    if not value.startswith("{") or not value.endswith("}"):
        return None
    try:
        return next(csv.reader(
            [value[1:-1]], delimiter=",", quotechar='"', escapechar="\\", strict=True
        ))
    except (csv.Error, StopIteration):
        return None


def select_cpp(raw):
    title = F.col("name")
    # Повторяем правила отбора ДЗ № 3, включая кириллицу и исключения для 1С и Objective-C.
    clean_title = F.regexp_replace(title, r"(?iU)(?<!\w)1[\s-]*[cс](?!\w)", "")
    clean_title = F.regexp_replace(clean_title, r"(?iU)objective[\s-]*[cс]", "")
    matches = (
        title.rlike(r"(?iU)(?<!\w)[cс]\+\+(?!\+)")
        | clean_title.rlike(r"(?U)(?<![\w.])[CС](?![\w.#+]|\s*#)")
        | clean_title.rlike(r"(?iU)(?<!\w)си(?!\w)")
        | clean_title.rlike(r"(?U)(?<!\w)c\s+(?:developer|programmer)(?!\w)")
    )
    return raw.filter((F.col("professional_roles_id") == "96") & matches)


def clean_vacancies(raw, rates):
    typed = select_cpp(raw).select(
        F.col("id").try_cast("bigint").alias("id"),
        F.col("area_id").try_cast("int").alias("area_id"),
        "area_name",
        "name",
        "experience",
        "schedule",
        "employment",
        F.col("professional_roles_id").try_cast("int").alias("professional_roles_id"),
        "professional_roles_name",
        F.col("published_at").try_cast("timestamp").alias("published_at"),
        F.substring("published_at", 1, 10).try_cast("date").alias("published_date"),
        F.col("count_key_skills").try_cast("int").alias("count_key_skills"),
        parse_skills("key_skills").alias("parsed_skills"),
        F.upper(F.trim("salary_currency")).alias("salary_currency"),
        F.when(
            F.lower("salary_gross").isin("true", "false"), F.col("salary_gross").cast("boolean")
        ).alias("salary_gross"),
        F.col("salary_from").alias("raw_salary_from"),
        F.col("salary_to").alias("raw_salary_to"),
        F.col("salary_from").try_cast(MONEY).alias("salary_from"),
        F.col("salary_to").try_cast(MONEY).alias("salary_to"),
    )

    skills_trimmed = F.transform("parsed_skills", lambda skill: F.lower(F.regexp_replace(
        skill, r"(?U)^\s+|\s+$", ""
    )))
    skills = F.array_sort(F.array_distinct(F.filter(skills_trimmed, lambda skill: skill != "")))
    typed = typed.withColumn("skills", skills)

    rate = (F.col("quoted_rub") / F.col("nominal")).cast("decimal(14,8)")
    rates = rates.withColumn("fx_rub_per_unit", rate).drop("quoted_rub", "nominal")
    joined = typed.join(F.broadcast(rates), ["published_date", "salary_currency"], "left")
    joined = joined.withColumn("fx_rub_per_unit", F.when(
        F.col("salary_currency") == "RUR", F.lit(Decimal("1.00000000"))
    ).otherwise(F.col("fx_rub_per_unit")))

    low, high = F.col("salary_from"), F.col("salary_to")
    has_salary = F.col("raw_salary_from").isNotNull() | F.col("raw_salary_to").isNotNull()
    invalid_bounds = (
        (F.col("raw_salary_from").isNotNull() & (low.isNull() | (low <= 0)))
        | (F.col("raw_salary_to").isNotNull() & (high.isNull() | (high <= 0)))
        | F.coalesce(low > high, F.lit(False))
    )
    midpoint = F.when(low.isNotNull() & high.isNotNull(), (low + high) / 2).otherwise(
        F.coalesce(low, high)
    )
    valid_bounds = has_salary & ~invalid_bounds
    is_gross = F.col("salary_gross")
    is_rur = F.col("salary_currency") == "RUR"
    # Колонка для сверки с ДЗ № 3 воспроизводит его собственное правило медианы.
    hw3_salary = F.when(valid_bounds & is_rur & ~is_gross, midpoint.cast("decimal(19,3)"))

    rub = (midpoint * F.col("fx_rub_per_unit")).cast("decimal(18,4)")
    # Оценка для резидента РФ в 2023 г. Годовой доход моделируем как 12 одинаковых выплат.
    annual_gross = rub * 12
    annual_excess = F.greatest(annual_gross - 5_000_000, F.lit(0))
    estimated_tax = rub * Decimal("0.13") + annual_excess * Decimal("0.02") / 12
    net = F.when(is_gross, rub - estimated_tax).otherwise(rub)
    net = F.round(net, 2).cast(MONEY)
    status = (
        F.when(~has_salary, "missing")
        .when(invalid_bounds, "invalid_bounds")
        .when(is_gross.isNull(), "unknown_gross")
        .when(F.col("fx_rub_per_unit").isNull(), "missing_fx")
        .when(net.isNull() | ~net.between(10_000, 2_000_000), "out_of_range")
        .otherwise("ok")
    )
    return (
        joined.withColumn("salary_status", status)
        .withColumn("salary_net_rub", F.when(F.col("salary_status") == "ok", net))
        .withColumn("salary_hw3_net_rur", hw3_salary)
    )


def validate(clean, reference):
    # Обязательные поля помогают поймать пустые строки и ошибки приведения ID.
    required = (
        F.col("id").isNull() | (F.col("id") <= 0) | F.col("area_id").isNull()
        | F.col("professional_roles_id").isNull()
        | (F.trim(F.coalesce(F.col("name"), F.lit(""))) == "")
        | (F.trim(F.coalesce(F.col("area_name"), F.lit(""))) == "")
    )
    # Отсутствующая или будущая дата указывает на ошибку загрузки/часового пояса.
    date_invalid = (
        F.col("published_at").isNull() | F.col("published_date").isNull()
        | (F.col("published_at") > F.current_timestamp())
        | (F.col("published_date") > F.current_date())
    )
    # Проверяем исходное число тегов до удаления дублей. Так видны ошибки разбора массива.
    skills_invalid = (
        F.col("parsed_skills").isNull() | F.col("count_key_skills").isNull()
        | (F.size("parsed_skills") != F.col("count_key_skills"))
    )
    # Пустые и повторные теги искажают число стеков, поэтому проверяем итоговый массив.
    skills_not_canonical = (
        F.col("skills").isNull()
        | F.exists("skills", lambda skill: skill.isNull() | (skill == ""))
        | (F.size("skills") != F.size(F.array_distinct("skills")))
        | (F.col("skills") != F.array_sort("skills"))
    )
    # Две строки с одинаковым ID завышают частоты и число зарплат для медианы.
    # Некорректная вилка ловит отрицательные/перепутанные границы и ошибки числового формата.
    # Неизвестный gross или курс делает пересчёт неоднозначным; статус сохраняем для аудита.
    # Диапазон для чистой зарплаты ловит ошибки масштаба, сохраняя вакансию для частот.
    stats = clean.agg(
        F.count("*").alias("selected_rows"),
        (F.count("id") - F.countDistinct("id")).alias("duplicate_ids"),
        F.count_if(required).alias("required_fields"),
        F.count_if(date_invalid).alias("publication_date"),
        F.count_if(skills_invalid).alias("skills_parse"),
        F.count_if(skills_not_canonical).alias("skills_canonical"),
        F.count_if(F.col("salary_status") == "invalid_bounds").alias("salary_bounds"),
        F.count_if(F.col("salary_status") == "unknown_gross").alias("unknown_gross"),
        F.count_if(F.col("salary_status") == "missing_fx").alias("missing_fx"),
        F.count_if(F.col("salary_status") == "out_of_range").alias("salary_range"),
        F.count_if(F.size("skills") > 0).alias("with_skills"),
        F.count("salary_net_rub").alias("salary_for_median"),
        F.count("salary_hw3_net_rur").alias("salary_hw3"),
        F.count_if(F.col("salary_status") == "missing").alias("salary_missing"),
        F.count_if((F.col("salary_currency") != "RUR") & F.col("fx_rub_per_unit").isNotNull()).alias("foreign_fx"),
        F.count_if(F.col("salary_gross") & F.col("salary_net_rub").isNotNull()).alias("gross_to_net"),
    ).first().asDict()
    checks = [
        "duplicate_ids", "required_fields", "publication_date", "skills_parse", "skills_canonical",
        "salary_bounds", "unknown_gross", "missing_fx", "salary_range",
    ]
    for check in checks:
        print(f"DQ {check:<18} {stats[check]}")
    if any(stats[check] for check in checks[:5]) or stats["missing_fx"]:
        raise ValueError("Critical Silver data quality check failed")

    ids = sorted(str(row.id) for row in clean.select("id").collect())
    digest = hashlib.sha256("\n".join(ids).encode()).hexdigest()
    if stats["selected_rows"] != reference["selected_rows"] or digest != reference["selected_ids_sha256"]:
        raise ValueError(f"HW3 selection differs: {stats['selected_rows']} rows, SHA-256={digest}")
    print(f"HW3 selected IDs: MATCH ({stats['selected_rows']:,})")
    print(f"With skills: {stats['with_skills']:,}")
    print(
        f"Salary for new median: {stats['salary_for_median']:,} | "
        f"HW3 salary rule: {stats['salary_hw3']:,} | Missing salary: {stats['salary_missing']:,}"
    )
    print(f"Foreign FX: {stats['foreign_fx']} | Gross-to-net accepted: {stats['gross_to_net']}")
    for row in clean.filter(F.col("salary_status").isin("invalid_bounds", "unknown_gross", "out_of_range")).select(
        "id", "salary_from", "salary_to", "salary_currency", "salary_status"
    ).orderBy("id").limit(15).collect():
        print(
            f"Excluded from salary only: id={row.id}; {row.salary_from}–{row.salary_to} "
            f"{row.salary_currency}; {row.salary_status}"
        )


def write_silver(catalog, rows, bronze_snapshot_id):
    catalog.create_namespace_if_not_exists("silver")
    properties = {"source.bronze.snapshot-id": str(bronze_snapshot_id)}
    if catalog.table_exists(TABLE):
        table = catalog.load_table(TABLE)
        with table.transaction() as transaction:
            transaction.set_properties(properties)
            transaction.overwrite(rows)
    else:
        with catalog.create_table_transaction(TABLE, schema=rows.schema, properties=properties) as transaction:
            with transaction.update_spec() as spec:
                spec.add_field("published_date", MonthTransform(), MONTH)
            transaction.append(rows)
    return catalog.load_table(TABLE)


def main():
    reference = json.loads(REFERENCE.read_text())
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    spark = (
        SparkSession.builder.appName("HW6 vacancies silver")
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
        catalog = load_catalog("hw6", type="sql", uri=f"sqlite:///{CATALOG}", warehouse=WAREHOUSE.as_uri())
        bronze = catalog.load_table(BRONZE)
        raw = spark.createDataFrame(bronze.scan().to_arrow())
        rates = spark.read.csv(
            str(FX), header=True, mode="FAILFAST",
            schema="published_date date, salary_currency string, fx_effective_date date, nominal int, quoted_rub decimal(12,4)",
        )
        clean = clean_vacancies(raw, rates).cache()
        print("HW6 / SILVER — DATA QUALITY")
        validate(clean, reference)
        rows = clean.drop("parsed_skills", "raw_salary_from", "raw_salary_to").toArrow()
        table = write_silver(catalog, rows, bronze.current_snapshot().snapshot_id)

        print("\nHW6 / SILVER — ICEBERG PARTITIONS")
        print(f"Iceberg table: {TABLE}")
        source = table.schema().find_field("published_date")
        partition = table.spec().fields[0]
        if partition.source_id != source.field_id or not isinstance(partition.transform, MonthTransform):
            raise ValueError(f"Unexpected Silver partition specification: {table.spec()}")
        print(f"Iceberg partition spec: {partition.transform}(published_date)")
        counts = Counter(day.strftime("%Y-%m") for day in rows["published_date"].to_pylist())
        persisted = {
            partition.transform.to_human_string(source.field_type, row["partition"][MONTH]):
            row["record_count"] for row in table.inspect.partitions().to_pylist()
        }
        row_count = table.scan().count()
        if persisted != counts or row_count != rows.num_rows:
            raise ValueError(f"Silver partition or row count differs after Iceberg readback: {persisted}")
        for month, count in sorted(persisted.items()):
            print(f"{month} | {count:,} vacancies")
        for name in ("id", "published_at", "published_date", "skills", "salary_gross", "salary_net_rub"):
            field = table.schema().find_field(name)
            print(f"{name}: {field.field_type}")
        print(f"Rows read back: {row_count:,}")
        print(f"Snapshot ID: {table.current_snapshot().snapshot_id}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
