import csv
import json
from collections import Counter

from gold import (
    BASELINE_THRESHOLD, EVIDENCE, GOLD_COLUMNS, SALARY_THRESHOLD,
    SILVER, SILVER_SNAPSHOT, TABLE, TAG, apply_threshold, local_catalog,
    money, snapshot_properties, spark_session, stack_key, stack_statistics,
)


NEW_THRESHOLD = 10
MEDIAN = "median_salary_net_rub"


def index_stacks(data):
    rows = {stack_key(row): row for row in data.to_pylist()}
    if len(rows) != data.num_rows:
        raise ValueError("Duplicate stack in a Gold snapshot")
    return rows


def compare_stacks(old, new):
    if old.keys() != new.keys():
        raise ValueError(f"Different stack keys: {len(old.keys() ^ new.keys()):,}")

    before_count, after_count = Counter(), Counter()
    newly_visible = []
    for key, after in new.items():
        size = key[0]
        before = old[key]
        n = before["salary_count"]
        if (before["vacancy_count"], n) != (after["vacancy_count"], after["salary_count"]):
            raise ValueError(f"Vacancy or salary count changed for {key}")
        if before["median_min_salary_count"] != BASELINE_THRESHOLD or after["median_min_salary_count"] != NEW_THRESHOLD:
            raise ValueError(f"Unexpected threshold for {key}")
        if (before[MEDIAN] is not None) != (n >= BASELINE_THRESHOLD):
            raise ValueError(f"Unexpected baseline median availability for {key}")
        if (after[MEDIAN] is not None) != (n >= NEW_THRESHOLD):
            raise ValueError(f"Unexpected new median availability for {key}")
        if before[MEDIAN] is not None:
            if before[MEDIAN] != after[MEDIAN]:
                raise ValueError(f"An existing median changed for {key}")
            before_count[size] += 1
        if after[MEDIAN] is not None:
            after_count[size] += 1
            if before[MEDIAN] is None:
                newly_visible.append(after)

    newly_visible.sort(key=lambda row: (row["stack_size"], -row["vacancy_count"], row["skills"]))
    return before_count, after_count, newly_visible


def print_history(table, tagged, current):
    properties_by_id = {snap.snapshot_id: snap.summary for snap in table.snapshots()}
    print("HW6 / GOLD — SNAPSHOT HISTORY (UTC)")
    print(f"Iceberg table: {TABLE}")
    print("Made current (UTC) | Snapshot | Parent | Operation | Rows | Ref | Threshold")
    for entry in table.inspect.history().to_pylist():
        snapshot_id = entry["snapshot_id"]
        summary = properties_by_id[snapshot_id]
        ref = TAG if snapshot_id == tagged.snapshot_id else "main" if snapshot_id == current.snapshot_id else "-"
        timestamp = entry["made_current_at"].isoformat(sep=" ", timespec="milliseconds")
        records = summary.additional_properties.get("total-records", "-")
        threshold = summary.additional_properties.get(SALARY_THRESHOLD, "-")
        if summary.operation.value == "delete":
            threshold = "-"
        print(
            f"{timestamp} | {snapshot_id} | {entry['parent_id'] or '-'} | "
            f"{summary.operation.value} | {records} | {ref} | {threshold}"
        )
    print(f"Pinned Silver snapshot: {tagged.summary.additional_properties[SILVER_SNAPSHOT]}")


def export_comparison(old, new, comparison, evidence):
    before_count, after_count, newly_visible = comparison
    print("\nHW6 / GOLD — VERSION COMPARISON")
    print(f"Rows read by tag {TAG}: {len(old):,} | Rows read from main: {len(new):,}")
    print("Stack keys, vacancy counts and salary counts: MATCH")
    print("Previously visible medians: MATCH")
    print(f"k | Medians at {BASELINE_THRESHOLD} | Medians at {NEW_THRESHOLD} | Newly visible")
    for size in (1, 2, 3):
        print(f"{size} | {before_count[size]} | {after_count[size]} | +{after_count[size] - before_count[size]}")
    print(f"All | {before_count.total()} | {after_count.total()} | +{len(newly_visible)}")
    for size in (1, 2, 3):
        row = next((entry for entry in newly_visible if entry["stack_size"] == size), None)
        if row:
            skills = " / ".join(row["skills"])
            print(f"k={size} | {skills} | n={row['salary_count']} | NULL -> {money(row[MEDIAN])} RUB")

    evidence.mkdir(parents=True, exist_ok=True)
    path = evidence / "04-gold-new-medians.csv"
    fields = ("stack_size", "skills", "vacancy_count", "salary_count", "median_hw3_rub", "median_main_rub")
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        for row in newly_visible:
            writer.writerow({
                "stack_size": row["stack_size"],
                "skills": json.dumps(row["skills"], ensure_ascii=False),
                "vacancy_count": row["vacancy_count"],
                "salary_count": row["salary_count"],
                "median_hw3_rub": "NULL",
                "median_main_rub": row[MEDIAN],
            })
    print(f"Full list of newly visible medians: {path}")


def update_and_compare(catalog, evidence):
    table = catalog.load_table(TABLE)
    tagged = table.snapshot_by_name(TAG)
    if tagged is None:
        raise ValueError(f"Gold baseline tag {TAG} is missing. Run gold.py first.")
    baseline_properties = tagged.summary.additional_properties
    if baseline_properties.get(SALARY_THRESHOLD) != str(BASELINE_THRESHOLD):
        raise ValueError(f"Tag {TAG} does not point to the baseline threshold")

    silver_id = int(baseline_properties[SILVER_SNAPSHOT])
    old = index_stacks(table.scan().use_ref(TAG).to_arrow())
    silver = catalog.load_table(SILVER)
    spark = spark_session("HW6 gold snapshot comparison")
    try:
        source = spark.createDataFrame(silver.scan(snapshot_id=silver_id).to_arrow())
        computed = apply_threshold(stack_statistics(source), NEW_THRESHOLD).select(*GOLD_COLUMNS).toArrow()
    finally:
        spark.stop()

    proposed = index_stacks(computed)
    compare_stacks(old, proposed)
    properties = snapshot_properties(silver_id, NEW_THRESHOLD)
    current = table.current_snapshot()
    if current.snapshot_id == tagged.snapshot_id:
        # PyIceberg commits the delete and append together as one SQLite catalog update.
        table.overwrite(computed, snapshot_properties=properties)
    elif any(current.summary.additional_properties.get(key) != value for key, value in properties.items()):
        raise ValueError("Unexpected current Gold snapshot. Check the table history before overwriting.")

    table = catalog.load_table(TABLE)
    current = table.current_snapshot()
    if current.snapshot_id == tagged.snapshot_id or table.snapshot_by_name(TAG).snapshot_id != tagged.snapshot_id:
        raise ValueError("Gold snapshot references did not resolve to the expected versions")
    old_readback = index_stacks(table.scan().use_ref(TAG).to_arrow())
    new_readback = index_stacks(table.scan().to_arrow())
    if old_readback != old or new_readback != proposed:
        raise ValueError("Readback of the tagged and current Gold versions differs from expected content")

    print_history(table, tagged, current)
    export_comparison(old_readback, new_readback, compare_stacks(old_readback, new_readback), evidence)


if __name__ == "__main__":
    update_and_compare(local_catalog(), EVIDENCE)
