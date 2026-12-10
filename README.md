# Анализ ИТ-вакансий C/C++ с PySpark и Iceberg

Домашнее задание № 6 по инженерии данных, ИТМО. Волков Владимир, вариант 6.

PySpark отбирает вакансии и рассчитывает частоты и медианы зарплат по одиночным навыкам, парам и тройкам. PyIceberg хранит три слоя. В базовом варианте файлы лежат локально, записи каталога хранятся в SQLite. Усложнение переносит таблицы в RustFS.

| Таблица Iceberg | Результат |
|---|---|
| `bronze.vacancies` | 68 770 ИТ-вакансий, 16 строковых колонок, файлы Parquet |
| `silver.cpp_vacancies` | 869 вакансий C/C++, 193 за сентябрь и 676 за октябрь. Для расчёта медиан подходят 273 зарплаты |
| `gold.skill_stacks` | 38 853 стека. В версии `hw3` с порогом 30 доступны 18 медиан, в текущей версии с порогом 10 — 106 |

[Отчёт со скриншотами](report/Volkov_HW6_Iceberg_Report.pdf)

## Локальный запуск на macOS

Из корня свежего клона установите зависимости. Если `uv` и OpenJDK 17 уже установлены, начните со строки `export`.

```bash
brew install uv openjdk@17
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
uv venv --python 3.12
uv pip install -r requirements.txt
mkdir -p evidence
set -o pipefail
```

Запустите этапы по порядку:

```bash
.venv/bin/python -u bronze.py 2>&1 | tee evidence/01-bronze.log &&
.venv/bin/python -u silver.py 2>&1 | tee evidence/02-silver.log &&
.venv/bin/python -u gold.py 2>&1 | tee evidence/03-gold.log &&
.venv/bin/python -u gold_versions.py 2>&1 | tee evidence/04-gold-versions.log
```

Таблицы создаются в `lake/warehouse`, каталог — в `lake/catalog.db`. Последовательность выше рассчитана на новый каталог. Для повторного сравнения существующих версий запустите `gold_versions.py`. Он читает исходный снапшот Silver, закреплённый в метаданных `hw3`. После нового запуска Silver его актуальный снапшот получает другой ID.

Подробнее об этапах: [обработка Silver и зарплатная модель](SILVER.md), [Gold и сверка с ДЗ № 3](GOLD.md), [снапшоты и порог 10](VERSIONS.md).

## Усложнение с RustFS

После локального прогона запустите [перенос в RustFS](RUSTFS.md). Parquet, манифесты и метаданные размещаются под `s3://hh6-iceberg/warehouse`. Скрипт проверяет строки Bronze и Silver и обе версии Gold. В опубликованном прогоне в бакете было 20 объектов.

## Данные и сверка

- `data/hh_it_vacancies.csv` — проекция исходного набора вакансий HeadHunter из ДЗ № 3. Источник, контрольная сумма и состав полей указаны в [data/provenance.json](data/provenance.json).
- `data/fx_cbr_2023.csv` — исторические курсы Банка России. Источники и модель пересчёта зарплаты описаны в [SILVER.md](SILVER.md).
- `reference/hw3/` — три CSV с частотами, сводка DuckDB и результаты зарплатного анализа из [репозитория ДЗ № 3](https://github.com/Vladimir-119/hh-cpp-mapreduce-lab/tree/5386619f767df92f09a483c9ed5eb2d0e66a405d). С ДЗ № 3 совпали частоты всех стеков, три топ-10 и 555 строк зарплатного анализа при воспроизведении его правил.
- [Три топ-10 и сравнение зарплат](evidence/03-gold-top10.csv), [88 новых медиан при пороге 10](evidence/04-gold-new-medians.csv), [полный список объектов в RustFS](evidence/rustfs/05-rustfs-objects.csv).
