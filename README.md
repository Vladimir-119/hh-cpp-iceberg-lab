# Пакетная обработка ИТ-вакансий

ДЗ № 6 по инженерии данных · Волков Владимир · Вариант 6, разработчики C/C++.

## Запуск Bronze на macOS

Открой терминал в корне проекта. Если `uv` и OpenJDK 17 уже установлены, начни с `export`.

```bash
brew install uv openjdk@17
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
uv venv --python 3.12
uv pip install -r requirements.txt
mkdir -p evidence
set -o pipefail
.venv/bin/python bronze.py 2>&1 | tee evidence/01-bronze.log
```

Для отчёта сделай скриншот блока `HW6 / BRONZE`. В нём должны быть видны
`bronze.vacancies`, `Rows read back: 68,770`, `String columns: 16/16`,
`Data format: PARQUET` и идентификатор снапшота. Повторный запуск
считывает уже записанную версию без добавления тех же строк.

PySpark читает исходный CSV без вывода типов. Пропущенные ячейки представлены
значениями NULL в строковых столбцах. PyIceberg записывает Parquet и метаданные
Iceberg в `lake/warehouse`, а SQLite хранит указатель на актуальные метаданные.
Для CSV этого размера Spark передаёт данные в PyIceberg через Arrow на драйвере.

## Источник и сверка

Исходный CSV и сведения о его происхождении находятся в `data/`. В
`reference/hw3/` лежат результаты ДЗ № 3 из коммита
`5386619f767df92f09a483c9ed5eb2d0e66a405d`: три CSV с частотами, сводка
DuckDB, `analysis.json` и `salary_effects.csv` с зарплатным анализом.

ДЗ № 3 учитывало только зарплаты в рублях после налога. Файлы частот
покрывают все стеки. Зарплатный CSV содержит медианы только для выбранных
комбинаций, поэтому для полной сверки топ-10 нужно повторить исходное правило
ДЗ № 3 на тех же вакансиях.

[Репозиторий ДЗ № 3](https://github.com/Vladimir-119/hh-cpp-mapreduce-lab/tree/5386619f767df92f09a483c9ed5eb2d0e66a405d)
