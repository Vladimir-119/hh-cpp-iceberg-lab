# Gold · версия с порогом 10

`gold_versions.py` берёт ID исходного снапшота Silver из сводки версии
`hw3` и повторно запускает PySpark на тех же вакансиях с порогом 10.
Подготовленный результат заменяет строки в `gold.skill_stacks` через
`Table.overwrite`. Метка `hw3` продолжает указывать на версию с порогом 30.

PyIceberg 0.10 записывает историю полной перезаписи двумя операциями:
`delete` старых файлов и `append` новых. Обе операции публикуются одной
транзакцией каталога. В отчёте сравниваются `hw3` и актуальный `main`.
Повторный запуск проверяет уже записанный текущий снапшот.

После записи скрипт повторно открывает таблицу, читает старый снапшот по
`scan().use_ref("hw3")` и текущий по `scan()`. Сверяются ключи стеков,
числа вакансий, числа зарплат и прежние медианы. Дополнительные медианы
появляются у стеков, для которых доступно от 10 до 29 зарплат.

## Запуск

```bash
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
mkdir -p evidence
set -o pipefail
.venv/bin/python -u gold_versions.py 2>&1 | tee evidence/04-gold-versions.log
```

Для отчёта сохраните блоки `SNAPSHOT HISTORY` и `VERSION COMPARISON`.
В `evidence/04-gold-new-medians.csv` сохраняются все стеки с новой
доступной медианой.

[PyIceberg API · операции с таблицами](https://py.iceberg.apache.org/api/)
