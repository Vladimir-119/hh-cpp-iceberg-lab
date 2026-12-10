# Усложнение · таблицы Iceberg в RustFS

Локальный прогон использует хранилище файлов в `lake/warehouse`.
Усложнение проверяет ту же архитектуру с S3-хранилищем RustFS.
Каталог `lake/rustfs-catalog.db` хранит ссылки на метаданные.
Parquet, манифесты Avro и JSON-метаданные трёх таблиц размещаются
под `s3://hh6-iceberg/warehouse`.

Скрипт читает локальные Bronze и Silver через PyIceberg, записывает их
в RustFS и сверяет все строки после чтения. Silver сохраняет правило
`month(published_date)` и оба месяца. У новой таблицы собственные
идентификаторы снапшотов и схемы партиционирования, поэтому сверяется
совместимость правил, а также данные по каждому месяцу.

Gold с порогом 30 переносится из локального снапшота `hw3`.
На него создаётся метка в новом каталоге. Версия с порогом 10 вычисляется
в PySpark из Silver, прочитанного из RustFS. Затем обе версии читаются
из S3, сверяются со всеми строками локальных версий и выводятся
контрольные значения медиан. В листинге S3 проверяется наличие
файлов данных, манифестов и метаданных по ссылкам всех снапшотов.

## Запуск

Нужны завершённый локальный прогон и запущенный Docker Desktop
или совместимый Docker Engine с Compose. Команды выполняются в корне
проекта. Порты 19000 и 19001 оставляют свободными порты 9000 и 9001,
которые могут использоваться экземпляром RustFS из прошлых работ.

```bash
mkdir -p lake evidence
if [ ! -f lake/rustfs.env ]; then
  (umask 077; printf 'RUSTFS_ACCESS_KEY=hw6-%s\nRUSTFS_SECRET_KEY=%s\n' \
    "$(openssl rand -hex 8)" "$(openssl rand -hex 24)" > lake/rustfs.env)
fi

set -a
source lake/rustfs.env
set +a
docker compose -f compose.rustfs.yml up -d
curl -fsS --retry 20 --retry-connrefused --retry-max-time 45 http://127.0.0.1:19000/health
```

После ответа со статусом `ok` выполните:

```bash
export JAVA_HOME="$(brew --prefix openjdk@17)/libexec/openjdk.jdk/Contents/Home"
export PATH="$JAVA_HOME/bin:$PATH"
set -o pipefail
.venv/bin/python -u rustfs_migration.py 2>&1 | tee evidence/05-rustfs.log
```

Для отчёта сохраните сверку таблиц, историю снапшотов Gold, чтение версий
`hw3` и `main` и список объектов S3. Полный список сохраняется в
`evidence/rustfs/05-rustfs-objects.csv`. В отчёт и репозиторий не
включается `lake/rustfs.env`.

Для остановки контейнера используйте `docker compose -f compose.rustfs.yml stop`
в оболочке, где уже загружены переменные из `lake/rustfs.env`.
Docker сохраняет данные в именованном томе.

[RustFS · установка через Docker](https://docs.rustfs.com/en/installation/container/docker)
