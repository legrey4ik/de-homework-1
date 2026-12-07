# Домашние задания по Data Engineering

В репозитории три задания на данных интернет-магазина:

- ДЗ1 — аналитические витрины в Greenplum с помощью dbt.
- ДЗ2 — загрузки и витрина заказов на Spark с хранением в MinIO.
- ДЗ3 — ежедневный расчёт витрин на Airflow, Trino и Iceberg.

Все задания используют исходные таблицы PostgreSQL, но запускаются в разных Docker-окружениях.

## ДЗ1. Greenplum и dbt

За основу взят проект с семинара. Данные интернет-магазина сначала хранятся в PostgreSQL, затем через loader попадают в Greenplum. Дальше с помощью dbt из них собираются аналитические витрины.

Получается такой пайплайн:

`PostgreSQL → loader → Greenplum (raw) → dbt → analytics_marts`

### Запуск

Из корня проекта:

```bash
docker compose up -d
docker compose logs loader
```

В логах loader должна появиться строка `Готово`. После этого можно запускать dbt:

```bash
docker compose run --rm dbt build
```

Если образ dbt ещё не собран, сначала нужно выполнить `docker compose build dbt`.

Документация запускается отдельно:

```bash
docker compose run --rm dbt docs generate
docker compose run --rm --service-ports dbt docs serve --host 0.0.0.0 --port 8080 --no-browser
```

Открывается по адресу http://localhost:8080.

### Модель данных

Сделал две таблицы фактов и три измерения. Факты хранят информацию о заказах и их позициях, измерения — о клиентах, товарах и датах.

```mermaid
erDiagram
    dim_customers ||--o{ fct_orders : customer_id
    dim_customers ||--o{ fct_order_items : customer_id
    dim_products ||--o{ fct_order_items : product_id
    dim_dates ||--o{ fct_orders : order_date
    dim_dates ||--o{ fct_order_items : order_date
    fct_orders ||--|{ fct_order_items : order_id
```

| Витрина | Одна строка | Для чего |
| --- | --- | --- |
| `fct_orders` | заказ | Выручка, средний чек, количество товаров |
| `fct_order_items` | позиция заказа | Выручка по товарам, категориям и брендам |
| `dim_customers` | клиент | Анализ покупателей по городам и каналам |
| `dim_products` | товар | Информация о товарах и иерархии категорий |
| `dim_dates` | день | Группировка данных по датам |

Модели разделены на три слоя:

- `staging` — исходные таблицы, переименование полей и приведение типов. Здесь нет соединений и агрегаций.
- `intermediate` — соединения таблиц, расчёт оплат, метрик клиентов и дерева категорий.
- `marts` — итоговые витрины, которые можно использовать для аналитики.

Подтверждённым считаю заказ со статусом `paid`, у которого есть хотя бы одна успешная оплата. Тестовые заказы в факты не попадают.

Сумма заказа считается по стоимости товаров с учётом скидок, а не по платежам. Это важно, потому что в данных встречаются повторные списания.

Для клиентов дополнительно считаются количество подтверждённых заказов, общая выручка и первая покупка. Первая покупка определяется по времени успешной оплаты, а если оно совпадает — по `order_id`. Клиенты без покупок тоже остаются в измерении.

### Хранение в Greenplum

Для фактов выбрал распределение по `order_id`, для небольших измерений — `replicated`.

| Витрина | Распределение | Хранение |
| --- | --- | --- |
| `fct_orders` | `distributed by (order_id)` | AO column |
| `fct_order_items` | `distributed by (order_id)` | AO column |
| `dim_customers` | `distributed replicated` | Обычная таблица |
| `dim_products` | `distributed replicated` | Обычная таблица |
| `dim_dates` | `distributed replicated` | Обычная таблица |

Обе таблицы фактов распределены по `order_id`, поскольку по нему они соединяются друг с другом. Так Greenplum не нужно пересылать данные между сегментами при таком JOIN. В исходных `raw.orders`, `raw.order_items` и `raw.payments` используется тот же ключ.

Колоночное хранение у фактов выбрал потому, что при анализе обычно нужны только отдельные столбцы, а не все сразу.

Измерения маленькие, поэтому проще хранить их копии на каждом сегменте.

Проверить распределение можно запросом:

```sql
select
    c.relname,
    pg_get_table_distributedby(c.oid) as distribution,
    am.amname as storage
from pg_class c
join pg_namespace n on n.oid = c.relnamespace
left join pg_am am on am.oid = c.relam
where n.nspname = 'analytics_marts'
  and c.relkind = 'r';
```

### Дополнительное задание

Выбрал вариант с инкрементальной моделью `fct_order_items`.

Для неё используются `materialized='incremental'`, `unique_key='order_item_id'` и `is_incremental()`.

При повторном запуске добавляются позиции заказов, у которых `order_id` больше максимального уже загруженного. Для наших данных это работает, поскольку новые заказы получают возрастающие ID.

Но есть недостаток: если поменять старый заказ или добавить к нему позицию, модель не увидит эти изменения. То же самое касается изменений статусов и платежей уже загруженных заказов.

Поэтому иногда нужно полностью пересобирать таблицу:

```bash
docker compose run --rm dbt run --full-refresh -s fct_order_items
```

### Тесты

Для ключей добавлены `unique` и `not_null`, для внешних ключей — `relationships`. Статусы проверяются через `accepted_values`.

Также написал свой generic-тест `non_negative`, который проверяет, что значение не отрицательное. Он используется для нескольких числовых колонок.

Отдельные SQL-тесты проверяют бизнес-логику:

1. Сумма заказа совпадает с суммой его позиций.
2. Количество и сумма подтверждённых покупок совпадают с расчётом по исходным таблицам.
3. По возвращённым заказам деньги полностью возвращены.
4. По подтверждённым заказам сумма списаний не превышает сумму заказа.

Оставил также проверку из семинара на то, что возвраты относятся только к возвращённым заказам.

#### Найденная ошибка в данных

У заказа `113` сумма составляет 200 рублей, но по нему прошло два успешных платежа по 200 рублей.

Получается:
- `order_amount = 200`
- `paid_amount = 400`
- `net_paid_amount = 400`

Сам заказ не исправлял. Для теста `assert_no_overpaid_confirmed_orders` стоит `severity: warn`, поэтому dbt показывает предупреждение, а не ошибку.

При запуске `dbt build` получил:

`PASS=94 WARN=1 ERROR=0 SKIP=0`

То есть сборка проходит, единственное предупреждение — как раз по этому заказу.

### Проверка результатов

После сборки получил следующие количества строк:

| Таблица | Количество |
| --- | ---: |
| `raw.orders` | 141 |
| `raw.order_items` | 444 |
| `fct_orders` | 135 |
| `fct_order_items` | 425 |
| `dim_customers` | 40 |
| `dim_products` | 13 |
| `dim_dates` | 133 |

Из 135 заказов подтверждены 106, их общая сумма — **91 620 рублей**.

Из 40 клиентов хотя бы одну подтверждённую покупку совершили 29.

Для проверки использовал обычные запросы:

```sql
select
    count(*) as orders_count,
    count(*) filter (where is_confirmed) as confirmed_count,
    sum(order_amount) filter (where is_confirmed) as revenue
from analytics_marts.fct_orders;

select count(*)
from analytics_marts.fct_order_items;
```

Числа совпали с контрольными значениями из задания.

### Документация

Для моделей и колонок добавлены описания в YAML. Определение подтверждённой покупки вынесено в отдельный doc-блок.

Граф зависимостей моделей из dbt docs:

![Lineage Graph](docs/lineage.png)

Папки `target`, `logs` и `dbt_packages` в репозиторий не добавляются, они указаны в `.gitignore`.

## ДЗ2. Spark и MinIO

Во втором задании те же данные магазина загружаются из PostgreSQL через Spark. Результаты сохраняются в Parquet в бакете `de-course` в MinIO.

`PostgreSQL → raw → staging → intermediate → marts`

Скрипты лежат в папке `spark/`:

- `raw` — семь исходных таблиц: `customers`, `orders`, `payments`, `events`, `products`, `product_categories`, `order_items`.
- `staging` — `stg_orders` и `stg_payments`, приведение типов и дополнительные поля.
- `intermediate` — `int_orders_with_payments`, объединение заказов с агрегированными платежами.
- `marts` — `fct_orders`, итоговая таблица заказов без тестовых заказов.

Справочники и позиции заказов перечитываются целиком. Для `orders`, `payments` и `events` первая загрузка полная, а при повторной обрабатывается окно `[load_date - 3 дня, load_date)`. Для `payments` также сохраняются записи без даты оплаты (`paid_at IS NULL`). Разделы Parquet перезаписываются динамически.

### Окружение

Для ДЗ2 используется Docker-окружение из `practice_7.zip` (материалы занятия 7). Оно не входит в этот репозиторий и должно лежать рядом с папкой `store_hse`:

```text
Codes/
├── store_hse/
└── practice_7/
```

В `practice_7/docker-compose.yaml` у сервиса `ubuntu-vm` папка проекта подключается так:

```yaml
- ../store_hse:/home/student/study/store_hse
```

Из папки `practice_7` запускается окружение:

```bash
docker compose up -d --build
docker compose ps
```

В MinIO (`http://localhost:9001`) нужно создать бакет `de-course`. ДЗ1 и ДЗ2 используют разные compose-файлы; одновременно поднимать оба окружения необязательно.

### Запуск и проверки

В `spark_check/run_check.sh` собран последовательный запуск всех 11 загрузок с проверкой после каждого этапа. Команды выполняются из PowerShell или другого терминала на хосте, где запущен Docker:

```bash
docker exec ubuntu-vm bash /home/student/study/store_hse/spark_check/run_check.sh --load-date 2026-03-05 --log-file checks.log
docker exec ubuntu-vm bash /home/student/study/store_hse/spark_check/run_check.sh --load-date 2026-03-06 --log-file checks.log
```

Для проверки повторного запуска вторую команду можно выполнить ещё раз. Логи складываются в `spark_check/checks.log` и не добавляются в Git.

Отдельную таблицу тоже можно запускать вручную. Например, загрузка заказов:

```bash
docker exec -w /home/student/study/store_hse/spark/raw/orders ubuntu-vm bash orders.sh --load-date 2026-03-05
```

### Результат

Проверил загрузки за 5 и 6 марта 2026 года, затем повторно запустил обработку за 6 марта. Все три прогона завершились сообщением `все проверки пройдены`, последний — с кодом `0`.


## ДЗ3. Airflow, Trino и Iceberg

В `lakehouse/` находится стенд третьего задания. При запуске `init-raw` копирует исходные таблицы PostgreSQL в Iceberg. Дальше Airflow запускает расчёт витрин по дням через Trino.

`staging → intermediate → facts → dimensions → check`

SQL для наполнения и проверок взят из задания. В `sql/ddl.sql` описаны пять витрин: `fct_orders`, `fct_order_items`, `dim_customers`, `dim_products` и `dim_dates`. Факты партиционированы по `order_date`, измерения без партиционирования.

DAG `hw3_shop` запускается каждый день в 00:00 UTC и обрабатывает предыдущие сутки. Настроен catchup с 1 марта по 11 июля 2026 года включительно, по одному активному запуску. При ошибке задача может повториться два раза с паузой в минуту. Дата берётся из `ds`, а не из текущего времени.

Факты обновляются через `merge` за дату расчёта. Измерения товаров и дат используют полный исходный набор, а показатели клиентов считаются по всем уже загруженным заказам. После каждого дня выполняется `check_day.sql`; при наличии нарушений задача `check` падает.

### Запуск

Из папки `lakehouse/`:

```bash
docker compose up -d --build
docker compose ps -a
docker compose logs init-raw
```

После успешного завершения `init-raw` нужно выполнить `sql/ddl.sql` в Trino (DBeaver: `localhost:8195`, пользователь `student`, каталог `iceberg`).

Airflow открывается на http://localhost:8194. В Admin → Connections нужно создать подключение `trino_shop` типа Trino: host `trino`, port `8080`, login `student`, schema `raw`, пустой пароль, Extra `{"catalog":"iceberg","timezone":"UTC"}`. После этого можно снять `hw3_shop` с паузы.

### Проверка

После 133 успешных плановых запусков из `lakehouse/`:

```bash
python -m pip install trino
python report.py
```

Ожидается 133 дня с `matches_source=true`, 135 заказов, 106 подтверждённых заказов, выручка 91620.00, 425 позиций, 40 клиентов и 13 товаров.

Для проверки повторного расчёта нужно в Grid выбрать `staging` за 6 марта, нажать Clear с включённым Downstream (без Past и Future), затем после успешного завершения всех пяти задач ещё раз запустить `python report.py`. Два отчёта должны совпасть.

Оба файла `report_*.tsv` нужно сохранить в `lakehouse/`.
