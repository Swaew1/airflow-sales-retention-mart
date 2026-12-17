# Sales & Customer Retention Data Mart (Airflow & PostgreSQL)

<img width="1528" height="766" alt="image" src="https://github.com/user-attachments/assets/a25bb362-70d4-4b68-8cc8-f874a615a4cc" />

Инкрементальный ETL-пайплайн на **Apache Airflow** и **PostgreSQL** для ежедневной загрузки данных о продажах и возвратах из асинхронного REST API + S3, обновления таблиц схемы «звезда» и расчёта витрины удержания клиентов (**Customer Retention**).

## Бизнес-задача
* Поддержать учёт статусов заказов (`shipped` / `refunded`) в витрине продаж `mart.f_sales` без поломки обратной совместимости со старыми выгрузками.
* Построить витрину возвращаемости клиентов `mart.f_customer_retention` в разрезе недель и товаров: количество и выручка по новым клиентам, вернувшимся клиентам и возвратам.

## Архитектура пайплайна

```mermaid
flowchart LR
    API[Async Report API] -->|POST generate / GET poll<br/>Airflow XCom| S3[(S3 Increment CSV)]
    S3 -->|Pandas dedup &<br/>status backfill| STG[(staging.user_order_log)]
    STG --> D1[(mart.d_item)]
    STG --> D2[(mart.d_city)]
    STG --> D3[(mart.d_customer)]
    D1 --> FS[(mart.f_sales)]
    D2 --> FS
    D3 --> FS
    FS --> RET[(mart.f_customer_retention)]
```

## Стек технологий
* **Оркестрация:** Apache Airflow (`PythonOperator`, `PostgresOperator`, `HttpHook`, `XCom`)
* **Хранилище:** PostgreSQL (слои `staging` и `mart`)
* **Обработка данных:** Python (`pandas`, `requests`, `sqlalchemy`), SQL

## Ключевые инженерные решения
* **Асинхронный поллинг API:** генерация отчёта, ожидание готовности (`SUCCESS`) и получение дневного инкремента связаны через Airflow XCom.
* **Обратная совместимость и дедупликация:** при загрузке в staging удаляются дубликаты по `uniq_id`, а при отсутствии поля `status` в исторических файлах автоматически проставляется значение `shipped`.
* **Параллельное обновление измерений:** таблицы `d_item`, `d_city`, `d_customer` обновляются параллельно перед расчётом фактов.
* **Идемпотентные миграции:** DDL-изменения вынесены в папку `migrations/` с защитой `IF NOT EXISTS`.

## Структура репозитория
```text
├── dags/
│   ├── sales_retention_mart_dag.py   # Основной DAG (API -> S3 -> STG -> Mart)
│   └── sql/                          # SQL-скрипты обновления измерений, фактов и витрины retention
├── migrations/
│   ├── mart.f_sales.sql              # Миграция для добавления колонки status
│   └── mart.f_customer_retention.sql # DDL витрины удержания клиентов
├── .gitignore
├── requirements.txt
└── README.md
```

## Настройка и запуск
1. Установите зависимости:
   ```bash
   pip install -r requirements.txt
   ```
2. Примените миграции из папки `migrations/` в целевой базе PostgreSQL.
3. Настройте в **Apache Airflow**:
   * **Connections:** `http_conn_id` (URL API и `api_key` в Extra), `postgresql_de` (DWH PostgreSQL)
   * **Variables:** `REPORT_API_NICKNAME`, `REPORT_API_COHORT`, `REPORT_S3_BASE_URL`
4. Активируйте DAG `sales_retention_mart`.
