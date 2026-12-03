# Lead Scoring → Value-Based Bidding: production design
Статус: проект решения и план реализации. Код DAG, IaC и коннекторов из этого документа ещё не реализован.
Дата проверки GitHub: 2026-12-03. AWS в этой сессии недоступен: подключение требует повторной авторизации.
Владельцем исходников является GitHub; рабочие ноутбуки не являются способом поставки production.

## Подтверждённое состояние
- Репозиторий karina-nepravskaya/lead_scoring, main: a3649484c6cb26e53d60b04240ce79a623a8d785.
- main содержит src/train.py, src/features.py, src/inference.py, учебные scripts 01–05 и CI.
- feat/sagemaker-project в GitHub указывает на тот же commit. Двоеточие в имени S3-backed каталога не является именем Git branch.
- В feat/glue-pysparl-etl (50f92b0b7d9231923d899bc37e4a03d8e07f809d) есть шесть Glue jobs; в main их пока нет. Перед переносом нужен отдельный review.
- Прочитаны gold_lead_features.py и silver_crm.py этой ветки.
- Gold job объединяет features и labels, ставит 0 при отсутствии оплаты без maturity gate, пишет overwrite и не сохраняет gclid в финальную таблицу.
- Silver CRM сохраняет только последнюю версию лида. Это недостаточно для воспроизведения исторических значений mutable fields.
- train.py использует сортировку строковых дат и calibration tail; нет проверки observation cutoff, границ временных наборов и зрелости меток.
- features.py имеет allowlist из 11 признаков; to_numeric(errors="coerce") допускает неявное превращение ошибочных значений в NaN. Нужен отдельный контроль доли таких ошибок.
- Исторический deployment: custom Python 3.11 / sklearn 1.9.1 image, Model Registry v11 и serverless endpoint. Текущий статус не проверен.
- Исторически notebook compute остановлен, четыре interface VPC endpoints удалены; backup в s3://lead-scoring-aws-karina-20261201/lead-scoring/ops/pause-backups/20261202-234319.json.
- Salesforce org, field mapping, источник истинных оплат, Google destination, валюты, consent и production SLA пока не подтверждены.
- Текущие исходные данные учебные, синтетические. Их нельзя называть реальными Salesforce данными.

## Цель и границы
Раз в 12 часов получать новые и изменённые данные Salesforce, строить признаки, скорить новые eligible leads и выпускать версионированный набор событий ценности для рекламной платформы.
Расписание 00:00/12:00 UTC — исходное предложение, не утверждённое бизнесом SLA.
Первый тестовый контур заканчивается валидированным export dataset и simulated receipts. Реальная доставка в рекламную платформу включается отдельно.
Изменение production кампаний и бюджетов не входит в автоматическое развёртывание ML.

enrolled = успешная оплата в пределах [lead_created_at, lead_created_at + 120 days] с согласованным правилом возвратов.
120 дней считаются от создания лида. Это задержка метки, а не требование streaming.

## Целевая схема
```mermaid
flowchart TD
    SF["Salesforce: leads и история"] --> ING["Batch extract"]
    PAY["Оплаты и атрибуция"] --> ING
    ING --> BR["S3 Bronze + manifests"]
    BR --> SL["Glue: Silver history"]
    SL --> GF["Gold scoring features"]
    SL --> LB["Gold mature labels"]
    GF --> SC["Batch scorer"]
    MR["Approved Model Registry version"] --> SC
    SC --> PR["Prediction history"]
    PR --> EX["Export validation + outbox"]
    EX --> DM["Google Data Manager API"]
    DM --> RC["Receipts + reconciliation"]
    PR --> EV["Delayed evaluation"]
    LB --> EV
    GF --> TR["Training dataset snapshot"]
    LB --> TR
    TR --> SM["Train / calibrate / evaluate"]
    SM --> MR
    AF["Airflow: расписание и зависимости"] -.-> ING
    AF -.-> SL
    AF -.-> SC
    AF -.-> EV
```

Airflow запускает и контролирует задачи; таблицы не пересылаются через scheduler/XCom.
Smart Bidding — система Google. Мы поставляем conversion events/value signals через поддерживаемый API, а не тренируем Google модель напрямую.

## Выбор сервисов
| Компонент | Решение | Почему |
|---|---|---|
| Оркестрация | Airflow, managed deployment в MWAA | Один orchestrator для Salesforce, Glue, scoring, Google и backfills |
| Разработка Airflow | Docker Compose, локальная metadata DB | Воспроизводимая разработка; не HA production deployment |
| Extraction / scoring / export | ECS Fargate tasks | Batch compute по запуску; image digest, task IAM и независимость от notebook filesystem |
| Подготовка данных | Glue Spark jobs | Переиспользуем существующую Spark работу; Airflow запускает managed jobs |
| Lake | S3 + Glue Catalog | Отдельные immutable publications и таблицы с контролируемой схемой |
| Начальный формат | Parquet + manifests | Append batches и ограниченные перерасчёты; понятная воспроизводимость |
| Операционное состояние | DynamoDB | Conditional claims, run registry, watermarks и outbox; не место хранения всех dataset rows |
| ML artifacts | S3 + SageMaker Model Registry | Approval и точная версия модели на scoring run |
| Классическое обучение | SageMaker Training Job | Изолированный managed run, данные/config/code/image фиксируются |
| Обычный batch inference | Fargate, model loaded once | Для 12-часового scoring нет необходимости делать HTTP-запрос на каждого лида |
| Альтернатива batch | SageMaker Batch Transform | Managed inference, после проверки quotas, формата и стоимости |
| Online inference | Текущий serverless endpoint | Отдельный путь для запросов; не обязателен для batch DAG |
| Секреты | Secrets Manager | Salesforce/Google OAuth только по runtime role |
| Поставка | GitHub Actions OIDC + Terraform | Краткоживущая AWS авторизация, plan/review/apply |
| Наблюдаемость | CloudWatch logs/metrics/alarms | Длительность шагов, lag, failures, retries, acceptance и расходы |

Не добавляем Kinesis/Firehose: пока нет требования seconds-level ingestion.
Не добавляем Feature Store: offline batch features достаточно; общий feature package и сохранённые snapshots обеспечивают parity.
Не дублируем управление batch DAG через Step Functions. Существующие state machines инвентаризируем и переводим по одному workflow с возможностью rollback.
MWAA — постоянно оплачиваемое окружение, включая сопутствующую сеть. Его создание требует отдельной оценки.
Fargate batch scoring — полноценный production вариант, а не имитация SageMaker endpoint.

## Организация исходников: целевая
```text
.github/workflows/             # CI, build, terraform-plan, release; OIDC
docs/production/               # архитектура, контракты, runbooks, ADR
contracts/                    # machine-readable schemas и fixture contracts
config/dev/                   # несекретные environment values
config/staging/
config/prod/
orchestration/dags/            # только Airflow DAG definitions
src/lead_scoring/
  connectors/salesforce/      # source-specific authentication/query/result parsing
  connectors/google/          # API adapter и receipt handling
  features/                   # shared transformation package
  datasets/                   # feature/label/split materialization
  scoring/                    # approved artifact loader и batch runner
  exports/                    # eligibility, payload mapping, reconciliation
  training/                   # тот же trainer, после refactor src/train.py
  contracts/                  # schema validators
glue/jobs/                    # Spark entry points, shared package from release
containers/                   # train, batch-worker, online-serving Dockerfiles
infra/terraform/
  bootstrap/                  # remote state, OIDC, минимальные deploy roles
  modules/
  environments/dev/
  environments/staging/
  environments/prod/
tests/unit/
tests/contract/
tests/integration/
tests/fixtures/               # только малые synthetic fixtures без PII
```
Это целевая структура, не утверждение о наличии перечисленных директорий.
Ветки используются для PR, а не как production filesystem. После review release привязан к commit SHA, package version и image digest.
Ноутбук может импортировать установленный package или читать S3 datasets, но не определяет production paths.
Не перемещаем старые scripts и не ломаем CI до появления эквивалентного проверенного package entry point.

## Организация S3
Для production отдельные buckets по environment и классам доступа: lake, artifacts, releases, operations.
Имена ресурсов создаёт IaC и экспортирует в environment config. Существующий учебный bucket не переименовываем и не очищаем.
Логические prefix contracts:
```text
lake/bronze/source=salesforce/object=Lead/ingest_date=YYYY-MM-DD/run_id=<id>/attempt=<id>/
lake/bronze/source=<billing|web>/object=<object>/ingest_date=.../run_id=.../attempt=.../
lake/silver/table=<lead_versions|payments|attribution|courses>/schema_version=v1/snapshot_id=<id>/
lake/gold/table=scoring_features/feature_version=v1/snapshot_id=<id>/
lake/gold/table=labels_120d/label_version=v1/snapshot_id=<id>/
lake/gold/table=predictions/model_version=<id>/score_date=YYYY-MM-DD/run_id=<id>/
lake/gold/table=ads_exports/contract_version=v1/export_date=YYYY-MM-DD/batch_id=<id>/
artifacts/models/model_version=<id>/model.tar.gz
artifacts/models/model_version=<id>/metrics.json
artifacts/models/model_version=<id>/provenance.json
artifacts/datasets/dataset_id=<id>/manifest.json
releases/<git_sha>/packages/
releases/<git_sha>/glue/
releases/<git_sha>/dags/
operations/runs/<dag_id>/<run_id>/
operations/ads-receipts/<batch_id>/
```
Каждая publication: data files → manifest.json (точный список keys/VersionIds, SHA256, rows, schema, code release, source intervals) → _READY.
_READY указывает manifest hash. Читатель не сканирует случайный prefix и не читает неполную публикацию.
S3 publication не является атомарным rename: завершённый snapshot публикуется условным обновлением записи run registry.
Не делаем overwrite текущей общей gold директории. Исправление выпускает новый snapshot и явный supersedes.
Parquet меняем на Iceberg при частых MERGE/delete, больших перерасчётах, concurrent writers или необходимости transactional snapshots.
S3 Versioning полезен для восстановления, но не заменяет dataset manifest.

## Security / environments / эксплуатация
- Dev/staging/prod: отдельные accounts для полноценного production; один account с изолированными namespaces допустим только как переходный pilot.
- S3 public access blocked, TLS required, encryption; KMS keys там, где оправданы отдельные политики и аудит.
- CRM identity/PII и click attribution — restricted datasets; модель не получает email, phone или gclid как features.
- Отдельные роли extraction, Glue, scoring, export, deployment. Export имеет доступ к разрешённым predictions + attribution, но не произвольному RAW.
- OAuth refresh/config в Secrets Manager; секреты не в Git, DAG, image или logs.
- MWAA получает нужные API endpoints и/или контролируемый egress; Salesforce и Google требуют внешнего HTTPS.
- Вариант public-subnet Fargate с public IP возможен для pilot; production egress выбираем вместе с security/cost требованиями. Не создаём NAT неявно.
- Retention согласуется по PII, web IDs, prediction audit и model snapshots; разные lifecycle rules для RAW, failed attempts, logs и releases.
- Alerts: freshness/lag, incomplete manifests, DQ/quarantine, scoring failures, duplicate exports, API partial rejections, stale model, mature-label completeness.
- Costs: MWAA/network baseline отдельно от usage Glue/Fargate/Training; budgets и отсутствие бессрочных compute sessions.
- При отказе Google не пересчитываем score: повторяем доставку сохранённых events.
- При model rollback меняется approved deployment pointer для новых scoring runs; опубликованные предсказания не перезаписываются.
- DR: IaC, backup операционного состояния, immutable artifacts/datasets; multi-region replication включается по согласованным RPO/RTO, а не автоматически.

## Источники
- Airflow best practices: https://airflow.apache.org/docs/apache-airflow/stable/best-practices.html
- Salesforce Bulk API 2.0 query: https://developer.salesforce.com/docs/platform/api-asynch/guide/query-create-job.html
- Google Data Manager events: https://developers.google.com/data-manager/api/devguides/events
- Google new offline import integration guidance: https://developers.google.com/ads/blog/posts/2026/05/changes-to-offline-click-conversion
