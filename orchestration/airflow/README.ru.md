# Airflow для lead_scoring

Это комплект локальной разработки с реальными AWS/Salesforce адаптерами. Он НЕ разворачивает MWAA и НЕ заменяет полностью production-архитектуру из design PR.

Версии зафиксированы: Airflow **3.2.2**, Python **3.12** в scheduler/tasks, PostgreSQL 16.6, boto3 1.43.0, pyarrow 24.0.0. Constraints vendored из официальной ветки constraints-3.2.2. Нужен Docker Compose v2 с поддержкой `up --wait` (рекомендуется актуальный Docker Desktop).

Python в Airflow не обязан совпадать с Python модели: мы отправляем JSON через boto3, не загружаем model.joblib. В image Airflow нет sklearn, SageMaker Python SDK или trainer. Рабочий inference image не меняется.

## Что установить на Windows

1. WSL2 + Ubuntu: в PowerShell администратора `wsl --install -d Ubuntu`, затем перезагрузка при запросе.
2. Docker Desktop, backend WSL2; включить интеграцию с Ubuntu. Запустить Docker Desktop.
3. Git и VS Code; расширения WSL, Python, Docker полезны, но не обязательны для выполнения.
4. В Ubuntu: `sudo apt update` и `sudo apt install -y git python3`.
5. Для cloud-режима отдельно AWS CLI v2, установленный в том же Ubuntu/WSL, где хранятся AWS profile и SSO cache. Установку CLI делать по официальной инструкции AWS.

Для macOS/Linux: Docker Desktop либо Docker Engine + Compose v2, Git, Python 3 для bootstrap. Airflow/pandas/sklearn на host устанавливать не нужно.
Выдели Docker примерно 6–8 GiB RAM. Если машине тесно, запуск будет медленным: это не повод заменять PostgreSQL SQLite.
Работай из Linux home, например `~/projects/lead_scoring`, а не из `/mnt/c/...`, чтобы избежать проблем прав и производительности bind mounts.

Код должен попасть в твой обычный checkout через PR. Локальный dev checkout нормален; runtime image не делает git clone branch. Package и DAG встроены в image, изменение кода требует rebuild.

## Быстрый старт без AWS

Из корня репозитория, после получения этих файлов:

```bash
cd orchestration/airflow
python3 tools/init_local.py
docker version
docker compose version
docker compose config --quiet
docker compose build
docker compose run --rm airflow-init
docker compose up -d --wait api-server scheduler dag-processor triggerer
```

Bootstrap генерирует `.env`, ключ шифрования Airflow, JWT/API secrets и локальный UI password. Не коммить `.env` или `runtime/`.
Открой http://localhost:8080. Пользователь `admin`; пароль смотри локально: `cat runtime/passwords.json`.
UI привязан к 127.0.0.1. SimpleAuthManager выбран только для разработки; публичный production UI таким способом не поднимать.

```bash
docker compose exec -T scheduler python /opt/airflow/project-tools/check_dags.py
docker compose exec -T scheduler airflow dags list
docker compose exec -T scheduler airflow dags list-import-errors
docker compose exec -T scheduler airflow dags trigger lead_scoring_demo
```

Три DAG изначально paused и manual (`schedule=None`). Для обработки запуска через scheduler включи demo DAG в UI (unpause), затем Trigger. Через CLI перед trigger: `docker compose exec -T scheduler airflow dags unpause lead_scoring_demo`.
Для синхронной локальной проверки без ожидания scheduler:

```bash
docker compose exec -T scheduler airflow dags test lead_scoring_demo 2026-12-10
```

demo использует три synthetic fixtures и константу 0.04, явно `simulated=true`. Это тест оркестрации, НЕ результат нашей ML-модели. Он делает input → validation → predictions → export/rejected datasets.
Результаты: `runtime/demo/lead_scoring_demo/<run-hash>/...`. У каждого publication data.jsonl, manifest.json и `_READY` с SHA256.
Локальные file:// ссылки допустимы только потому, что все Compose components используют общий bind mount. В distributed/MWAA mode артефакты должны быть в S3.

## Подключить существующий AWS endpoint

Этот DAG читает S3, вызывает платный inference, пишет только в изолированный prefix `lead-scoring/airflow-dev/runs/`. Никаких Training Jobs, новых endpoint или изменений модели.

1. Настрой AWS profile через SSO/approved role, не копируй admin access keys в `.env`:

```bash
aws configure sso --profile lead-scoring-dev
aws sso login --profile lead-scoring-dev
aws sts get-caller-identity --profile lead-scoring-dev
```

Если IAM Identity Center у тебя не настроен, эти команды не создадут его автоматически. Нужен утверждённый способ получения temporary credentials/profile. Secrets в чат не присылай.

2. Подготовь cloud config:

```bash
cp config/runtime.json config/local.json
```

3. Добавь в локальный `.env` абсолютный путь и профиль, измени flag:

```text
AWS_CONFIG_DIR=/home/YOUR_LINUX_USER/.aws
AWS_PROFILE=lead-scoring-dev
LS_ALLOW_CLOUD=true
```

SSO login выполняется на host. Cache смонтирован read-only. Если сессия истекла, снова login на host и повтори task. Refresh, которому нужна запись в cache, read-only mount не поддерживает.

4. Пересоздай локальные сервисы с opt-in overlay:

```bash
docker compose -f compose.yaml -f compose.aws.yaml config --quiet
docker compose -f compose.yaml -f compose.aws.yaml up -d --force-recreate api-server scheduler dag-processor triggerer
docker compose -f compose.yaml -f compose.aws.yaml exec -T scheduler airflow dags unpause lead_scoring_gold_endpoint
docker compose -f compose.yaml -f compose.aws.yaml exec -T scheduler airflow dags trigger lead_scoring_gold_endpoint --conf '{"confirm_cloud":true,"limit":10}'
```

В UI удобнее: DAG → Trigger → `confirm_cloud=true`, `limit=10`. Два opt-in gates нужны, чтобы случайный UI click не начал cloud processing.
`config/local.json` уже содержит известные bucket/region/endpoint и Gold eval prefix. Они исторические: adapter проверит account и InService/Approved статус, но не создаст отсутствующий endpoint.
Из WSL через public AWS API удалённые interface VPC endpoints восстанавливать не надо. Local runner не находится в private Studio VPC.

Минимальный IAM пример: `iam/local-runner.example.json`. Его установка отдельно; скрипт policy не применяет. Для SSE-KMS потребуются scoped kms:Decrypt/GenerateDataKey, если это следует из фактической encryption policy.
Salesforce/Glue права в базовую policy намеренно не входят: сначала подставить реальные resource ARNs, затем добавить GetSecretValue, glue:GetJob/GetJobRun/StartJobRun только на эти ресурсы и проверить Glue execution role доступ к отдельным inputs/output prefix.

Gold bridge поддерживает Parquet и сохраняет точные keys/ETags/hash входов. Он ограничен 50 MiB compressed/100k rows входного Gold и максимум 1000 scoring rows. Это инструмент интеграции с текущим набором, а не large-scale Spark replacement.
Отправка в endpoint идёт chunks по 10. Каждый ответ сохраняется checkpoint, завершённые chunks при retry не вызываются снова. При ambiguous timeout повторный stateless model computation возможен; это не exactly-once гарантия оплаты запроса.
При изменении endpoint deployment в середине run результат не публикуется. Версия Model Package, image и endpoint config сохраняются в lineage.

Исторический Gold eval не содержит gclid/consent/click timestamp: predictions будут успешны, а `ads-export` может иметь 0 rows. Причины будут в `ads-rejected`. Никакие attribution IDs не выдумываются.
`ads-export` — внутренний candidate dataset, НЕ готовый Google API request. Код не отправляет в Google, не меняет кампании и не создаёт дубли конверсий. Destination-specific windows, privacy/consent и окончательный API mapping требуют отдельного адаптера.

## Salesforce → Bronze → Glue → Gold → endpoint

`lead_scoring_salesforce_glue` тоже manual и по умолчанию не запускается: реальные mapping/Glue job names ещё неизвестны.
Перед запуском нужны:
- Salesforce sandbox/Developer Org с API access и integration user;
- OAuth External Client App/Connected App с разрешённым выбранным grant;
- созданные поля и реальные API names для mapping;
- существующий AWS Secrets Manager secret;
- проверенные Glue scripts, inputs reference/events/payments и run-specific outputs.

Secret создаётся отдельно в AWS UI/approved tooling; шаблон структуры ниже НЕ содержит действующих credentials:

```json
{
  "instance_url": "https://YOUR_ORG.my.salesforce.com",
  "grant_type": "client_credentials",
  "client_id": "...",
  "client_secret": "..."
}
```

Для OAuth refresh-token flow: `grant_type=refresh_token`, `refresh_token`, при необходимости `token_origin=https://login.salesforce.com` или `https://test.salesforce.com`. Пароли/MFA не используются. Secrets и HTTP bodies в task logs не печатаются.

Сверь доступную Salesforce API version в org. Перенеси настроенные ключи из `config/salesforce-glue.example.json` в `config/local.json`.
Не копируй example names как реальные. Дополнительные Salesforce attrs (gclid/consent) можно сохранить в RAW через расширение crm_mapping и адаптировать Gold; старый Gold job их не выпускает.
Изменение только `crm_mapping` не создаёт Salesforce fields. Opportunity ClosedWon не является гарантией успешной оплаты.

```bash
docker compose -f compose.yaml -f compose.aws.yaml exec -T scheduler airflow dags unpause lead_scoring_salesforce_glue
docker compose -f compose.yaml -f compose.aws.yaml exec -T scheduler airflow dags trigger lead_scoring_salesforce_glue --conf '{"confirm_cloud":true,"limit":10,"source_from":"2026-12-10T00:00:00+00:00","source_to":"2026-12-11T00:00:00+00:00"}'
```

Извлечение — read-only Bulk API 2.0 queryAll по SystemModstamp с фиксированным интервалом, все result pages, raw CSV + canonical CRM CSV + manifest.
Реальный инкрементальный production cursor, hard-delete reconciliation, полноценная SCD history и доступность всех источников здесь не реализованы. На время разработки интервалы задаются явно; max_active_runs=1 не заменяет distributed lock.
Удалённые/merged records сохранятся в raw pages, но дальше adapter остановится: текущий teaching Glue не умеет безопасно применять tombstones. Не игнорируем delete events.
До первого Salesforce full-chain run необходимо исправить/проверить существующие Silver/Gold: latest-only history, lead_number только по delta, timestamp parsing, глобальные overwrite и отсутствие maturity/attribution. Adapter не может исправить Spark business logic автоматически.
Gold для новых Salesforce leads требует не только Lead extract, но и web/events/campaign/catalog inputs. Пути должны ссылаться на согласованные input snapshots, а не произвольное latest.

Glue names и arguments только читаются/используются; новые jobs не создаются. Все декларированные output arguments обязаны указывать внутрь нового run prefix.
StartJobRun не имеет безусловного exactly-once: intent + returned RunId сохраняются. Если процесс умер между вызовом и сохранением ответа, run считается UNKNOWN, автоматический новый job не стартует. Найди фактический run в Glue и сверяй journal до manual retry.
Очистка/отмена Airflow task не гарантирует остановку remote Glue job: его состояние и отмену нужно отдельно проверить. Timeout job задан 15 min по умолчанию, но worker size/cost определяется существующим Glue job.
Не запускай этот DAG на текущем teaching Glue без review. Сначала заработает demo, затем Gold endpoint DAG, затем подключим source layer.

## Где файлы и что делает каждый

```text
compose.yaml                     PostgreSQL + API + scheduler + dag-processor + triggerer
compose.aws.yaml                 opt-in AWS profile/config mount
Dockerfile / requirements.txt    воспроизводимая среда orchestration
constraints-3.12.txt              vendored официальные constraints Airflow
tools/init_local.py              локальные passwords/keys, никаких cloud calls
tools/check_dags.py              импорт/валидация настоящим Airflow SDK
dags/lead_scoring.py             3 графа зависимостей
src/lead_airflow/store.py        immutable publications, hashes, _READY
src/lead_airflow/contracts.py    11 features, numeric checks, export screening
src/lead_airflow/pipeline.py     Gold bridge, endpoint chunks, lineage, export
src/lead_airflow/salesforce.py   OAuth + read-only Bulk query + page download
src/lead_airflow/glue.py         preflight + existing job launch/reattach
src/lead_airflow/settings.py     config, cloud opt-in, region, account
config/runtime.json             безопасные значения по умолчанию
config/salesforce-glue.example.json configurable source/job examples
iam/local-runner.example.json   пример scoped policy; не применяется автоматически
tests/test_pipeline.py          tests с fake clients, без платных AWS вызовов
.github/workflows/airflow.yml    в корне repo: image build, tests, parse, demo DAG
```

## Изменение кода, тесты, остановка

```bash
docker compose build
docker compose up -d --force-recreate api-server scheduler dag-processor triggerer
docker compose run --rm scheduler python -m unittest discover -s /opt/airflow/project-tests -v
docker compose run --rm scheduler python /opt/airflow/project-tools/check_dags.py
docker compose logs --tail 100 scheduler dag-processor
docker compose down
```

При cloud overlay используй оба `-f` во всех командах, где нужен профиль. Секреты и config в logs не выводи; `docker compose config` без `--quiet` покажет интерполированные локальные secrets.
`down` останавливает локальный Airflow и PostgreSQL, сохраняет DB volume, logs, checkpoints. `down -v` уничтожит metadata DB: это не обычный способ остановки. Не удаляй Spaces/S3/model ради остановки локального Airflow.
Изменение config/local.json подхватывается task runtime. Изменение DAG/package/fixtures требует image rebuild. Несовместимый release нельзя выкатывать на активный run: дождаться завершения/остановить runs и согласовать rollout.
Все DAG сейчас без расписания. После ручной проверки data intervals/cursors/SLA можно отдельным reviewed change добавить schedule. Не делай paid cron до этого.

## Что ещё нужно для production

Managed Airflow/MWAA или HA deployment с нормальным auth, external task execution, distributed state/outbox, полноценные source history/PIT contracts, labels с 120-day maturity и source-coverage, мониторинг качества и training/approval pipeline.
Здесь не добавляются фиктивные training/monitoring DAG без готового data contract. Не запускается Training Job с неизвестной квотой. Текущий src/train.py остаётся единственным trainer до отдельного refactor.
Local Compose не выдаётся за production MWAA. Перенос в MWAA требует совместимой поддерживаемой AWS версии Airflow/providers, S3 DAG deployment, IAM execution role, network egress к Salesforce и Google и отдельного расчёта постоянных расходов.

## Источники версий и поведения
- https://airflow.apache.org/docs/apache-airflow/3.2.2/howto/docker-compose/
- https://airflow.apache.org/docs/apache-airflow/3.2.2/core-concepts/auth-manager/simple/index.html
- https://raw.githubusercontent.com/apache/airflow/constraints-3.2.2/constraints-3.12.txt
- https://developer.salesforce.com/docs/platform/api-asynch/guide/query-create-job.html
