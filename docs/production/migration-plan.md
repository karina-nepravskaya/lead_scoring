# План реализации и приёмки
Это последовательные reviewable milestones. Architecture PR не означает, что весь pipeline уже построен.

## M0 — закрепить дизайн и инвентаризацию
Deliverables: эти документы; source field mapping; список existing AWS jobs/scripts/configs; список gaps между GitHub и deployment.
Приёмка: каждый источник признаков и таргета известен, score timing и labels cutoff утверждены.
Rollback: закрыть design PR. AWS не меняется.
Затраты: без постоянно работающей новой инфраструктуры.

## M1 — reproducible repository / release foundation
- Перенести проверенные Glue scripts из feat/glue-pysparl-etl через PR. Сначала сверить их с фактическими S3 scripts; ветка не является доказательством равенства deployed code.
- Исправить фактические дефекты отдельными commits. Пример в прочитанном silver_crm.py: withColumnRanamed — опечатка в условной ветке rename; не запускать production как есть.
- Убрать latest-only и global overwrite как единственный способ ведения истории.
- Добавить package layout и CLI, сохранив один trainer и shared features.
- Проверить рабочий serving Docker build context из S3, включить исходники Dockerfile/app/serve в Git и фиксировать lock dependencies.
- Training metadata: Python/sklearn/dependencies, image digest, git_sha, input manifests, config, random seed.
- GitHub CI: unit/contract/DAG import, temporal leakage and maturity cases, smoke artifact load в целевом image.
- Terraform modules/envs + state bootstrap, OIDC trust с repo/environment/ref restrictions; deploy только reviewed plan.
Приёмка: любой model/release воспроизводится без notebook paths и ручного копирования веток.
Rollback: предыдущий release commit/image digest; существующая работающая модель сохраняется.
Затраты: CI/build/storage, без MWAA baseline до отдельного решения.

## M2 — Salesforce batch ingestion
- Реальный sandbox либо явно synthetic contract fixtures.
- Schema describe/mapping, Bulk API query jobs, all-page download, deletion/merge policy.
- Immutable Bronze manifests, conditional commit, source cursor и replay.
- Integration checks: empty interval, multi-page results, overlap duplicates, interruption before/after commit, expired auth, schema drift, hard-delete reconciliation.
Приёмка: два одинаковых запуска не теряют и не удваивают изменения; watermark advances только после complete publication.
Rollback: остановить schedule и восстановить cursor из run registry; RAW сохранён.
Затраты: Salesforce API limits, Fargate/S3/DynamoDB, egress выбран явно.

## M3 — Silver/Gold и Airflow development
- Version history и source availability timestamps.
- Separate scoring features / mature labels; источник платежей, app attribution и catalogs входят в dependency contract.
- Shared feature semantics и DQ/quarantine; fixed interval backfills.
- Local Airflow Docker Compose с зафиксированной версией; внешние вычисления через wrappers/operators.
Приёмка: поздний платёж, refund, исправление курса и повторный lead воспроизводимо дают ожидаемые snapshots; будущие признаки не меняют старый prediction.
Rollback: pinned prior manifests и release; новые outputs не становятся current.
Затраты: usage Glue, development compute; MWAA ещё не обязателен.

## M4 — batch inference и export dataset
- Approved model разрешается один раз; artifact/image checksums.
- Batch scorer загружает модель один раз; chunks с сохранением lead/prediction IDs.
- Atomic publication результатов и export eligibility.
- Outbox с устойчивыми business event IDs, duplicate prevention и UNKNOWN reconciliation.
Приёмка: из source snapshot получены prediction manifest, export manifest, rejected records с причинами и simulated receipts. No real campaign side effects.
Rollback: запретить export, вернуть model pointer; сохранённые predictions immutable.
Затраты: Fargate/S3; existing serverless endpoint не используется как per-row batch engine.

## M5 — external integration pilot
- Google account/conversion action, OAuth/consent и platform windows подтверждены.
- Точный Data Manager API mapping и destination validation.
- Сначала contract/dry-run validation; test account ограничения отдельно проверяются. Не обещаем, что test account будет обучать Smart Bidding.
- Live send только после approval; нет изменения кампаний/бюджетов через data pipeline.
- Source/feature/prediction/export/receipt lineage и reconciliation.
Приёмка: ограниченный live pilot с подтверждёнными diagnostics, а не только HTTP success.
Rollback: отключить delivery DAG, сохранить outbox; исправления ранее принятых событий — только поддерживаемый platform workflow.
Затраты/риск: рекламные решения используют новые values; кампании и расходы требуют отдельного бизнеса approval.

## M6 — managed production operations
- IaC plan для MWAA, VPC/egress, runtime roles, encryption, retention, alerts и budgets.
- Dev/staging/prod promotion, release approvals, SLO и incident runbooks.
- Regular mature-cohort monitoring; baseline/champion/challenger и rollback.
- Classic SageMaker Training Job при подтверждённой квоте; если квота недоступна, отдельно согласовать production executor. Ручной notebook не объявляется регулярным production trainer.
Приёмка: восстановление после failed extraction, failed Glue, Google outage, model rollback и environment redeploy; сохранность manifests.
Rollback: остановка schedules, rollback DAG/config/package release; restore из IaC/state и backup.
Затраты: постоянный baseline MWAA + network + storage, отдельно usage compute.

## M7 — scale по измеренным ограничениям
- Iceberg для частых upserts и history snapshots, compaction, partition evolution и deletion requirements.
- Parallel extraction/scoring по согласованным shard keys; central API rate limits.
- Multi-account isolation, HA managed services, RPO/RTO и обоснованная replication.
- Независимость ingestion от Ads outage; outbox backlog не останавливает lake.
- Streaming/online features добавляются только при требовании latency, которое batch не выполняет.
Приёмка: нагрузочные замеры чтения/joins/scoring/export, стоимость на batch/1000 leads и проверка восстановления.
Rollback: уменьшение concurrency, остановка live export, прежний storage reader через compatibility boundary.
Никакого обещания «150k за 20 минут» без workload benchmark.

## Решения, которые реально нужны от владельца
1. Salesforce sandbox/Developer Org есть? Какие объекты хранят оплату, refunds и click attribution?
2. Local Airflow first или сразу MWAA после расчёта baseline?
3. Допустимая задержка: 12 часов, 1 час или другое; как поздно относительно creation можно делать initial score?
4. Источники currency/price/discounts; predicted revenue или margin?
5. Google account и conversion action; согласие/measurement policy; нужен ли сейчас только export dataset?
6. Объём новых/изменённых лидов, длина истории, API limits и backfill объём.
7. Retention/PII, dev/staging/prod accounts, RPO/RTO и incident owner.
8. Правило возвратов и source completeness, чтобы финальные метки не менялись неявно.

## Признаки завершённой системы
- Source → prediction → exported event → receipt воспроизводится по IDs/manifests.
- Никаких production данных/секретов/model.joblib в Git; никакой runtime зависимости от notebook/shared mount.
- Отдельно доказаны техническая доставка, качество модели и рекламный uplift. Одно не заменяет другое.
- Документация честно различает implemented, tested, deployed и proposed.
