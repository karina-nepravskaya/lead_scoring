# Airflow: orchestration contract
Статус: спецификация DAG; executable DAG files ещё не реализованы.

## Границы ответственности
Scheduler управляет расписанием, зависимостями, retries, pools, backfills и состоянием задач.
Compute выполняется в Glue/ECS/SageMaker. Через XCom передаются только IDs, manifest URIs и статусы.
Нет передачи DataFrame, CSV contents, credentials или model.joblib через XCom.
Локальный filesystem worker считается временным; соседняя задача не обязана попасть на ту же машину.
Никаких API calls и скачивания данных при импорте DAG.

## DAG A: salesforce_ingest
Schedule proposal: 0 */12 * * * UTC. max_active_runs=1 для live cursor; catchup=False до явного backfill решения.
Tasks:
1. claim_source_interval — conditional lease в run registry; source/interval/run fingerprint.
2. resolve_source_schema — config mapping и schema fingerprint; fail при destructive drift.
3. submit_bulk_queries — по source objects с фиксированными cutoffs; сохранить job IDs.
4. await_bulk_queries — sensor reschedule/deferrable, если operator/provider это поддерживает.
5. download_all_pages — ECS task, results в immutable Bronze attempt prefix.
6. validate_extract — pages complete, schema, counts, timestamps, duplicates/change keys.
7. publish_bronze_manifest — SHA256, object versions и conditional commit.
8. commit_source_watermark — только после committed Bronze; retry восстанавливает состояние.
9. notify_downstream — URI committed source manifest; не «latest prefix».
Extraction DAG не ждёт Google delivery: API outage не должен мешать продолжать собирать CRM историю.

## DAG B: lake_and_batch_score
Trigger: committed input manifest/explicit run parameter. Dataset/asset event механика выбирается после pin версии Airflow/MWAA.
Зависимые источники имеют собственные freshness/coverage gates; один Salesforce commit не делает billing/web данные автоматически свежими.
Tasks:
1. validate_run_inputs — manifest exists, _READY hash, source compatibility.
2. silver_lead_versions / silver_payments / silver_attribution / silver_reference — Glue jobs параллельно с pools.
3. publish_silver_snapshot — DQ, uniqueness, deterministic dedup и mapping; один manifest.
4. build_scoring_features — historical availability policy + eligible new leads; без target.
5. validate_feature_snapshot — schema, parse errors, key uniqueness, row-count и distribution gates.
6. resolve_approved_model — ModelPackage ARN, artifact hash, image digest фиксируются один раз для run.
7. batch_predict — ECS task скачивает артефакт из доверенного registry/S3, проверяет hash, загружает один раз, обрабатывает chunks.
8. validate_predictions — one result per input ID, finite 0<=p<=1, money/currency validation.
9. publish_predictions — immutable Parquet + manifest, prediction business keys.
10. prepare_ads_export — join restricted attribution, consent/windows/dedup; eligible/rejected counts.
11. publish_export_dataset_and_outbox — immutable export manifest плюс conditional outbox insertion.
12. publish_run_summary — coverage/freshness/model version/rows/durations.
DAG B выпускает набор для доставки; не требует успешного Google API ответа.

## DAG C: ads_delivery
Schedule proposal: hourly либо explicit committed outbox batch.
1. claim_ready_events — limited page, destination pool, fencing/lease.
2. validate_destination_and_payload — approved config; live_send default false вне prod.
3. submit_batches — Data Manager API adapter; соблюдает API limits.
4. collect_receipts — request IDs и per-event result; async request не принимается за окончательный результат.
5. reconcile_unknown_and_partial_failures — не слепое повторение timeout requests.
6. commit_delivery_state — ACCEPTED/RETRYABLE/REJECTED/UNKNOWN.
7. alert_on_lag_or_rejections — export age и причины.
DAG может завершиться failed по SLA, но не теряет уже принятые event IDs.
Для simulated delivery отдельный receipt backend с явным флагом simulated=true; не называем его Google acceptance.

## DAG D: mature_labels_and_monitoring
Schedule proposal: daily.
1. resolve_observation_cutoff_and_source_coverage.
2. build_labels_120d — maturity gate + refunds policy.
3. select_mature_prediction_cohorts — join сохранённых predictions по lead_id и scoring policy.
4. compute_model_and_business_metrics — AP, Brier, thresholds, calibration, сегменты; actual revenue отдельно.
5. publish_monitoring_report — manifest и model/cohort versions.
6. alert_quality_or_data_coverage — нет финальных metrics по незрелым лидам.
7. publish_retraining_candidate — сигнал для review, не автоматический deploy.
Model drift, data drift и снижение campaign ROAS — разные сигналы.
Если monitoring labels coverage невалиден, report помечается incomplete, а не «модель деградировала».

## DAG E: model_training
Schedule proposal: weekly/manual, но только после source maturity и достаточности данных.
1. freeze_dataset_manifest.
2. validate_temporal_split_and_baselines.
3. train_base_model.
4. calibrate_and_select_on_validation.
5. evaluate_locked_holdout — отдельный report, не повторяющийся tuning на test.
6. apply_quality_gates.
7. register_candidate_pending_approval.
Approval и deployment являются отдельным release процессом; DAG не утверждает сам себя.
Classic executor: SageMaker Training/Processing при наличии квот.
До подтверждения квоты обучение может выполняться тем же pinned train container в явном dev/manual контуре; это не SageMaker Training Job.
Не строим второй notebook-only trainer.

## Retries, backfills, failure rules
- data_interval_start/end и explicit input manifest управляют данными. datetime.now() только для telemetry, не для выбора входа.
- run_id — orchestrator execution; batch_id/dataset_id — stable data identity; attempt_id — новый storage attempt. Не смешиваем.
- max_active_runs не заменяет DynamoDB lock: возможны external/manual starts.
- Glue/ECS retries reattach к ранее запущенному job/task, где возможно. Source ID/client token фиксируется до повторного запуска.
- API 429/5xx: bounded exponential backoff+jitter. Schema/auth/permanent field errors не лечатся бесконечным retry.
- Job timeout контролирует и Airflow, и remote compute; отмена DAG требует явного stop/cancel remote job.
- Timeout после external submission → UNKNOWN, затем reconciliation, а не новый event.
- При failed DQ incomplete attempts не получают _READY и downstream не запускается.
- Backfills используют explicit interval и release; лимит pools. Доставка в Ads отключена по умолчанию.
- Retention удаляет непубликованные attempts после заданного срока; published artifacts только по lifecycle policy.
- Пустой валидный input может дать skipped scoring. Branch/trigger rules учитывают skipped vs failed; all_done допустим для cleanup, не для публикации success.

## Development → MWAA
1. Зафиксировать совместимую связку Airflow/MWAA/Python/Amazon provider из актуально поддерживаемых AWS версий.
2. Local Docker Compose: Airflow + PostgreSQL metadata; AWS tasks запускаются только явным environment switch. Локальная DB volume не хранится в Git.
3. CI: DAG import/serialization checks, contract tests и fake service clients; parse не обращается к AWS/Salesforce/Google.
4. Собрать versioned DAG bundle и worker package. Runtime не делает git clone branch и не скачивает меняющийся requirements.txt из main.
5. MWAA deploy публикует release bundle в выделенный S3 DAG path; runtime version/provider deps pin.
6. Не допускается смешивание несовместимых DAG и packages в rolling update: additive package release, совместимый DAG rollout, versioned external task definitions.
7. Promotion dev → staging → prod использует одинаковые image digests и packages, разные configs/roles.
8. MWAA environment sizing, network egress и logs retention рассчитываются до apply.

## Минимальный operational dashboard
По каждому run: source intervals, rows in/out, rejected rows, source coverage, model ARN/digest, export lag, delivery states, task durations, API retries и cost attribution tags.
Alerts отправляются в заранее утверждённый канал; этого канала пока нет.
