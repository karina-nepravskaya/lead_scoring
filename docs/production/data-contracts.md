# Данные и временная корректность
Статус: проект контрактов. Salesforce custom fields и реальные Google destination IDs пока не подтверждены.

## 1. Source mapping
Нельзя предполагать, что Salesforce Lead содержит достоверные оплаты, веб-атрибуцию и все наши признаки.

| Набор | Обязательный смысл | Кандидат источника | Что выяснить |
|---|---|---|---|
| Lead | stable lead ID, CreatedDate, SystemModstamp, deleted/merge state | Salesforce Lead + история | org, mapping, field tracking |
| Person linkage | стабильный pseudonymous person key | CRM identity service | как пережить Lead → Contact conversion |
| Purchase/payment | успешные оплаты и refunds с временем события | billing либо отдельный Salesforce object | Opportunity ClosedWon не равен факту оплаты |
| Course/offer | course_id, цена оффера, валюта и effective dates | product catalog / CRM | цена на момент скоринга, скидки |
| Attribution | lead_id, click ID, click time, consent | web/app → CRM / tracking batch | gclid/gbraid/wbraid и сроки хранения |
| Campaign dimensions | versioned campaign metadata | marketing export/API | effective dates, join keys |

Если нет payment timestamps и coverage watermark, честный enrolled_120d построить нельзя.
Если источник не хранит историю mutable fields, нельзя восстановить признаки на создание лида только из сегодняшнего snapshot.

## 2. Batch extract и cursor
- Initial backfill делается явным source interval и стабильной schema version.
- Каждая регулярная выгрузка использует фиксированный верхний cutoff из Airflow data interval, а не текущее время при retry.
- Изменения: SystemModstamp >= committed_watermark - overlap AND SystemModstamp < interval_end.
- Начальный overlap — конфигурация, подлежит проверке по source lag; не объявляется гарантией отсутствия пропусков.
- Bulk API 2.0: создать query job, дождаться JobComplete, скачать все result pages/locators.
- Query jobs и страницы фиксируются в run registry: retry продолжает job или документированно создаёт новую attempt, не смешивая partial outputs.
- Watermark двигается после успешной публикации Bronze manifest, независимо от downstream scoring. Downstream повторяет тот же committed Bronze snapshot.
- SystemModstamp + Id идентифицируют change version; timestamp без ID не обеспечивает уникальность.
- queryAll учитывает soft deletes; hard deletes требуют отдельного удаления/replication feed либо регулярной сверки. Отсутствие строки в incremental extract не является удалением.
- Lead merges/conversion сохраняют lineage до Contact/Opportunity/payment; новый ID не должен создавать вторую рекламную конверсию.
- Один источник обновляет cursor последовательно; concurrency контролируется conditional lease. Backfill не двигает live watermark.
- Salesforce multi-object extracts не считаются общей транзакционной snapshot; есть cutoffs/coverage по каждому объекту и reconciliation.

## 3. Bronze publication manifest
Обязательные поля: schema_version, source, object, source_interval_start/end, extraction_cutoff, run_id, attempt_id, git_sha, query_fingerprint, source_job_id, object files (key, version_id, sha256, byte_count, row_count), source_min/max_system_modstamp, completed_at.
Заголовки Salesforce и исходные значения сохраняются. Нормализация — Silver.
Пустой валидный extract отличается от пропавшего extract; manifest может иметь 0 rows, но не отсутствующие страницы.

## 4. Silver history и point-in-time join
- Silver lead_versions хранит source_updated_at и ingested_at, deleted flag, source identifiers, effective/observed times.
- Latest current view выпускается отдельно от истории.
- Каждый feature snapshot имеет feature_as_of и available_at. event_time <= feature_as_of само по себе недостаточно: информация должна быть доступна системе к этому моменту.
- Для historical evaluation используются только версии available_at <= simulated_prediction_at.
- Текущий учебный assumption «feature fields не меняются» не переносится на реальный Salesforce автоматически.
- Scoring policy v1: один initial score на лид при первой eligible batch обработке; actual predicted_at и feature_as_of сохраняются.
- Если требуется именно score-at-creation, нужны immutable form/creation snapshots. Batch с latest values через 12 часов нельзя выдавать за такой snapshot.
- Уже оплатившие до scoring leads не получают initial predicted-enrollment event. Они идут в отдельную политику actual outcome.
- lead_number считается по person history, доступной к feature_as_of; не по будущим обращениям.
- Каталог цены/курса и campaign attributes join по версии на соответствующий момент.
- Невалидная цена не превращается в «ценность 0» молча: quarantine или явная причина export ineligibility.

## 5. Gold scoring_features
Grain: (lead_id, feature_version, feature_as_of).
11 model features берём из текущего allowlist, пока отдельный model change не утверждён.
Metadata: lead_created_at UTC, feature_as_of UTC, available_at UTC, person_key, source_snapshot_ids, feature_version.
Нет enrolled, payment status, lead_status, future owner changes, IDs рекламы в model input.
Scoring record должен проходить schema, null/range/category checks. errors="coerce" допустим только вместе со счётчиками invalid parse и gate.
price — число для модели; canonical monetary amount для экспорта — Decimal/minor units и ISO currency.
Если валюты разные, необходима явная FX policy; складывать raw prices разных валют нельзя.

## 6. Gold labels_120d
Grain: (lead_id, label_version, labels_as_of).
Fields: lead_created_at, window_end, outcome_event_at, enrolled (nullable), is_mature, labels_as_of, payments_coverage_through, refund_policy_version, source_snapshot_ids.
- Payment window: lead_created_at <= paid_at <= lead_created_at + 120 days.
- Positive outcome до конца окна может быть provisional; в обычную финальную оценку включается вся mature cohort.
- Без закрытого окна enrolled для final dataset остаётся null, а не 0.
- Для maturity недостаточно wall clock: payments_coverage_through должен закрывать window_end, учитывая задержку доставки.
- Исходное учебное правило исключает refunded payment. В реальности нужно утвердить refund cutoff и partial refunds.
- Возврат после 120 дней либо пересматривает label в новой версии, либо не входит в закреплённое правило. Нельзя называть outcome окончательным без этой политики.
- Платёж после 120 дней не превращает enrolled_120d в 1; может входить в отдельную LTV метрику.
- Late arrivals вызывают пересчёт affected cohorts и новую versioned publication.

## 7. Train / calibration / validation / test
- Manifest фиксирует все даты, observation cutoff и точные источники.
- Используются typed UTC timestamps, не строковая сортировка произвольных дат.
- Все labels, использованные при fit/calibration, были доступны на simulated model fitting cutoff.
- При historical replay модель, используемая для каждого prediction period, обучена только на доступных к тому моменту исходах. Нужный purge gap следует из 120-дневного горизонта + reporting lag.
- При симуляции base-model → calibration → later evaluation base-model training не использует outcome labels, ставшие известными только во время calibration prediction period.
- Случайный split недопустим; одинаковые timestamp не режутся произвольно по row count.
- Holdout test остаётся отдельным от model/threshold/calibrator выбора.
- Повторные обращения человека анализируются отдельно: допустимость person overlap зависит от production policy; неизвестные person IDs не считаются одним человеком.
- Baselines: constant probability, простое правило/segment baseline, предыдущая approved model.
- Метрики: AP и prevalence/lift, ROC-AUC, Brier, calibration curves, precision/recall при рабочих thresholds, precision@K, сегменты и доверительные интервалы.
- Isotonic не объявляется лучшим автоматически; сравниваем с raw/sigmoid на честной validation.
- Export predicted value не является actual revenue и не является достаточным доказательством рекламного uplift.

## 8. Prediction history
Grain: prediction_id. Stable business key v1: (lead_id, scoring_policy_version, prediction_event).
prediction_id рассчитывается детерминированно по canonical business key, а не по времени retry.
Fields:
prediction_id, lead_id, lead_created_at, feature_as_of, predicted_at, model_package_arn, model_artifact_sha256, container_digest, feature_version, source_snapshot_id, scoring_policy_version, enrollment_probability, price_amount, currency, expected_value_amount, value_policy_version, run_id.
Повторный score с другой моделью — отдельное shadow prediction; сам по себе не создаёт вторую конверсию.
Published prediction immutable; исправления и supersedes явные.

## 9. Advertising export: внутренний контракт, НЕ готовая API schema
Grain: export_event_id (стабильный across retries).
Fields: export_event_id, prediction_id, destination_account_ref, conversion_action_ref, conversion_event_at, matching_identifier_type, matching_identifier_ref, currency, conversion_value, consent_status, value_policy_version, model_version, eligibility_status, rejection_reason.
Matching ID хранится в restricted attribution dataset, не в публичном metrics manifest.
Eligible: согласованный consent, поддерживаемая attribution, допустимое окно, валидная currency/value, одобренная model/value policy, отсутствие предыдущей успешной доставки события.
Adapter формирует точный Data Manager API payload по актуальному API contract; этот список внутренних полей не отправляется как есть.
Один и тот же lead event не отправляется одновременно как независимые predicted и actual primary conversions без утверждённой bidding policy.
Обновление value требует отдельной поддерживаемой adjustment policy, а не новой начальной конверсии.
Факт после 120 дней обязателен для внутренней оценки, но не гарантированно помещается в Google import/adjustment windows.

## 10. Outbox и доставка
State: READY → CLAIMED → SUBMITTED → ACCEPTED / RETRYABLE / REJECTED / UNKNOWN.
DynamoDB conditional writes ограничивают concurrent submit; lease и fencing token предотвращают двух владельцев.
Atomic claim не гарантирует exactly-once внешнего HTTP API: неизвестный результат запроса сначала reconcile.
Сохраняются deterministic external event key, payload hash, attempt, request ID, submission timestamp, per-event result и final diagnostics.
HTTP 200 не равен принятию всех записей и не гарантирует attribution/use in bidding.
При partial failure повторяются только retryable records; permanent errors quarantine.
Backfill default: export disabled. Явное включение доставки — отдельный release/approval.
Export dataset сохраняется неизменным с manifest; receipts доступны отдельно.

## Открытые решения
Salesforce object/field mapping; paid/refund source; дата/таймзона события; consent; currencies; account/conversion action; score-at-creation vs first-batch-observation; допускаемый lag; API limits; retention; invalid-data fail/quarantine threshold; рекламный experiment protocol.
