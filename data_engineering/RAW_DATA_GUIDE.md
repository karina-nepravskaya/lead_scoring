# Raw data practice: bronze → silver → gold

`01_make_data.py` writes a **gold** table: one clean row per lead, all features already computed, target included. In real life nobody gives you that table, you build it. This folder simulates **what actually lands in the data lake** from production systems, so you can practise the full medallion flow.

```bash
python data_engineering/make_raw_data.py          # ~40 s, ~100 MB in data/raw/
# ... build silver and gold yourself (pandas, then Athena SQL) ...
python data_engineering/check_gold.py my_gold.csv # compare with the answer key
```

> [!WARNING]
> `data/reference/gold_expected.csv` is the **answer key**. Don't open it while building. Use `check_gold.py`, which tells you which columns are wrong and shows a few examples.

## Sources (bronze)

| Path | System | Format | Grain |
|---|---|---|---|
| `data/raw/crm/leads_export_YYYY-MM.csv` | CRM (sales) | CSV, one file per monthly export | one row per **version** of a lead |
| `data/raw/app_events/ingest_month=YYYY-MM/part-0000.jsonl` | web/app tracking | JSON lines, partitioned by **ingestion** month | one row per event |
| `data/raw/billing/payments.csv` | payment provider | CSV | one row per payment attempt / refund |
| `data/raw/marketing/campaigns.csv` | marketing team | CSV | one row per campaign |
| `data/raw/reference/courses.csv` | product catalog | CSV | one row per course |
| `data/raw/reference/country_groups.csv` | analytics team | CSV | ISO country → reporting group |

### CRM columns
`lead_id, created_at, updated_at, email, first_name, phone, program, quoted_price, country, work_exp, education, preferred_start_date, lead_status, owner`

### App event fields
- **Schema v1** (events before 2023-01-01): `event_id, event_name, anonymous_id, session_id, properties, event_ts, page_url, referrer, user_agent`
- **Schema v2** (from 2023-01-01): `event_id, event_name, anonymous_id, session_id, properties, timestamp, context{page_url, referrer, userAgent}`
- `event_name` is one of `page_view` or `lead_form_submit`. For a submit, `properties.lead_id` links the event to the CRM.

### Payment columns
`payment_id, lead_ref, email, course_id, amount, currency, status, original_payment_id, created_at`

## Target: gold table `gold_lead_features`
One row per real lead. Columns (same names as the model expects in `src/features.py`):

| Column | Business rule |
|---|---|
| `lead_id` | CRM lead id, e.g. `L0001234` |
| `lead_created_date` | **UTC** date of `created_at`, as `YYYY-MM-DD` |
| `course` | `course_code` from `courses.csv` (e.g. `Applied_AI`) |
| `price` | quoted price in USD as a number |
| `traffic_source` | one of `paid_search`, `facebook`, `linkedin`, `email`, `referral`, `organic` (rules below) |
| `device` | one of `desktop`, `mobile`, `tablet`, from the user agent of the submit event |
| `work_experience` | bucket `0-2`, `3-5`, `6-10`, `11-15`, `16+`, or null |
| `education_level` | `High school`, `Bachelor`, `Master`, `PhD`, or null |
| `media_type` | `branded` / `non_branded`, from the campaign; null if there is no campaign |
| `country_group` | `US`, `UK`, `EU`, `India`, `APAC`, `Other` (via `country_groups.csv`) |
| `search_type` | `brand` / `generic` / `competitor`, from the campaign; null if there is no campaign |
| `days_to_course_start` | `preferred_start_date` − `lead_created_date`, in days |
| `lead_number` | 1 for the person's first lead, 2 for the second… Person = normalized email; order by `created_at` |
| `enrolled` | target, see the label rule below |

### Rules you need
1. **Which leads.**
   - Every `lead_id` in the CRM, **except test leads**: email domain `example.com` or `test.com`, or `first_name` equal to `test` / `qa` (any case).
   - Several rows per lead are versions. Feature fields don't change between versions; take the latest by `updated_at`.
2. **Attribution (traffic_source, media_type, search_type).**
   - Find the `lead_form_submit` event with this `lead_id`, take its `session_id`, and look at the **first event of that session** by time (the landing page). Only the landing URL carries UTM parameters.
   - On that landing URL, in this order (case-insensitive):
     - `utm_medium=email` → `email`
     - `utm_medium=referral` → `referral`
     - `utm_source` in `facebook`, `fb`, `instagram`, `ig` → `facebook`
     - `utm_source=linkedin` → `linkedin`
     - `gclid` present, or `utm_source=google` with `utm_medium` in `cpc`, `ppc` → `paid_search`
     - no query parameters at all → `organic`
   - `utm_campaign` → `campaigns.csv`. `campaign_name` looks like `CHANNEL | MEDIA | SEARCH | QUARTER`: token 2 gives `media_type`, token 3 gives `search_type`.
3. **Device** from the user agent: `iPad`, or `Android` without `Mobile` → `tablet`; else `iPhone` or `Mobile` → `mobile`; else `desktop`.
4. **Work experience.** Text ranges map to buckets. A plain number of years goes into the bucket that contains it (e.g. `4` → `3-5`, `20` → `16+`).
5. **Label `enrolled = 1`** if the lead has at least one payment that:
   - is successful (`paid` / `succeeded`, any case);
   - is made **0 to 120 days** after the lead's `created_at`;
   - and is **not refunded**. A refund is a separate row with `status=refunded`, and its `original_payment_id` points to the paid row.

   Otherwise `enrolled = 0`. All data was extracted on **2024-06-01**, so the 120-day window is complete for every lead.

## Data quality issues waiting for you (find them yourself)
- **Duplicates:**
  - several versions per lead;
  - the same row in two monthly exports (overlap);
  - the same event delivered twice (same `event_id`);
  - a duplicated campaign row.
- **Time:**
  - `created_at` comes in three formats (naive UTC, local time with offset, epoch seconds), and the format depends on the export month;
  - events use epoch milliseconds or ISO strings, depending on the schema version;
  - some events arrive late, in the *next* ingestion partition.
- **Schema evolution** in app events (fields renamed and nested).
- **Free text needing standardization:**
  - `program` (names, cases, spaces, suffixes, course ids);
  - `country` (names, ISO codes, local spellings);
  - `work_exp`, `education`;
  - many spellings for "missing".
- **Inconsistent keys:**
  - email casing and whitespace;
  - `lead_ref` in payments written in four different ways;
  - campaign ids in different case.
- **Formats:** prices like `$2,800.00`, `2800`, `USD 2800`; dates like `2024-03-05` and `05.03.2024`.
- **Test data mixed with real data.**
- **Leakage traps:** `lead_status` (it says `Enrolled`!), `updated_at`, `owner` and anything from payments must **not** become model features. They describe what happened *after* the lead was created.

## Suggested layers
| Layer | Tables | What happens |
|---|---|---|
| **Bronze** | raw files as they are (+ `source_file`, `ingested_at`) | nothing is changed, so you can always reprocess |
| **Silver** | `silver_leads` (1 row per lead, typed, standardized, no test leads), `silver_events` (deduplicated, one schema, UTC timestamps), `silver_payments` (normalized `lead_id`, status, timestamps), `silver_campaigns` | cleaning, typing, deduplication, standardization: reusable for any use case |
| **Gold** | `gold_lead_features` | business logic for *this* model: attribution, label window, `lead_number` |

## Plan: AWS Bronze → Silver → Gold
1. Generate synthetic source files with `data_engineering/make_raw_data.py`.
2. Upload only `data/raw/` to the project's S3 bucket under the Bronze prefix.
3. Create Glue Data Catalog tables over the raw sources and inspect their schemas.
4. Use small Athena queries to explore the raw data and confirm the data contract.
5. Build a Glue PySpark job that cleans and standardizes the raw sources into Silver Parquet tables.
6. Build the model-specific Gold table from Silver and check it with `data_engineering/check_gold.py`.