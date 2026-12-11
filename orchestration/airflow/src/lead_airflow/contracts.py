"""Strict boundary around the existing endpoint's 11 features."""
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import math

CATEGORICAL = ["course", "traffic_source", "device", "work_experience", "education_level",
               "media_type", "country_group", "search_type"]
NUMERIC = ["days_to_course_start", "price", "lead_number"]
FEATURES = CATEGORICAL + NUMERIC


def timestamp(value):
    result = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("Timestamp must include UTC offset")
    return result.astimezone(timezone.utc)


def prepare_record(row):
    missing = [key for key in ["lead_id"] + FEATURES if key not in row]
    if missing:
        raise ValueError(f"Missing fields: {missing}")
    if not str(row["lead_id"]).strip():
        raise ValueError("Empty lead_id")
    out = {}
    for key in CATEGORICAL:
        value = row[key]
        if value is not None and not isinstance(value, str):
            raise ValueError(f"Expected string or null: {key}")
        out[key] = value
    for key in NUMERIC:
        value = row[key]
        if value is None or value == "":
            if key == "price":
                raise ValueError("Price required for value export")
            out[key] = None
            continue
        if isinstance(value, bool):
            raise ValueError(f"Boolean is not numeric: {key}")
        number = float(value)
        if not math.isfinite(number):
            raise ValueError(f"Non-finite number: {key}")
        if key == "price" and number < 0:
            raise ValueError("Negative price")
        if key == "lead_number" and (number < 1 or not number.is_integer()):
            raise ValueError("lead_number must be positive integer")
        out[key] = number
    # Explicit allowlist prevents target, PII and IDs from entering the model.
    return out


def validate_rows(rows):
    seen = set()
    for row in rows:
        prepare_record(row)
        key = str(row["lead_id"])
        if key in seen:
            raise ValueError("Duplicate lead_id in scoring batch")
        seen.add(key)


def money(probability, price):
    return str((Decimal(str(probability)) * Decimal(str(price))).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP))


def export_rows(predictions, currency, simulated):
    accepted, rejected = [], []
    if len(currency) != 3 or not currency.isupper():
        raise ValueError("Explicit ISO currency code required")
    for row in predictions:
        reasons = []
        if row.get("traffic_source") != "paid_search":
            reasons.append("not_paid_search")
        if not row.get("gclid"):
            reasons.append("missing_click_id")
        if row.get("ad_user_data_consent") != "GRANTED":
            reasons.append("consent_not_granted")
        if not row.get("click_at") or not row.get("lead_created_at"):
            reasons.append("missing_event_timestamps")
        else:
            age = (timestamp(row["lead_created_at"]) - timestamp(row["click_at"])).total_seconds()
            if not 0 <= age <= 90 * 86400:
                reasons.append("click_outside_configured_90d_screen")
        if reasons:
            rejected.append({"lead_id": row["lead_id"], "reasons": reasons})
            continue
        # Internal dataset, deliberately NOT a ready-to-send Google API payload.
        accepted.append({"export_event_id": "lead-created:" + str(row["lead_id"]),
                         "lead_id": row["lead_id"], "prediction_id": row["prediction_id"],
                         "conversion_event_at": row["lead_created_at"], "gclid": row["gclid"],
                         "currency": currency, "conversion_value": row["expected_value_amount"],
                         "model_lineage": row["model_lineage"], "simulated": simulated})
    return accepted, rejected
