"""Feature definitions shared by training and inference.

Keeping this in one module guarantees that the endpoint prepares requests
exactly like the training job prepared the training data (no train/serve skew).
Only features known at the moment a lead is created are listed here: no
post-event columns such as registration or enrollment dates (leakage).
"""
import pandas as pd

CATEGORICAL = [
    'course',
    'traffic_source',
    'device',
    'work_experience',
    'education_level',
    'media_type',
    'country_group',
    'search_type',
]
NUMERIC = [
    'days_to_course_start',
    'price',
    'lead_number',
]
FEATURES = CATEGORICAL + NUMERIC
TARGET = 'enrolled'
DATE_COLUMN = 'lead_created_date'


def prepare(df: pd.DataFrame) -> pd.DataFrame:
  """Selects model features and normalizes types and missing values."""
  missing = [c for c in FEATURES if c not in df.columns]
  if missing:
    raise ValueError(f'Missing feature columns: {missing}')
  x = df[FEATURES].copy()
  for col in CATEGORICAL:
    # Missing category -> its own value 'unknown' (missingness can be a signal).
    x[col] = x[col].astype('object').where(x[col].notna(), 'unknown').astype(str)
  for col in NUMERIC:
    # LightGBM handles NaN in numeric features natively.
    x[col] = pd.to_numeric(x[col], errors='coerce')
  return x
