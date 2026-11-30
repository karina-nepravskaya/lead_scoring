"""SageMaker inference handlers for the lead-scoring endpoint.

The scikit-learn serving container calls these four functions:
  model_fn  -> load the model once when the endpoint starts
  input_fn  -> parse the HTTP request body into a DataFrame
  predict_fn-> run the model
  output_fn -> serialize the response

Request (application/json), either a list of leads or {"instances": [...]}:
  {"instances": [{"course": "AI_Strategy", "price": 3500, ...}]}
Response:
  {"predictions": [{"enroll_probability": 0.083, "expected_revenue": 290.5}]}
"""
import io
import json
import os

import joblib
import pandas as pd

from features import prepare


def model_fn(model_dir):
  return joblib.load(os.path.join(model_dir, 'model.joblib'))


def input_fn(request_body, content_type='application/json'):
  if isinstance(request_body, (bytes, bytearray)):
    request_body = request_body.decode('utf-8')
  if content_type == 'application/json':
    payload = json.loads(request_body)
    records = payload['instances'] if isinstance(payload, dict) else payload
    return pd.DataFrame(records)
  if content_type == 'text/csv':
    return pd.read_csv(io.StringIO(request_body))  # CSV must include a header row
  raise ValueError(f'Unsupported content type: {content_type}')


def predict_fn(df, model):
  proba = model.predict_proba(prepare(df))[:, 1]
  price = pd.to_numeric(df['price'], errors='coerce') if 'price' in df else None
  predictions = []
  for i, p in enumerate(proba):
    row = {'enroll_probability': round(float(p), 6)}
    if price is not None and pd.notna(price.iloc[i]):
      row['expected_revenue'] = round(float(p * price.iloc[i]), 2)  # value for bidding
    predictions.append(row)
  return {'predictions': predictions}


def output_fn(prediction, accept='application/json'):
  if accept not in ('application/json', '*/*'):
    raise ValueError(f'Unsupported accept type: {accept}')
  return json.dumps(prediction)
