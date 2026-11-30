"""SageMaker training entry point: lead-scoring model.

Runs inside the SageMaker scikit-learn container (or locally for testing).
SageMaker passes hyperparameters as command-line arguments and data/model
locations through SM_* environment variables.

Pipeline:
  1. Read train / eval CSVs (eval = later, out-of-time period).
  2. Sort train by date; the last `calibration_share` of it is held out for
     probability calibration (time-ordered, never seen by the booster).
  3. Fit sklearn Pipeline: one-hot encoding + gradient-boosted trees.
  4. Calibrate probabilities with isotonic regression on the held-out slice.
  5. Report out-of-time metrics (printed for CloudWatch + saved to JSON).
  6. Save the whole fitted object (preprocessing + model + calibrator).
"""
import argparse
import glob
import json
import os

import joblib
import numpy as np
import pandas as pd
from sklearn.calibration import CalibratedClassifierCV
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score
from sklearn.metrics import brier_score_loss
from sklearn.metrics import roc_auc_score
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder

from features import CATEGORICAL, DATE_COLUMN, NUMERIC, TARGET, prepare


def parse_args():
  p = argparse.ArgumentParser()
  # Hyperparameters (passed by SageMaker as --name value).
  p.add_argument('--algorithm', choices=['lightgbm', 'hgb'], default='lightgbm',
                 help='lightgbm, or hgb = sklearn HistGradientBoosting (no extra install)')
  p.add_argument('--n_estimators', type=int, default=300)
  p.add_argument('--learning_rate', type=float, default=0.05)
  p.add_argument('--num_leaves', type=int, default=31)
  p.add_argument('--min_child_samples', type=int, default=100)
  p.add_argument('--calibration_share', type=float, default=0.2)
  # Locations: SageMaker sets these env vars; defaults allow a local run.
  p.add_argument('--model_dir', default=os.environ.get('SM_MODEL_DIR', 'model_local'))
  p.add_argument('--train', default=os.environ.get('SM_CHANNEL_TRAIN', 'data/train'))
  p.add_argument('--eval', default=os.environ.get('SM_CHANNEL_EVAL', 'data/eval'))
  return p.parse_args()


def read_channel(path):
  files = sorted(glob.glob(os.path.join(path, '*.csv')))
  if not files:
    raise FileNotFoundError(f'No CSV files in {path}')
  return pd.concat([pd.read_csv(f) for f in files], ignore_index=True)


def make_classifier(args):
  if args.algorithm == 'lightgbm':
    from lightgbm import LGBMClassifier  # pylint: disable=g-import-not-at-top
    return LGBMClassifier(
        n_estimators=args.n_estimators,
        learning_rate=args.learning_rate,
        num_leaves=args.num_leaves,
        min_child_samples=args.min_child_samples,
        random_state=42,
        verbose=-1,
    )
  return HistGradientBoostingClassifier(
      max_iter=args.n_estimators,
      learning_rate=args.learning_rate,
      max_leaf_nodes=args.num_leaves,
      min_samples_leaf=args.min_child_samples,
      random_state=42,
  )


def make_pipeline(args):
  preprocess = ColumnTransformer([
      # Rare categories are grouped; categories unseen in training map to the
      # 'infrequent' bucket instead of crashing the endpoint.
      ('cat', OneHotEncoder(handle_unknown='infrequent_if_exist', min_frequency=50,
                            sparse_output=False), CATEGORICAL),
      ('num', 'passthrough', NUMERIC),
  ])
  return Pipeline([('preprocess', preprocess), ('model', make_classifier(args))])


def calibrate(fitted_pipeline, x_cal, y_cal):
  """Isotonic calibration of an already fitted model (works across sklearn versions)."""
  try:
    from sklearn.frozen import FrozenEstimator  # pylint: disable=g-import-not-at-top
    calibrated = CalibratedClassifierCV(FrozenEstimator(fitted_pipeline), method='isotonic')
  except ImportError:  # scikit-learn < 1.6 (e.g. the SageMaker 1.2-1 container)
    calibrated = CalibratedClassifierCV(fitted_pipeline, method='isotonic', cv='prefit')
  return calibrated.fit(x_cal, y_cal)


def main():
  args = parse_args()
  train = read_channel(args.train).sort_values(DATE_COLUMN).reset_index(drop=True)
  evaluation = read_channel(args.eval)

  # Time-ordered split: earlier rows fit the model, the latest rows fit the calibrator.
  n_cal = int(len(train) * args.calibration_share)
  fit_part, cal_part = train.iloc[:-n_cal], train.iloc[-n_cal:]
  print(f'rows: fit={len(fit_part)} calibration={len(cal_part)} eval={len(evaluation)}')
  print(f'positive rate: fit={fit_part[TARGET].mean():.4f} eval={evaluation[TARGET].mean():.4f}')

  pipeline = make_pipeline(args)
  pipeline.fit(prepare(fit_part), fit_part[TARGET])
  model = calibrate(pipeline, prepare(cal_part), cal_part[TARGET])

  # Out-of-time evaluation.
  y_eval = evaluation[TARGET].to_numpy()
  p_raw = pipeline.predict_proba(prepare(evaluation))[:, 1]
  p_cal = model.predict_proba(prepare(evaluation))[:, 1]
  metrics = {
      'eval_roc_auc': roc_auc_score(y_eval, p_cal),
      'eval_average_precision': average_precision_score(y_eval, p_cal),
      'eval_base_rate': float(y_eval.mean()),  # AP of a random model
      'eval_brier_raw': brier_score_loss(y_eval, p_raw),
      'eval_brier_calibrated': brier_score_loss(y_eval, p_cal),
      'eval_mean_pred_calibrated': float(np.mean(p_cal)),
  }
  # "name=value;" lines are parsed by metric_definitions into CloudWatch metrics.
  for name, value in metrics.items():
    print(f'{name}={value:.5f};')

  os.makedirs(args.model_dir, exist_ok=True)
  joblib.dump(model, os.path.join(args.model_dir, 'model.joblib'))
  with open(os.path.join(args.model_dir, 'metrics.json'), 'w') as f:
    json.dump({**metrics, 'hyperparameters': vars(args)}, f, indent=2, default=str)
  print('saved model to', args.model_dir)


if __name__ == '__main__':
  main()
