"""Step 2: test the training script and inference handlers locally (no AWS, no cost).

Runs src/train.py exactly as SageMaker would (same arguments), then calls the
four inference functions on data/sample_request.json like the endpoint would.
Fix any error here before paying for cloud resources.

Usage:  python 02_local_test.py [--algorithm lightgbm|hgb]
"""
import argparse
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SRC = os.path.join(HERE, 'src')


def main():
  parser = argparse.ArgumentParser()
  parser.add_argument('--algorithm', default='lightgbm', choices=['lightgbm', 'hgb'])
  args = parser.parse_args()
  os.chdir(HERE)

  print('=== 1. Training locally ===')
  subprocess.run(
      [sys.executable, os.path.join(SRC, 'train.py'),
       '--algorithm', args.algorithm,
       '--model_dir', 'model_local', '--train', 'data/train', '--eval', 'data/eval'],
      check=True, cwd=HERE, env={**os.environ, 'PYTHONPATH': SRC})

  print('\n=== 2. Calling the inference handlers ===')
  sys.path.insert(0, SRC)
  import inference  # pylint: disable=g-import-not-at-top

  model = inference.model_fn('model_local')
  with open('data/sample_request.json') as f:
    body = f.read()
  df = inference.input_fn(body, 'application/json')
  prediction = inference.predict_fn(df, model)
  response = inference.output_fn(prediction, 'application/json')
  print('request :', json.loads(body)['instances'][0])
  print('response:', response)

  # Unseen category and missing values must not crash the endpoint.
  odd = json.loads(body)['instances'][:1]
  odd[0]['course'] = 'BRAND_NEW_COURSE'
  odd[0]['work_experience'] = None
  print('unseen/missing ->', inference.output_fn(
      inference.predict_fn(inference.input_fn(json.dumps(odd), 'application/json'), model)))
  print('\nLocal test passed.')


if __name__ == '__main__':
  main()
