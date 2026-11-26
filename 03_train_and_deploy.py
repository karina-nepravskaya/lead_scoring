"""Step 3: train on SageMaker and deploy a real-time (or serverless) endpoint.

Uses the SageMaker Python SDK v2 API (pinned in requirements-local.txt).

Usage (from SageMaker Studio, the role is picked up automatically):
  python 03_train_and_deploy.py
  python 03_train_and_deploy.py --serverless          # pay per request, cold starts
From your laptop, pass the IAM role ARN explicitly:
  python 03_train_and_deploy.py --role arn:aws:iam::<account>:role/<SageMakerRole>
"""
import argparse
import json
import time

import sagemaker
from sagemaker.deserializers import JSONDeserializer
from sagemaker.serializers import JSONSerializer
from sagemaker.serverless import ServerlessInferenceConfig
from sagemaker.sklearn.estimator import SKLearn
from sagemaker.sklearn.model import SKLearnModel

# Same container version for training and serving, so the pickled model loads.
FRAMEWORK_VERSION = '1.2-1'

METRIC_DEFINITIONS = [
    {'Name': name, 'Regex': f'{name}=([0-9\\.]+);'}
    for name in ['eval_roc_auc', 'eval_average_precision', 'eval_base_rate',
                 'eval_brier_raw', 'eval_brier_calibrated']
]


def parse_args():
  p = argparse.ArgumentParser()
  p.add_argument('--role', help='IAM role ARN (optional inside SageMaker Studio)')
  p.add_argument('--bucket', help='S3 bucket (default: the SageMaker default bucket)')
  p.add_argument('--prefix', default='lead-scoring')
  p.add_argument('--algorithm', default='lightgbm', choices=['lightgbm', 'hgb'])
  p.add_argument('--train_instance_type', default='ml.m5.large')
  p.add_argument('--endpoint_instance_type', default='ml.m5.large')
  p.add_argument('--serverless', action='store_true')
  p.add_argument('--endpoint_name', default=f'lead-scoring-{time.strftime("%Y%m%d-%H%M%S")}')
  return p.parse_args()


def main():
  args = parse_args()
  session = sagemaker.Session()
  role = args.role or sagemaker.get_execution_role()
  bucket = args.bucket or session.default_bucket()
  base = f's3://{bucket}/{args.prefix}'
  print('region:', session.boto_region_name, '| bucket:', bucket)

  # 1. Upload data to S3 (one folder per channel).
  session.upload_data('data/train/train.csv', bucket=bucket, key_prefix=f'{args.prefix}/data/train')
  session.upload_data('data/eval/eval.csv', bucket=bucket, key_prefix=f'{args.prefix}/data/eval')
  channels = {'train': f'{base}/data/train', 'eval': f'{base}/data/eval'}

  # 2. Training job: SageMaker starts a container, copies src/ and the data,
  #    runs train.py, then uploads SM_MODEL_DIR to S3 as model.tar.gz.
  estimator = SKLearn(
      entry_point='train.py',
      source_dir='src',  # train.py + features.py + requirements.txt
      role=role,
      instance_type=args.train_instance_type,
      instance_count=1,
      framework_version=FRAMEWORK_VERSION,
      py_version='py3',
      hyperparameters={
          'algorithm': args.algorithm,
          'n_estimators': 300,
          'learning_rate': 0.05,
          'num_leaves': 31,
          'min_child_samples': 100,
          'calibration_share': 0.2,
      },
      metric_definitions=METRIC_DEFINITIONS,
      output_path=f'{base}/output',
      base_job_name='lead-scoring',
      sagemaker_session=session,
  )
  estimator.fit(channels, wait=True, logs=True)
  print('model artifact:', estimator.model_data)

  # 3. Model + endpoint. inference.py (not train.py) handles requests.
  model = SKLearnModel(
      model_data=estimator.model_data,
      role=role,
      entry_point='inference.py',
      source_dir='src',
      framework_version=FRAMEWORK_VERSION,
      py_version='py3',
      sagemaker_session=session,
  )
  deploy_kwargs = dict(endpoint_name=args.endpoint_name,
                       serializer=JSONSerializer(), deserializer=JSONDeserializer())
  if args.serverless:
    deploy_kwargs['serverless_inference_config'] = ServerlessInferenceConfig(
        memory_size_in_mb=2048, max_concurrency=2)
  else:
    deploy_kwargs.update(initial_instance_count=1, instance_type=args.endpoint_instance_type)
  predictor = model.deploy(**deploy_kwargs)
  print('endpoint:', predictor.endpoint_name)
  with open('endpoint_name.txt', 'w') as f:
    f.write(predictor.endpoint_name)

  # 4. Smoke test.
  with open('data/sample_request.json') as f:
    request = json.load(f)
  print('response:', predictor.predict(request))
  print('\nDone. The endpoint costs money while it exists -> run 05_cleanup.py when finished.')


if __name__ == '__main__':
  main()
