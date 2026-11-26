"""Step 5: delete the endpoint, its config and the model (stops the charges).

Usage:  python 05_cleanup.py [--endpoint_name NAME]
S3 objects (data, model.tar.gz) are kept; delete the prefix in the S3 console
if you no longer need them.
"""
import argparse

import boto3


def main():
  p = argparse.ArgumentParser()
  p.add_argument('--endpoint_name', default=None)
  args = p.parse_args()
  endpoint = args.endpoint_name or open('endpoint_name.txt').read().strip()

  sm = boto3.client('sagemaker')
  config_name = sm.describe_endpoint(EndpointName=endpoint)['EndpointConfigName']
  model_names = [v['ModelName'] for v in
                 sm.describe_endpoint_config(EndpointConfigName=config_name)['ProductionVariants']]

  sm.delete_endpoint(EndpointName=endpoint)
  sm.delete_endpoint_config(EndpointConfigName=config_name)
  for name in model_names:
    sm.delete_model(ModelName=name)
  print('deleted endpoint', endpoint, '| config', config_name, '| models', model_names)


if __name__ == '__main__':
  main()
