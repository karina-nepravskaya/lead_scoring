"""Step 4: call the deployed endpoint the way a production service would (boto3 only).

Usage:  python 04_invoke_endpoint.py [--endpoint_name NAME]
"""
import argparse
import json

import boto3


def main():
  p = argparse.ArgumentParser()
  p.add_argument('--endpoint_name', default=None)
  args = p.parse_args()
  endpoint = args.endpoint_name or open('endpoint_name.txt').read().strip()

  with open('data/sample_request.json') as f:
    body = f.read()

  runtime = boto3.client('sagemaker-runtime')
  response = runtime.invoke_endpoint(
      EndpointName=endpoint,
      ContentType='application/json',
      Accept='application/json',
      Body=body,
  )
  result = json.loads(response['Body'].read())
  for lead, pred in zip(json.loads(body)['instances'], result['predictions']):
    print(f"{lead['course']:<20} price={lead['price']:>6}  ->  {pred}")


if __name__ == '__main__':
  main()
