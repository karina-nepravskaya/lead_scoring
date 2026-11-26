# Lead Scoring on Amazon SageMaker AI — practice project

Train a calibrated LightGBM lead-scoring model as a **SageMaker training job** and deploy it to a **real-time (or serverless) endpoint** that returns enrollment probability and expected revenue for each lead.

The data is fully synthetic (an online-course provider scoring incoming leads). The model shows standard practices: out-of-time validation, leakage-safe features and isotonic calibration.

## Project layout

```
sagemaker_lead_scoring/
├── 01_make_data.py          # synthetic leads -> data/train, data/eval (time split), sample request
├── 02_local_test.py         # run training + inference handlers locally (free, no AWS)
├── 03_train_and_deploy.py   # SageMaker training job + endpoint + smoke test
├── 04_invoke_endpoint.py    # call the endpoint with boto3 (like a production service)
├── 05_cleanup.py            # delete endpoint / config / model (stops charges)
├── requirements-local.txt   # your environment (SageMaker SDK v2, boto3, ...)
└── src/                     # uploaded to SageMaker
    ├── features.py          # feature list + prepare(): shared by training and serving
    ├── train.py             # training entry point
    ├── inference.py         # model_fn / input_fn / predict_fn / output_fn
    └── requirements.txt     # lightgbm (installed inside the containers)
```

## How it works

```mermaid
flowchart LR
    A["01: CSVs on your machine"] -->|upload_data| B["S3: data/train, data/eval"]
    B --> C["Training job<br/>(sklearn container + src/train.py)"]
    C -->|"SM_MODEL_DIR -> model.tar.gz"| D["S3: output/.../model.tar.gz"]
    D --> E["SageMaker Model<br/>(model.tar.gz + src/inference.py)"]
    E --> F["Endpoint<br/>(real-time or serverless)"]
    G["04: boto3 invoke_endpoint"] -->|JSON leads| F
    F -->|"probability + expected revenue"| G
    C -.->|"eval metrics"| H["CloudWatch metrics"]
```

1. **Training job.** SageMaker starts a managed container (the prebuilt scikit-learn image `1.2-1`), copies `src/` and the S3 data into it, installs `src/requirements.txt` and runs `train.py`. Hyperparameters arrive as command-line arguments; paths come from `SM_CHANNEL_TRAIN`, `SM_CHANNEL_EVAL` and `SM_MODEL_DIR`. When the script ends, everything in `SM_MODEL_DIR` is uploaded to S3 as `model.tar.gz`, and the instance shuts down.
2. **Model.** `model.tar.gz` plus the inference code (`inference.py` and `features.py`).
3. **Endpoint.** A container that loads the model once (`model_fn`) and answers HTTPS requests (`input_fn` → `predict_fn` → `output_fn`).

**Design choices worth talking about in interviews:**
- **No train/serve skew.** The saved object is the *whole* sklearn pipeline (one-hot encoder + LightGBM + isotonic calibrator), and both `train.py` and `inference.py` use the same `features.prepare()`.
- **Leakage-safe features.** `features.py` lists only fields known when the lead is created.
- **Time-based validation.** Eval is a later period. The calibrator is fitted on the *latest* slice of the training period, never on rows the booster saw.
- **Robust endpoint.** Unseen categories go to the "infrequent" bucket, and missing values become `'unknown'` or NaN. `02_local_test.py` checks both cases.
- **Observability.** `name=value;` lines printed by `train.py` become CloudWatch metrics through `metric_definitions`.

## Prerequisites

1. **AWS account** and a region where you'll work (e.g. `eu-central-1`).
2. **Environment.** The easiest option is **SageMaker Studio** (JupyterLab or Code Editor): the IAM role and credentials are already set up. From a laptop, configure the AWS CLI (`aws configure`) and pass `--role`.
3. **IAM execution role** that SageMaker can assume, with `AmazonSageMakerFullAccess` (for practice) and access to your S3 bucket. In Studio, it's the domain's execution role.
4. **Python packages:** `pip install -r requirements-local.txt`.

> [!IMPORTANT]
> These scripts use the **SageMaker Python SDK v2** (`SKLearn` estimator, `.fit()`, `.deploy()`), pinned with `sagemaker>=2.232,<3`. SDK **v3** removed these classes in favour of `ModelTrainer` and `ModelBuilder`. Most tutorials and courses still use v2, so it's the better place to start. Migrating this project to v3 is a good follow-up exercise.

## Step by step

```bash
pip install -r requirements-local.txt

python 01_make_data.py                    # ~80k synthetic leads, time split
python 02_local_test.py                   # free: train + call handlers locally

python 03_train_and_deploy.py             # in Studio
# or: python 03_train_and_deploy.py --role arn:aws:iam::<account-id>:role/<role-name>
# cheaper for practice: add --serverless

python 04_invoke_endpoint.py              # call the endpoint with boto3
python 05_cleanup.py                      # ALWAYS run when done
```

What to look at while it runs:
- **SageMaker console → Training → Training jobs:** the job's status, logs (CloudWatch) and the metrics tab (`eval_roc_auc`, `eval_average_precision`, ...).
- **S3:** `lead-scoring/data/...` and `lead-scoring/output/<job>/output/model.tar.gz`. Download it and look inside: you'll find `model.joblib` and `metrics.json`.
- **Inference → Endpoints:** the endpoint status (Creating → InService) and its invocation metrics.

Expected local results on the synthetic data (LightGBM): out-of-time ROC-AUC ≈ 0.79, Average Precision ≈ 0.16 vs a base rate ≈ 0.04, and the Brier score improves after calibration.

## Costs and safety

> [!CAUTION]
> A **real-time endpoint is billed every hour it exists**, even with no traffic. Always run `05_cleanup.py` (or delete the endpoint in the console) when you finish.

- The training job is billed only for its few minutes of runtime.
- A **serverless** endpoint (`--serverless`) bills per request and per compute time, so it costs almost nothing when idle. The trade-off is a cold start on the first call.
- Check the current SageMaker Free Tier and pricing for your region, and set an **AWS Budget alert** (e.g., \$5) before you start.

## Troubleshooting

| Symptom | Likely cause / fix |
|---|---|
| `ValueError: Must setup local AWS configuration with a region` | Run `aws configure` or set `AWS_DEFAULT_REGION` |
| `get_execution_role` fails outside Studio | Pass `--role <ARN>` |
| `ResourceLimitExceeded` | Instance quota is 0 for that type. Request an increase in Service Quotas, or try another type such as `ml.m5.xlarge` |
| `pip install lightgbm` fails in the container | Run with `--algorithm hgb` (scikit-learn's HistGradientBoosting, no install needed) and remove `src/requirements.txt` |
| Endpoint returns 500 | See CloudWatch logs `/aws/sagemaker/Endpoints/<name>`. Usually a missing feature column in the request |
| `ModuleNotFoundError: features` | `source_dir='src'` must contain `features.py` (both training and serving) |

## Next steps (good practice topics)
1. **Batch Transform:** score a whole CSV in S3 without a persistent endpoint, which is how nightly lead scoring is often done.
2. **Model Registry:** register model versions with metrics and approve them before deployment.
3. **SageMaker Pipelines:** chain data prep → training → evaluation → conditional registration.
4. **Hyperparameter tuning job:** `HyperparameterTuner` with a Bayesian strategy, optimizing `eval_average_precision`.
5. **Model Monitor:** capture endpoint requests and alert on feature drift.
6. **Migrate to SDK v3** (`ModelTrainer` / `ModelBuilder`).

## How to describe it on your CV (after you've run it)
> **Project: Lead-scoring model on Amazon SageMaker AI (synthetic data)** — Trained a calibrated LightGBM classifier as a SageMaker training job (script mode, S3 data channels, CloudWatch metrics) and deployed it to a real-time / serverless endpoint with custom inference handlers; packaged preprocessing and calibration in a single artifact to avoid train/serve skew; validated out-of-time (ROC-AUC [x], AP [y] vs base rate [z]).

Fill in `[x]`, `[y]`, `[z]` with the numbers from *your* training job.
