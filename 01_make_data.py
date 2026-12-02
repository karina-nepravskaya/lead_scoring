"""Step 1: create synthetic lead data and split it by time.

Writes:
  data/train/train.csv          applications before 2023-10-01
  data/eval/eval.csv            applications 2023-10-01 .. 2024-01-31 (out-of-time)
  data/sample_request.json      3 leads in the endpoint request format

The data mimics a lead-scoring problem (~4% of leads enroll). It contains
only features known when the lead is created, plus the date and the target.
"""
import json
import os

import numpy as np
import pandas as pd

SEED = 7
N_LEADS = 80_000
SPLIT_DATE = '2023-10-01'
EVAL_END = '2024-01-31'


def make_leads(n=N_LEADS, seed=SEED, keep_person_id=False):
  rng = np.random.default_rng(seed)
  start, end = pd.Timestamp('2021-08-01'), pd.Timestamp(EVAL_END)
  # sqrt of a uniform -> more leads in later months (business growth)
  days = ((end - start).days * np.sqrt(rng.uniform(0, 1, n))).astype(int)
  df = pd.DataFrame({
      'lead_created_date': start + pd.to_timedelta(days, unit='D'),
      'person_id': rng.integers(0, int(n * 0.75), n),
  }).sort_values('lead_created_date').reset_index(drop=True)
  df['lead_number'] = df.groupby('person_id')['lead_created_date'].rank(method='first').astype(int)

  courses = {'AI_Strategy': 3500, 'Fintech': 3200, 'Leadership': 2800,
             'Economics': 2600, 'Finance': 2800, 'Business_Strategy': 2900,
             'Applied_AI': 3100, 'Negotiation': 3400}
  df['course'] = rng.choice(list(courses), n)
  df['price'] = (df['course'].map(courses) * rng.choice([1.0, 0.9, 0.85], n, p=[0.7, 0.2, 0.1])).round(0)

  def pick(values, probs):
    return rng.choice(np.array(values, dtype=object), n, p=probs)

  df['traffic_source'] = pick(['paid_search', 'facebook', 'linkedin', 'organic', 'email', 'referral'],
                                 [0.55, 0.15, 0.10, 0.10, 0.05, 0.05])
  df['device'] = pick(['desktop', 'mobile', 'tablet'], [0.6, 0.35, 0.05])
  df['work_experience'] = pick(['0-2', '3-5', '6-10', '11-15', '16+', None],
                               [0.12, 0.20, 0.28, 0.18, 0.17, 0.05])
  df['education_level'] = pick(['High school', 'Bachelor', 'Master', 'PhD', None],
                                          [0.08, 0.42, 0.38, 0.07, 0.05])
  df['media_type'] = pick(['branded', 'non_branded'], [0.35, 0.65])
  df['country_group'] = pick(['US', 'UK', 'EU', 'India', 'APAC', 'Other'],
                                 [0.35, 0.12, 0.15, 0.13, 0.15, 0.10])
  df['search_type'] = pick(['brand', 'generic', 'competitor'], [0.35, 0.50, 0.15])
  df['days_to_course_start'] = rng.integers(3, 121, n)

  # Hidden "true" enrollment probability the model should learn.
  s = pd.Series(0.0, index=df.index)
  s += df['traffic_source'].map({'paid_search': 0, 'facebook': -0.4, 'linkedin': 0.5,
                                    'organic': 0.3, 'email': 0.4, 'referral': 0.6})
  s += df['device'].map({'desktop': 0.1, 'mobile': -0.3, 'tablet': -0.1})
  s += df['work_experience'].map({'0-2': -0.5, '3-5': -0.1, '6-10': 0.1, '11-15': 0.4,
                                  '16+': 0.5}).fillna(-0.3).astype(float)
  s += df['education_level'].map({'High school': -0.4, 'Bachelor': 0.0, 'Master': 0.3,
                                             'PhD': 0.2}).fillna(-0.2).astype(float)
  s += np.where(df['media_type'] == 'branded', 0.6, 0.0)
  s += df['country_group'].map({'US': 0.2, 'UK': 0.1, 'EU': 0.0, 'India': -0.5,
                                    'APAC': -0.1, 'Other': -0.2})
  s += np.select([df['days_to_course_start'] < 20,
                  df['days_to_course_start'] > 90], [0.4, -0.3], 0.0)
  s += np.where(df['lead_number'] > 1, 0.5, 0.0)
  s += -0.0004 * (df['price'] - 3000)
  s += np.where(df['lead_created_date'] >= '2023-06-01', -0.2, 0.0)  # drift
  logit = -5.0 + 1.9 * s + rng.normal(0, 0.5, n)
  df['enrolled'] = rng.binomial(1, 1 / (1 + np.exp(-logit)))
  return df if keep_person_id else df.drop(columns=['person_id'])


def main():
  df = make_leads()
  train = df[df['lead_created_date'] < SPLIT_DATE]
  evaluation = df[df['lead_created_date'] >= SPLIT_DATE]
  os.makedirs('data/train', exist_ok=True)
  os.makedirs('data/eval', exist_ok=True)
  train.to_csv('data/train/train.csv', index=False)
  evaluation.to_csv('data/eval/eval.csv', index=False)

  sample = evaluation.drop(columns=['enrolled', 'lead_created_date']).head(3)
  sample = sample.astype(object).where(sample.notna(), None)  # NaN -> null in JSON
  with open('data/sample_request.json', 'w') as f:
    json.dump({'instances': sample.to_dict(orient='records')}, f, indent=2, default=int)

  print(f'train: {len(train):,} rows, positive rate {train["enrolled"].mean():.2%}')
  print(f'eval : {len(evaluation):,} rows, positive rate {evaluation["enrolled"].mean():.2%}')
  print('wrote data/train/train.csv, data/eval/eval.csv, data/sample_request.json')


if __name__ == '__main__':
  main()
