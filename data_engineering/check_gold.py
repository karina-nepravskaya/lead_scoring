"""Compares YOUR gold table with the answer key produced by make_raw_data.py.

Usage:  python data_engineering/check_gold.py path/to/your_gold.csv   (or .parquet)

Checks: same set of lead_ids, then every column value by value
(numbers with a small tolerance, empty / NaN / None all count as null).
"""
import sys

import numpy as np
import pandas as pd

EXPECTED = 'data/reference/gold_expected.csv'
NUMERIC = ['price', 'days_to_course_start', 'lead_number', 'enrolled']


def read(path):
  return pd.read_parquet(path) if path.endswith('.parquet') else pd.read_csv(path)


def main():
  if len(sys.argv) != 2:
    sys.exit(__doc__)
  exp = read(EXPECTED).set_index('lead_id')
  got = read(sys.argv[1])
  if 'lead_id' not in got.columns:
    sys.exit('Your table needs a lead_id column.')
  if got['lead_id'].duplicated().any():
    print(f'✗ {got["lead_id"].duplicated().sum()} duplicated lead_id values (one row per lead expected)')
  got = got.drop_duplicates('lead_id').set_index('lead_id')

  missing, extra = exp.index.difference(got.index), got.index.difference(exp.index)
  print(f'leads: expected {len(exp):,}, yours {len(got):,}, missing {len(missing):,}, extra {len(extra):,}')
  if len(extra):
    print('  examples of extra leads (test leads not filtered?):', list(extra[:5]))
  if len(missing):
    print('  examples of missing leads:', list(missing[:5]))

  common = exp.index.intersection(got.index)
  ok = not len(missing) and not len(extra)
  for col in exp.columns:
    if col not in got.columns:
      print(f'✗ {col:<22} missing column')
      ok = False
      continue
    e, g = exp.loc[common, col], got.loc[common, col]
    if col == 'lead_created_date':
      g = pd.to_datetime(g).dt.strftime('%Y-%m-%d')
    if col in NUMERIC:
      e, g = pd.to_numeric(e, errors='coerce'), pd.to_numeric(g, errors='coerce')
      same = np.isclose(e, g, atol=0.01) | (e.isna() & g.isna())
    else:
      both_null = e.isna() & g.isna()
      same = both_null | (e.notna() & g.notna() & (e.astype(str) == g.astype(str)))
    bad = (~same).sum()
    ok &= bad == 0
    mark = '✓' if bad == 0 else '✗'
    print(f'{mark} {col:<22} mismatches: {bad:,} ({bad / max(len(common), 1):.2%})')
    if bad:
      idx = same[~same].index[:3]
      for i in idx:
        print(f'      {i}: expected={exp.at[i, col]!r} yours={got.at[i, col]!r}')
  print('\nPASS: your gold matches the answer key.' if ok else '\nNot yet: fix the columns marked ✗.')


if __name__ == '__main__':
  main()
