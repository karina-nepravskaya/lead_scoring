"""Generates production-like RAW (bronze) data for the lead-scoring project.

Instead of a clean model-ready table (that's what 01_make_data.py writes), this
script simulates what lands in a data lake from four production systems:

  data/raw/crm/leads_export_YYYY-MM.csv            CRM exports (CDC versions, duplicates)
  data/raw/app_events/ingest_month=YYYY-MM/*.jsonl web/app clickstream (JSON lines)
  data/raw/billing/payments.csv                    payment system
  data/raw/marketing/campaigns.csv                 ad campaigns (from the marketing team)
  data/raw/reference/courses.csv                   course catalog
  data/raw/reference/country_groups.csv            ISO country -> country_group mapping

It also writes the answer key, i.e. the gold table a correct pipeline must produce:
  data/reference/gold_expected.csv   (don't look until you're done; use check_gold.py)

Business rules and known data issues are described in data_engineering/RAW_DATA_GUIDE.md.

Usage:  python data_engineering/make_raw_data.py [--n_leads 50000]
"""
import argparse
import importlib.util
import json
import os
import uuid

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
RAW = os.path.join(ROOT, 'data', 'raw')
REF = os.path.join(ROOT, 'data', 'reference')
EXTRACT_DATE = pd.Timestamp('2024-06-01')  # everything was exported on this day
LABEL_WINDOW_DAYS = 120
SCHEMA_CHANGE = pd.Timestamp('2023-01-01')  # app events schema v2 from this date
CRM_TZ_CHANGE = pd.Timestamp('2022-07-01')  # CRM exports switch to local time with offset

# course_code (used in gold) -> (course_id, display name, list price)
COURSES = {
    'AI_Strategy': ('CRS-001', 'AI Strategy', 3500),
    'Fintech': ('CRS-002', 'Fintech', 3200),
    'Leadership': ('CRS-003', 'Leadership', 2800),
    'Economics': ('CRS-004', 'Economics', 2600),
    'Finance': ('CRS-005', 'Finance', 2800),
    'Business_Strategy': ('CRS-006', 'Business Strategy', 2900),
    'Applied_AI': ('CRS-007', 'Applied AI', 3100),
    'Negotiation': ('CRS-008', 'Negotiation', 3400),
}
COUNTRIES = {  # iso2: (name, group, extra spellings seen in the CRM)
    'US': ('United States', 'US', ['USA', 'U.S.', 'united states ', 'us']),
    'GB': ('United Kingdom', 'UK', ['UK', 'England', 'Great Britain', 'uk']),
    'DE': ('Germany', 'EU', ['Deutschland', 'de']),
    'FR': ('France', 'EU', ['france']),
    'PL': ('Poland', 'EU', ['Polska', 'pl']),
    'ES': ('Spain', 'EU', ['España']),
    'NL': ('Netherlands', 'EU', ['The Netherlands', 'Holland']),
    'IN': ('India', 'India', ['india', 'IND']),
    'JP': ('Japan', 'APAC', ['japan']),
    'SG': ('Singapore', 'APAC', ['singapore']),
    'AU': ('Australia', 'APAC', ['AUS']),
    'BR': ('Brazil', 'Other', ['Brasil']),
    'MX': ('Mexico', 'Other', ['México']),
    'ZA': ('South Africa', 'Other', ['RSA']),
}
WORK_TEXT = {'0-2': ['0-2', '0-2 years', '<2 yrs'], '3-5': ['3-5', '3-5 years', '3 to 5'],
             '6-10': ['6-10', '6-10 years', '6 to 10'], '11-15': ['11-15', '11-15 years'],
             '16+': ['16+', '16+ years', '>15']}
WORK_YEARS = {'0-2': (0, 2), '3-5': (3, 5), '6-10': (6, 10), '11-15': (11, 15), '16+': (16, 30)}
EDUCATION = {'High school': ['High school', 'high school', 'HS', 'Secondary'],
             'Bachelor': ["Bachelor's", 'BSc', 'BA', 'bachelor'],
             'Master': ["Master's", 'MSc', 'MBA', 'masters'],
             'PhD': ['PhD', 'Ph.D.', 'Doctorate']}
MISSING = ['', 'N/A', 'n/a', 'prefer not to say']
MEDIA = {'branded': ['Brand', 'Branded', 'BRAND'], 'non_branded': ['NonBrand', 'Non-Branded', 'nonbranded']}
SEARCH = {'brand': ['Brand', 'brand'], 'generic': ['Generic', 'GEN'], 'competitor': ['Competitor', 'Comp']}
CHANNEL = {'paid_search': 'GS', 'facebook': 'META', 'linkedin': 'LI', 'email': 'EML', 'referral': 'PRT'}
UA = {
    'desktop': ['Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36',
                'Mozilla/5.0 (Macintosh; Intel Mac OS X 13_5) AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0 Safari/605.1.15'],
    'mobile': ['Mozilla/5.0 (iPhone; CPU iPhone OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148',
               'Mozilla/5.0 (Linux; Android 14; Pixel 7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Mobile Safari/537.36'],
    'tablet': ['Mozilla/5.0 (iPad; CPU OS 17_1 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148',
               'Mozilla/5.0 (Linux; Android 13; SM-X700) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36'],
}
FIRST = ['anna', 'john', 'maria', 'li', 'omar', 'sofia', 'raj', 'emma', 'lucas', 'yuki', 'ines', 'mateo',
         'olga', 'kwame', 'chen', 'sara', 'david', 'aisha', 'tom', 'nina']
LAST = ['smith', 'kowalski', 'garcia', 'wang', 'khan', 'muller', 'rossi', 'patel', 'silva', 'tanaka',
        'novak', 'brown', 'ivanova', 'mensah', 'dubois', 'lee', 'cohen', 'singh', 'jones', 'costa']
DOMAINS = ['gmail.com', 'yahoo.com', 'outlook.com', 'proton.me', 'icloud.com']
OWNERS = ['agent_01', 'agent_02', 'agent_03', 'agent_04', 'agent_05', 'agent_06']


def load_truth(n, seed):
  spec = importlib.util.spec_from_file_location('make_data', os.path.join(ROOT, '01_make_data.py'))
  mod = importlib.util.module_from_spec(spec)
  spec.loader.exec_module(mod)
  df = mod.make_leads(n=n, seed=seed, keep_person_id=True)
  assert set(df['course']) <= set(COURSES), set(df['course']) - set(COURSES)
  return df


def choice(rng, values):
  return values[rng.integers(len(values))]


def fmt_created(ts_utc, export_month, rng):
  """CRM renders created_at differently depending on when the row was exported."""
  if rng.random() < 0.02:
    return str(int(ts_utc.timestamp()))  # epoch seconds from a legacy integration
  if export_month < CRM_TZ_CHANGE:
    return ts_utc.strftime('%Y-%m-%d %H:%M:%S')  # naive, UTC
  offset = 2 if 4 <= ts_utc.month <= 10 else 1  # simplified CET/CEST
  return (ts_utc + pd.Timedelta(hours=offset)).strftime('%Y-%m-%dT%H:%M:%S') + f'+0{offset}:00'


def fmt_price(p, rng):
  r = rng.random()
  if r < 0.4:
    return f'${p:,.2f}'
  if r < 0.7:
    return str(int(p))
  if r < 0.85:
    return f'{p:.1f}'
  return f'USD {int(p)}'


def fmt_lead_ref(lead_id, rng):
  num = int(lead_id[1:])
  return choice(rng, [lead_id, lead_id.lower(), str(num), f'L-{num:07d}'])


def render_email(base, rng):
  r = rng.random()
  if r < 0.8:
    return base
  if r < 0.9:
    return base[0].upper() + base[1:]
  if r < 0.93:
    return base.upper()
  return f'  {base} '


def make_campaigns(rng):
  rows = []
  cid = 1000
  for source, ch in CHANNEL.items():
    for media in MEDIA:
      for search in SEARCH:
        for _ in range(3):
          cid += int(rng.integers(1, 7))
          quarter = f'{rng.integers(2021, 2024)}Q{rng.integers(1, 5)}'
          name = f'{ch} | {choice(rng, MEDIA[media])} | {choice(rng, SEARCH[search])} | {quarter}'
          rows.append({'campaign_id': f'c{cid}', 'campaign_name': name, 'channel': ch,
                       '_source': source, '_media': media, '_search': search})
  return pd.DataFrame(rows)


def utm_query(source, campaign_id, rng):
  if source == 'organic':
    return {}, choice(rng, ['https://www.google.com/', 'https://www.bing.com/', 'https://duckduckgo.com/'])
  cid = campaign_id.upper() if rng.random() < 0.1 else campaign_id
  if source == 'paid_search':
    q = {'utm_source': choice(rng, ['google', 'Google']), 'utm_medium': choice(rng, ['cpc', 'ppc']),
         'utm_campaign': cid}
    if rng.random() < 0.9:
      q['gclid'] = rng.bytes(10).hex()
    return q, 'https://www.google.com/'
  if source == 'facebook':
    return ({'utm_source': choice(rng, ['facebook', 'fb', 'instagram', 'ig']), 'utm_medium': 'paid_social',
             'utm_campaign': cid}, choice(rng, ['https://m.facebook.com/', 'https://l.instagram.com/']))
  if source == 'linkedin':
    return {'utm_source': 'linkedin', 'utm_medium': 'paid_social', 'utm_campaign': cid}, 'https://www.linkedin.com/'
  if source == 'email':
    return {'utm_source': 'newsletter', 'utm_medium': choice(rng, ['email', 'Email']), 'utm_campaign': cid}, ''
  return ({'utm_source': choice(rng, ['partner_techblog', 'partner_uninews']), 'utm_medium': 'referral',
           'utm_campaign': cid}, 'https://partner.example.org/article')


def event_record(name, ts, anon, session, url, referrer, ua, props, rng):
  base = {'event_id': str(uuid.UUID(bytes=rng.bytes(16))),
          'event_name': name, 'anonymous_id': anon, 'session_id': session, 'properties': props}
  if ts < SCHEMA_CHANGE:  # schema v1: flat, epoch milliseconds
    base.update({'event_ts': int(ts.timestamp() * 1000), 'page_url': url, 'referrer': referrer,
                 'user_agent': ua})
  else:  # schema v2: ISO timestamp, page/device info nested under "context"
    base.update({'timestamp': ts.strftime('%Y-%m-%dT%H:%M:%S.') + f'{ts.microsecond // 1000:03d}Z',
                 'context': {'page_url': url, 'referrer': referrer, 'userAgent': ua}})
  return base


def main():
  p = argparse.ArgumentParser()
  p.add_argument('--n_leads', type=int, default=50_000)
  p.add_argument('--seed', type=int, default=7)
  args = p.parse_args()
  rng = np.random.default_rng(args.seed + 1)

  df = load_truth(args.n_leads, args.seed)
  df['created_utc'] = df['lead_created_date'] + pd.to_timedelta(rng.integers(60, 86_340, len(df)), unit='s')
  df = df.sort_values('created_utc').reset_index(drop=True)
  df['lead_number'] = df.groupby('person_id').cumcount() + 1  # recomputed with time of day
  df['lead_id'] = [f'L{i:07d}' for i in range(1, len(df) + 1)]
  df['is_test'] = False

  # ~0.5% QA/test leads that must be filtered out (copies of random real rows).
  test = df.sample(frac=0.005, random_state=args.seed).copy()
  test['lead_id'] = [f'L{i:07d}' for i in range(len(df) + 1, len(df) + 1 + len(test))]
  test['person_id'] = -1
  test['is_test'] = True
  df = pd.concat([df, test], ignore_index=True)

  people = {}  # person -> unique email (person id in it keeps emails unique)
  for pid in df['person_id'].unique():
    people[pid] = f'{choice(rng, FIRST)}.{choice(rng, LAST)}{pid}@{choice(rng, DOMAINS)}'

  campaigns = make_campaigns(rng)
  by_key = campaigns.groupby(['_source', '_media', '_search'])['campaign_id'].apply(list).to_dict()

  # ---------- CRM rows (several versions per lead) + events + payments ----------
  crm, events, payments = [], [], []
  pay_id = 500_000
  for r in df.itertuples(index=False):
    if r.is_test:
      email = choice(rng, [f'test+{rng.integers(1, 9999)}@example.com', f'qa{rng.integers(1, 99)}@test.com',
                           people[r.person_id] if r.person_id in people else 'x@example.com'])
      first = choice(rng, ['TEST', 'Test', 'qa'])
    else:
      email = render_email(people[r.person_id], rng)
      first = people[r.person_id].split('.')[0].title()
    course_id, display, _ = COURSES[r.course]
    program = choice(rng, [display, display, display.lower(), display.upper(), f'{display} Certificate',
                           f' {display}  ', course_id, course_id.lower()])
    iso = choice(rng, [k for k, v in COUNTRIES.items() if v[1] == r.country_group])
    name, _, extra = COUNTRIES[iso]
    country = choice(rng, [name, name, iso, *extra])
    if r.work_experience is None or pd.isna(r.work_experience):
      work = choice(rng, MISSING)
    elif rng.random() < 0.4:
      lo, hi = WORK_YEARS[r.work_experience]
      work = str(int(rng.integers(lo, hi + 1)))
    else:
      work = choice(rng, WORK_TEXT[r.work_experience])
    edu = choice(rng, MISSING) if r.education_level is None or pd.isna(r.education_level) \
        else choice(rng, EDUCATION[r.education_level])
    start = r.lead_created_date + pd.Timedelta(days=int(r.days_to_course_start))
    start_s = start.strftime('%d.%m.%Y') if rng.random() < 0.3 else start.strftime('%Y-%m-%d')
    static = {'lead_id': r.lead_id, 'email': email, 'first_name': first,
              'phone': f'+{rng.integers(1, 99)} {rng.integers(100, 999)} {rng.integers(1000000, 9999999)}',
              'program': program, 'quoted_price': fmt_price(r.price, rng), 'country': country,
              'work_exp': work, 'education': edu, 'preferred_start_date': start_s}

    # payments (target): the lead is enrolled if a paid, non-refunded payment lands within 120 days
    paid_at = None
    lead_pays = []
    if r.enrolled == 1 or r.is_test and rng.random() < 0.3:
      t = r.created_utc + pd.Timedelta(hours=float(rng.uniform(1, 90 * 24)))
      for _ in range(int(rng.integers(0, 3)) if rng.random() < 0.2 else 0):
        lead_pays.append((t - pd.Timedelta(hours=float(rng.uniform(1, 48))), 'failed'))
      lead_pays.append((t, choice(rng, ['paid', 'PAID', 'succeeded'])))
      paid_at = t
    else:
      u = rng.random()
      if u < 0.03:  # paid, then refunded -> not enrolled
        t = r.created_utc + pd.Timedelta(hours=float(rng.uniform(1, 60 * 24)))
        lead_pays.append((t, 'paid'))
        lead_pays.append((t + pd.Timedelta(days=float(rng.uniform(1, 14))), 'refunded'))
      elif u < 0.04:  # paid too late (outside the label window) -> not enrolled
        t = r.created_utc + pd.Timedelta(days=float(rng.uniform(LABEL_WINDOW_DAYS + 5, 200)))
        lead_pays.append((t, 'paid'))
      elif u < 0.06:  # only failed attempts
        lead_pays.append((r.created_utc + pd.Timedelta(days=float(rng.uniform(1, 30))), 'failed'))
    last_paid_id = None
    for t, status in lead_pays:
      if t >= EXTRACT_DATE:
        continue
      pay_id += int(rng.integers(1, 5))
      row = {'payment_id': f'P{pay_id}', 'lead_ref': fmt_lead_ref(r.lead_id, rng),
             'email': email.strip().lower() if rng.random() < 0.5 else email,
             'course_id': course_id, 'amount': float(r.price), 'currency': 'USD',
             'status': status, 'original_payment_id': '',
             'created_at': t.strftime('%Y-%m-%dT%H:%M:%SZ')}
      if status == 'refunded':
        row['original_payment_id'] = last_paid_id
        row['amount'] = -float(r.price)
      if status in ('paid', 'PAID', 'succeeded'):
        last_paid_id = row['payment_id']
      payments.append(row)

    versions = [(r.created_utc + pd.Timedelta(seconds=int(rng.integers(0, 30))), 'New')]
    if rng.random() < 0.7:
      versions.append((r.created_utc + pd.Timedelta(days=float(rng.uniform(1, 10))), 'Contacted'))
    if paid_at is not None:
      versions.append((paid_at + pd.Timedelta(hours=float(rng.uniform(1, 72))), 'Enrolled'))
    elif rng.random() < 0.4:
      versions.append((r.created_utc + pd.Timedelta(days=float(rng.uniform(10, 60))), 'Lost'))
    for upd, status in versions:
      if upd >= EXTRACT_DATE:
        continue
      export_month = upd.to_period('M').to_timestamp()
      crm.append({**static, 'created_at': fmt_created(r.created_utc, export_month, rng),
                  'updated_at': upd.strftime('%Y-%m-%dT%H:%M:%SZ'), 'lead_status': status,
                  'owner': choice(rng, OWNERS), '_export_month': export_month.strftime('%Y-%m')})

    # events: landing page_view (carries UTM) -> 0-3 more page views -> lead_form_submit
    anon = f'anon_{abs(hash((r.person_id, args.seed))) % 10**10:010d}' if not r.is_test else f'anon_qa{rng.integers(99)}'
    session = rng.bytes(16).hex()
    ua = choice(rng, UA[r.device])
    media = r.media_type if r.traffic_source != 'organic' else None
    cid = choice(rng, by_key[(r.traffic_source, r.media_type, r.search_type)]) if media else None
    query, referrer = utm_query(r.traffic_source, cid, rng)
    slug = display.lower().replace(' ', '-')
    landing = f'https://www.learnhub.example/courses/{slug}'
    if query:
      landing += '?' + '&'.join(f'{k}={v}' for k, v in query.items())
    submit_ts = r.created_utc - pd.Timedelta(seconds=float(rng.uniform(1, 20)))
    n_views = int(rng.integers(0, 4))
    view_ts = sorted(submit_ts - pd.Timedelta(seconds=float(s)) for s in rng.uniform(5, 1800, n_views + 1))
    lead_events = [event_record('page_view', view_ts[0], anon, session, landing, referrer, ua, {}, rng)]
    for ts in view_ts[1:]:
      page = choice(rng, ['/courses/' + slug + '/curriculum', '/courses/' + slug + '/fees', '/faq'])
      lead_events.append(event_record('page_view', ts, anon, session, 'https://www.learnhub.example' + page,
                                      '', ua, {}, rng))
    lead_events.append(event_record('lead_form_submit', submit_ts, anon, session,
                                    'https://www.learnhub.example/apply', '', ua,
                                    {'lead_id': r.lead_id, 'form_version': choice(rng, ['apply_v1', 'apply_v2'])},
                                    rng))
    for ev, ts in zip(lead_events, view_ts + [submit_ts]):
      month = ts.to_period('M')
      if rng.random() < 0.03:
        month += 1  # late-arriving event lands in the next ingest partition
      events.append((month.strftime('%Y-%m'), ev))
      if rng.random() < 0.02:
        events.append((month.strftime('%Y-%m'), ev))  # at-least-once delivery duplicate

  # ---------- write raw files ----------
  crm = pd.DataFrame(crm)
  crm_cols = ['lead_id', 'created_at', 'updated_at', 'email', 'first_name', 'phone', 'program',
              'quoted_price', 'country', 'work_exp', 'education', 'preferred_start_date',
              'lead_status', 'owner']
  os.makedirs(os.path.join(RAW, 'crm'), exist_ok=True)
  months = sorted(crm['_export_month'].unique())
  for i, m in enumerate(months):
    part = crm[crm['_export_month'] == m]
    if i > 0:  # overlapping exports: ~1% of last month's rows are exported again
      prev = crm[crm['_export_month'] == months[i - 1]]
      part = pd.concat([part, prev.sample(frac=0.01, random_state=i)])
    part[crm_cols].sample(frac=1, random_state=i).to_csv(
        os.path.join(RAW, 'crm', f'leads_export_{m}.csv'), index=False)

  by_month = {}
  for m, ev in events:
    by_month.setdefault(m, []).append(ev)
  for m, evs in by_month.items():
    d = os.path.join(RAW, 'app_events', f'ingest_month={m}')
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, 'part-0000.jsonl'), 'w') as f:
      for ev in evs:
        f.write(json.dumps(ev, ensure_ascii=False) + '\n')

  os.makedirs(os.path.join(RAW, 'billing'), exist_ok=True)
  pd.DataFrame(payments).sample(frac=1, random_state=1).to_csv(
      os.path.join(RAW, 'billing', 'payments.csv'), index=False)

  os.makedirs(os.path.join(RAW, 'marketing'), exist_ok=True)
  camp = campaigns[['campaign_id', 'campaign_name', 'channel']]
  pd.concat([camp, camp.sample(5, random_state=1)]).to_csv(
      os.path.join(RAW, 'marketing', 'campaigns.csv'), index=False)

  os.makedirs(os.path.join(RAW, 'reference'), exist_ok=True)
  pd.DataFrame([{'course_id': cid, 'course_code': code, 'display_name': disp, 'list_price_usd': price}
                for code, (cid, disp, price) in COURSES.items()]).to_csv(
                    os.path.join(RAW, 'reference', 'courses.csv'), index=False)
  pd.DataFrame([{'iso2': k, 'country_name': v[0], 'country_group': v[1]} for k, v in COUNTRIES.items()]).to_csv(
      os.path.join(RAW, 'reference', 'country_groups.csv'), index=False)

  # ---------- answer key: expected gold table ----------
  gold = df[~df['is_test']].copy()
  gold.loc[gold['traffic_source'] == 'organic', ['media_type', 'search_type']] = None
  gold['lead_created_date'] = gold['lead_created_date'].dt.strftime('%Y-%m-%d')
  gold_cols = ['lead_id', 'lead_created_date', 'course', 'price', 'traffic_source', 'device',
               'work_experience', 'education_level', 'media_type', 'country_group', 'search_type',
               'days_to_course_start', 'lead_number', 'enrolled']
  os.makedirs(REF, exist_ok=True)
  gold[gold_cols].sort_values('lead_id').to_csv(os.path.join(REF, 'gold_expected.csv'), index=False)

  print(f'CRM rows: {len(crm):,} in {len(months)} export files')
  print(f'events:   {len(events):,} in {len(by_month)} ingest partitions')
  print(f'payments: {len(payments):,}')
  print(f'gold (expected): {len(gold):,} leads, enrolled rate {gold["enrolled"].mean():.2%}')
  print('raw data in data/raw/, answer key in data/reference/gold_expected.csv')


if __name__ == '__main__':
  main()
