"""Temporary: which borders answer A61 (day-ahead forecast capacity) on 18 Nov 2026. Removed after the test."""
import base64, gzip, os, re, time, urllib.parse, urllib.request
import fetch_entsoe as fe

KEY = os.environ['ENTSOE_API_KEY']
START, END = '202611172300', '202611182300'

def ask(params):
    q = urllib.parse.urlencode({'securityToken': KEY, 'periodStart': START, 'periodEnd': END, **params})
    try:
        with urllib.request.urlopen(f'{fe.BASE_URL}?{q}', timeout=45) as r:
            return r.status, r.read().decode('utf-8', 'replace')
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode('utf-8', 'replace')
    except Exception as e:
        return 0, repr(e)

def summary(code, xml):
    if '<Reason>' in xml:
        return 'NO  ' + ' '.join(re.findall(r'<text>(.*?)</text>', xml))[:120]
    q = [float(x) for x in re.findall(r'<quantity>([\d.]+)</quantity>', xml)]
    res = sorted(set(re.findall(r'<resolution>(\w+)</resolution>', xml)))
    ts = xml.count('<TimeSeries>')
    if not q:
        return f'HTTP {code} empty {xml[:120]!r}'
    return f'YES {ts} series, {len(q)} points, {res}, min {min(q):g} max {max(q):g} MW'

def dump(label, xml):
    blob = base64.b64encode(gzip.compress(xml.encode())).decode()
    print(f'@@XML {label} {blob}')

zones = fe.LINK_ZONES
from concurrent.futures import ThreadPoolExecutor
RETRY = {('FR', 'DE'), ('NO4', 'SE2'), ('EE', 'FI'), ('BG', 'RS')}
first_new = fe.FLOW_CORRIDORS.index(('AL', 'GR'))
jobs = []
for i, (frm, to) in enumerate(fe.FLOW_CORRIDORS):
    for a, b in fe.flow_links(frm, to):
        if i >= first_new or (a, b) in RETRY:
            jobs.append((f'A61 {frm}->{to} [{a}->{b}]', f'A61_{a}_{b}', {'documentType': 'A61',
                         'contract_MarketAgreement.Type': 'A01', 'out_Domain': zones[a], 'in_Domain': zones[b]}))
GB_PARTS = {'GB': fe.ZONES['GB'], 'GB_IFA': '10Y1001C--00098F', 'GB_IFA2': '17Y0000009369493',
            'GB_ELECLINK': '11Y0-0000-0265-K'}
for other in ('FR', 'NO', 'BE', 'NL'):
    o = fe.FLOW_ZONES[other]
    for name, g in GB_PARTS.items():
        if other != 'FR' and name != 'GB':
            continue
        for a, b, la, lb in ((o, g, other, name), (g, o, name, other)):
            for doc, extra in (('A31', {'auction.Type': 'A02', 'contract_MarketAgreement.Type': 'A01'}),
                               ('A61', {'contract_MarketAgreement.Type': 'A01'}),
                               ('A11', {})):
                if doc == 'A61' and name == 'GB' and other in ('FR', 'NO'):
                    continue
                jobs.append((f'{doc} {la}->{lb}', f'{doc}_{la}_{lb}', {'documentType': doc, 'out_Domain': a, 'in_Domain': b, **extra}))

def run(job):
    label, tag, params = job
    for attempt in range(2):
        code, xml = ask(params)
        if code != 599 and code != 0:
            break
    return label, tag, code, xml

print(f'== {len(jobs)} requests')
with ThreadPoolExecutor(4) as pool:
    for label, tag, code, xml in pool.map(run, jobs):
        print(f'{label}: {summary(code, xml)}', flush=True)
        if '<quantity>' in xml:
            dump(tag, xml)

