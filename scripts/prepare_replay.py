"""Select one observed day from prepared envelopes without inventing new records."""
import argparse
import json
from pathlib import Path


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--artifact', type=Path, default=Path('artifacts/full'))
    p.add_argument('--out', type=Path, default=Path('artifacts/replay'))
    p.add_argument('--day')
    a = p.parse_args()
    manifest = json.loads((a.artifact / 'source_manifest.json').read_text(encoding='utf-8'))
    day = a.day or manifest['end']
    selected = []
    for line in (a.artifact / 'envelopes.jsonl').open(encoding='utf-8'):
        record = json.loads(line)
        value = json.loads(record['value'])
        at = value.get('source_timestamp') if record['topic'] == 'stock-price-topic' else value.get('published_at')
        if not at:
            continue
        from datetime import datetime
        from zoneinfo import ZoneInfo
        moment = datetime.fromisoformat(at).astimezone(ZoneInfo('Asia/Ho_Chi_Minh'))
        if moment.date().isoformat() == day:
            selected.append((moment, record))
    selected.sort(key=lambda x: (x[0], x[1]['topic'], x[1]['key']))
    a.out.mkdir(parents=True, exist_ok=True)
    with (a.out / 'envelopes.jsonl').open('w', encoding='utf-8') as output:
        for _, record in selected:
            output.write(json.dumps(record, ensure_ascii=False) + '\n')
    (a.out / 'manifest.json').write_text(json.dumps(dict(mode='historical_replay', day=day,
        records=len(selected)), indent=2), encoding='utf-8')
    print('Historical replay:', day, len(selected), 'records')


if __name__ == '__main__':
    main()
