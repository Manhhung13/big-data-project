"""Kiểm thử bốn tab và bộ lọc dashboard trên index tích hợp, không cần seed demo."""
import json
import os
from datetime import datetime, timezone
from pathlib import Path

os.environ.setdefault('ES_INDEX_PREFIX', 'lambda-current-')
from streamlit.testing.v1 import AppTest


def main():
    root = Path(__file__).resolve().parents[1]
    app = AppTest.from_file(str(root / 'stock_market_serving_dashboard_v2/dashboard.py'),
                           default_timeout=90).run()
    checks = []

    def check(label):
        errors = [x.message for x in app.exception] + [x.value for x in app.error]
        assert not errors, (label, errors)
        assert len(app.tabs) == 4, (label, len(app.tabs))
        checks.append(label)

    check('initial')
    symbols = list(app.sidebar.selectbox[1].options)
    assert len(symbols) == 30, symbols
    for mode in ['Toàn bộ lịch sử', 'Tùy chọn', '7 ngày cuối dữ liệu', 'Gần hiện tại (24 giờ)']:
        app.sidebar.selectbox[2].set_value(mode).run()
        check(mode)
    for symbol in ['FPT', 'HPG', 'VNM', 'ACB']:
        app.sidebar.selectbox[1].set_value(symbol).run()
        check(symbol)
    app.text_input[0].set_value('FPT').run()
    check('news search')
    report = dict(status='PASS', checked_at=datetime.now(timezone.utc).isoformat(),
                  index_prefix=os.environ['ES_INDEX_PREFIX'], symbol_count=len(symbols),
                  tab_count=len(app.tabs), checks=checks)
    target = root / 'artifacts/current/dashboard-verification.json'
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps(report, ensure_ascii=False))


if __name__ == '__main__':
    main()
