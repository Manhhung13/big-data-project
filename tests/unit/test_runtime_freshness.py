from datetime import datetime, timezone, time
from scripts.verify_system import market_reference

ROWS = [dict(trading_date='2026-12-02', session_start=lo, session_end=hi, is_trading_day='true')
        for lo, hi in [('09:00', '11:30'), ('13:00', '14:45')]]


def test_active_session_uses_wall_clock():
    now = datetime.fromisoformat('2026-12-02T03:00:00+00:00')
    reference, state = market_reference(now, ROWS)
    assert reference == now and state == 'IN_CONFIGURED_SESSION'


def test_lunch_uses_completed_morning_session():
    now = datetime.fromisoformat('2026-12-02T05:45:00+00:00')
    reference, state = market_reference(now, ROWS)
    assert reference == datetime(2026, 12, 2, 4, 30, tzinfo=timezone.utc)
    assert state == 'OUTSIDE_CONFIGURED_SESSION'


def test_unobserved_weekday_does_not_claim_freshness():
    reference, state = market_reference(datetime.fromisoformat('2026-12-03T03:00:00+00:00'), ROWS)
    assert reference is None
    assert state == 'TODAY_NOT_OBSERVED_IN_PILOT_CALENDAR'


def test_after_close_uses_afternoon_end():
    reference, state = market_reference(datetime.fromisoformat('2026-12-02T09:00:00+00:00'), ROWS)
    assert reference == datetime(2026, 12, 2, 7, 45, tzinfo=timezone.utc)


def test_hose_auction_does_not_require_continuous_bars():
    rows = [dict(row, exchange='HOSE') for row in ROWS]
    for timestamp in ['2026-12-02T07:37:00+00:00', '2026-12-02T11:00:00+00:00']:
        reference, state = market_reference(datetime.fromisoformat(timestamp), rows, time(14, 30))
        assert reference == datetime(2026, 12, 2, 7, 30, tzinfo=timezone.utc)
        assert state == 'OUTSIDE_CONFIGURED_SESSION'


def test_continuous_cutoff_does_not_mask_stale_active_feed():
    rows = [dict(row, exchange='HOSE') for row in ROWS]
    now = datetime.fromisoformat('2026-12-02T07:20:00+00:00')
    reference, state = market_reference(now, rows, time(14, 30))
    assert reference == now and state == 'IN_CONFIGURED_SESSION'
    stale_bar = datetime.fromisoformat('2026-12-02T07:00:00+00:00')
    assert (reference - stale_bar).total_seconds() > 300
