import unittest
from serving_sink import normalize_document


class PartialBaselineTest(unittest.TestCase):
    def test_unknown_signal_is_not_false(self):
        raw = dict(symbol='FPT', event_time='2026-11-10T03:00:00Z',
                   processed_at='2026-11-10T03:01:00Z', origin='batch', source_version=1,
                   price_anomaly=True, volume_anomaly=None, news_burst=False,
                   status='PARTIAL_BASELINE')
        _, doc = normalize_document('events', raw)
        self.assertIsNone(doc['volume_anomaly'])
        self.assertEqual(doc['event_type'], 'PRICE_ONLY')


class SinkTest(unittest.TestCase):
    def event(self, **changes):
        return dict(symbol="FPT", event_time="2026-11-10T10:00:00+07:00", processed_at="2026-11-10T03:01:00Z",
                    origin="speed", source_version=1, status="OPEN", price_anomaly=True,
                    volume_anomaly=False, news_burst=False, **changes)

    def test_event_key_and_classification(self):
        key, doc = normalize_document("events", self.event())
        self.assertEqual(key, "FPT_2026-11-10T03:00:00Z")
        self.assertEqual(doc["event_type"], "PRICE_ONLY")

    def test_reject_inconsistent_event_and_partial_future(self):
        for changes in (dict(event_type="COMPOSITE"), dict(return_after_30m=.1), dict(price_anomaly="false"),
                        dict(status="CLOSED"), dict(source_version=0)):
            doc = self.event()
            doc.update(changes)
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                normalize_document("events", doc)

    def test_reject_nonfinite(self):
        doc = self.event(return_zscore=float("nan"))
        with self.assertRaises(ValueError):
            normalize_document("events", doc)

    def test_missing_publication_time_stays_missing(self):
        raw = dict(article_id='n1', symbol='FPT', title='Báo cáo FPT', published_at=None,
                   crawled_at='2026-12-02T02:00:00Z', processed_at='2026-12-02T02:01:00Z',
                   origin='speed', source_version=1)
        key, doc = normalize_document('news', raw)
        self.assertEqual(key, 'n1|FPT')
        self.assertIsNone(doc['published_at'])
        self.assertEqual(doc['time_quality'], 'MISSING')


if __name__ == "__main__":
    unittest.main()
