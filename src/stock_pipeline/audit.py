"""Record measured lake/Elasticsearch counts and validate critical integration boundaries."""
from datetime import datetime, timezone
import json
from pathlib import Path


def audit(spark, cfg, out, allow_speed=False, provisional_from=None):
    from pyspark.sql import functions as F
    from stock_batch.lake import LakeReader
    from stock_pipeline.serving import SERVING_ROOT
    from es_common import es_client, ALL_INDEXES, PRICE, FEATURES, NEWS, DENSITY, EVENTS
    from contract import price_id
    r = LakeReader(spark, cfg)
    counts = {name: sum(int(row['rows']) for row in r.stats(name).values()) for name in r.datasets()}
    baseline = r.read('stock_baseline')
    leakage = baseline.filter(F.col('train_end') >= F.col('valid_for_trading_date')).count()
    events = r.read('historical_events')
    samples = []
    sample_partitions = r.partitions('stock_price')[-1:]
    for row in r.read('stock_price', partitions=sample_partitions).orderBy(F.col('bar_start').desc(), 'symbol').limit(30).collect():
        samples.append(row.asDict())
    archive_report = None
    if allow_speed:
        archive = spark.read.parquet(r.root + '/bronze/kafka_archive')
        measured = archive.agg(F.count('*').alias('rows'),
                              F.countDistinct('topic', 'partition', 'offset').alias('unique_offsets'),
                              F.sum(F.when(F.get_json_object(F.col('value').cast('string'), '$').isNull(), 1)
                                    .otherwise(0)).alias('undecodable_messages')).first().asDict()
        archive_report = measured
    with es_client() as es:
        es_counts = {name: es.count(index=name)['count'] for name in ALL_INDEXES}
        batch_counts = {name: es.count(index=name, query={'term': {'origin': 'batch'}})['count']
                        for name in ALL_INDEXES}
        matches = 0
        for row in samples:
            key = price_id(row['symbol'], row['bar_start'].replace(tzinfo=timezone.utc))
            doc = es.get(index=PRICE, id=key)['_source']
            matches += all(abs(float(row[k]) - float(doc[k])) < 1e-6 for k in ('open','high','low','close','volume'))
        expected = {PRICE: counts['stock_price'], FEATURES: counts['stock_features'],
                    DENSITY: counts['news_density']}
        compared_counts = batch_counts if allow_speed else es_counts
        if provisional_from:
            from zoneinfo import ZoneInfo
            cutoff = datetime.fromisoformat(provisional_from).replace(tzinfo=ZoneInfo('Asia/Ho_Chi_Minh')).isoformat()
            compared_counts = {}
            for index, dataset, field in [(PRICE, 'stock_price', 'timestamp'),
                                          (FEATURES, 'stock_features', 'window_start'),
                                          (DENSITY, 'news_density', 'window_start')]:
                expected[index] = sum(int(row['rows']) for day, row in r.stats(dataset).items() if day < provisional_from)
                compared_counts[index] = es.count(index=index, query={'bool': {'filter': [
                    {'term': {'origin': 'batch'}}, {'range': {field: {'lt': cutoff}}}
                ]}})['count']
        checks = dict(no_baseline_future_leakage=leakage == 0,
                      sampled_ohlcv_match=bool(samples) and matches == len(samples),
                      price_feature_density_counts=all(compared_counts[k] == v for k,v in expected.items()))
        if archive_report:
            checks['raw_archive_unique_offsets'] = archive_report['rows'] > 0 and archive_report['rows'] == archive_report['unique_offsets']
        event_docs = es.search(index=EVENTS, size=3, sort=[{'event_time':'asc'}])['hits']['hits']
        statuses = es.search(index=EVENTS, size=0, aggs={'states':{'terms':{'field':'status'}}})['aggregations']['states']['buckets']
    result = dict(checked_at=datetime.now(timezone.utc).isoformat(), catalog_generation=r.generation,
                  data_root=r.root, lake_counts=counts, elasticsearch_counts=es_counts,
                  batch_owned_counts=batch_counts,
                  compared_counts=compared_counts, expected_counts=expected, provisional_from=provisional_from,
                  raw_archive=archive_report,
                  baseline_pointer=r.published_baseline(), baseline_leakage_rows=leakage,
                  baseline_status_counts={x['baseline_status']:x['count'] for x in baseline.groupBy('baseline_status').count().collect()},
                  sampled_prices=len(samples), sampled_prices_matching=matches, checks=checks,
                  event_statuses=statuses, sample_events=[x['_source'] for x in event_docs],
                  price_partitions=r.partitions('stock_price'),
                  event_partitions=r.partitions('historical_events'),
                  scope=('Pinned Batch catalog versus Batch-owned documents; Speed may add new documents.'
                         if allow_speed else 'Historical data in the pinned catalog; exact total document counts.'))
    Path(out).parent.mkdir(parents=True, exist_ok=True)
    Path(out).write_text(json.dumps(result, default=str, ensure_ascii=False, indent=2), encoding='utf-8')
    if not all(checks.values()):
        raise RuntimeError(f'Integration verification failed: {checks}')
    return result
