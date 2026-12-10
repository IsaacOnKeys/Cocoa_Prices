"""Reconstruct real Avro archives through the actual packaged ingestion handler."""

import base64
from datetime import date, datetime
import hashlib
import io
import json
import os
import runpy
from types import SimpleNamespace

import fastavro


def test_reconstruction_preserves_supplier_values_identities_and_provenance(diagnostic, cloud_boundary, object_store, monkeypatch, tmp_path):
    m, c = diagnostic('validate_coverage'), cloud_boundary
    monkeypatch.setattr(m, 'clients', lambda: (c.http, c.gcs, c.publisher, c.subscriber))
    ingestion = diagnostic('validate_ingestion')
    monkeypatch.setattr(ingestion, 'credentials', lambda: 'operator')
    token = '20261209_abcdef12'
    names = m.names(token)
    state = {'token': token, 'names': names, 'phase': 'passed', 'cases': {}}
    path = tmp_path / 'receipt.json'
    acquired = '2026-12-09T10:00:00+00:00'
    policy = runpy.run_path(str(m.ROOT / 'functions/shared/request_policy.py'))
    bucket = object_store.bucket(names['buckets']['receipts'])
    bucket.versioning_enabled = True
    bucket.lifecycle_rules = [{'action': {'type': 'Delete'}, 'condition': {'age': 400, 'isLive': live,
        'matchesPrefix': ['daily-inputs/v1/'], **({} if live else {'daysSinceNoncurrentTime': 30})}} for live in (True, False)]
    batches = {}
    for feed, source in m.SOURCES.items():
        schema = json.loads((m.ROOT / f'schemas/{feed}_schema.avsc').read_text())
        state['cases'][feed] = {}
        for case in ('live', 'fixture_initial', 'partial_publish', 'fixture_corrected'):
            acquisition = hashlib.sha256((feed + ':' + case).encode()).hexdigest()
            values = {'cocoa': {'cocoa_price': 5000.0}, 'oil': {'oil_price': 70.0},
                      'weather': {'precipitation': 2.5, 'soil_moisture': 0.4}}[feed]
            messages = []
            for day in ('2026-12-08', '2026-12-09'):
                row = {'date': day, **values, 'ingestion_time': acquired, 'raw_payload': json.dumps({'source': source, 'case': case})}
                stream = io.BytesIO()
                fastavro.schemaless_writer(stream, schema, row)
                binary = stream.getvalue()
                messages.append({'data': base64.b64encode(binary).decode(), 'sha256': hashlib.sha256(binary).hexdigest(),
                    'attributes': {'googclient_schemaencoding': 'BINARY', 'acquisition_id': acquisition,
                                   'observation_id': policy['observation_identity'](source, day, values)}})
            batch = {'version': 1, 'source': source, 'stage': 'prepared', 'encoding': 'avro_binary',
                     'acquisition_id': acquisition, 'acquired_at': acquired, 'fetched_at': acquired,
                     'window_start': '2026-12-08', 'window_end': '2026-12-09', 'request': policy['SOURCE_REQUESTS'][source],
                     'schema': schema, 'schema_sha256': hashlib.sha256(policy['_json_bytes'](schema)).hexdigest(), 'messages': messages}
            data = policy['_json_bytes'](batch)
            digest = hashlib.sha256(data).hexdigest()
            key = f'daily-inputs/v1/{source}/2026-12-09/{acquisition}/batches/{digest}.json'
            blob = bucket.blob(key)
            blob.upload_from_string(data, if_generation_match=0)
            ref = {'bucket': bucket.name, 'object': key, 'generation': str(blob.generation), 'sha256': digest}
            outcome = {'stage': 'publication_unconfirmed' if case == 'partial_publish' else 'publish_acknowledged',
                       'acknowledged': 1 if case == 'partial_publish' else 2, 'total': 2, 'input': ref}
            bucket.blob(f'daily-inputs/v1/{source}/{case}/outcomes/result.json').upload_from_string(json.dumps(outcome), if_generation_match=0)
            if case != 'partial_publish':
                state['cases'][feed][case] = {'receipt': {'raw_input': ref, 'published': 2}}
            if case == 'live':
                batches[feed] = batch
    path.write_text(json.dumps(state))
    before_env = {key: os.environ.get(key) for key in ('GCP_PROJECT', 'INGESTION_ROUTES')}
    queues = {}
    persisted = {feed: {} for feed in m.SOURCES}

    def publish(topic, data, **attrs):
        feed = next(feed for feed, name in names['topics'].items() if topic.endswith('/' + name))
        queue = queues.setdefault(feed, [])
        queue.append(SimpleNamespace(ack_id=str(len(queue)+1), message=SimpleNamespace(data=data, attributes=attrs, message_id=str(len(queue)+1))))
        return SimpleNamespace(result=lambda **_: str(len(queue)))

    c.publisher.publish.side_effect = publish
    c.subscriber.pull.side_effect = lambda request, **_: SimpleNamespace(received_messages=queues[next(feed for feed, sub in names['subscriptions'].items() if request['subscription'].endswith('/' + sub))])

    def insert(url, json, **kwargs):
        assert url.endswith('/insertAll')
        feed = next(feed for feed, table in ingestion.TABLES.items() if '/tables/' + table + '/' in url)
        for item in json['rows']:
            row = item['json']
            persisted[feed][row['observation_id']] = {**row, 'date': date.fromisoformat(row['date']),
                'producer_acquired_at': datetime.fromisoformat(row['producer_acquired_at'])}
        return SimpleNamespace(raise_for_status=lambda: None, json=lambda: {})

    c.http.post.side_effect = insert
    c.bq.get_table.return_value.schema = []
    c.bq.query.side_effect = lambda sql, **_: SimpleNamespace(job_id='verification', result=lambda **_: list(
        persisted[next(feed for feed, table in ingestion.TABLES.items() if sql.endswith('.' + table + '`'))].values()))
    m.reconstruct(path)
    final = m.checked(path)
    assert final['replay_without_upstream_or_retained_original_delivery']
    assert final['retention_proof']['original_recoverable_after_overwrite_and_delete']
    assert all(proof['archived_records'] == proof['replayed_revisions'] == proof['sink_revisions'] == 2 for proof in final['raw_reconstruction'].values())
    assert c.subscriber.acknowledge.call_count == 3
    assert c.publisher.publish.call_count == 6
    assert c.bq.create_table.call_count == 3
    assert {key: os.environ.get(key) for key in before_env} == before_env
    assert all(len(rows) == 2 for rows in persisted.values())
    # The reconstruction table namespace is recorded before the first write.
    assert final['replay_dataset'] == m.PROJECT + '.raw_replay_validation_' + token
