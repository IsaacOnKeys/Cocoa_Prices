"""Run the private probe with the real producer and coverage-policy code."""

import base64
from datetime import datetime, timedelta, timezone
import importlib.util
import json
import sys
from types import SimpleNamespace

import pytest


@pytest.mark.parametrize('feed', ['cocoa', 'oil', 'weather'])
@pytest.mark.parametrize('case', ['fixture_initial', 'fixture_corrected', 'source_failure', 'partial_publish'])
def test_adapter_commits_only_complete_batches(diagnostic, cloud_boundary, object_store, monkeypatch, tmp_path, feed, case):
    c = cloud_boundary
    tools = diagnostic('validate_coverage')
    monkeypatch.syspath_prepend(str(tools.ROOT / 'functions/shared'))
    probe = diagnostic('coverage_probe')
    monkeypatch.setattr(probe, 'storage', c.modules['google.cloud.storage'])
    monkeypatch.setattr(probe.importlib, 'reload', lambda module: module)
    package = tools.runpy.run_path(str(tools.ROOT / 'scripts/deploy/package_functions.py'))['package_function']
    runtime, _ = package(feed, output_dir=tmp_path / 'packages')
    spec = importlib.util.spec_from_file_location(feed + '_producer', runtime / 'main.py')
    producer = importlib.util.module_from_spec(spec)
    monkeypatch.setitem(sys.modules, feed + '_producer', producer)
    spec.loader.exec_module(producer)
    if feed == 'oil':
        monkeypatch.setattr(producer, 'load_api_key', lambda: 'fixture-key')
    monkeypatch.setenv('PROBE_TOKEN', '20261209_abcdef12')
    monkeypatch.setenv('COVERAGE_RECEIPT_BUCKET', 'receipts')
    monkeypatch.setenv('COVERAGE_STATE_BUCKET', 'state')
    c.publisher.topic_path.side_effect = lambda project, topic: f'projects/{project}/topics/{topic}'
    c.publisher.publish.return_value.result.return_value = '123'
    today = datetime.now(timezone.utc).date()
    source = tools.SOURCES[feed]
    prefix = f'acquisition-coverage/v1/{source}/state.json'
    before = {'version': 1, 'source': source, 'stage': 'publish_acknowledged',
              'window_start': (today-timedelta(days=40)).isoformat(), 'window_end': (today-timedelta(days=5)).isoformat(),
              'acquired_at': (datetime.now(timezone.utc)-timedelta(days=5)).isoformat(), 'receipt_object': 'seed'}
    object_store.bucket('state').blob(prefix).upload_from_string(json.dumps(before), if_generation_match=0)
    event = {'data': base64.b64encode(json.dumps({'feed': feed, 'case': case}).encode()).decode()}
    context = SimpleNamespace(resource={'name': 'projects/cocoa-prices-430315/topics/isolated',
                                        'service': 'pubsub.googleapis.com', 'type': 'type.googleapis.com/google.pubsub.v1.PubsubMessage'})
    probe.validate_coverage(event, context)
    result = json.loads(object_store.bucket('state').blob(f'probe-results/{feed}/{case}.json').download_as_bytes())
    success = case.startswith('fixture_')
    assert result['accepted'] is success
    assert result['error'] in (None, 'controlled_or_source_failure')
    if success:
        receipt = result['receipt']
        assert receipt['stage'] == 'publish_acknowledged' and receipt['published'] > 20
        assert receipt['published'] == len(receipt['observations'])
        assert result['after']['window_end'] == today.isoformat()
        assert result['after']['window_start'] == before['window_start']
        assert result['controlled_publish_attempts'] == 0
        target = next(row for row in receipt['observations'] if row['date'] == result['target_date'])
        assert len(target['observation_id']) == 64
    else:
        assert result['before'] == result['after'] == before
        assert result['controlled_publish_attempts'] == (2 if case == 'partial_publish' else 0)
        assert c.publisher.publish.call_count == (1 if case == 'partial_publish' else 0)
