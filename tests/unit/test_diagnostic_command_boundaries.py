"""Operator credentials are reused and native commands dispatch typed receipts."""

import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.mark.parametrize('name', ['validate_delivery', 'validate_dead_letter_recovery', 'validate_required_feeds'])
def test_clients_share_operator_credentials_and_fixed_region(diagnostic, cloud_boundary, monkeypatch, name):
    m, c = diagnostic(name), cloud_boundary
    credentials = Mock(return_value='operator-credentials')
    if hasattr(m, 'credentials'):
        monkeypatch.setattr(m, 'credentials', credentials)
    monkeypatch.setattr(diagnostic('validate_ingestion'), 'credentials', credentials)
    clients = m.clients()
    assert clients[0] is c.http and clients[1] is c.gcs
    credentials.assert_called_once()
    assert c.modules['google.cloud.storage'].Client.call_args.kwargs['credentials'] == 'operator-credentials'
    if name == 'validate_required_feeds':
        assert clients[2] is c.bq and c.sdk.Client.call_args.kwargs['location'] == 'europe-west3'
    else:
        assert clients[2:] == (c.publisher, c.subscriber)
        assert c.modules['google.cloud.pubsub_v1'].PublisherClient.call_args.kwargs['credentials'] == 'operator-credentials'


@pytest.mark.parametrize('name,phase', [('validate_delivery', 'cleanup'), ('validate_dead_letter_recovery', 'resume'),
    ('validate_atomic_delivery', 'prepare'), ('validate_quality', 'exercise'), ('validate_imputation', 'cleanup')])
def test_diagnostic_cli_dispatches_path_arguments(diagnostic, monkeypatch, tmp_path, name, phase):
    m = diagnostic(name)
    handler = Mock()
    monkeypatch.setattr(m, phase, handler)
    path = tmp_path / 'receipt.json'
    monkeypatch.setattr(sys, 'argv', [name, phase, '--receipt', str(path)])
    m.main()
    handler.assert_called_once()
    assert handler.call_args.args[0] == path


@pytest.mark.parametrize('failed', [False, True])
def test_ingestion_auth_rejects_empty_or_failed_cli_without_leaking_token(diagnostic, cloud_boundary, monkeypatch, failed):
    m = diagnostic('validate_ingestion')
    monkeypatch.setattr(m.shutil, 'which', lambda _: 'gcloud')
    run = Mock(return_value=SimpleNamespace(returncode=int(failed), stdout='private-token\n'))
    monkeypatch.setattr(m.subprocess, 'run', run)
    if failed:
        with pytest.raises(RuntimeError, match='suppressed') as error:
            m.credentials()
        assert 'private-token' not in str(error.value)
    else:
        assert m.credentials().token == 'private-token'
        assert run.call_args.kwargs['timeout'] == 30
        assert run.call_args.kwargs['env']['CLOUDSDK_CORE_DISABLE_FILE_LOGGING'] == 'true'
