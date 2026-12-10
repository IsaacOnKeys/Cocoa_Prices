"""Startup/shutdown failures remain bounded, actionable and free of key material."""

import io
import json
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.mark.parametrize('mode', ['success', 'empty', 'readiness', 'version'])
def test_start_uses_secret_only_in_environment_and_requires_ready(diagnostic, monkeypatch, mode):
    m = diagnostic('airflow_runtime')
    command = Mock(side_effect=['' if mode == 'empty' else 'private-key', '', 'wrong' if mode == 'readiness' else 'log\nREADY'])
    monkeypatch.setattr(m, 'command', command)
    monkeypatch.setattr(m, 'emit', Mock())
    monkeypatch.setenv('COCOA_FERNET_VERSION', 'invalid/ref' if mode == 'version' else '7')
    if mode != 'success':
        with pytest.raises(RuntimeError):
            m.start()
        m.emit.assert_not_called()
    else:
        m.start()
        env = command.call_args_list[1].args[2]
        assert env['AIRFLOW__CORE__FERNET_KEY'] == 'private-key'
        assert len(env['AIRFLOW__API_AUTH__JWT_SECRET']) == 64
        assert '--pull' in command.call_args_list[1].args[0] and 'never' in command.call_args_list[1].args[0]
        assert all('private-key' not in call.args[0] for call in command.call_args_list)
        assert m.emit.call_args.args[:2] == ('startup_ready', 'INFO')


@pytest.mark.parametrize('mode', ['success', 'failed'])
def test_emit_writes_central_log_or_preserves_journal_fallback(diagnostic, monkeypatch, capsys, mode):
    m = diagnostic('airflow_runtime')
    token = io.BytesIO(b'{"access_token":"private-token"}')
    output = io.BytesIO()
    urlopen = Mock(side_effect=RuntimeError('offline') if mode == 'failed' else [token, output])
    monkeypatch.setattr(m, 'urlopen', urlopen)
    m.emit('test', 'ERROR', message='recover')
    text = capsys.readouterr().out
    assert 'operational_alert' in text and 'private-token' not in text
    if mode == 'failed':
        assert 'systemd journal' in text
    else:
        request = urlopen.call_args.args[0]
        payload = json.loads(request.data)
        assert payload['entries'][0]['jsonPayload']['code'] == 'test'
        assert request.get_header('Authorization') == 'Bearer private-token'


def test_command_suppresses_stderr_and_main_emits_action_failure(diagnostic, monkeypatch):
    m = diagnostic('airflow_runtime')
    monkeypatch.setattr(m.subprocess, 'run', Mock(return_value=SimpleNamespace(returncode=1, stdout='secret', stderr='private')))
    with pytest.raises(RuntimeError, match='Runtime command failed: docker') as error:
        m.command(['docker'], 2)
    assert 'private' not in str(error.value)
    monkeypatch.setattr(m, 'start', Mock(side_effect=RuntimeError('private')))
    emit = Mock()
    monkeypatch.setattr(m, 'emit', emit)
    monkeypatch.setattr(sys, 'argv', ['runtime', 'start'])
    with pytest.raises(SystemExit) as error:
        m.main()
    assert error.value.code == 1
    assert emit.call_args.args[:2] == ('start_failed', 'ERROR')
    monkeypatch.setattr(sys, 'argv', ['runtime', 'invalid'])
    with pytest.raises(SystemExit, match='action start or stop'):
        m.main()
