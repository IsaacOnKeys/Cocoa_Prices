"""Recovery lifecycle tests use real archives and simulated process boundaries."""

import gzip
import hashlib
import importlib
import io
import json
import random
from pathlib import Path
import tarfile
from types import SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture
def recovery(monkeypatch):
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / 'scripts/operations'))
    return SimpleNamespace(backup=importlib.import_module('airflow_backup'), restore=importlib.import_module('airflow_restore'))


@pytest.mark.parametrize('bad', [False, True])
def test_command_bounds_and_sanitizes_errors(recovery, monkeypatch, bad):
    run = Mock(return_value=SimpleNamespace(returncode=int(bad), stdout=b'result', stderr=b'secret'))
    monkeypatch.setattr(recovery.backup.subprocess, 'run', run)
    if bad:
        with pytest.raises(RuntimeError, match='Recovery command failed: docker') as error:
            recovery.backup.command(['docker', 'secret'], 5, b'private', {'KEY': 'private'})
        assert 'private' not in str(error.value) and 'secret' not in str(error.value)
    else:
        assert recovery.backup.command(['docker'], 5, b'input', {'A': 'B'}) == b'result'
        run.assert_called_once_with(['docker'], input=b'input', capture_output=True, timeout=5, env={'A': 'B'})


def test_worker_result_ignores_framework_noise_and_rejects_bad_version(recovery, monkeypatch):
    monkeypatch.setenv('COCOA_FERNET_VERSION', 'latest/foreign')
    with pytest.raises(RuntimeError, match='Invalid Fernet'):
        recovery.backup.worker_call('seal', b'archive')
    monkeypatch.setattr(recovery.backup, 'worker_call', Mock(return_value=b'noise\nRESULT={"ok":true}\n'))
    assert recovery.backup.worker_json('seal', {'archive': 'test'}) == {'ok': True}


@pytest.mark.parametrize('failure', [None, 'disk', 'exit', 'size'])
def test_export_image_writes_gzip_and_always_reaps_process(recovery, tmp_path, monkeypatch, failure):
    m = recovery.backup
    monkeypatch.setattr(m.shutil, 'disk_usage', lambda _: SimpleNamespace(free=0 if failure == 'disk' else 10**12))
    process = Mock(stdout=io.BytesIO(random.Random(0).randbytes(2**20) if failure == 'size' else b'image contents'))
    process.wait.return_value = int(failure == 'exit')
    process.poll.return_value = None if failure == 'size' else 0
    popen = Mock(return_value=process)
    monkeypatch.setattr(m.subprocess, 'Popen', popen)
    if failure == 'size':
        monkeypatch.setattr(m, 'MAX_IMAGE', 1)
    target = tmp_path / 'image.tar.gz'
    if failure:
        with pytest.raises(RuntimeError):
            m.export_image('sha256:abc', target)
        if failure == 'disk':
            popen.assert_not_called()
        if failure == 'size':
            process.kill.assert_called_once()
    else:
        m.export_image('sha256:abc', target)
        assert gzip.decompress(target.read_bytes()) == b'image contents'
        process.wait.assert_called_once_with(timeout=15)


@pytest.mark.parametrize('numeric', [False, True])
def test_read_backup_pins_generation_and_keeps_secret_out_of_arguments(recovery, tmp_path, monkeypatch, numeric):
    m = recovery.restore
    cipher = b'encrypted'
    project = m.PROJECT_NUMBER if numeric else m.PROJECT
    receipt = {'version': 1, 'bucket': m.BUCKET, 'secret_version': f'projects/{project}/secrets/airflow-fernet-key/versions/7',
               'state': {'object': 'runtime/state.fernet', 'generation': '11', 'size': len(cipher), 'sha256': hashlib.sha256(cipher).hexdigest()}}
    calls = []

    def command(args, *pos, **kwargs):
        calls.append((args, pos, kwargs))
        if 'cat' in args:
            return json.dumps(receipt).encode()
        if 'cp' in args:
            Path(args[-1]).write_bytes(cipher)
            return b''
        if 'secrets' in args:
            return b'private-key\n'
        assert args[0] == 'docker' and pos[1] == cipher
        assert pos[2]['COCOA_BACKUP_KEY'] == 'private-key'
        assert 'private-key' not in ' '.join(args)
        return b'archive'

    monkeypatch.setattr(m, 'command', command)
    assert m.read_backup({'object': 'runtime/receipt.json', 'generation': 2}, tmp_path) == (receipt, b'archive', 'private-key')
    assert calls[1][0][-2].endswith('#11')
    assert calls[2][0][4] == '7'


@pytest.mark.parametrize('failure', [None, 'postgres', 'scheduler', 'cleanup', 'image'])
def test_restore_isolates_resources_pauses_tasks_and_cleans_up(recovery, monkeypatch, failure):
    m = recovery.restore
    image = b'image'
    image_id = 'sha256:' + 'a' * 64
    manifest = {'images': {name: {'id': image_id, 'object': 'images/' + 'a' * 64 + '.tar.gz', 'generation': '2',
                                'size': len(image), 'sha256': hashlib.sha256(image).hexdigest()} for name in ('airflow', 'postgres')},
                'retained_run': {'run_id': 'historical', 'state': 'success', 'tasks': {'one': 'success'}}}
    monkeypatch.setattr(m, 'read_backup', lambda *_: ({'created_at': '2026-12-09'}, b'archive', 'private-key'))

    def extract(_, root):
        config = root / 'runtime/opt/airflow/config'
        config.mkdir(parents=True)
        (config / 'airflow.cfg').write_text('[core]')
        (root / 'runtime/opt/airflow/plugins').mkdir()
        (root / 'postgres.dump').write_bytes(b'dump')
        return manifest

    monkeypatch.setattr(m, 'extract_verified', extract)
    calls = []

    def command(args, *_, **kwargs):
        calls.append((args, kwargs))
        if args[:3] == ['gcloud', 'storage', 'cp']:
            Path(args[-1]).write_bytes(b'wrong' if failure == 'image' else image)
        if args[:3] == ['docker', 'network', 'rm'] and failure == 'cleanup':
            raise RuntimeError('busy')
        if args[0] == 'docker' and '-c' in args and 'RESTORED=' in args[-1]:
            assert "'is_paused':True" in args[-1]
            assert "['running','queued']" in args[-1]
            assert kwargs['env']['AIRFLOW__CORE__FERNET_KEY'] == 'private-key'
            assert '--network' in args and 'host' not in args
            assert '--env' in args and 'AIRFLOW_CONFIG=/restore-config/airflow.cfg' in args
            return b'RESTORED={"paused":true,"metadata":"restored"}'
        return b''

    monkeypatch.setattr(m, 'command', command)
    monkeypatch.setattr(m.time, 'sleep', Mock())
    monkeypatch.setattr(m.subprocess, 'run', lambda args, **_: SimpleNamespace(returncode=int(
        failure == ('postgres' if 'pg_isready' in args else 'scheduler'))))
    reference = {'object': 'runtime/receipt.json', 'generation': 2}
    if failure:
        with pytest.raises(RuntimeError, match={'postgres': 'PostgreSQL', 'scheduler': 'scheduler', 'cleanup': 'cleanup incomplete', 'image': 'hash/size'}[failure]):
            m.restore_check(reference)
    else:
        result = m.restore_check(reference)
        assert result['cleanup'] == 'completed' and result['paused'] is True
        assert result['receipt_reference'] == reference
    removed = [args for args, _ in calls if args[:3] == ['docker', 'rm', '-f']]
    assert len(removed) == (0 if failure == 'image' else 1 if failure == 'postgres' else 2)
    assert all(args[-1].startswith('cocoa-restore-') for args in removed)
    if failure != 'image':
        assert any(args[:3] == ['docker', 'volume', 'rm'] for args, _ in calls)
        assert any(args[:3] == ['docker', 'network', 'rm'] for args, _ in calls)


@pytest.mark.parametrize('failure', [None, 'identity', 'dump', 'archive'])
def test_backup_manifest_hashes_files_and_pins_images(recovery, tmp_path, monkeypatch, failure):
    m = recovery.backup
    image_id = 'sha256:' + 'a' * 64
    runtime = tmp_path / 'runtime.py'
    runtime.write_bytes(b'code')
    monkeypatch.setattr(m, 'runtime_files', lambda: [runtime])
    images = {image_id: {'object': 'images/a.tar.gz', 'generation': '8', 'sha256': 'hash', 'size': 5}}
    monkeypatch.setattr(m, 'worker_json', Mock(return_value={'images': images, 'retained_run': {'run_id': 'retained'}}))
    monkeypatch.setattr(m, 'command', Mock(return_value=b'bad' if failure == 'identity' else image_id.encode()))

    def run(args, **kwargs):
        assert 'pg_dump' in args and '--format=custom' in args
        kwargs['stdout'].write(b'database dump')
        return SimpleNamespace(returncode=int(failure == 'dump'))

    monkeypatch.setattr(m.subprocess, 'run', run)
    if failure == 'archive':
        monkeypatch.setattr(m, 'MAX_STATE', 1)

    def seal(mode, data):
        assert mode == 'seal'
        with tarfile.open(fileobj=io.BytesIO(data), mode='r:gz') as archive:
            manifest = json.load(archive.extractfile('manifest.json'))
            assert manifest['retained_run'] == {'run_id': 'retained'}
            assert manifest['images']['postgres']['generation'] == '8'
            for name, digest in manifest['files'].items():
                assert hashlib.sha256(archive.extractfile(name).read()).hexdigest() == digest
        return b'framework log\nRESULT={"receipt_object":"runtime/new.json"}'

    seal_mock = Mock(side_effect=seal)
    monkeypatch.setattr(m, 'worker_call', seal_mock)
    if failure:
        with pytest.raises(RuntimeError):
            m.backup()
        seal_mock.assert_not_called()
    else:
        assert m.backup() == {'receipt_object': 'runtime/new.json'}
        seal_mock.assert_called_once()


@pytest.mark.parametrize('oversized', [False, True])
def test_runtime_file_inventory_is_complete_and_excludes_caches(recovery, tmp_path, monkeypatch, oversized):
    m = recovery.backup
    real_path = Path

    def mapped(value):
        return tmp_path / str(value).lstrip('/').replace(':', '')

    files = ['opt/airflow/.env', 'opt/airflow/docker-compose.yaml', 'opt/airflow/dags/cocoa.py',
             'opt/airflow/config/airflow.cfg', 'opt/airflow/plugins/plugin.py',
             'etc/systemd/system/airflow-compose.service', 'etc/systemd/system/cocoa-airflow-backup.service',
             'etc/systemd/system/cocoa-airflow-backup.timer', 'usr/local/lib/cocoa/airflow_runtime.py',
             'usr/local/lib/cocoa/airflow_backup.py', 'usr/local/lib/cocoa/airflow_restore.py',
             'etc/systemd/system/airflow-compose.service.d/recovery-key.conf']
    for name in [*files, 'opt/airflow/ignored.log', 'opt/airflow/dags/__pycache__/cached.pyc']:
        path = real_path(tmp_path / name)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b'configuration')
    if oversized:
        (tmp_path / 'opt/airflow/.env').write_bytes(b'x' * (8 * 1024**2 + 1))
    monkeypatch.setattr(m, 'Path', mapped)
    if oversized:
        with pytest.raises(RuntimeError, match='size ceiling'):
            m.runtime_files()
    else:
        assert m.runtime_files() == sorted(tmp_path / name for name in files)


@pytest.mark.parametrize('reference', [{'object': 'foreign/receipt.json', 'generation': 1},
    {'object': 'runtime/receipt.bin', 'generation': 1}, {'object': 'runtime/receipt.json', 'generation': 0}])
def test_read_backup_rejects_foreign_or_unpinned_receipt_before_download(recovery, monkeypatch, tmp_path, reference):
    command = Mock()
    monkeypatch.setattr(recovery.restore, 'command', command)
    with pytest.raises(RuntimeError, match='receipt reference'):
        recovery.restore.read_backup(reference, tmp_path)
    command.assert_not_called()


@pytest.mark.parametrize('damage', ['bucket', 'version', 'key', 'size', 'object', 'decrypted_size'])
def test_read_backup_rejects_untrusted_manifest_and_oversized_plaintext(recovery, monkeypatch, tmp_path, damage):
    m = recovery.restore
    cipher = b'encrypted'
    receipt = {'version': 1, 'bucket': m.BUCKET, 'secret_version': f'projects/{m.PROJECT}/secrets/airflow-fernet-key/versions/7',
               'state': {'object': 'runtime/state.fernet', 'generation': '11', 'size': len(cipher), 'sha256': hashlib.sha256(cipher).hexdigest()}}
    if damage in ('bucket', 'version'):
        receipt[damage] = 'foreign'
    elif damage == 'key':
        receipt['secret_version'] = 'projects/foreign/secrets/airflow-fernet-key/versions/7'
    elif damage in ('size', 'object'):
        receipt['state'][damage] = 0 if damage == 'size' else 'images/foreign'
    calls = []

    def command(args, *_, **kwargs):
        calls.append(args)
        if 'cat' in args:
            return json.dumps(receipt).encode()
        if 'cp' in args:
            Path(args[-1]).write_bytes(cipher)
            return b''
        if 'secrets' in args:
            return b'key'
        return b'x' * 33

    monkeypatch.setattr(m, 'command', command)
    monkeypatch.setattr(m, 'MAX_STATE', 32)
    with pytest.raises(RuntimeError, match='Unexpected|exceeds size'):
        m.read_backup({'object': 'runtime/receipt.json', 'generation': 1}, tmp_path)
    assert len(calls) == (4 if damage == 'decrypted_size' else 1)
