"""Use actual Fernet encryption while keeping storage and secrets local."""

import io
import json
import sys
from contextlib import nullcontext
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

from cryptography.fernet import Fernet
import pytest


@pytest.mark.parametrize('mode', ['seal', 'rotation', 'size', 'unknown'])
def test_worker_encrypts_before_upload_and_pins_secret_version(diagnostic, cloud_boundary, object_store, monkeypatch, capsys, mode):
    m, c = diagnostic('airflow_backup'), cloud_boundary
    key = Fernet.generate_key()
    version = f'projects/{m.PROJECT}/secrets/airflow-fernet-key/versions/7'
    secret = Mock()
    secret.access_secret_version.return_value = SimpleNamespace(name=version, payload=SimpleNamespace(data=key))
    monkeypatch.setattr(c.modules['google.cloud.secretmanager'], 'SecretManagerServiceClient', Mock(return_value=secret), raising=False)
    monkeypatch.setenv('COCOA_FERNET_VERSION', '7')
    monkeypatch.setenv('AIRFLOW__CORE__FERNET_KEY', Fernet.generate_key().decode() if mode == 'rotation' else key.decode())
    monkeypatch.setattr(sys, 'stdin', SimpleNamespace(buffer=io.BytesIO(b'private database state')))
    if mode == 'size':
        monkeypatch.setattr(m, 'MAX_STATE', 1)
    if mode != 'seal':
        with pytest.raises(RuntimeError, match={'rotation': 'differs from Secret', 'size': 'ceiling', 'unknown': 'Unknown worker'}[mode]):
            m.worker('unknown' if mode == 'unknown' else 'seal')
        assert not object_store.bucket(m.BUCKET).objects
        return
    m.worker('seal')
    receipt = json.loads(capsys.readouterr().out.split('RESULT=')[1])
    assert receipt['secret_version'] == version
    assert receipt['state']['generation'] == '1' and receipt['receipt_generation'] == '1'
    bucket = object_store.bucket(m.BUCKET)
    cipher = bucket.blob(receipt['state']['object']).download_as_bytes()
    assert b'private database state' not in cipher
    assert Fernet(key).decrypt(cipher) == b'private database state'
    assert m.sha(cipher) == receipt['state']['sha256']
    saved = json.loads(bucket.blob(receipt['receipt_object']).download_as_bytes())
    assert saved['state'] == receipt['state']
    secret.access_secret_version.assert_called_once_with(request={'name': version}, timeout=30)


@pytest.mark.parametrize('mode', ['retained', 'empty', 'ceiling'])
def test_image_worker_caps_retention_and_records_last_successful_run(diagnostic, cloud_boundary, monkeypatch, capsys, mode):
    m, c = diagnostic('airflow_backup'), cloud_boundary
    monkeypatch.setattr(c.modules['google.cloud.secretmanager'], 'SecretManagerServiceClient', Mock(), raising=False)
    image = 'sha256:' + 'a'*64
    blob = Mock()
    blob.name, blob.generation, blob.size, blob.metadata = 'images/' + 'a'*64 + '.tar.gz', 4, 5, {'sha256': 'digest'}
    c.gcs.bucket.return_value.list_blobs.return_value = [blob] * (5 if mode == 'ceiling' else 1)
    monkeypatch.setattr(sys, 'stdin', io.StringIO(json.dumps([image, 'sha256:' + 'b'*64])))
    models, sessions = ModuleType('airflow.models'), ModuleType('airflow.utils.session')
    models.DagRun = Mock()
    session = Mock()
    run = SimpleNamespace(run_id='accepted', state='success', get_task_instances=lambda: [SimpleNamespace(task_id='publish', state='success')])
    session.query.return_value.filter.return_value.order_by.return_value.first.return_value = None if mode == 'empty' else run
    sessions.create_session = lambda: nullcontext(session)
    monkeypatch.setitem(sys.modules, 'airflow.models', models)
    monkeypatch.setitem(sys.modules, 'airflow.utils.session', sessions)
    if mode == 'ceiling':
        with pytest.raises(RuntimeError, match='retention ceiling'):
            m.worker('images')
        session.query.assert_not_called()
    else:
        m.worker('images')
        result = json.loads(capsys.readouterr().out.split('RESULT=')[1])
        assert result['images'] == {image: {'object': blob.name, 'generation': '4', 'sha256': 'digest', 'size': 5}}
        assert result['retained_run'] == (None if mode == 'empty' else {'run_id': 'accepted', 'state': 'success', 'tasks': {'publish': 'success'}})
