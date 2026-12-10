"""Unit tests must never connect to cloud services or other network endpoints."""

import socket
import importlib
from pathlib import Path
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest


@pytest.fixture(autouse=True)
def block_network(monkeypatch):
    def deny_connection(*args, **kwargs):
        raise AssertionError("Network access is forbidden in the unit test suite")

    monkeypatch.setattr(socket, "create_connection", deny_connection)
    monkeypatch.setattr(socket.socket, "connect", deny_connection)
    monkeypatch.setattr(socket.socket, "connect_ex", deny_connection)


@pytest.fixture
def diagnostic(monkeypatch):
    """Import operator tools with their normal sibling imports."""
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / 'scripts/diagnostics'))
    monkeypatch.syspath_prepend(str(Path(__file__).resolve().parents[2] / 'scripts/operations'))
    return importlib.import_module


@pytest.fixture
def cloud_boundary(monkeypatch):
    """Small SDK value objects and explicit mocked service boundaries.

    This fixture does not simulate query execution or transport semantics. Tests
    supply responses and assert each request and persisted receipt separately.
    """
    # Load the installed HTTP framework before replacing the cloud namespace;
    # its Context type lives under google.cloud.functions.
    import functions_framework  # noqa: F401

    class NotFound(Exception):
        pass

    class DeadlineExceeded(Exception):
        pass

    class BadRequest(Exception):
        pass

    class PreconditionFailed(Exception):
        pass

    class Value:
        def __init__(self, value=None, *args, **kwargs):
            self.value, self.args = value, args
            self.__dict__.update(kwargs)

        def to_api_repr(self):
            if self.args:
                return {'name': self.value, 'parameterType': {'type': self.args[0]},
                        'parameterValue': {'value': self.args[1]}}
            if hasattr(self, '_api'):
                return self._api
            return {'query': {'queryParameters': [p.to_api_repr() for p in getattr(self, 'query_parameters', [])]}}

        @classmethod
        def from_api_repr(cls, value):
            result = cls()
            result._api = value
            return result

    class SchemaField:
        def __init__(self, name, field_type, mode='NULLABLE', description=None, **kwargs):
            self.name, self.field_type, self.mode, self.description = name, field_type, mode, description
            self.fields = ()

        def to_api_repr(self):
            return {'name': self.name, 'type': self.field_type, 'mode': self.mode,
                    **({'description': self.description} if self.description is not None else {})}

        @classmethod
        def from_api_repr(cls, value):
            return cls(value['name'], value['type'], value.get('mode', 'NULLABLE'), value.get('description'))

    modules = {}
    for name in ('google', 'google.cloud', 'google.cloud.bigquery', 'google.cloud.storage',
                 'google.cloud.pubsub_v1', 'google.cloud.secretmanager', 'google.api_core',
                 'google.api_core.exceptions', 'google.auth', 'google.auth.transport',
                 'google.auth.transport.requests', 'google.oauth2', 'google.oauth2.credentials'):
        module = ModuleType(name)
        module.__path__ = []
        modules[name] = module
        monkeypatch.setitem(sys.modules, name, module)
        if '.' in name:
            parent, child = name.rsplit('.', 1)
            setattr(modules[parent], child, module)
    exceptions = modules['google.api_core.exceptions']
    exceptions.NotFound, exceptions.DeadlineExceeded = NotFound, DeadlineExceeded
    exceptions.BadRequest = BadRequest
    exceptions.PreconditionFailed = PreconditionFailed
    bq, gcs, pubsub = Mock(), Mock(), SimpleNamespace(publisher=Mock(), subscriber=Mock())
    sdk = modules['google.cloud.bigquery']
    sdk.Client = Mock(return_value=bq)
    for name in ('Dataset', 'Table', 'QueryJobConfig', 'LoadJobConfig', 'AccessEntry', 'ScalarQueryParameter', 'ArrayQueryParameter'):
        setattr(sdk, name, Value)
    sdk.SchemaField = SchemaField
    modules['google.cloud.storage'].Client = Mock(return_value=gcs)
    modules['google.cloud.storage'].Bucket = lambda client, name: client.bucket(name)
    modules['google.cloud.pubsub_v1'].PublisherClient = Mock(return_value=pubsub.publisher)
    modules['google.cloud.pubsub_v1'].SubscriberClient = Mock(return_value=pubsub.subscriber)
    http = Mock()
    modules['google.auth.transport.requests'].AuthorizedSession = Mock(return_value=http)
    modules['google.oauth2.credentials'].Credentials = Mock(side_effect=lambda token: SimpleNamespace(token=token))
    return SimpleNamespace(bq=bq, gcs=gcs, publisher=pubsub.publisher, subscriber=pubsub.subscriber,
                           http=http, sdk=sdk, modules=modules, NotFound=NotFound, DeadlineExceeded=DeadlineExceeded,
                           BadRequest=BadRequest, PreconditionFailed=PreconditionFailed)


@pytest.fixture
def object_store(cloud_boundary):
    """Versioned bytes at a mocked storage boundary, including generation checks."""
    buckets = {}

    class Blob:
        def __init__(self, bucket, name, generation=None):
            self.bucket, self.name, self.pinned = bucket, name, generation
            self.generation, self.metadata = generation, {}

        def upload_from_string(self, data, if_generation_match=None, **kwargs):
            versions = self.bucket.objects.setdefault(self.name, {})
            current = self.bucket.live.get(self.name, 0)
            assert if_generation_match is None or int(if_generation_match) == current
            self.generation = max(versions, default=0) + 1
            versions[self.generation] = data.encode() if isinstance(data, str) else data
            self.bucket.live[self.name] = self.generation

        def download_as_bytes(self, if_generation_match=None, **kwargs):
            generation = self.pinned or self.bucket.live[self.name]
            assert if_generation_match is None or int(if_generation_match) == generation
            return self.bucket.objects[self.name][generation]

        def exists(self, **kwargs):
            return self.pinned in self.bucket.objects.get(self.name, {}) if self.pinned else self.name in self.bucket.live

        def reload(self, **kwargs):
            if not self.exists():
                raise cloud_boundary.NotFound(self.name)
            self.generation = self.pinned or self.bucket.live[self.name]
            self.size = len(self.download_as_bytes())

        def delete(self, if_generation_match=None, **kwargs):
            current = self.pinned or self.bucket.live[self.name]
            assert if_generation_match is None or int(if_generation_match) == current
            if self.pinned or not self.bucket.versioning_enabled:
                self.bucket.objects[self.name].pop(current)
            if self.bucket.live.get(self.name) == current:
                self.bucket.live.pop(self.name)

    class Bucket:
        def __init__(self, name):
            self.name, self.objects, self.live = name, {}, {}
            self.labels, self.versioning_enabled, self.deleted = {}, False, False
            self.lifecycle_rules = []
            self.policy = SimpleNamespace(bindings=[], version=1)

        def blob(self, name, generation=None):
            return Blob(self, name, int(generation) if generation is not None else None)

        def list_blobs(self, prefix='', versions=False, **kwargs):
            return [self.blob(name, generation) for name, values in self.objects.items() if name.startswith(prefix)
                    for generation in (values if versions else [self.live[name]] if name in self.live else [])]

        def get_iam_policy(self, **kwargs):
            return self.policy

        def set_iam_policy(self, policy, **kwargs):
            self.policy = policy

        def exists(self, **kwargs):
            return not self.deleted

        def reload(self, **kwargs):
            pass

        def delete(self, **kwargs):
            assert not self.list_blobs(versions=True)
            self.deleted = True

    def bucket(name):
        return buckets.setdefault(name, Bucket(name))

    cloud_boundary.gcs.bucket.side_effect = bucket
    cloud_boundary.gcs.list_blobs.side_effect = lambda name, **kwargs: bucket(name).list_blobs(**kwargs)
    return SimpleNamespace(bucket=bucket, buckets=buckets)
