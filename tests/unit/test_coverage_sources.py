"""Only exact, unambiguous packaged copies can receive canonical source coverage."""

import runpy
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
M = runpy.run_path(str(ROOT / 'scripts/development/coverage_sources.py'))


def sources(tmp_path):
    root = tmp_path / 'sources'
    source = root / 'oil/main.py'
    source.parent.mkdir(parents=True)
    source.write_bytes(b'value = 1\n')
    copy = tmp_path / 'package/main.py'
    copy.parent.mkdir()
    copy.write_bytes(source.read_bytes())
    return root, source, copy


def test_exact_packaged_copy_maps_without_changing_the_executed_file(tmp_path):
    root, source, copy = sources(tmp_path)
    tracker = M['SourceAttribution'](root)
    before = copy.read_bytes()
    assert tracker.file_tracer(str(copy)).source_filename() == str(source.resolve())
    assert copy.read_bytes() == before
    assert tracker.file_tracer(str(source)) is None  # Standard Python tracing already applies.


@pytest.mark.parametrize('case', ['changed', 'renamed', 'missing', 'ambiguous'])
def test_unverified_or_ambiguous_copy_cannot_receive_source_credit(tmp_path, case):
    root, source, copy = sources(tmp_path)
    if case == 'changed':
        copy.write_bytes(b'value = 2\n')
    elif case == 'renamed':
        renamed = copy.with_name('other.py')
        copy.rename(renamed)
        copy = renamed
    elif case == 'missing':
        copy.unlink()
    else:
        duplicate = root / 'cocoa/main.py'
        duplicate.parent.mkdir()
        duplicate.write_bytes(source.read_bytes())
    assert M['SourceAttribution'](root).file_tracer(str(copy)) is None
