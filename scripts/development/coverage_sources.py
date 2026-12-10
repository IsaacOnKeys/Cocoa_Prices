"""Attribute executed, byte-identical function packages to their repository source."""

import hashlib
from pathlib import Path

from coverage import CoveragePlugin, FileTracer

ROOT = Path(__file__).resolve().parents[2]


class PackagedPython(FileTracer):
    def __init__(self, source):
        self.source = source

    def source_filename(self):
        return self.source


class SourceAttribution(CoveragePlugin):
    def __init__(self, source_root=None):
        self.sources = {}
        for path in (source_root or ROOT / 'functions').rglob('*.py'):
            if '__pycache__' in path.parts:
                continue
            key = (path.name, hashlib.sha256(path.read_bytes()).digest())
            self.sources.setdefault(key, []).append(str(path.resolve()))
        self.names = {name for name, digest in self.sources}

    def file_tracer(self, filename):
        path = Path(filename)
        if path.name not in self.names or not path.is_file():
            return None
        key = (path.name, hashlib.sha256(path.read_bytes()).digest())
        matches = self.sources.get(key, [])
        if len(matches) != 1 or path.resolve() == Path(matches[0]):
            return None
        return PackagedPython(matches[0])

    def file_reporter(self, filename):
        return 'python'


def coverage_init(reg, options):
    reg.add_file_tracer(SourceAttribution())
