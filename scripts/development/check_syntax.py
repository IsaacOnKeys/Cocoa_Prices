"""Compile repository Python without importing application modules."""

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
SOURCE_ROOTS = ("functions", "pipelines", "airflow/dags", "scripts", "tests")
SKIP_DIRECTORIES = {"__pycache__", ".venv", "venv", ".build", ".pytest_cache"}


def main():
    sources = []
    for relative_root in SOURCE_ROOTS:
        for directory, children, filenames in os.walk(ROOT / relative_root):
            children[:] = sorted(name for name in children if name not in SKIP_DIRECTORIES)
            sources.extend(Path(directory) / name for name in filenames if name.endswith(".py"))
    for path in sorted(sources):
        compile(path.read_bytes(), str(path.relative_to(ROOT)), "exec")
    print(f"Python syntax: {len(sources)} files passed (no application imports)")


if __name__ == "__main__":
    main()
