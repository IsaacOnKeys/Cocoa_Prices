# Credential-free CI

[The CI workflow](../../.github/workflows/ci.yml) runs on pushes, pull requests,
and manual workflow dispatch. Its Linux matrix uses Python 3.11 only.
Only requirements-dev.txt is installed; production environments remain separate.

Each job performs:

1. Ruff using the repository's existing E4/E7/E9/F rule scope.
2. In-memory Python compilation without importing application modules.
3. Preparation of all five complete function roots and deterministic ZIPs,
   creating the ignored .build/ directory needed by the configured test path.
4. Unit/contract and migration tests.
5. git diff --check.

Checkout and Python setup are pinned to reviewed commit SHAs. Permissions are
limited to contents: read, and checkout does not persist credentials.
The workflow has no GCP authentication, secret inputs, deployment steps, image
publication, or production pipeline execution.

## Test boundaries

- Tests block socket connections.
- Packaged producers also run through the real pinned Functions Framework HTTP
  and Gen2 Pub/Sub event adapters using Flask's in-process test client. External
  IO stays stubbed; failures must return HTTP 500 without a completion receipt
  or credential canary in any captured output. See
  [producer failure signals](producer-failure-signals.md).
- The oil handler is executed with fake HTTP, Secret Manager and Pub/Sub
  boundaries and a canary key; successful requests retain their real argument
  contract without logging the key.
- Consumer tests run real fastavro encoding/decoding through the supported
  Cloud Run handler, with external storage/warehouse IO stubbed. Tests for the
  retired Beam streaming implementation and its shell helpers were removed
  with that implementation.
- Native Functions Framework, Airflow and Beam checks run separately through
  the [runtime component workflow](integration-testing.md).

These checks establish local contracts, syntax and packaging. They do not
establish deployed-source equality, cloud permissions, forecast accuracy, or
end-to-end production execution.

## Running the same checks locally

~~~bash
python -m pip install -r requirements-dev.txt
python -m ruff check .
python scripts/development/check_syntax.py
python scripts/deploy/package_functions.py all
python -m pytest -q --basetemp=.build/pytest
git diff --check
~~~

The retired shell installers/helpers were removed, so these checks no longer
require Bash. The [October 27 release validation](release-validation-2026-10-27.md)
retains historical CI and production evidence; current checks are defined by
the linked workflow, not its earlier test counts or Python matrix.
