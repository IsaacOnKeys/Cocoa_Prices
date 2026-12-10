"""Run real DirectRunner fixture assertions with network access forbidden."""

from pathlib import Path
import runpy
import socket
import sys
from unittest.mock import patch


def deny_connection(*args, **kwargs):
    raise AssertionError('Network access is forbidden in the local Beam fixture suite')


if __name__ == '__main__':
    validator = Path(__file__).resolve().parents[2] / 'scripts/diagnostics/validate_backfill_runtime.py'
    sys.argv[0] = str(validator)
    with patch.object(socket, 'create_connection', deny_connection), \
            patch.object(socket.socket, 'connect', deny_connection), \
            patch.object(socket.socket, 'connect_ex', deny_connection):
        runpy.run_path(str(validator), run_name='__main__')
