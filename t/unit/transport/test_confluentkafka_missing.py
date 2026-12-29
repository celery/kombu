from __future__ import annotations

import subprocess
import sys

CODE = """
import sys
sys.modules['confluent_kafka'] = None  # make the import fail
from kombu import Connection
Connection('confluentkafka://localhost').connect()
"""


def test_missing_library_raises_import_error():
    result = subprocess.run(
        [sys.executable, '-c', CODE], capture_output=True, text=True,
    )
    assert 'The confluent-kafka library is not installed' in result.stderr
