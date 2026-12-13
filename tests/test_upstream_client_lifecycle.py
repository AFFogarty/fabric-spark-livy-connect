"""Pinned-client shutdown regression; no global monkeypatch or network requests."""

import json
import subprocess
import sys
import textwrap


def test_pinned_release_pool_allows_reentrant_finalization_during_shutdown() -> None:
    code = textwrap.dedent("""
        import json
        import threading
        from unittest.mock import Mock
        from pyspark.sql.connect.client.reattach import (
            ExecutePlanResponseReattachableIterator as Iterator,
        )
        from pyspark.sql.connect.proto import base_pb2 as pb

        class IsolatedIterator(Iterator):
            _lock = threading.RLock()
            _release_thread_pool_instance = None

        stub = Mock()
        stub.ExecutePlan.return_value = []
        iterator = IsolatedIterator(
            pb.ExecutePlanRequest(session_id="local", operation_id="operation"),
            stub, lambda: [], [],
        )
        pool = iterator._release_thread_pool
        pool.submit(lambda: None).result(timeout=5)
        worker = next(iter(pool._threads))
        original_join = worker.join
        errors = []
        states = []

        def join_with_finalization(timeout=None):
            states.append([
                pool._shutdown,
                IsolatedIterator._release_thread_pool_instance is pool,
            ])
            try:
                iterator.close()
            except RuntimeError as error:
                errors.append(str(error))
            finally:
                original_join(timeout)

        worker.join = join_with_finalization
        try:
            IsolatedIterator.shutdown()
        finally:
            worker.join = original_join
            iterator._result_complete = True
            pool.shutdown()
        assert not worker.is_alive()
        assert IsolatedIterator._release_thread_pool_instance is None
        print(json.dumps({"states": states, "errors": errors}))
    """)
    completed = subprocess.run(
        [sys.executable, "-c", code], capture_output=True, text=True, timeout=30, check=False,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    result = json.loads(completed.stdout)
    assert len(result["states"]) == 1
    assert result["errors"] == []
