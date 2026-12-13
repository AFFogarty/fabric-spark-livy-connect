"""Read-only HC checks with two clients and generated data; consumes Fabric capacity."""

import os
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from pathlib import Path
from threading import Barrier
from uuid import uuid4

from dotenv import load_dotenv
from pyspark.sql.connect.session import SparkSession

from fabric.spark.livy.connect import FabricSparkSession


def collect_ids(spark: SparkSession, start: int, ready: Barrier) -> list[int]:
    ready.wait(timeout=30)
    values = [row.id for row in spark.range(start, start + 10).orderBy("id").collect()]
    if values != list(range(start, start + 10)):
        raise RuntimeError(f"HC result validation failed for range starting at {start}.")
    return values


def main() -> None:
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    workspace = os.environ["FABRIC_WORKSPACE_ID"]
    lakehouse = os.environ["FABRIC_LAKEHOUSE_ID"]
    environment = os.getenv("FABRIC_ENVIRONMENT_ID") or None
    tag = f"fabric-connect-hc-example-{uuid4().hex}"

    def session() -> FabricSparkSession:
        return FabricSparkSession(
            workspace_id=workspace,
            lakehouse_id=lakehouse,
            environment_id=environment,
            authentication="azure-cli",
            high_concurrency=True,
            session_tag=tag,
            livy_session_reuse=False,
        )

    print("Opening two HC clients with one packing tag:", tag)
    with ExitStack() as resources:
        first = resources.enter_context(session())
        if first.range(1).count() != 1:
            raise RuntimeError("HC client A warm-up returned an unexpected result.")
        # Warm A before acquiring B to avoid the documented cold-acquisition race.
        second = resources.enter_context(session())
        if second.range(1).count() != 1:
            raise RuntimeError("HC client B warm-up returned an unexpected result.")
        print("Both HC clients are ready.")

        ready = Barrier(2)
        with ThreadPoolExecutor(max_workers=2) as pool:
            a = pool.submit(collect_ids, first, 0, ready)
            b = pool.submit(collect_ids, second, 100, ready)
            print("Client A:", a.result())
            print("Client B:", b.result())
        print("Concurrent client calls returned their expected, distinct results.")

        first.stop()
        if second.range(10).count() != 10:
            raise RuntimeError("HC client B validation failed after closing client A.")
        print("Client A closed; client B remains usable.")

    print("HC checks passed; both clients closed.")
    print("Packing and server-side overlap are not guaranteed by this small example.")
    print("Use HC lifecycle logs or Fabric monitoring to inspect compute sharing.")


if __name__ == "__main__":
    main()
