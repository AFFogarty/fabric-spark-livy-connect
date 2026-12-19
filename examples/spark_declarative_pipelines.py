"""Run generated SQL/Python SDP definitions with explicit approval and scoped cleanup.

Requires --allow-writes, a schema-enabled lakehouse on a compatible Fabric runtime,
Azure CLI authentication and Fabric IDs in the repository-root .env. Import and
--help do not create a session. --dry-run still consumes remote Fabric capacity.
"""

import argparse
import os
from contextlib import ExitStack
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from dotenv import load_dotenv

from fabric.spark.livy.connect import FabricSparkSession
from fabric.spark.livy.connect.auth import create_credential
from fabric.spark.livy.connect.config import FabricConfig
from fabric.spark.livy.connect.livy import LivyClient
from fabric.spark.livy.connect.pipeline_cli import run_pipeline
from fabric.spark.livy.connect.writes import CompiledWrite

PROJECT = Path(__file__).resolve().parent / "sdp_pipeline"
EXPECTED = [(1, "coffee", 2), (2, "tea", 3)]


def prepare_project(destination: Path, prefix: str) -> Path:
    for relative in (
        Path("spark-pipeline.yml"),
        Path("transformations") / "generated.sql",
        Path("transformations") / "totals.py",
    ):
        target = destination / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        text = (PROJECT / relative).read_text(encoding="utf-8")
        target.write_text(text.replace("sdp_example_", prefix + "_"), encoding="utf-8")
    return destination / "spark-pipeline.yml"


def preflight(backend: LivyClient, tables: tuple[str, ...], folder: str) -> None:
    backend.execute_write(CompiledWrite((
        "from notebookutils import fs as _sdp_fs",
        f"for _sdp_table in {tables!r}:",
        "    if spark.catalog.tableExists('dbo.' + _sdp_table):",
        "        raise RuntimeError('Refusing to modify an existing SDP example table')",
        f"if _sdp_fs.exists({folder!r}):",
        "    raise RuntimeError('Refusing to modify an existing SDP storage folder')",
    )))


def cleanup_generated(backend: LivyClient, tables: tuple[str, ...], folder: str) -> None:
    backend.execute_write(CompiledWrite((
        "from notebookutils import fs as _sdp_fs",
        f"for _sdp_table in {tuple(reversed(tables))!r}:",
        "    spark.sql('DROP TABLE IF EXISTS `dbo`.`' + _sdp_table + '`').collect()",
        "    if spark.catalog.tableExists('dbo.' + _sdp_table):",
        "        raise RuntimeError('SDP example table cleanup was not confirmed')",
        f"if _sdp_fs.exists({folder!r}):",
        f"    _sdp_fs.rm({folder!r}, True)",
        f"if _sdp_fs.exists({folder!r}):",
        "    raise RuntimeError('SDP example storage cleanup was not confirmed')",
    )))


def verify_outputs(spark: FabricSparkSession, tables: tuple[str, ...]) -> None:
    for table in tables[:2]:
        actual = sorted(tuple(row) for row in spark.table("dbo." + table).collect())
        if actual != EXPECTED:
            raise AssertionError(f"SDP generated output mismatch: {actual!r}")
    total = spark.table("dbo." + tables[2]).first()
    if total is None or tuple(total) != (2, 5):
        raise AssertionError(f"SDP Python aggregate mismatch: {total!r}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--allow-writes", action="store_true",
        help="Authorize billable SDP execution, generated tables, storage and cleanup.",
    )
    parser.add_argument("--dry-run", action="store_true", help="Validate remotely without updates.")
    parser.add_argument("--livy-client", choices=("sdk", "custom"), default="sdk")
    args = parser.parse_args()
    if not args.allow_writes:
        parser.error("Pass --allow-writes to authorize this generated-data SDP example.")
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    config = FabricConfig(
        workspace_id=os.environ["FABRIC_WORKSPACE_ID"],
        lakehouse_id=os.environ["FABRIC_LAKEHOUSE_ID"],
        environment_id=os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        livy_client=args.livy_client, livy_session_reuse=False,
    )
    prefix = "fabric_sdp_" + uuid4().hex
    tables = tuple(prefix + "_" + suffix for suffix in ("seed", "copy", "totals"))
    folder = f"Files/{prefix}_storage"
    print(f"Generated resources: dbo tables={tables!r}; storage={folder!r}")
    with TemporaryDirectory(prefix="fabric-sdp-example-") as directory, ExitStack() as stack:
        spec = prepare_project(Path(directory), prefix)
        credential = create_credential("azure-cli", None, None)
        stack.callback(credential.close)
        backend = LivyClient(config, credential, scopes=credential.scopes)
        stack.callback(backend.close)
        preflight(backend, tables, folder)
        spark = FabricSparkSession(
            workspace_id=config.workspace_id, lakehouse_id=config.lakehouse_id,
            environment_id=config.environment_id, authentication="azure-cli",
            livy_client=config.livy_client, livy_session_reuse=False,
            high_concurrency=False, allow_pipelines=True, default_schema="dbo",
        )
        try:
            run_pipeline(spark, spec, dry=args.dry_run)
            if not args.dry_run:
                verify_outputs(spark, tables)
        finally:
            # Never delete a running pipeline's checkpoints after an unconfirmed close.
            spark.stop()
            cleanup_generated(backend, tables, folder)
    print("SDP example completed; generated resources and owned sessions cleaned up.")


if __name__ == "__main__":
    main()
