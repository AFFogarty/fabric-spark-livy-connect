"""``spark-pipelines`` for Microsoft Fabric, and ``run_pipeline`` for an existing session.

Full Apache Spark distributions ship a ``bin/spark-pipelines`` launcher that connects
to a Spark Connect server; pyspark-client ships neither the launcher nor a server, and
Fabric exposes no Spark Connect endpoint. This module provides the same command,
subcommands and flags (``init``, ``run``, ``dry-run``; ``--spec``, ``--full-refresh``,
``--full-refresh-all``, ``--refresh``; ``spark-pipeline.yml``/``.yaml`` discovery in the
current directory and its parents) and runs the project through a FabricSparkSession.

Session ownership follows OSS: the command creates its own session and stops it when
the run ends, while ``run_pipeline(spark, spec)`` borrows the caller's session and never
stops it. Pipeline ``configuration`` entries become graph SQL settings validated against
the session-settings allowlist; they are not applied to the session itself.

Fabric target options come from flags or the environment (``FABRIC_WORKSPACE_ID``,
``FABRIC_LAKEHOUSE_ID``, ``FABRIC_ENVIRONMENT_ID``), including a ``.env`` file found in
the current directory or a parent. Only secret-free authentication (``azure-cli`` or
``interactive``) is available here; other credential flows use the Python API.
"""

from __future__ import annotations

import argparse
import os
import re
import shutil
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from fabric.spark.livy.connect.errors import FabricSparkError, UnsupportedOperationError

_PROJECT = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")


def _names(values: Sequence[str] | None, label: str) -> list[str]:
    names = list(values or [])
    if any(not isinstance(name, str) or not name.strip() for name in names):
        raise UnsupportedOperationError(f"{label} must contain dataset names.")
    return [name.strip() for name in names]


def _interrupt(spark: Any) -> None:
    """Stop the run on the driver and wait until the bridge confirms it (bounded)."""
    try:
        spark.interruptAll()
    except Exception as error:
        raise FabricSparkError(
            "The pipeline was interrupted, but its driver stop was not confirmed. "
            "Close the owning session and inspect Fabric before removing checkpoints "
            "or retrying the pipeline."
        ) from error


def run_pipeline(
    spark: Any, spec_path: str | Path | None = None, *, dry: bool = False,
    full_refresh: Sequence[str] | None = None, full_refresh_all: bool = False,
    refresh: Sequence[str] | None = None,
) -> None:
    """Register the project's SQL and Python definitions and run (or dry-run) it once.

    Events print as the OSS CLI prints them. A failed run raises the bridge's error
    after its events. Ctrl-C (KeyboardInterrupt) stops the run on the Fabric driver,
    waits for the stop, then re-raises; the borrowed session stays open and usable.
    """
    from pyspark.pipelines.cli import find_pipeline_spec, load_pipeline_spec, register_definitions
    from pyspark.pipelines.spark_connect_graph_element_registry import (
        SparkConnectGraphElementRegistry,
    )
    from pyspark.pipelines.spark_connect_pipeline import (
        create_dataflow_graph,
        handle_pipeline_events,
        start_run,
    )

    from fabric.spark.livy.connect.session import FabricSparkSession

    if not isinstance(spark, FabricSparkSession):
        raise UnsupportedOperationError("run_pipeline requires a FabricSparkSession.")
    session: Any = spark
    if not spark._fabric_config.allow_pipelines:
        raise UnsupportedOperationError(
            "run_pipeline requires FabricSparkSession(..., allow_pipelines=True)."
        )
    if type(dry) is not bool or type(full_refresh_all) is not bool:
        raise UnsupportedOperationError("dry and full_refresh_all must be boolean.")
    full = _names(full_refresh, "full_refresh")
    selected = _names(refresh, "refresh")
    if full_refresh_all and (full or selected):
        raise UnsupportedOperationError(
            "full_refresh_all cannot be combined with full_refresh or refresh."
        )
    path = Path(spec_path) if spec_path is not None else find_pipeline_spec(Path.cwd())
    if not path.is_file():
        raise UnsupportedOperationError("The pipeline spec file does not exist.")
    spec = load_pipeline_spec(path)
    graph_id = create_dataflow_graph(
        session, default_catalog=spec.catalog, default_database=spec.database,
        sql_conf=spec.configuration,
    )
    registry = SparkConnectGraphElementRegistry(session, graph_id)
    register_definitions(path, registry, spec, session, graph_id)
    events = start_run(
        session, graph_id, full_refresh=full, full_refresh_all=full_refresh_all,
        refresh=selected, dry=dry, storage=spec.storage,
    )
    try:
        handle_pipeline_events(events)
    except KeyboardInterrupt:
        _interrupt(session)
        raise


def _table_list(value: str) -> list[str]:
    return [name.strip() for name in value.split(",") if name.strip()]


def _init(name: str) -> None:
    """OSS ``init``, with a lakehouse-relative storage root instead of a local folder."""
    from pyspark.pipelines.init_cli import init

    if not _PROJECT.fullmatch(name) or name in {".", ".."}:
        raise UnsupportedOperationError(
            "The project name must be a folder name of letters, digits, '.', '_' or '-'."
        )
    init(name)
    project = Path.cwd() / name
    spec = project / "spark-pipeline.yml"
    text = spec.read_text(encoding="utf-8")
    lines = [
        f"storage: Files/spark-pipelines/{name}" if line.startswith("storage:") else line
        for line in text.splitlines()
    ]
    spec.write_text("\n".join(lines) + "\n", encoding="utf-8")
    storage = project / "pipeline-storage"
    if storage.is_dir() and not any(storage.iterdir()):
        shutil.rmtree(storage)
    print(
        f"Storage is Files/spark-pipelines/{name} in the target lakehouse. Set "
        "FABRIC_WORKSPACE_ID and FABRIC_LAKEHOUSE_ID (or pass --workspace-id/--lakehouse-id)."
    )


def _target(parser: argparse.ArgumentParser) -> None:
    group = parser.add_argument_group("Fabric target (flags, environment or .env)")
    group.add_argument("--workspace-id", help="Fabric workspace ID (FABRIC_WORKSPACE_ID).")
    group.add_argument("--lakehouse-id", help="Lakehouse ID (FABRIC_LAKEHOUSE_ID).")
    group.add_argument("--environment-id", help="Optional environment (FABRIC_ENVIRONMENT_ID).")
    group.add_argument(
        "--authentication", default="azure-cli", choices=("azure-cli", "interactive"),
        help="Secret-free credential flows only; other flows use the Python API.",
    )
    group.add_argument("--tenant-id", help="Optional Microsoft Entra tenant ID.")
    group.add_argument(
        "--pipeline-error-detail", default="sanitized", choices=("sanitized", "full"),
        help="'full' relays Spark's full error messages, which can include data and paths.",
    )
    group.add_argument(
        "--allow-python-udfs", action="store_true",
        help="Allow trusted Python UDFs in Python-defined flows.",
    )


def _session(args: argparse.Namespace) -> Any:
    from dotenv import find_dotenv, load_dotenv

    from fabric.spark.livy.connect.session import FabricSparkSession

    dotenv = find_dotenv(usecwd=True)
    if dotenv:
        load_dotenv(dotenv, override=False)
    workspace = args.workspace_id or os.getenv("FABRIC_WORKSPACE_ID")
    lakehouse = args.lakehouse_id or os.getenv("FABRIC_LAKEHOUSE_ID")
    if not workspace or not lakehouse:
        raise UnsupportedOperationError(
            "Set the Fabric target with --workspace-id/--lakehouse-id or "
            "FABRIC_WORKSPACE_ID/FABRIC_LAKEHOUSE_ID (environment or .env)."
        )
    return FabricSparkSession(
        workspace_id=workspace, lakehouse_id=lakehouse,
        environment_id=args.environment_id or os.getenv("FABRIC_ENVIRONMENT_ID") or None,
        authentication=args.authentication, tenant_id=args.tenant_id,
        allow_pipelines=True, pipeline_error_detail=args.pipeline_error_detail,
        allow_python_udfs=args.allow_python_udfs,
    )


def main(argv: Sequence[str] | None = None) -> int:
    """The ``spark-pipelines`` entry point; returns the process exit status."""
    parser = argparse.ArgumentParser(
        prog="spark-pipelines",
        description="Spark Declarative Pipelines on Microsoft Fabric (fabric-spark-livy-connect).",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser(
        "run", help="Run a pipeline. Without refresh options, a default incremental update runs.",
    )
    run.add_argument("--spec", help="Path to the pipeline spec.")
    run.add_argument(
        "--full-refresh", type=_table_list, action="extend", default=[],
        help="List of datasets to reset and recompute (comma-separated).",
    )
    run.add_argument(
        "--full-refresh-all", action="store_true", help="Perform a full graph reset and recompute.",
    )
    run.add_argument(
        "--refresh", type=_table_list, action="extend", default=[],
        help="List of datasets to update (comma-separated).",
    )
    dry = commands.add_parser(
        "dry-run", help="Launch a run that just validates the graph and checks for errors.",
    )
    dry.add_argument("--spec", help="Path to the pipeline spec.")
    init = commands.add_parser(
        "init", help="Generate a sample pipeline project, with a spec file and examples.",
    )
    init.add_argument(
        "--name", required=True,
        help="Name of the project. A directory with this name will be created.",
    )
    _target(run)
    _target(dry)
    args = parser.parse_args(argv)
    from pyspark.errors import PySparkException

    try:
        if args.command == "init":
            _init(args.name)
            return 0
        if args.command == "run" and args.full_refresh_all and (args.full_refresh or args.refresh):
            option = "--full-refresh" if args.full_refresh else "--refresh"
            raise UnsupportedOperationError(
                f"--full-refresh-all cannot be combined with {option}."
            )
        if args.spec is not None:
            spec = Path(args.spec)
            if not spec.is_file():
                raise UnsupportedOperationError(f"The pipeline spec {args.spec} does not exist.")
        else:
            from pyspark.pipelines.cli import find_pipeline_spec

            spec = find_pipeline_spec(Path.cwd())
        with _session(args) as spark:
            run_pipeline(
                spark, spec, dry=args.command == "dry-run",
                full_refresh=getattr(args, "full_refresh", []),
                full_refresh_all=getattr(args, "full_refresh_all", False),
                refresh=getattr(args, "refresh", []),
            )
        return 0
    except KeyboardInterrupt:
        print("spark-pipelines: interrupted; owned-session cleanup was requested.", file=sys.stderr)
        return 130
    except (FabricSparkError, PySparkException, FileExistsError) as error:
        print(f"spark-pipelines: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
