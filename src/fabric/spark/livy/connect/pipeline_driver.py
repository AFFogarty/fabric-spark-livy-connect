"""Driver-side runtime for opt-in Spark Declarative Pipelines (runs on the Fabric driver).

The connector ships this module's source, unchanged, inside the StartRun Livy statement;
the driver caches it once per Livy session under a source hash. Only the ``start``,
``poll`` and ``stop`` entry points are called, always with ``repr()`` literals that the
connector validated. Nothing here imports the connector package: the driver has only
the Fabric runtime (PySpark 4.1, py4j, the Spark 4.1 pipelines engine on the JVM).

Each run uses a private clone of the Livy session's SparkSession:

- Its SQL parser is the session chain with Fabric's parser extension layers removed
  (``com.microsoft.azure.fabric.*``, which claim ``CREATE ... STREAMING TABLE`` and
  materialized lake views); Delta and the other extensions are rebuilt above it. All
  pipeline SQL, Python-defined ``spark.sql`` relations and engine SQL use it.
- That chain is wrapped by a py4j ``ParserInterface`` proxy that encodes Fabric's
  schema-qualified names (``schema.name`` -> the lakehouse's encoded namespace), which
  the pipeline engine compares and passes to catalog APIs verbatim.
- While Fabric's ``asTableIdentifier`` re-encodes a catalog-qualified namespace (a
  cheap, cached probe detects it), the proxy rewrites the engine's own
  ``TRUNCATE TABLE `spark_catalog`.`ns`.`t``` to the equivalent two-part name, so a
  refresh truncates in place (same table, Delta history kept). Once Fabric is fixed
  the probe reports so and nothing is rewritten.

Graph registration reuses Spark Connect's ``PipelinesHandler`` with an in-process
``SessionHolder`` and ``SparkConnectPlanner`` (no gRPC server), and SQL files use
``SqlGraphRegistrationContext.processSqlQuery`` statement by statement.
"""

import base64
import re
import sys
import threading
import time
import uuid
from typing import Any

# Typed rejections; the connector maps each marker to a fixed client message.
ACTIVE = "Fabric pipeline run is active"
LIMIT = "Fabric pipeline run limit reached"
CATALOG = "Fabric pipeline catalog is unsupported"
PARSED = "Fabric pipeline statement parsed unexpectedly"
STORAGE = "Fabric pipeline storage is invalid"
PARSER = "Fabric pipeline parser chain is unavailable"
SCHEMAS = "Fabric pipeline lakehouse is not schema-enabled"
NAMESPACE = "Fabric pipeline namespace is invalid"
PYTHON = "Fabric pipeline Python runtime mismatch"
OVERLAP = "Fabric pipeline refresh selections overlap"
MARKERS = (ACTIVE, LIMIT, CATALOG, PARSED, STORAGE, PARSER, SCHEMAS, NAMESPACE, PYTHON, OVERLAP)

RUNS: dict[str, dict[str, Any]] = {}
STARTED = [0]
_TRUNCATE_BUG: dict[str, bool] = {}
_FABRIC_PARSERS = "com.microsoft.azure.fabric."
_ENCODED = re.compile(r"[A-Za-z0-9_]{1,512}")
_PART = r"`((?:[^`]|``)+)`"
_ENGINE_TRUNCATE = re.compile(rf"TRUNCATE TABLE `spark_catalog`\.{_PART}\.{_PART}")
_HELPER = "CatalogV2Implicits$MultipartIdentifierHelper"
_TERMINAL = ("COMPLETED", "FAILED", "CANCELED")
_FLOW_END = ("COMPLETED", "FAILED", "SKIPPED", "STOPPED", "EXCLUDED")


def _quote(name: str) -> str:
    return "`" + name.replace("`", "``") + "`"


def _field(target: Any, name: str) -> Any:
    kind = target.getClass()
    while kind is not None:
        try:
            found = kind.getDeclaredField(name)
            found.setAccessible(True)
            return found
        except Exception:
            kind = kind.getSuperclass()
    raise KeyError(name)


def _module(jvm: Any, name: str) -> Any:
    return jvm.java.lang.Class.forName(name).getField("MODULE$").get(None)


def _seq(jvm: Any, items: list[str]) -> Any:
    values = jvm.java.util.ArrayList()
    for item in items:
        values.add(item)
    return jvm.scala.jdk.javaapi.CollectionConverters.asScala(values).toList()


def _strings(jvm: Any, seq: Any) -> list[str]:
    return [str(item) for item in jvm.scala.jdk.javaapi.CollectionConverters.asJava(seq)]


def _cause(error: Any) -> Any:
    java = getattr(error, "java_exception", None)
    if java is None:
        return error
    for _ in range(4):
        try:
            if (
                str(java.getClass().getName()) != "java.lang.reflect.InvocationTargetException"
                or java.getCause() is None
            ):
                break
            java = java.getCause()
        except Exception:
            break
    return java


def _condition(throwable: Any) -> str | None:
    try:
        value = throwable.getCondition()
        return None if value is None else str(value)
    except Exception:
        return None


def _conditions(error: Any) -> tuple[str | None, str | None]:
    """The first and last Spark error conditions in a bounded cause chain."""
    current: Any = error
    found: list[str] = []
    for _ in range(8):
        if current is None:
            break
        value = _condition(current)
        if value and value not in found:
            found.append(value)
        try:
            current = current.getCause()
        except Exception:
            break
    if not found:
        return None, None
    return found[0], (found[-1] if len(found) > 1 else None)


def _name(error: Any) -> str:
    try:
        return str(error.getClass().getSimpleName())[:128]
    except Exception:
        return type(error).__name__[:128]


def _text(error: Any, limit: int) -> str:
    try:
        value = error.getMessage()
        text = "" if value is None else str(value)
    except Exception:
        text = str(error)
    return text.encode("utf-8")[:limit].decode("utf-8", "ignore")


def _size(value: Any) -> int:
    """Bytes ``value`` takes in the result envelope (compact JSON, ASCII-escaped)."""
    import json

    return len(json.dumps(value, separators=(",", ":")))


def _fit(text: str, limit: int) -> str:
    """The longest prefix of ``text`` whose JSON string encoding takes at most ``limit``."""
    if _size(text) <= limit:
        return text
    low, high = 0, len(text)
    while low < high:
        middle = (low + high + 1) // 2
        if _size(text[:middle]) <= limit:
            low = middle
        else:
            high = middle - 1
    return text[:low]


def fabric_free_parser(jvm: Any, session: Any, gateway: Any) -> tuple[Any, list[str]]:
    """Rebuild ``session``'s parser chain without Fabric's extension layers.

    Layers above the lowest Fabric layer are re-created over its delegate with their
    public ``(ParserInterface | SparkSession)`` constructors; layers below are reused.
    """
    interface = jvm.java.lang.Class.forName("org.apache.spark.sql.catalyst.parser.ParserInterface")
    sessions = jvm.java.lang.Class.forName("org.apache.spark.sql.SparkSession")
    chain: list[Any] = []
    current = session.sessionState().sqlParser()
    while current is not None and len(chain) < 32:
        chain.append(current)
        try:
            current = _field(current, "delegate").get(current)
        except KeyError:
            current = None
    names = [str(layer.getClass().getName()) for layer in chain]
    fabric = [index for index, name in enumerate(names) if name.startswith(_FABRIC_PARSERS)]
    if not fabric:
        return chain[0], [name.rsplit(".", 1)[-1] for name in names]
    lowest = fabric[-1]
    try:
        parser = _field(chain[lowest], "delegate").get(chain[lowest])
    except KeyError:
        raise ValueError(PARSER) from None
    if parser is None:
        raise ValueError(PARSER)
    kept = [names[index] for index in range(lowest + 1, len(chain))]
    for index in range(lowest - 1, -1, -1):
        if names[index].startswith(_FABRIC_PARSERS):
            continue
        for constructor in chain[index].getClass().getConstructors():
            types = list(constructor.getParameterTypes())
            if types and all(
                interface.isAssignableFrom(kind) or kind.isAssignableFrom(session.getClass())
                or sessions.isAssignableFrom(kind)
                for kind in types
            ) and sum(1 for kind in types if interface.isAssignableFrom(kind)) == 1:
                arguments = gateway.new_array(jvm.java.lang.Object, len(types))
                for position, kind in enumerate(types):
                    arguments[position] = parser if interface.isAssignableFrom(kind) else session
                parser = constructor.newInstance(arguments)
                kept.insert(0, names[index])
                break
        else:
            raise ValueError(PARSER)
    return parser, [name.rsplit(".", 1)[-1] for name in kept]


def truncate_rewrite_needed(jvm: Any, encoded: str) -> bool:
    """Whether ``asTableIdentifier`` re-encodes ``spark_catalog.<encoded>.t`` (cached)."""
    if encoded in _TRUNCATE_BUG:
        return _TRUNCATE_BUG[encoded]
    try:
        helper = getattr(jvm.org.apache.spark.sql.connector.catalog, _HELPER)
        database = helper(_seq(jvm, ["spark_catalog", encoded, "t"])).asTableIdentifier().database()
        needed = not (database.isDefined() and str(database.get()) == encoded)
    except Exception:
        needed = False
    _TRUNCATE_BUG[encoded] = needed
    return needed


class Names:
    """Encode Fabric logical namespaces the way Fabric's analyzer resolves them."""

    def __init__(self, jvm: Any) -> None:
        self.jvm = jvm
        self.cache: dict[tuple[str, ...], str] = {}
        self.display: dict[str, str] = {}

    def namespace(self, parts: list[str]) -> str:
        key = tuple(parts)
        if key not in self.cache:
            helper = getattr(self.jvm.org.apache.spark.sql.connector.catalog, _HELPER)
            database = helper(_seq(self.jvm, [*parts, "x"])).asTableIdentifier().database()
            value = str(database.get()) if database.isDefined() else None
            if value is None or not _ENCODED.fullmatch(value):
                raise ValueError(NAMESPACE)
            self.cache[key] = value
            if value != ".".join(parts):
                self.display.setdefault(value, ".".join(parts))
        return self.cache[key]

    def identifier(self, parts: list[str]) -> list[str]:
        if len(parts) < 2:
            return parts
        catalog, space = [], parts[:-1]
        if len(space) >= 2 and space[0].lower() == "spark_catalog":
            catalog, space = [space[0]], space[1:]
        return [*catalog, self.namespace(space), parts[-1]]


class EncodingParser:
    """A py4j ParserInterface: Fabric-free parsing with encoded schema-qualified names."""

    def __init__(self, delegate: Any, names: Names, jvm: Any, truncate: bool) -> None:
        self._delegate = delegate
        self._names = names
        self._jvm = jvm
        self.truncate = truncate
        self.rewrites = 0

    def _text(self, text: str) -> str:
        if self.truncate:
            match = _ENGINE_TRUNCATE.fullmatch(text.strip())
            if match:
                self.rewrites += 1
                return f"TRUNCATE TABLE `{match.group(1)}`.`{match.group(2)}`"
        return text

    def parsePlan(self, text: str) -> Any:  # noqa: N802 - Java interface
        return self._delegate.parsePlan(self._text(text))

    def parsePlanWithParameters(self, text: str, context: Any) -> Any:  # noqa: N802
        return self._delegate.parsePlanWithParameters(self._text(text), context)

    def parseMultipartIdentifier(self, text: str) -> Any:  # noqa: N802
        parts = _strings(self._jvm, self._delegate.parseMultipartIdentifier(text))
        return _seq(self._jvm, self._names.identifier(parts))

    def __getattr__(self, name: str) -> Any:
        return getattr(self._delegate, name)

    class Java:
        implements = ["org.apache.spark.sql.catalyst.parser.ParserInterface"]


class Events:
    """The run's scala.Function1 event callback: bounded, display-named, sanitized."""

    def __init__(
        self, names: Names, default: str, display: str, limits: dict[str, int], full: bool,
    ) -> None:
        self.names = names
        self.default = default
        self.shown = display
        self.items: list[dict[str, Any]] = []
        self.dropped = 0
        self.state: str | None = None
        self.condition: str | None = None
        self.cause: str | None = None
        self.detail: str | None = None
        self.limit = limits["events"]
        self.message_bytes = limits["full_bytes"] if full else limits["message_bytes"]
        self.full = full
        self.lock = threading.Condition()
        self.done = threading.Event()

    def rename(self, message: str) -> str:
        mapping = dict(self.names.display)
        mapping[self.default] = self.shown
        for encoded, shown in mapping.items():
            quoted = "`" + shown + "`." if shown else ""
            plain = shown + "." if shown else ""
            message = message.replace("`spark_catalog`.`" + encoded + "`.", quoted)
            message = message.replace("spark_catalog." + encoded + ".", plain)
            message = message.replace("`" + encoded + "`.", quoted)
            message = message.replace(encoded + ".", plain)
            message = message.replace(encoded, shown or "<default>")
        return message

    def record(
        self, seconds: int, nanos: int, level: str, kind: str, state: str | None,
        message: str, error: Any,
    ) -> None:
        message = self.rename(message)
        message = message.encode("utf-8")[:self.message_bytes].decode("utf-8", "ignore")
        top, cause = _conditions(error)
        name = None if error is None else _name(error)
        terminal = kind == "RunProgress" and state in _TERMINAL
        flow_end = kind == "FlowProgress" and state in _FLOW_END
        item = {"seconds": seconds, "nanos": nanos, "level": level, "kind": kind,
                "state": state, "message": message, "error": name,
                "condition": top, "cause": cause}
        with self.lock:
            if self.state is not None:
                self.dropped += 1
                return
            if terminal or len(self.items) < (2 * self.limit if flow_end else self.limit):
                self.items.append(item)
            else:
                self.dropped += 1
            if terminal:
                self.state, self.condition, self.cause = state, top, cause
                if self.full and error is not None:
                    self.detail = self.rename(_text(error, self.message_bytes))
                self.done.set()
            self.lock.notify_all()

    def failed(self, error: Any) -> None:
        now = time.time()
        target = _cause(error)
        self.record(int(now), int((now % 1) * 1e9), "ERROR", "RunProgress", "FAILED",
                    "Pipeline execution failed.", target)

    def canceled(self, error: Any) -> None:
        """Spark 4.1's triggered execution emits no terminal event after ``stop()``."""
        now = time.time()
        self.record(int(now), int((now % 1) * 1e9), "WARN" if error is None else "ERROR",
                    "RunProgress", "CANCELED", "Run is CANCELED.", error)

    def apply(self, event: Any) -> None:
        try:
            stamp = event.timestamp()
            details = event.details()
            kind = str(details.getClass().getSimpleName())
            text = str(details.toString())
            state = None
            if text.startswith(kind + "(") and text.endswith(")"):
                state = text[len(kind) + 1:-1]
            error = event.error().get() if event.error().isDefined() else None
            message = str(event.messageWithError() if self.full else event.message())
            self.record(int(stamp.getTime()) // 1000, int(stamp.getNanos()),
                        str(event.level().toString()), kind, state, message, error)
        except Exception:
            with self.lock:
                self.dropped += 1
        return None

    class Java:
        implements = ["scala.Function1"]


class _Observer:
    def onNext(self, response: Any) -> None:  # noqa: N802
        return None

    def onError(self, error: Any) -> None:  # noqa: N802
        return None

    def onCompleted(self) -> None:  # noqa: N802
        return None

    class Java:
        implements = ["org.sparkproject.connect.grpc.stub.StreamObserver"]


class _Transform:
    def __init__(self, planner: Any) -> None:
        self.planner = planner

    def apply(self, relation: Any) -> Any:
        return self.planner.transformRelation(relation)

    class Java:
        implements = ["scala.Function1"]


def _python_runtime(required: Any) -> None:
    if required is None:
        return
    version, pickle = required
    from pyspark import cloudpickle

    if ".".join(map(str, sys.version_info[:2])) != version or cloudpickle.__version__ != pickle:
        raise ValueError(PYTHON)


def _sql_file(
    jvm: Any, gateway: Any, graph: Any, context: Any, parser: EncodingParser, names: Names,
    path: str, statements: Any, plans: dict[str, tuple[str, ...]],
) -> None:
    registration = graph.SqlGraphRegistrationContext(context)
    kinds = gateway.new_array(jvm.java.lang.Class, 2)
    forName = jvm.java.lang.Class.forName  # noqa: N806 - Java name
    kinds[0] = forName("org.apache.spark.sql.catalyst.plans.logical.LogicalPlan")
    kinds[1] = forName("org.apache.spark.sql.pipelines.graph.QueryOrigin")
    process = registration.getClass().getDeclaredMethod("processSqlQuery", kinds)
    process.setAccessible(True)
    language = getattr(jvm.org.apache.spark.sql.pipelines, "Language$Sql")()
    option = jvm.scala.Option
    for kind, template, line, offset in statements:
        text = "".join(
            part if isinstance(part, str) else _quote(names.namespace(list(part)))
            for part in template
        )
        plan = parser.parsePlan(text)
        if str(plan.getClass().getSimpleName()) not in plans[kind]:
            raise ValueError(PARSED)
        origin = graph.QueryOrigin(
            option.apply(language), option.apply(path), option.apply(text),
            option.apply(jvm.java.lang.Integer.valueOf(line)),
            option.apply(jvm.java.lang.Integer.valueOf(offset)), option.empty(), option.empty(),
        )
        arguments = gateway.new_array(jvm.java.lang.Object, 2)
        arguments[0] = plan
        arguments[1] = origin
        process.invoke(registration, arguments)


def _filter(jvm: Any, graph: Any, clone: Any, context: Any, names: Any, all_tables: bool) -> Any:
    if all_tables:
        return _module(jvm, "org.apache.spark.sql.pipelines.graph.AllTables$")
    if not names:
        return _module(jvm, "org.apache.spark.sql.pipelines.graph.NoTables$")
    option = jvm.scala.Option
    selected = jvm.java.util.HashSet()
    manager = graph.GraphIdentifierManager
    for name in names:
        identifier = manager.parseAndQualifyTableIdentifier(
            manager.parseTableIdentifier(name, clone),
            option.apply(context.defaultCatalog()), option.apply(context.defaultDatabase()),
        ).identifier()
        selected.add(identifier)
    return graph.SomeTables(jvm.scala.jdk.javaapi.CollectionConverters.asScala(selected).toSet())


def start(
    spark: Any, spec: dict[str, Any], plans: dict[str, tuple[str, ...]], limits: dict[str, int],
) -> dict[str, Any]:
    """Register the validated graph on a private session and start (or dry-run) it."""
    from pyspark.java_gateway import ensure_callback_server_started

    if any(not run["events"].done.is_set() for run in RUNS.values()):
        raise ValueError(ACTIVE)
    if STARTED[0] >= limits["runs"]:
        raise ValueError(LIMIT)
    started = time.monotonic()
    timings: dict[str, int] = {}
    jvm = spark._jvm
    gateway = spark.sparkContext._gateway
    ensure_callback_server_started(gateway)
    graph = jvm.org.apache.spark.sql.pipelines.graph
    clone = spark._jsparkSession.cloneSession()
    state = clone.sessionState()
    chain, parsers = fabric_free_parser(jvm, clone, gateway)
    names = Names(jvm)
    catalog = str(clone.catalog().currentCatalog())
    if spec["catalog"] is not None and spec["catalog"].lower() != catalog.lower():
        raise ValueError(CATALOG)
    if names.namespace(["dbo"]) == "dbo":
        # Without multipart namespaces nothing is encoded; this path is unverified on Fabric.
        raise ValueError(SCHEMAS)
    database = (
        str(clone.catalog().currentDatabase()) if spec["database"] is None
        else names.namespace([spec["database"]])
    )
    parser = EncodingParser(chain, names, jvm, truncate_rewrite_needed(jvm, database))
    _field(state, "sqlParser").set(state, parser)
    timings["session_ms"] = int((time.monotonic() - started) * 1000)
    sessions = jvm.org.apache.spark.sql.classic.SparkSession
    previous = sessions.getActiveSession()
    sessions.setActiveSession(clone)
    keep: list[Any] = []
    try:
        _python_runtime(spec["python"])
        holder = jvm.org.apache.spark.sql.connect.service.SessionHolder(
            "fabric-pipelines", str(uuid.uuid4()), clone,
        )
        planner = jvm.org.apache.spark.sql.connect.planner.SparkConnectPlanner(
            holder, jvm.scala.Option.empty(),
        )
        handler = jvm.org.apache.spark.sql.connect.pipelines.PipelinesHandler
        proto = jvm.org.apache.spark.connect.proto
        observer, transform = _Observer(), _Transform(planner)
        keep.extend((parser, observer, transform))
        create = getattr(proto, "PipelineCommand$CreateDataflowGraph").newBuilder()
        create.setDefaultCatalog(catalog).setDefaultDatabase(database)
        for key, value in spec["conf"]:
            create.putSqlConf(key, value)
        command = proto.PipelineCommand.newBuilder().setCreateDataflowGraph(create.build())
        result = handler.handlePipelinesCommand(holder, command.build(), observer, transform)
        graph_id = str(result.getCreateDataflowGraphResult().getDataflowGraphId())
        context = holder.dataflowGraphRegistry().getDataflowGraphOrThrow(graph_id)
        for element in spec["elements"]:
            if element[0] == "sql":
                _sql_file(
                    jvm, gateway, graph, context, parser, names, element[1], element[2], plans,
                )
                continue
            builder = proto.PipelineCommand.parseFrom(base64.b64decode(element[1])).toBuilder()
            if element[0] == "output":
                builder.getDefineOutputBuilder().setDataflowGraphId(graph_id)
            else:
                builder.getDefineFlowBuilder().setDataflowGraphId(graph_id)
            handler.handlePipelinesCommand(holder, builder.build(), observer, transform)
        timings["register_ms"] = int((time.monotonic() - started) * 1000)
        path = jvm.org.apache.hadoop.fs.Path(spec["storage"])
        filesystem = path.getFileSystem(spark._jsc.hadoopConfiguration())
        storage = str(filesystem.makeQualified(path).toString())
        if not storage.startswith("abfss://"):
            raise ValueError(STORAGE)
        refresh = _filter(jvm, graph, clone, context, spec["refresh"],
                          not spec["full_refresh_all"] and not spec["refresh"]
                          and not spec["full_refresh"])
        full = _filter(jvm, graph, clone, context, spec["full_refresh"], spec["full_refresh_all"])
        if spec["refresh"] and spec["full_refresh"]:
            if not refresh.tableNames().intersect(full.tableNames()).isEmpty():
                raise ValueError(OVERLAP)
        if spec["full_refresh_all"]:
            refresh = _module(jvm, "org.apache.spark.sql.pipelines.graph.NoTables$")
        default = spec["display"] if spec["display"] is not None else ""
        events = Events(names, database, default, limits, spec["detail"] == "full")
        keep.append(events)
        dataflow = context.toDataflowGraph()
        update = graph.PipelineUpdateContextImpl(dataflow, events, refresh, full, storage)
        execution = update.pipelineExecution()
        run = str(uuid.uuid4())
        STARTED[0] += 1
        RUNS[run] = {"events": events, "execution": execution, "keep": keep, "parser": parser,
                     "dry": bool(spec["dry"]), "clone": clone}
        try:
            if spec["dry"]:
                execution.dryRunPipeline()
            else:
                execution.startPipeline()
        except Exception as error:
            events.failed(error)
        timings["start_ms"] = int((time.monotonic() - started) * 1000)
    finally:
        if previous.isDefined():
            sessions.setActiveSession(previous.get())
        else:
            sessions.clearActiveSession()
    return {"ok": True, "run": run, "parsers": parsers[:16], "truncate": bool(parser.truncate),
            "timings": timings}


def failure(error: Any, detail: str, limit: int, budget: int) -> dict[str, Any]:
    """A typed start rejection: markers, or sanitized names and conditions."""
    if type(error) is ValueError and str(error) in MARKERS:
        return {"ok": False, "marker": str(error), "error": "ValueError",
                "condition": None, "cause": None, "detail": None}
    target = _cause(error)
    top, cause = _conditions(target)
    text = _fit(_text(target, limit), budget // 2) if detail == "full" else None
    return {"ok": False, "marker": None, "error": _name(target), "condition": top,
            "cause": cause, "detail": text}


def poll(run: str, cursor: int, wait_ms: int, linger_ms: int, budget: int) -> dict[str, Any]:
    """Long-poll: return once events past ``cursor`` exist (plus a short linger) or done.

    The compact JSON of the result never exceeds ``budget``: the error detail takes at
    most a quarter of it, and an event too large for the rest is shortened, not skipped.
    """
    entry = RUNS.get(run)
    if entry is None:
        return {"ok": False, "missing": True}
    events = entry["events"]
    deadline = time.monotonic() + wait_ms / 1000
    with events.lock:
        while len(events.items) <= cursor and not events.done.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            events.lock.wait(remaining)
        if len(events.items) > cursor and not events.done.is_set() and linger_ms:
            settle = min(deadline, time.monotonic() + linger_ms / 1000)
            while not events.done.is_set():
                remaining = settle - time.monotonic()
                if remaining <= 0:
                    break
                events.lock.wait(remaining)
        pending = events.items[cursor:]
        done = events.done.is_set()
        detail = events.detail if done else None
        if detail is not None:
            detail = _fit(detail, budget // 4)
        closing = {"state": events.state, "condition": events.condition,
                   "cause": events.cause, "detail": detail,
                   "truncations": entry["parser"].rewrites}
        # Every closing field filled and the largest cursor bound what events may use.
        frame = {"ok": True, "events": [], "next": cursor + len(pending), "done": done,
                 **closing, "dropped": events.dropped}
        room = budget - _size(frame) - 16
        taken: list[dict[str, Any]] = []
        for item in pending:
            cost = _size(item) + 1
            if cost > room:
                if taken:
                    break
                shell = _size({**item, "message": ""}) + 1
                item = {**item, "message": _fit(item["message"], room - shell + 2)}
                cost = _size(item) + 1
                if cost > room:
                    break
            taken.append(item)
            room -= cost
        complete = done and cursor + len(taken) == len(events.items)
        result = {"ok": True, "events": taken, "next": cursor + len(taken), "done": complete,
                  "state": closing["state"] if complete else None,
                  "condition": closing["condition"] if complete else None,
                  "cause": closing["cause"] if complete else None,
                  "detail": closing["detail"] if complete else None,
                  "dropped": events.dropped,
                  "truncations": closing["truncations"] if complete else 0}
    if complete:
        RUNS.pop(run, None)
    return result


def stop(run: str | None, wait_ms: int) -> dict[str, Any]:
    """Stop one run (or every run) the way Spark Connect cancels a pipeline.

    ``stopPipeline`` interrupts the topological thread and stops running flows before
    it returns, but emits no terminal run event; the run is then recorded CANCELED.
    """
    targets = list(RUNS.items()) if run is None else [(run, RUNS.get(run))]
    stopped = True
    for key, entry in targets:
        if entry is None:
            continue
        events = entry["events"]
        if not events.done.is_set() and not entry["dry"]:
            error = None
            try:
                entry["execution"].stopPipeline()
            except Exception as failure:
                error = _cause(failure)
                stopped = False
            # stopPipeline joins the topological thread, so a natural terminal event has
            # been delivered by now if one was coming.
            events.done.wait(min(wait_ms, 100) / 1000)
            if not events.done.is_set():
                events.canceled(error)
        if events.done.is_set():
            RUNS.pop(key, None)
        else:
            stopped = False
    return {"ok": True, "stopped": stopped}
