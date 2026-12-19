"""Keep public documentation contracts coupled to the implementation.

These checks catch drift between documented defaults, limits, options, and file
inventory and the code users actually run. Behavioral details are covered by the
module-specific tests; this file verifies the documentation does not overstate them.
"""

import ast
import dataclasses
import inspect
import json
import re
import tomllib
from pathlib import Path, PureWindowsPath
from urllib.parse import unquote, urlsplit
from xml.etree import ElementTree
from zipfile import ZipFile

import pytest
from dotenv import dotenv_values

from fabric.spark.livy.connect import FabricSparkSession, dataframe, local_data
from fabric.spark.livy.connect.auth import normalize_authentication
from fabric.spark.livy.connect.config import FabricConfig
from tools import log_dashboard

ROOT = Path(__file__).resolve().parents[1]
README = (ROOT / "README.md").read_text(encoding="utf-8")
GUIDE_PATHS = [
    ROOT / "docs" / name for name in (
        "installation.md", "api-guide.md", "advanced-usage.md", "sessions.md",
        "troubleshooting.md", "development.md", "examples.md",
    )
]
GUIDES = {path.name: path.read_text(encoding="utf-8") for path in GUIDE_PATHS}
DOCUMENTATION = "\n\n".join([README, *GUIDES.values()])
WORKSPACE = "11111111-1111-4111-8111-111111111111"
LAKEHOUSE = "22222222-2222-4222-8222-222222222222"


def blocks(language: str, text: str = DOCUMENTATION) -> list[str]:
    return re.findall(rf"^```{language}\s*\n(.*?)^```", text, re.M | re.S)


def section(heading: str) -> str:
    match = re.search(
        rf"^#+ {re.escape(heading)}\n(.*?)(?=^#{{1,3}} |\Z)", DOCUMENTATION, re.M | re.S,
    )
    assert match, heading
    return match.group(1)


def table_row(setting: str) -> str:
    rows = [line for line in DOCUMENTATION.splitlines() if line.startswith(f"| `{setting}`")]
    assert len(rows) == 1, setting
    return rows[0]


DEFAULTS = {
    "livy_client": "sdk",
    "max_display_rows": 1000, "max_display_bytes": 1_000_000,
    "max_result_rows": 10_000, "max_result_bytes": 1_000_000,
    "max_local_rows": 10_000, "max_local_bytes": 1_048_576,
    "session_timeout": 600.0, "execution_timeout": 600.0,
    "request_timeout": 30.0, "poll_interval": 2.0,
    "livy_session_reuse": False, "high_concurrency": False, "session_tag": None,
    "authentication": "azure-cli", "debugger_safe": None,
    "allow_python_udfs": False, "max_python_udf_bytes": 262_144,
    "allow_streaming": False,
    "sql_passthrough": False, "allow_pipelines": False,
    "pipeline_error_detail": "sanitized", "allow_fabric_streaming_tables": False,
    "checkpoint_storage_root": None, "max_remote_objects": 128,
    "max_remote_plan_bytes": 1_048_576,
}
TABLE_TEXT = {
    "max_display_rows": "1,000 requested rows; 1,000,000 UTF-8 display bytes",
    "max_result_rows": "10,000 rows; 1,000,000 bytes for typed results",
    "max_local_rows": "10,000 rows; 1,048,576 serialized Arrow IPC bytes",
    "max_python_udf_bytes": "262,144 bytes",
    "max_remote_objects": "128 owned remote-object identities",
    "max_remote_plan_bytes": "1,048,576 bytes",
    "session_timeout": "600 seconds each",
    "request_timeout": "30 seconds; 2 seconds",
}


@pytest.mark.parametrize("name,value", DEFAULTS.items())
def test_documented_constructor_defaults_match_the_signature(name: str, value: object) -> None:
    default = inspect.signature(FabricSparkSession.__init__).parameters[name].default
    assert default == value and type(default) is type(value)


@pytest.mark.parametrize("name", [key for key in DEFAULTS if key in {
    field.name for field in dataclasses.fields(FabricConfig)
}])
def test_constructor_and_config_defaults_cannot_drift(name: str) -> None:
    field = next(item for item in dataclasses.fields(FabricConfig) if item.name == name)
    assert field.default == DEFAULTS[name]


def test_new_feature_switches_are_documented_with_their_boundaries() -> None:
    configuration = section("Configuration")
    assert "`sql_passthrough=False`" in configuration
    assert "`allow_streaming=False`" in configuration
    assert "constructor-only Booleans" in configuration
    assert "checkpointLocation" in configuration
    assert "allow_python_udfs=True" in configuration
    assert "streaming query" in GUIDES["sessions.md"]
    assert "never warm-retained" in GUIDES["troubleshooting.md"]
    assert "does not stop the query" in GUIDES["troubleshooting.md"]
    assert "default `sql_passthrough=False`" in GUIDES["api-guide.md"]


@pytest.mark.parametrize("setting,text", TABLE_TEXT.items())
def test_limits_table_states_the_real_defaults(setting: str, text: str) -> None:
    assert text in table_row(setting)


def test_documented_structural_limits_match_code() -> None:
    limits = section("Limits and safety")
    assert (dataframe._MAX_BYTES, dataframe._MAX_DEPTH, dataframe._MAX_NODES) == (
        256_000, 64, 4096,
    )
    for text in ("256,000 bytes", "depth is 64", "count is 4,096", "4,096 operation identities"):
        assert text in limits
    assert (local_data.DEFAULT_MAX_LOCAL_ROWS, local_data.DEFAULT_MAX_LOCAL_BYTES) == (
        10_000, 1_048_576,
    )
    assert "**10,000 rows / 1 MiB serialized Arrow IPC**" in DOCUMENTATION


@pytest.mark.parametrize("documented,method", [
    ("azure-cli", "azure-cli"), ("interactive", "interactive"),
    ("client-secret", "client-secret"), ("client-certificate", "client-certificate"),
    ("access-token", "access-token"), ("BROWSER_BASED", "interactive"),
    ("CLIENT_CREDENTIAL", "client-secret"), ("CLIENT_SECRET_CREDENTIAL", "client-secret"),
    ("CLIENT_CERTIFICATE_CREDENTIAL", "client-certificate"),
    ("AUTH_ACCESS_TOKEN", "access-token"),
    ("Azure_CLI", "azure-cli"), (" ACCESS_TOKEN ", "access-token"),
])
def test_documented_authentication_names_and_aliases_are_accepted(
    documented: str, method: str,
) -> None:
    assert normalize_authentication(documented) == method
    if documented in {
        "BROWSER_BASED", "CLIENT_CREDENTIAL", "CLIENT_SECRET_CREDENTIAL",
        "CLIENT_CERTIFICATE_CREDENTIAL", "AUTH_ACCESS_TOKEN",
    }:
        assert f"`{documented}`" in section("Authentication")


@pytest.mark.parametrize("unsupported", ["FILE_TOKEN", "managed-identity", "managed_identity"])
def test_documented_unimplemented_methods_are_rejected(unsupported: str) -> None:
    with pytest.raises(ValueError, match="authentication must be one of"):
        normalize_authentication(unsupported)


def test_readme_session_tag_bound_matches_config() -> None:
    assert "at most 256 UTF-8 bytes" in DOCUMENTATION
    accepted = FabricConfig(
        WORKSPACE, LAKEHOUSE, high_concurrency=True, session_tag="\u00e9" * 128,
    )
    assert len(accepted.session_tag.encode("utf-8")) == 256  # type: ignore[union-attr]
    with pytest.raises(ValueError, match="256 UTF-8 bytes"):
        FabricConfig(WORKSPACE, LAKEHOUSE, high_concurrency=True, session_tag="\u00e9" * 128 + "a")


def test_advanced_scope_lists_supported_features_without_deferred_callouts() -> None:
    assert "`allow_python_udfs=False`" in DOCUMENTATION
    assert "not a sandbox" in DOCUMENTATION
    for name in ("Tokenizer", "RegexTokenizer", "StopWordsRemover", "Binarizer"):
        assert name in DOCUMENTATION
    assert "ML training/models/persistence" not in DOCUMENTATION
    assert "dependency/artifact uploads" not in DOCUMENTATION
    assert "arbitrary DDL" not in DOCUMENTATION


def test_capability_overview_covers_current_support_without_release_chronology() -> None:
    overview = " ".join(section("Capabilities at a glance").split())
    for capability in (
        "SQL and DataFrame analytics", "Expressions and broadcast", "Typed results",
        "Catalog and namespaces", "Remote file readers", "Small local DataFrames",
        "Session SQL settings", "Views and table lifecycle", "Batch writes",
        "Cache and checkpoints", "Stateless ML", "Python and pandas execution",
        "Session modes", "Authentication", "Development tools", "Workload validation",
    ):
        assert f"| [{capability}]" in overview
    headings = re.findall(r"^#{1,6}\s+(.+)$", DOCUMENTATION, re.M)
    assert not any(re.search(r"milestone|recent additions", heading, re.I) for heading in headings)
    assert "disabled by default" in overview
    assert "remote PySpark 4.1.x" in overview


def constructor_calls(text: str) -> list[str]:
    calls = []
    for match in re.finditer(r"FabricSparkSession\(", text):
        depth, index = 1, match.end()
        while depth and index < len(text):
            depth += {"(": 1, ")": -1}.get(text[index], 0)
            index += 1
        calls.append(text[match.end():index - 1])
    return calls


PARAMETERS = set(inspect.signature(FabricSparkSession.__init__).parameters) - {"self"}
PRESENTATION = ROOT / "presentations" / "fabric-spark-livy-connect"


@pytest.mark.parametrize("source", [
    ROOT / "README.md", PRESENTATION / "build.mjs", PRESENTATION / "index.html",
], ids=lambda path: str(path.relative_to(ROOT)))
def test_every_documented_constructor_option_exists(source: Path) -> None:
    calls = constructor_calls(source.read_text(encoding="utf-8"))
    assert calls, "Expected at least one documented constructor call."
    used = {
        name for call in calls
        for name in re.findall(r"(?<![\w.])([a-z_][a-z0-9_]*)\s*=(?!=)", call)
    }
    assert used and used <= PARAMETERS, sorted(used - PARAMETERS)


def test_readme_python_examples_parse_and_use_keyword_constructor_arguments() -> None:
    snippets = blocks("python")
    assert len(snippets) >= 5
    for snippet in snippets:
        tree = ast.parse(snippet)
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == (
                "FabricSparkSession"
            ):
                assert not node.args, "The constructor is keyword-only."
                assert {item.arg for item in node.keywords if item.arg} <= PARAMETERS


def test_readme_is_a_short_five_step_wheel_only_quick_start() -> None:
    assert len(README.split()) <= 900
    assert re.findall(r"^### (\d)\. (.+)$", README, re.M) == [
        ("1", "Download both wheels and verify them"),
        ("2", "Create an environment and install SDK first"),
        ("3", "Sign in"),
        ("4", "Provide your Fabric IDs"),
        ("5", "Run your application"),
    ]
    assert "do not need to clone or download this repository" in README
    assert "git clone" not in README
    assert "databricks-connect" not in README
    assert "Get-FileHash" in README and "(dist/SHA256SUMS)" in README
    commands = "\n".join(blocks("powershell", README))
    for command in ("python -m venv .venv", "az login", r".\.venv\Scripts\python.exe app.py"):
        assert command in commands
    installs = [line for line in commands.splitlines() if "-m pip install" in line]
    assert len(installs) == 2 and all(line.endswith(".whl") for line in installs)
    assert "microsoft_fabric_livy" in installs[0] and "fabric_spark_livy_connect" in installs[1]
    for path in GUIDE_PATHS:
        assert f"(docs/{path.name})" in README


def test_readme_introduction_explains_personal_ownership_and_community_support() -> None:
    introduction = README.split("For a visual overview", 1)[0]
    text = " ".join(line.removeprefix("> ").strip() for line in introduction.splitlines())
    for phrase in (
        "Personal community project", "not an official Microsoft release",
        "Spark Connect-like experience", "not supported by Microsoft",
        "fork this repository", "submit pull requests", "report issues",
        "best-effort", "without guaranteed response times or release commitments",
    ):
        assert phrase in text
    assert README.index("Personal community project") < README.index("For a visual overview")


def test_readme_sign_in_describes_alternative_authentication_methods() -> None:
    sign_in = section("3. Sign in")
    assert "Azure CLI is one option" in sign_in
    for method in (
        "interactive browser sign-in", "client secrets", "client certificates",
        "supplied access tokens",
    ):
        assert method in sign_in
    assert "(docs/installation.md#authentication)" in sign_in


@pytest.mark.parametrize("snippet_index,expected_operations", [
    (0, [(1, 4), "shown"]),
    (1, [("sql", "SELECT 1 AS example_value"), "shown"]),
], ids=["dataframe-api", "spark-sql"])
def test_readme_applications_are_self_contained_and_close_their_sessions(
    monkeypatch: pytest.MonkeyPatch, snippet_index: int, expected_operations: list[object],
) -> None:
    calls: list[object] = []

    class TutorialSession:
        def __init__(self, **kwargs: object) -> None:
            calls.append(kwargs)

        def __enter__(self) -> "TutorialSession":
            calls.append("entered")
            return self

        def __exit__(self, *args: object) -> None:
            calls.append("closed")

        def range(self, start: int, end: int) -> "TutorialSession":
            calls.append((start, end))
            return self

        def sql(self, query: str) -> "TutorialSession":
            calls.append(("sql", query))
            return self

        def show(self) -> None:
            calls.append("shown")

    monkeypatch.setattr("fabric.spark.livy.connect.FabricSparkSession", TutorialSession)
    snippets = blocks("python", README)
    assert len(snippets) == 2
    step_four = section("4. Provide your Fabric IDs")
    assert "**Example 1: DataFrame API**" in step_four
    assert "**Example 2: Spark SQL**" in step_four
    assert "(docs/examples.md)" in step_four
    exec(compile(snippets[snippet_index], "README.md", "exec"), {})
    assert calls == [
        {
            "workspace_id": "<workspace-id>",
            "lakehouse_id": "<lakehouse-id>",
            "authentication": "azure-cli",
        },
        "entered", *expected_operations, "closed",
    ]


def test_examples_table_lists_exactly_the_runnable_examples() -> None:
    documented = set(re.findall(
        r"^\| \[(\w+\.py)\]\(\.\./examples/\1\)", GUIDES["examples.md"], re.M,
    ))
    assert documented == {path.name for path in (ROOT / "examples").glob("*.py")}


def keyword_values(path: Path) -> list[dict[str, object]]:
    values = []
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Call) and getattr(node.func, "id", "") in {
            "FabricSparkSession", "SparkSession",
        }:
            values.append({
                item.arg: item.value.value for item in node.keywords
                if item.arg and isinstance(item.value, ast.Constant)
            })
    return values


@pytest.mark.parametrize("name", [
    "pyspark_multiple.py", "batch_analytics.py",
    "customer_analysis.py", "customer_summary_pyspark.py",
])
def test_classic_read_examples_opt_into_reuse_as_documented(name: str) -> None:
    calls = keyword_values(ROOT / "examples" / name)
    assert calls and all(call.get("livy_session_reuse") is True for call in calls)
    assert all("high_concurrency" not in call for call in calls)
    assert f"`{name}`" in DOCUMENTATION or "customer-summary" in DOCUMENTATION


@pytest.mark.parametrize("name", ["high_concurrency.py", "high_concurrency_extended.py"])
def test_hc_examples_enable_hc_and_disable_classic_reuse(name: str) -> None:
    calls = keyword_values(ROOT / "examples" / name)
    assert calls and all(
        call.get("high_concurrency") is True and call.get("livy_session_reuse") is False
        for call in calls
    )


def test_write_example_defaults_to_error_if_exists_as_documented() -> None:
    assert "defaults to error-if-exists" in DOCUMENTATION
    source = (ROOT / "examples" / "batch_writes.py").read_text(encoding="utf-8")
    assert 'default="error"' in source and "required=True" in source


def test_documented_commands_reference_existing_files() -> None:
    commands = "\n".join(blocks("powershell"))
    paths = set(re.findall(r"(?:examples|tools|tests)\\[\w.\\]+\.(?:py|cmd)", commands))
    assert paths
    missing = sorted(
        path for path in paths if not ROOT.joinpath(*PureWindowsPath(path).parts).is_file()
    )
    assert not missing


def test_readme_does_not_link_to_internal_documentation() -> None:
    targets = re.findall(r"\[[^\]]*\]\(([^)\s]+)\)", README)
    paths = [unquote(urlsplit(target.strip("<>")).path) for target in targets]
    assert not any(path.startswith(("specs/", "src/")) for path in paths)
    public_presentation = {
        "presentations/fabric-spark-livy-connect/" + name for name in (
            "README.md", "Fabric-Spark-Livy-Connect.pdf", "Fabric-Spark-Livy-Connect.pptx",
        )
    }
    assert all(
        not path.startswith("presentations/") or path in public_presentation for path in paths
    )


def test_quick_start_environment_keys_match_the_template() -> None:
    documented = {
        line.split("=", 1)[0] for block in blocks("dotenv") for line in block.splitlines()
        if "=" in line
    }
    assert documented == set(dotenv_values(ROOT / ".env.example"))


def test_documented_package_requirements_match_metadata() -> None:
    metadata = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    assert metadata["project"]["requires-python"] == ">=3.11"
    assert "Python 3.11+" in DOCUMENTATION
    assert "pyspark-client==4.1.1" in metadata["project"]["dependencies"]
    assert "`pyspark-client==4.1.1`" in DOCUMENTATION


@pytest.mark.parametrize("event,call", [
    ("livy_session_reused", 'session_reuse("reused"'),
    ("livy_session_retained", 'session_reuse("retained"'),
    ("livy_session_expired", 'session_reuse("expired"'),
    ("livy_hc_acquired", 'hc_session(\n                "acquired"'),
    ("livy_hc_ready", '"ready"'),
    ("livy_hc_release_requested", 'hc_session("release_requested"'),
])
def test_documented_lifecycle_events_are_emitted_by_the_backend(event: str, call: str) -> None:
    source = (ROOT / "src" / "fabric" / "spark" / "livy" / "connect" / "livy.py").read_text(
        encoding="utf-8",
    )
    assert f"`{event}`" in DOCUMENTATION
    compact = re.sub(r"\s+", "", source)
    assert re.sub(r"\s+", "", call) in compact


def test_documented_log_viewer_limits_match_server_and_browser() -> None:
    html = (ROOT / "tools" / "log_dashboard.html").read_text(encoding="utf-8")
    assert log_dashboard.MAX_FILE_BYTES == 20 * 1024 * 1024
    for constant in (
        "MAX_FILE_BYTES = 20 * 1024 * 1024", "MAX_TOTAL_BYTES = 60 * 1024 * 1024",
        "MAX_ENTRIES = 50000",
    ):
        assert constant in html
    assert "20 MiB/file, 60 MiB/selection, and 50,000 entries" in DOCUMENTATION


def test_documented_debugger_profile_matches_launch_configuration() -> None:
    profile = json.loads((ROOT / ".vscode" / "launch.json").read_text(encoding="utf-8"))[
        "configurations"
    ][0]
    assert f"**{profile['name'].split(' (')[0]}" in DOCUMENTATION
    assert profile["env"]["FABRIC_DEBUGGER_SAFE_MODE"] == "true"
    assert "`FABRIC_DEBUGGER_SAFE_MODE=true`" in DOCUMENTATION
    assert "`subProcess=false`" in DOCUMENTATION


def test_extended_hc_cli_bounds_match_the_documentation() -> None:
    import runpy

    options = runpy.run_path(str(ROOT / "examples" / "high_concurrency_extended.py"))["options"]
    defaults = options([])
    assert (defaults.rounds, defaults.rows) == (3, 10)
    assert "Defaults are three rounds and ten range rows" in DOCUMENTATION
    assert "`--rounds` accepts 1-10" in DOCUMENTATION
    assert "`--rows` accepts 1-1,000" in DOCUMENTATION
    for argv in (["--rounds", "0"], ["--rounds", "11"], ["--rows", "0"], ["--rows", "1001"]):
        with pytest.raises(SystemExit):
            options(argv)
    maxima = options(["--rounds", "10", "--rows", "1000"])
    assert (maxima.rounds, maxima.rows) == (10, 1000)


# Public Git archives deliberately omit the private specs directory.
SPEC_DOCUMENTS = [
    ROOT / "specs" / "spec.md", ROOT / "specs" / "plan.md",
    ROOT / "specs" / "feature_parity_matrix.md", ROOT / "specs" / "checklists" / "requirements.md",
] if (ROOT / "specs").is_dir() else []

DOCUMENTS = [
    ROOT / "README.md", *SPEC_DOCUMENTS,
    PRESENTATION / "README.md",
    *(ROOT / name for name in ("SECURITY.md", "SUPPORT.md", "CONTRIBUTING.md", "RELEASE.md")),
]


@pytest.mark.parametrize("document", DOCUMENTS, ids=lambda path: str(path.relative_to(ROOT)))
def test_maintained_documents_describe_sdk_default_and_checksum_handoff(document: Path) -> None:
    text = document.read_text(encoding="utf-8")
    assert 'livy_client="sdk"' in text
    assert "SHA256SUMS" in text


@pytest.mark.parametrize("name", ["build.mjs", "index.html"])
def test_presentation_sources_describe_the_qualified_sdk_handoff(name: str) -> None:
    text = (PRESENTATION / name).read_text(encoding="utf-8")
    assert "specs/" not in text
    for expected in (
        "Microsoft Fabric Livy SDK", "dist/SHA256SUMS", "Historical dev7",
        "Fabric materialized lake views", "FMLV", "allow_streaming=True",
        "checkpointLocation", "availableNow", "allow_pipelines=True",
        "allow_fabric_streaming_tables", "MLV_STREAMING_INVALID_CONNECTION",
        "No new dev8 live tests were run",
    ):
        assert expected in text
    assert "results remain unverified" not in text


@pytest.mark.parametrize("document", [
    ROOT / "README.md", ROOT / "docs" / "api-guide.md",
    ROOT / "docs" / "advanced-usage.md", PRESENTATION / "README.md", *SPEC_DOCUMENTS,
], ids=lambda path: str(path.relative_to(ROOT)))
def test_current_feature_overviews_include_fmlv_and_bounded_streaming(document: Path) -> None:
    text = document.read_text(encoding="utf-8")
    assert "FMLV" in text
    assert "streaming" in text.lower()
    assert "Streaming is not supported by Fabric Spark Livy Connect" not in text


def test_powerpoint_keeps_accessible_titles_decorations_and_sdk_notes() -> None:
    ns = {
        "p": "http://schemas.openxmlformats.org/presentationml/2006/main",
        "a": "http://schemas.openxmlformats.org/drawingml/2006/main",
        "adec": "http://schemas.microsoft.com/office/drawing/2017/decorative",
    }
    with ZipFile(PRESENTATION / "Fabric-Spark-Livy-Connect.pptx") as archive:
        slides = [
            name for name in archive.namelist()
            if re.fullmatch(r"ppt/slides/slide\d+\.xml", name)
        ]
        assert len(slides) == 13
        visible = []
        for index in range(1, len(slides) + 1):
            root = ElementTree.fromstring(archive.read(f"ppt/slides/slide{index}.xml"))
            visible.extend(node.text or "" for node in root.findall(".//a:t", ns))
            shapes = root.findall("p:cSld/p:spTree/p:sp", ns)
            title = shapes[0].find("p:nvSpPr/p:nvPr/p:ph", ns)
            assert title is not None and title.get("type") == "title"
            for shape in shapes:
                properties = shape.find("p:nvSpPr/p:cNvPr", ns)
                assert properties is not None
                if properties.get("name", "").startswith("Decorative "):
                    mark = properties.find(".//adec:decorative", ns)
                    assert mark is not None and mark.get("val") == "1"
            notes = ElementTree.fromstring(
                archive.read(f"ppt/notesSlides/notesSlide{index}.xml")
            )
            text = "\n".join(node.text or "" for node in notes.findall(".//a:t", ns))
            assert "Historical dev7 installed-wheel live evidence" in text
            assert "No new dev8 live tests were run" in text
            assert "dist/SHA256SUMS" in text
            assert "specs/" not in text
        audience_text = "\n".join(visible)
        for expected in (
            "FMLV", "allow_streaming=True", "checkpointLocation", "availableNow",
            "allow_pipelines=True", "allow_fabric_streaming_tables",
            "MLV_STREAMING_INVALID_CONNECTION", "not live-qualified",
        ):
            assert expected in audience_text


@pytest.mark.parametrize("relative", [
    "README.md", "RELEASE.md", "docs/api-guide.md", "docs/installation.md",
    "docs/advanced-usage.md", "docs/sessions.md", "docs/examples.md",
    "docs/development.md", "docs/agent-setup.md", "docs/troubleshooting.md",
    "examples/sdp_pipeline/README.md",
])
def test_sdp_documentation_preserves_prerequisites_and_validation_scope(relative: str) -> None:
    text = (ROOT / relative).read_text(encoding="utf-8")
    assert "SDP" in text or "Spark Declarative Pipelines" in text
    if relative not in {"docs/sessions.md", "docs/troubleshooting.md"}:
        assert "live" in text.lower()
    if relative not in {"README.md", "docs/troubleshooting.md", "docs/development.md"}:
        assert "dedicated" in text.lower()


def test_readme_introduction_links_the_public_presentation_and_pdf() -> None:
    introduction = README.partition("## What you need")[0]
    for name in ("README.md", "Fabric-Spark-Livy-Connect.pdf", "Fabric-Spark-Livy-Connect.pptx"):
        assert f"(presentations/fabric-spark-livy-connect/{name})" in introduction
    pdf = (PRESENTATION / "Fabric-Spark-Livy-Connect.pdf").read_bytes()
    assert pdf.startswith(b"%PDF-") and pdf.rstrip().endswith(b"%%EOF")


def test_feature_slide_python_examples_are_complete_and_validated() -> None:
    from fabric.spark.livy.connect.materialized_views import compile_materialized_view_sql

    ns = {
        "p": "http://schemas.openxmlformats.org/presentationml/2006/main",
        "a": "http://schemas.openxmlformats.org/drawingml/2006/main",
    }
    snippets = []
    with ZipFile(PRESENTATION / "Fabric-Spark-Livy-Connect.pptx") as archive:
        for number in (9, 10):
            root = ElementTree.fromstring(archive.read(f"ppt/slides/slide{number}.xml"))
            for shape in root.findall(".//p:sp", ns):
                text = "\n".join(node.text or "" for node in shape.findall(".//a:t", ns))
                if text.startswith(("spark.sql(", "query = (")):
                    snippets.append(ast.parse(text))
    assert len(snippets) == 2
    queries = [
        node.args[0].value for node in ast.walk(snippets[0])
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
        and node.func.attr == "sql" and isinstance(node.args[0], ast.Constant)
    ]
    assert len(queries) == 2
    assert all(compile_materialized_view_sql(query) is not None for query in queries)
    assert any(isinstance(node, ast.Raise) for node in ast.walk(snippets[1]))


@pytest.mark.parametrize("document", [
    ROOT / "docs" / "development.md", PRESENTATION / "README.md",
    *SPEC_DOCUMENTS,
], ids=lambda path: str(path.relative_to(ROOT)))
def test_current_qualification_is_consistent_across_guides_and_specs(document: Path) -> None:
    text = document.read_text(encoding="utf-8")
    assert "3,868" in text and "46" in text
    assert "December 11" in text and "December 12" in text
    assert "not merged to main" not in text


def anchors(path: Path) -> set[str]:
    text = re.sub(r"^```.*?^```", "", path.read_text(encoding="utf-8"), flags=re.M | re.S)
    return {
        re.sub(r"[^\w\- ]", "", heading.lower()).replace(" ", "-")
        for heading in re.findall(r"^#{1,6}\s+(.+)$", text, re.M)
    }


@pytest.mark.parametrize(
    "document", [*DOCUMENTS, *GUIDE_PATHS], ids=lambda path: str(path.relative_to(ROOT)),
)
def test_local_documentation_links_and_anchors_resolve(document: Path) -> None:
    text = re.sub(r"^```.*?^```", "", document.read_text(encoding="utf-8"), flags=re.M | re.S)
    broken = []
    for target in re.findall(r"\[[^\]]*\]\(([^)\s]+)\)", text):
        url = urlsplit(target.strip("<>"))
        if url.scheme or url.netloc:
            continue
        resolved = (document.parent / unquote(url.path)).resolve() if url.path else document
        if not resolved.exists():
            broken.append(target)
        elif url.fragment and resolved.suffix == ".md" and url.fragment not in anchors(resolved):
            broken.append(target)
    assert not broken
