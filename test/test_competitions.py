"""`aqora.competitions`: artifacts, the evaluator contract and the evaluation harness.

The platform is played by a local `http.server` serving artifact files and
answering the `reportEvaluation` mutation.
"""

from __future__ import annotations

import http.server
import json
import math
import os
import subprocess
import sys
import textwrap
import threading
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest

from aqora.competitions import Artifact, EvaluationResult, Rejected
from aqora.competitions import evaluate as harness
from aqora.competitions.evaluate import Metric

REPO = Path(__file__).resolve().parent.parent

# --- A fake platform ---------------------------------------------------------


# A response body cut short: the connection drops mid-body.
TRUNCATED: Dict[str, Any] = {"data": None}


class FakePlatform:
    def __init__(self) -> None:
        self.files: Dict[str, bytes] = {}
        self.requests: List[Dict[str, Any]] = []
        self.gets: List[str] = []
        # Responses to the next GraphQL requests: (HTTP status, JSON body).
        self.responses: List[tuple] = []
        platform = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def log_message(self, *args: Any) -> None:
                pass

            def do_GET(self) -> None:
                platform.gets.append(self.path)
                body = platform.files.get(self.path.split("?", 1)[0])
                if body is None:
                    self.send_response(404)
                    self.end_headers()
                    return
                self.send_response(200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", 0))
                request = json.loads(self.rfile.read(length))
                platform.requests.append(
                    {
                        "path": self.path,
                        "body": request,
                        "token": self.headers.get("X-Aqora-Evaluation-Token"),
                    }
                )
                if platform.responses:
                    status, body = platform.responses.pop(0)
                else:
                    status, body = 200, {"data": {"reportEvaluation": "PASSED"}}
                payload = json.dumps(body).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                if body is TRUNCATED:
                    # Promise more than is sent, then hang up.
                    self.send_header("Content-Length", str(len(payload) + 100))
                    self.end_headers()
                    self.wfile.write(payload)
                    self.close_connection = True
                    return
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def variables(self, index: int = -1) -> Dict[str, Any]:
        return self.requests[index]["body"]["variables"]

    def token(self, index: int = -1) -> Optional[str]:
        return self.requests[index]["token"]


@pytest.fixture
def platform():
    server = FakePlatform()
    yield server
    server.close()


@pytest.fixture(autouse=True)
def no_retry_delay(monkeypatch):
    from aqora.competitions import _artifact

    monkeypatch.setattr(harness, "RETRY_DELAYS", (0.0, 0.0, 0.0))
    monkeypatch.setattr(_artifact, "_DOWNLOAD_RETRY_DELAYS", (0.0, 0.0))


def environ(platform: FakePlatform, **overrides: str) -> Dict[str, str]:
    env = {
        "AQORA_URL": platform.url,
        "AQORA_EVALUATION_ID": "RXZhbHVhdGlvbjox",
        "AQORA_EVALUATION_TOKEN": "secret-token",
        "AQORA_EVALUATION_KIND": "verifier",
        "AQORA_EVALUATION_STEPS": "verify,measure",
        "AQORA_SUBMISSION_ID": "U3VibWlzc2lvbjox",
        "AQORA_COMPETITION_ID": "Q29tcGV0aXRpb246MQ==",
        "AQORA_SUBMISSION_ARTIFACTS": json.dumps(
            {
                "circuit": {
                    "url": f"{platform.url}/files/circuit.qasm?X-Amz-Signature=abc",
                    "content_type": "text/plain",
                    "size": 13,
                }
            }
        ),
        "AQORA_COMPETITION_METRICS": json.dumps(
            [{"name": "fidelity", "kind": "float"}, {"name": "depth", "kind": "integer"}]
        ),
    }
    env.update(overrides)
    return env


def write(tmp_path: Path, source: str, name: str = "evaluator.py") -> Path:
    path = tmp_path / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(textwrap.dedent(source))
    return path


def module_of(tmp_path: Path, source: str, name: str = "evaluator.py"):
    return harness.load_notebook(write(tmp_path, source, name))


PLAIN_EVALUATOR = """
    from dataclasses import dataclass
    from aqora.competitions import Artifact, Rejected

    @dataclass
    class Input:
        circuit: Artifact

    @dataclass
    class Metrics:
        fidelity: float
        depth: int

    def verify(input: Input):
        text = input.circuit.read_text()
        if "OPENQASM" not in text:
            raise Rejected("Not a QASM circuit")
        return "Looks good"

    def measure(input: Input) -> Metrics:
        return Metrics(fidelity=0.5, depth=len(input.circuit.read_bytes()))
"""

MARIMO_EVALUATOR = """
    # /// script
    # requires-python = ">=3.10"
    # dependencies = ["aqora>=0.40", "marimo>=0.23"]
    # ///
    import marimo
    app = marimo.App()

    with app.setup:
        from dataclasses import dataclass
        from aqora.competitions import Artifact, Rejected

    @app.class_definition
    @dataclass
    class Input:
        circuit: Artifact
        \"\"\"The submitted circuit.\"\"\"

    @app.class_definition
    @dataclass
    class Metrics:
        fidelity: float
        depth: int

    @app.function
    def verify(input: Input) -> str | None:
        if "OPENQASM" not in input.circuit.read_text():
            raise Rejected("Not a QASM circuit")
        return None

    @app.function
    def measure(input: Input) -> Metrics:
        return Metrics(fidelity=0.875, depth=depth_of(input.circuit.read_text()))

    @app.function
    def depth_of(text: str) -> int:
        return text.count(";")

    @app.cell
    def _():
        raise RuntimeError("cells must not run in an evaluation")

    if __name__ == "__main__":
        app.run()
"""

# --- Artifact ----------------------------------------------------------------


def test_rejected_message():
    assert str(Rejected("too deep")) == "too deep"
    assert Rejected("too deep").reason == "too deep"


def test_artifact_from_path(tmp_path):
    file = tmp_path / "circuit.qasm"
    file.write_bytes(b"OPENQASM 3;\n")
    artifact = Artifact.from_path(file)
    assert artifact.name == "circuit.qasm"
    assert artifact.size == 12
    assert artifact.path == file
    assert artifact.read_bytes() == b"OPENQASM 3;\n"
    assert artifact.read_text() == "OPENQASM 3;\n"
    with artifact.open() as stream:
        assert stream.read(8) == b"OPENQASM"
    renamed = Artifact.from_path(file, name="circuit", content_type="text/x-qasm")
    assert (renamed.name, renamed.content_type) == ("circuit", "text/x-qasm")


def test_artifact_from_url_downloads_once(platform, tmp_path):
    platform.files["/files/data"] = b'{"a": 1}'
    artifact = Artifact.from_url(
        "data", f"{platform.url}/files/data?sig=1", content_type="application/json", size=8
    )
    assert artifact.read_text() == '{"a": 1}'
    with artifact.open() as stream:
        assert stream.read() == b'{"a": 1}'
    path = artifact.path
    assert path.suffix == ".json"
    assert path.read_bytes() == b'{"a": 1}'
    del platform.files["/files/data"]
    # Downloaded once: later reads use the local copy.
    assert artifact.path == path
    assert artifact.read_bytes() == b'{"a": 1}'
    assert "sig" not in repr(artifact)


def test_artifact_keeps_its_name_suffix(platform):
    platform.files["/files/c"] = b"OPENQASM 3;"
    artifact = Artifact.from_url("circuit.qasm", f"{platform.url}/files/c")
    assert artifact.path.name == "circuit.qasm"


def test_artifact_needs_one_source():
    with pytest.raises(ValueError):
        Artifact("x")
    with pytest.raises(ValueError):
        Artifact("x", url="http://a", path="b")


# --- Environment -------------------------------------------------------------


def test_read_context(platform):
    context = harness.read_context(environ(platform))
    assert context.steps == {"verify", "measure"}
    assert context.graphql_url == f"{platform.url}/graphql"
    assert list(context.artifacts) == ["circuit"]
    assert context.artifacts["circuit"].content_type == "text/plain"
    assert context.artifacts["circuit"].size == 13
    assert context.metrics == [Metric("fidelity", "float"), Metric("depth", "integer")]
    assert not context.allow_insecure_host


def test_read_context_competition_artifacts(platform):
    assert harness.read_context(environ(platform)).competition_artifacts is None
    env = environ(
        platform,
        AQORA_COMPETITION_ARTIFACTS=json.dumps(
            [{"name": "circuit", "content_type": "text/plain"}, {"name": "layout"}]
        ),
    )
    assert harness.read_context(env).competition_artifacts == [
        harness.CompetitionArtifact("circuit", "text/plain"),
        harness.CompetitionArtifact("layout", None),
    ]
    with pytest.raises(SystemExit, match="bad artifact"):
        harness.read_context(environ(platform, AQORA_COMPETITION_ARTIFACTS='[{"x": 1}]'))


def test_read_context_accepts_bare_urls(platform):
    env = environ(platform, AQORA_SUBMISSION_ARTIFACTS=json.dumps({"c.qasm": "http://x/c"}))
    artifact = harness.read_context(env).artifacts["c.qasm"]
    assert artifact.url == "http://x/c"
    assert artifact.size is None


@pytest.mark.parametrize(
    "name",
    [
        "AQORA_URL",
        "AQORA_EVALUATION_ID",
        "AQORA_EVALUATION_TOKEN",
        "AQORA_EVALUATION_STEPS",
        "AQORA_SUBMISSION_ARTIFACTS",
        "AQORA_COMPETITION_METRICS",
    ],
)
def test_read_context_requires(platform, name):
    env = environ(platform)
    del env[name]
    with pytest.raises(SystemExit, match=name):
        harness.read_context(env)


def test_read_context_rejects_bad_values(platform):
    with pytest.raises(SystemExit, match="unknown evaluation step `score`"):
        harness.read_context(environ(platform, AQORA_EVALUATION_STEPS="verify,score"))
    assert harness.read_context(environ(platform, AQORA_EVALUATION_STEPS=" Measure ")).steps == {
        "measure"
    }
    with pytest.raises(SystemExit, match="not JSON"):
        harness.read_context(environ(platform, AQORA_COMPETITION_METRICS="["))
    with pytest.raises(SystemExit, match="bad metric"):
        harness.read_context(
            environ(platform, AQORA_COMPETITION_METRICS='[{"name": "x", "kind": "complex"}]')
        )


# --- Contract ----------------------------------------------------------------

METRICS = [Metric("fidelity", "float"), Metric("depth", "integer")]


BOTH = ("verify", "measure")


def check(module, steps=BOTH, artifacts=("circuit",), metrics=METRICS):
    return harness.check_contract(module, steps=steps, artifacts=list(artifacts), metrics=metrics)


def drift(tmp_path, source, **kwargs) -> str:
    module = module_of(tmp_path, source)
    with pytest.raises(SystemExit) as error:
        check(module, **kwargs)
    message = str(error.value.code)
    assert message.startswith("The evaluator is out of date with the competition: ")
    return message.split(": ", 1)[1]


def test_contract_accepts_the_plain_evaluator(tmp_path):
    evaluator = check(module_of(tmp_path, PLAIN_EVALUATOR))
    assert evaluator.input_cls.__name__ == "Input"
    assert evaluator.verify is not None and evaluator.measure is not None


def test_contract_accepts_string_annotations(tmp_path):
    source = "from __future__ import annotations\n" + textwrap.dedent(PLAIN_EVALUATOR)
    check(module_of(tmp_path, source))


def test_contract_accepts_unresolvable_string_annotations(tmp_path):
    source = """
        from __future__ import annotations
        from dataclasses import dataclass
        import typing
        if typing.TYPE_CHECKING:
            from aqora.competitions import Artifact

        @dataclass
        class Input:
            circuit: Artifact
    """
    check(module_of(tmp_path, source), metrics=[])


def test_contract_missing_input_field(tmp_path):
    message = drift(tmp_path, PLAIN_EVALUATOR, artifacts=("circuit", "layout"))
    assert message == "Input has no field `layout`"


def test_contract_extra_input_field(tmp_path):
    message = drift(tmp_path, PLAIN_EVALUATOR, artifacts=())
    assert message == "Input has the field `circuit`, which is not an artifact of the competition"


def test_contract_input_field_type(tmp_path):
    source = PLAIN_EVALUATOR.replace("circuit: Artifact", "circuit: str")
    assert drift(tmp_path, source) == "Input.circuit must be annotated `Artifact`, not `str`"


def test_contract_needs_input(tmp_path):
    source = """
        def verify():
            return None
    """
    message = drift(tmp_path, source, metrics=[])
    assert message == (
        "the notebook defines no `Input` dataclass, but the competition has the artifacts `circuit`"
    )


def test_contract_input_must_be_a_dataclass(tmp_path):
    source = """
        class Input:
            circuit: object
    """
    assert drift(tmp_path, source, metrics=[]) == "`Input` must be a dataclass"


def test_contract_missing_metric(tmp_path):
    message = drift(tmp_path, PLAIN_EVALUATOR, metrics=METRICS + [Metric("qubits", "integer")])
    assert message == "Metrics has no field `qubits`"


def test_contract_extra_metrics(tmp_path):
    message = drift(tmp_path, PLAIN_EVALUATOR, metrics=[])
    assert message == (
        "Metrics has the fields `fidelity`, `depth`, which are not a metric of the competition"
    )


def test_contract_metric_type(tmp_path):
    message = drift(tmp_path, PLAIN_EVALUATOR, metrics=[METRICS[0], Metric("depth", "float")])
    assert message == "Metrics.depth must be annotated `float`, not `int`"


def test_contract_metric_optional_is_refused(tmp_path):
    source = PLAIN_EVALUATOR.replace("fidelity: float", "fidelity: Optional[float]").replace(
        "from dataclasses import dataclass", "from dataclasses import dataclass\n    from typing import Optional"
    )
    message = drift(tmp_path, source)
    assert message.startswith("Metrics.fidelity must be annotated `float`, not `Optional[float]")


def test_contract_bool_is_not_int(tmp_path):
    message = drift(tmp_path, PLAIN_EVALUATOR, metrics=[METRICS[0], Metric("depth", "boolean")])
    assert message == "Metrics.depth must be annotated `bool`, not `int`"


def test_contract_needs_measure_for_metrics(tmp_path):
    source = PLAIN_EVALUATOR.split("def measure")[0]
    message = drift(tmp_path, source)
    assert message == (
        "the notebook defines no `measure` function, but the competition has the metrics "
        "`fidelity`, `depth`"
    )


def test_contract_measure_needs_measure(tmp_path):
    source = """
        from dataclasses import dataclass
        from aqora.competitions import Artifact

        @dataclass
        class Input:
            circuit: Artifact

        @dataclass
        class Metrics:
            fidelity: float
            depth: int
    """
    message = drift(tmp_path, source, steps=("measure",))
    assert message.startswith("the notebook defines no `measure` function, but the competition")
    # Verifying alone doesn't need it.
    assert check(module_of(tmp_path, source), steps=("verify",)).measure is None


def test_contract_verify_is_optional(tmp_path):
    source = PLAIN_EVALUATOR.replace("def verify(", "def _verify(")
    assert check(module_of(tmp_path, source)).verify is None


# --- Evaluation outcomes -----------------------------------------------------


def run_functions(tmp_path, platform, source, *, steps=BOTH, body=b"OPENQASM 3;\nh q;\n", metrics=METRICS):
    platform.files["/files/circuit.qasm"] = body
    artifacts = {"circuit": Artifact.from_url("circuit", f"{platform.url}/files/circuit.qasm")}
    evaluator = check(module_of(tmp_path, source), steps=steps, metrics=metrics)
    return harness.evaluate(evaluator, steps=steps, artifacts=artifacts, metrics=metrics)


def test_outcome_passed(tmp_path, platform):
    outcome = run_functions(tmp_path, platform, PLAIN_EVALUATOR)
    assert outcome == harness.Outcome(
        accepted=True, message="Looks good", metrics={"fidelity": 0.5, "depth": 17}
    )


def test_outcome_rejected(tmp_path, platform):
    outcome = run_functions(tmp_path, platform, PLAIN_EVALUATOR, body=b"garbage")
    assert outcome == harness.Outcome(accepted=False, message="Not a QASM circuit")


def test_outcome_rejected_from_measure(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace(
        "return Metrics(", "raise Rejected('too deep')\n        return Metrics("
    )
    outcome = run_functions(tmp_path, platform, source)
    assert outcome == harness.Outcome(accepted=False, message="too deep")


def test_outcome_measure_skips_verify(tmp_path, platform):
    outcome = run_functions(tmp_path, platform, PLAIN_EVALUATOR, steps=("measure",), body=b"garbage")
    assert outcome.accepted and outcome.metrics == {"fidelity": 0.5, "depth": 7}
    assert outcome.message is None


def test_outcome_verify_only_skips_measure(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace("return Metrics(", "raise AssertionError('not called')\n        return Metrics(")
    outcome = run_functions(tmp_path, platform, source, steps=("verify",))
    assert outcome == harness.Outcome(accepted=True, message="Looks good")


def test_outcome_without_metrics_does_not_measure(tmp_path, platform):
    source = """
        from dataclasses import dataclass
        from aqora.competitions import Artifact

        @dataclass
        class Input:
            circuit: Artifact

        def verify(input):
            return None

        def measure(input):
            raise AssertionError("not called")
    """
    outcome = run_functions(tmp_path, platform, source, metrics=[])
    assert outcome == harness.Outcome(accepted=True)


def test_outcome_exception(tmp_path, platform, capsys):
    source = PLAIN_EVALUATOR.replace(
        "text = input.circuit.read_text()", "text = input.circuit.read_text()\n        1 / 0"
    )
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, platform, source)
    assert error.value.code == (
        "verify raised ZeroDivisionError: division by zero (evaluator.py, line 16)"
    )
    assert "Traceback" in capsys.readouterr().err


@pytest.mark.parametrize("code", [None, 0, 75, "bye"])
@pytest.mark.parametrize("step", ["verify", "measure"])
def test_evaluator_exits_fail_the_evaluation(tmp_path, platform, step, code):
    # Not the harness's own exit status: 0 would look reported, 75 retried.
    line = "text = input.circuit.read_text()" if step == "verify" else "return Metrics("
    source = PLAIN_EVALUATOR.replace(
        line, f"import sys; sys.exit({code!r})\n        {line}", 1
    )
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, platform, source)
    called = "sys.exit()" if code is None else f"sys.exit({code!r})"
    assert error.value.code == f"{step} called {called}"


def test_evaluator_base_exceptions_fail_the_evaluation(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace(
        "text = input.circuit.read_text()",
        "raise GeneratorExit('odd')\n        text = input.circuit.read_text()",
    )
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, platform, source)
    assert str(error.value.code).startswith("verify raised GeneratorExit: odd (evaluator.py, line ")


def test_keyboard_interrupts_are_not_the_evaluators(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace(
        "text = input.circuit.read_text()",
        "raise KeyboardInterrupt\n        text = input.circuit.read_text()",
    )
    with pytest.raises(KeyboardInterrupt):
        run_functions(tmp_path, platform, source)


def test_input_exits_fail_the_evaluation(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace(
        "        circuit: Artifact\n",
        "        circuit: Artifact\n\n"
        "        def __post_init__(self):\n"
        "            raise SystemExit(0)\n",
        1,
    )
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, platform, source)
    assert error.value.code == "Creating the evaluator's `Input` called sys.exit(0)"


def test_notebook_exits_fail_the_import(tmp_path):
    path = write(tmp_path, "import sys\nsys.exit(75)\n")
    with pytest.raises(SystemExit) as error:
        harness.load_notebook(path)
    assert error.value.code == "Importing the evaluator notebook called sys.exit(75)"


def test_outcome_functions_without_input(tmp_path, platform):
    source = """
        def verify():
            return "fine"
    """
    evaluator = check(module_of(tmp_path, source), artifacts=(), metrics=[])
    outcome = harness.evaluate(evaluator, steps=BOTH, artifacts={}, metrics=[])
    assert outcome == harness.Outcome(accepted=True, message="fine")


@pytest.mark.parametrize(
    "returned, expected",
    [
        ("Metrics(fidelity=math.nan, depth=1)", "expected a finite number, got nan"),
        ("Metrics(fidelity='high', depth=1)", "expected a number, got 'high'"),
        ("Metrics(fidelity=1.0, depth=True)", "expected an integer, got True"),
        ("Metrics(fidelity=1.0, depth=2.0)", "expected an integer, got 2.0"),
    ],
)
def test_outcome_bad_metrics(tmp_path, platform, returned, expected):
    source = PLAIN_EVALUATOR.replace(
        "return Metrics(fidelity=0.5, depth=len(input.circuit.read_bytes()))",
        f"import math\n        return {returned}",
    )
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, platform, source)
    assert str(error.value.code).startswith("measure returned an invalid value for the metric `")
    assert str(error.value.code).endswith(expected)


def test_outcome_int_metric_for_float_is_converted(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace("fidelity=0.5", "fidelity=1")
    outcome = run_functions(tmp_path, platform, source)
    assert outcome.metrics["fidelity"] == 1.0
    assert isinstance(outcome.metrics["fidelity"], float)


def test_outcome_measure_must_return_metrics(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace(
        "return Metrics(fidelity=0.5, depth=len(input.circuit.read_bytes()))",
        "return {'fidelity': 0.5, 'depth': 1}",
    )
    with pytest.raises(SystemExit, match="measure must return a `Metrics` instance, not dict"):
        run_functions(tmp_path, platform, source)


def test_outcome_verify_must_return_a_message(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace('return "Looks good"', "return True")
    with pytest.raises(SystemExit, match="verify must return None or a message"):
        run_functions(tmp_path, platform, source)


def test_outcome_messages_are_truncated(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace('return "Looks good"', 'return "x" * 20000')
    outcome = run_functions(tmp_path, platform, source)
    assert len(outcome.message) == harness.MAX_MESSAGE_LENGTH


def test_import_failure_is_reported(tmp_path):
    path = write(tmp_path, "import json\nraise ValueError('broken setup')\n")
    with pytest.raises(SystemExit) as error:
        harness.load_notebook(path)
    assert error.value.code == (
        "Importing the evaluator notebook failed: ValueError: broken setup (evaluator.py, line 2)"
    )


def test_syntax_error_is_reported(tmp_path):
    path = write(tmp_path, "x = 1\ndef broken(:\n")
    with pytest.raises(SystemExit) as error:
        harness.load_notebook(path)
    assert error.value.code == (
        "Importing the evaluator notebook failed: SyntaxError: invalid syntax (evaluator.py, line 2)"
    )


def test_missing_notebook(tmp_path):
    with pytest.raises(SystemExit, match="does not exist"):
        harness.load_notebook(tmp_path / "nope.py")


def test_notebook_directory_is_importable(tmp_path):
    (tmp_path / "helpers.py").write_text("ANSWER = 42\n")
    module = module_of(tmp_path, "from helpers import ANSWER\n")
    assert module.ANSWER == 42


def test_outcome_rejected_from_input(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace(
        "        circuit: Artifact\n",
        "        circuit: Artifact\n\n"
        "        def __post_init__(self):\n"
        "            if not self.circuit.read_bytes():\n"
        "                raise Rejected('Empty circuit')\n",
        1,
    )
    outcome = run_functions(tmp_path, platform, source, body=b"")
    assert outcome == harness.Outcome(accepted=False, message="Empty circuit")


def test_input_errors_are_the_evaluators(tmp_path, platform):
    source = PLAIN_EVALUATOR.replace(
        "        circuit: Artifact\n",
        "        circuit: Artifact\n\n"
        "        def __post_init__(self):\n"
        "            raise KeyError('oops')\n",
        1,
    )
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, platform, source)
    assert str(error.value.code).startswith(
        "Creating the evaluator's `Input` raised KeyError: 'oops' (evaluator.py, line "
    )


def unavailable_artifacts(platform):
    # Nothing is served at this path: every download attempt fails.
    return {"circuit": Artifact.from_url("circuit", f"{platform.url}/files/gone.qasm")}


@pytest.mark.parametrize(
    "verify",
    [
        # The error propagates.
        "text = input.circuit.read_text()",
        # The evaluator turns it into a rejection.
        "try:\n            text = input.circuit.read_text()\n"
        "        except Exception:\n            raise Rejected('unreadable')",
        # Or into an error of its own.
        "try:\n            text = input.circuit.read_text()\n"
        "        except OSError as e:\n            raise ValueError('bad file') from None",
    ],
)
def test_download_failure_is_transient(tmp_path, platform, monkeypatch, verify):
    summary = tmp_path / "summary"
    monkeypatch.setenv(harness.SUMMARY_FILE_ENV, str(summary))
    source = PLAIN_EVALUATOR.replace("text = input.circuit.read_text()", verify)
    evaluator = check(module_of(tmp_path, source))
    with pytest.raises(SystemExit) as error:
        harness.evaluate(
            evaluator, steps=BOTH, artifacts=unavailable_artifacts(platform), metrics=METRICS
        )
    assert error.value.code == harness.EXIT_TRANSIENT
    assert summary.read_text() == (
        "The submitted file for the artifact `circuit` could not be downloaded: HTTP 404"
    )


def test_artifact_download_is_retried(platform):
    from aqora.competitions import ArtifactUnavailable

    artifact = unavailable_artifacts(platform)["circuit"]
    with pytest.raises(ArtifactUnavailable):
        artifact.read_bytes()
    assert platform.gets == ["/files/gone.qasm"] * 3
    assert artifact.unavailable is not None
    # A file that comes back is downloaded on the next access, once.
    platform.files["/files/gone.qasm"] = b"OPENQASM 3;"
    assert artifact.read_bytes() == b"OPENQASM 3;"
    assert artifact.read_text() == "OPENQASM 3;"
    assert len(platform.gets) == 4


def test_competition_artifacts_drive_the_contract(tmp_path, platform):
    platform.files["/files/circuit.qasm"] = b"OPENQASM 3;\nh q;\n"
    notebook = write(tmp_path, PLAIN_EVALUATOR)
    artifacts = json.loads(environ(platform)["AQORA_SUBMISSION_ARTIFACTS"])
    # An artifact the competition no longer has is not passed to Input.
    artifacts["stale"] = {"url": f"{platform.url}/files/stale"}
    env = environ(
        platform,
        AQORA_SUBMISSION_ARTIFACTS=json.dumps(artifacts),
        AQORA_COMPETITION_ARTIFACTS=json.dumps([{"name": "circuit", "content_type": "text/plain"}]),
    )
    outcome, status = harness.run(notebook, env)
    assert outcome.accepted and status == "PASSED"


def test_a_missing_submission_artifact_is_its_own_error(tmp_path, platform):
    notebook = write(tmp_path, PLAIN_EVALUATOR)
    env = environ(
        platform,
        AQORA_COMPETITION_ARTIFACTS=json.dumps([{"name": "circuit"}, {"name": "layout"}]),
    )
    with pytest.raises(SystemExit) as error:
        harness.run(notebook, env)
    assert error.value.code == "The submission has no file for the competition's artifact `layout`"
    assert not platform.requests


def test_the_evaluator_is_checked_against_the_competition(tmp_path, platform):
    notebook = write(tmp_path, PLAIN_EVALUATOR)
    artifacts = json.loads(environ(platform)["AQORA_SUBMISSION_ARTIFACTS"])
    artifacts["layout"] = {"url": f"{platform.url}/files/layout"}
    env = environ(
        platform,
        AQORA_SUBMISSION_ARTIFACTS=json.dumps(artifacts),
        AQORA_COMPETITION_ARTIFACTS=json.dumps([{"name": "circuit"}, {"name": "layout"}]),
    )
    with pytest.raises(SystemExit) as error:
        harness.run(notebook, env)
    assert error.value.code == (
        "The evaluator is out of date with the competition: Input has no field `layout`"
    )


# --- Report ------------------------------------------------------------------


def test_report_payload(platform):
    context = harness.read_context(environ(platform))
    outcome = harness.Outcome(accepted=True, message="ok", metrics={"fidelity": 0.5, "depth": 3})
    assert harness.report(context, outcome) == "PASSED"
    (request,) = platform.requests
    assert request["path"] == "/graphql"
    # In a header, never a GraphQL argument.
    assert request["token"] == "secret-token"
    body = request["body"]
    assert "reportEvaluation(" in body["query"]
    assert body["variables"] == {
        "id": "RXZhbHVhdGlvbjox",
        "accepted": True,
        "message": "ok",
        "metrics": {"fidelity": 0.5, "depth": 3},
    }


def test_report_rejection_sends_no_metrics(platform):
    platform.responses.append((200, {"data": {"reportEvaluation": "REJECTED"}}))
    context = harness.read_context(environ(platform))
    outcome = harness.Outcome(accepted=False, message="nope", metrics={"depth": 1})
    assert harness.report(context, outcome) == "REJECTED"
    assert platform.variables()["metrics"] is None
    assert platform.variables()["accepted"] is False


def test_report_retries_transient_failures(platform):
    platform.responses += [(503, {}), (502, {})]
    context = harness.read_context(environ(platform))
    assert harness.report(context, harness.Outcome(accepted=True)) == "PASSED"
    assert len(platform.requests) == 3


def test_report_gives_up_transiently(platform, tmp_path, monkeypatch, capsys):
    summary = tmp_path / "summary"
    monkeypatch.setenv(harness.SUMMARY_FILE_ENV, str(summary))
    platform.responses += [(500, {})] * 4
    context = harness.read_context(environ(platform))
    with pytest.raises(SystemExit) as error:
        harness.report(context, harness.Outcome(accepted=True))
    assert error.value.code == harness.EXIT_TRANSIENT == 75
    assert len(platform.requests) == 4
    message = "Reporting the evaluation failed after 4 attempts: HTTP 500"
    assert summary.read_text() == message
    assert message in capsys.readouterr().err


def test_report_retries_cut_responses(platform):
    platform.responses += [(200, TRUNCATED), (400, TRUNCATED)]
    context = harness.read_context(environ(platform))
    assert harness.report(context, harness.Outcome(accepted=True)) == "PASSED"
    assert len(platform.requests) == 3


def test_report_retries_internal_server_errors(platform):
    internal = {
        "data": None,
        "errors": [{"message": "db down", "extensions": {"code": "INTERNAL_SERVER_ERROR"}}],
    }
    platform.responses += [(200, internal), (200, internal)]
    context = harness.read_context(environ(platform))
    assert harness.report(context, harness.Outcome(accepted=True)) == "PASSED"
    assert len(platform.requests) == 3

    platform.responses += [(200, internal)] * 4
    with pytest.raises(SystemExit) as error:
        harness.report(context, harness.Outcome(accepted=True))
    assert error.value.code == harness.EXIT_TRANSIENT


def test_exit_transient_without_kubimo(monkeypatch, capsys):
    monkeypatch.delenv(harness.SUMMARY_FILE_ENV, raising=False)
    with pytest.raises(SystemExit) as error:
        harness._exit_transient("storage is down")
    assert error.value.code == 75
    assert "storage is down" in capsys.readouterr().err


def test_exit_transient_truncates_the_summary(tmp_path, monkeypatch):
    summary = tmp_path / "summary"
    monkeypatch.setenv(harness.SUMMARY_FILE_ENV, str(summary))
    with pytest.raises(SystemExit):
        harness._exit_transient("é" * 5000)
    data = summary.read_bytes()
    assert len(data) <= harness.MAX_SUMMARY_BYTES
    assert data.decode().endswith("…")


def test_report_graphql_errors(platform):
    platform.responses.append(
        (
            200,
            {
                "data": None,
                "errors": [
                    {
                        "message": "Invalid metrics: missing `depth`",
                        "extensions": {"code": "INVALID_METRICS"},
                    }
                ],
            },
        )
    )
    context = harness.read_context(environ(platform))
    with pytest.raises(SystemExit) as error:
        harness.report(context, harness.Outcome(accepted=True, metrics={}))
    assert error.value.code == (
        "Reporting the evaluation failed: Invalid metrics: missing `depth` (INVALID_METRICS)"
    )


def test_report_retry_already_taken(platform):
    platform.responses += [
        (503, {}),
        (200, {"errors": [{"message": "not running", "extensions": {"code": "EVALUATION_NOT_RUNNING"}}]}),
    ]
    context = harness.read_context(environ(platform))
    assert harness.report(context, harness.Outcome(accepted=True)) == "UNKNOWN"


def test_report_refuses_insecure_hosts(platform, monkeypatch):
    monkeypatch.setattr(harness, "_is_secure", lambda url: False)
    context = harness.read_context(environ(platform))
    with pytest.raises(SystemExit, match="insecure host"):
        harness.report(context, harness.Outcome(accepted=True))
    assert not platform.requests
    context = harness.read_context(environ(platform, AQORA_ALLOW_INSECURE_HOST="true"))
    assert harness.report(context, harness.Outcome(accepted=True)) == "PASSED"


def test_is_secure():
    assert harness._is_secure("https://aqora.io/graphql")
    assert harness._is_secure("http://127.0.0.1:3000/graphql")
    assert harness._is_secure("http://localhost:3000/graphql")
    assert not harness._is_secure("http://10.0.0.1/graphql")


# --- End to end --------------------------------------------------------------


def run_module(notebook: Path, env: Dict[str, str], cwd: Path) -> subprocess.CompletedProcess:
    full_env = {k: v for k, v in os.environ.items() if not k.startswith("AQORA_")}
    full_env.update(env)
    full_env["PYTHONPATH"] = os.pathsep.join(
        [str(REPO / "python"), full_env.get("PYTHONPATH", "")]
    )
    return subprocess.run(
        [sys.executable, "-m", "aqora.competitions.evaluate", str(notebook)],
        cwd=cwd,
        env=full_env,
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_end_to_end_plain(tmp_path, platform):
    platform.files["/files/circuit.qasm"] = b"OPENQASM 3;\nh q;\n"
    notebook = write(tmp_path, PLAIN_EVALUATOR)
    result = run_module(notebook, environ(platform), tmp_path)
    assert result.returncode == 0, result.stderr
    assert platform.variables() == {
        "id": "RXZhbHVhdGlvbjox",
        "accepted": True,
        "message": "Looks good",
        "metrics": {"fidelity": 0.5, "depth": 17},
    }


def test_end_to_end_failure_message(tmp_path, platform):
    platform.files["/files/circuit.qasm"] = b"OPENQASM 3;"
    notebook = write(tmp_path, PLAIN_EVALUATOR.replace("depth: int", "depth: str"))
    result = run_module(notebook, environ(platform), tmp_path)
    assert result.returncode == 1
    assert result.stderr.strip().splitlines()[-1] == (
        "The evaluator is out of date with the competition: "
        "Metrics.depth must be annotated `int`, not `str`"
    )
    assert not platform.requests


def test_end_to_end_download_failure_is_transient(tmp_path, platform):
    # Nothing served at the artifact's URL.
    notebook = write(tmp_path, PLAIN_EVALUATOR)
    summary = tmp_path / "summary"
    env = environ(platform, KUBIMO_SUMMARY_FILE=str(summary))
    result = run_module(notebook, env, tmp_path)
    assert result.returncode == 75, result.stderr
    message = "The submitted file for the artifact `circuit` could not be downloaded: HTTP 404"
    assert summary.read_text() == message
    assert message in result.stderr
    assert not platform.requests


ENV_EVALUATOR = """
    import json, os, subprocess, sys
    from dataclasses import dataclass
    from aqora.competitions import Artifact

    @dataclass
    class Input:
        circuit: Artifact

    def verify(input: Input):
        names = ["AQORA_EVALUATION_TOKEN", "AQORA_SUBMISSION_ARTIFACTS", "AQORA_EVALUATION_ID"]
        child = subprocess.run(
            [sys.executable, "-c", f"import os, json; print(json.dumps([os.environ.get(n) for n in {names!r}]))"],
            capture_output=True, text=True, check=True,
        )
        return json.dumps({"own": [os.environ.get(n) for n in names], "child": json.loads(child.stdout)})
"""


def test_end_to_end_secrets_leave_the_environment(tmp_path, platform):
    platform.files["/files/circuit.qasm"] = b"OPENQASM 3;"
    notebook = write(tmp_path, ENV_EVALUATOR)
    result = run_module(notebook, environ(platform, AQORA_COMPETITION_METRICS="[]"), tmp_path)
    assert result.returncode == 0, result.stderr
    seen = json.loads(platform.variables()["message"])
    assert seen == {"own": [None] * 3, "child": [None] * 3}
    # The harness still reported with them.
    assert platform.token() == "secret-token"
    assert platform.variables()["id"] == "RXZhbHVhdGlvbjox"


@pytest.fixture
def marimo():
    return pytest.importorskip("marimo")


def test_marimo_contract(tmp_path, marimo):
    module = module_of(tmp_path, MARIMO_EVALUATOR)
    evaluator = check(module)
    assert evaluator.verify is not None


def test_marimo_end_to_end(tmp_path, platform, marimo):
    platform.files["/files/circuit.qasm"] = b"OPENQASM 3;\nqubit q;\nh q;\n"
    notebook = write(tmp_path, MARIMO_EVALUATOR, "notebooks/evaluator.py")
    result = run_module(notebook, environ(platform), tmp_path)
    assert result.returncode == 0, result.stderr
    assert platform.variables()["accepted"] is True
    assert platform.variables()["metrics"] == {"fidelity": 0.875, "depth": 3}


def test_marimo_rejection(tmp_path, platform, marimo):
    platform.files["/files/circuit.qasm"] = b"nope"
    notebook = write(tmp_path, MARIMO_EVALUATOR)
    result = run_module(notebook, environ(platform), tmp_path)
    assert result.returncode == 0, result.stderr
    assert platform.variables()["accepted"] is False
    assert platform.variables()["message"] == "Not a QASM circuit"
    assert platform.variables()["metrics"] is None


def test_marimo_exception_points_at_the_notebook(tmp_path, platform, marimo):
    platform.files["/files/circuit.qasm"] = b"OPENQASM 3;"
    source = MARIMO_EVALUATOR.replace("return text.count", "return 1 / 0 + text.count")
    notebook = write(tmp_path, source)
    result = run_module(notebook, environ(platform), tmp_path)
    assert result.returncode == 1
    last = result.stderr.strip().splitlines()[-1]
    assert last.startswith("measure raised ZeroDivisionError: division by zero (evaluator.py, line ")
    assert not platform.requests


# --- Submission results ------------------------------------------------------


def _result(status, settled=True, metrics=None, evaluation=None):
    return {"status": status, "settled": settled, "metrics": metrics, "evaluation": evaluation}


def test_evaluation_result_from_result():
    result = EvaluationResult.from_result(
        _result(
            "ACCEPTED",
            metrics={"depth": 3},
            evaluation={"kind": "MEASURE", "message": "ok", "attempt": 1},
        )
    )
    assert result == EvaluationResult("ACCEPTED", "ok", {"depth": 3}, "MEASURE", 1, True)
    assert result.settled

    running = {"kind": "VERIFIER", "message": None, "attempt": 0}
    result = EvaluationResult.from_result(_result("RUNNING", settled=False, evaluation=running))
    assert result.status == "RUNNING" and not result.settled
    assert result.kind == "VERIFIER" and result.attempt == 0

    result = EvaluationResult.from_result(_result("SUBMITTED"))
    assert result == EvaluationResult("SUBMITTED", settled=True)
    assert result.kind is None and result.message is None and result.attempt is None

    # The platform's `settled` wins; without it, only queued and running aren't.
    assert EvaluationResult.from_result(_result("DISQUALIFIED")).settled
    assert not EvaluationResult("QUEUED").settled
    assert EvaluationResult("ERROR").settled


def test_submission_settles_once_submitted_and_its_result_settled() -> None:
    from aqora.competitions import Submission

    submission = Submission("S", client=object())  # type: ignore[arg-type]
    submission._data = {"status": "DRAFT", "result": _result("DRAFT")}
    assert not submission.settled
    submission._data = {"status": "SUBMITTED", "result": _result("QUEUED", settled=False)}
    assert not submission.settled
    assert submission.evaluation == EvaluationResult("QUEUED", settled=False)
    rejecting = {"kind": "VERIFIER", "message": "too deep", "attempt": 0}
    submission._data = {"status": "SUBMITTED", "result": _result("REJECTED", evaluation=rejecting)}
    assert submission.settled
    assert submission.evaluation.message == "too deep"


def test_submit_validates_artifacts_before_creating(monkeypatch, tmp_path):
    from aqora.competitions import _submit

    calls = []

    def fake_send(client, query, **variables):
        calls.append(query)
        return {
            "competitionBySlug": {
                "id": "Q29tcGV0aXRpb246MQ==",
                "slug": "c",
                "submissionDeadline": None,
                "maxArtifactSize": 4,
                "artifacts": [{"name": "circuit.qasm", "contentType": "text/plain"}],
            }
        }

    monkeypatch.setattr(_submit, "_send", fake_send)
    with pytest.raises(_submit.SubmissionError, match="no artifact named `layout`") as error:
        _submit.submit("c", {"layout": b"x"}, client=object())
    assert error.value.code == "UNKNOWN_COMPETITION_ARTIFACT"
    assert error.value.extensions["artifacts"] == ["layout"]
    with pytest.raises(_submit.SubmissionError) as error:
        _submit.submit("c", client=object())
    assert error.value.code == "MISSING_SUBMISSION_ARTIFACTS"
    assert error.value.extensions["artifacts"] == ["circuit.qasm"]
    empty = tmp_path / "empty"
    empty.write_bytes(b"")
    with pytest.raises(_submit.SubmissionError, match="is empty") as error:
        _submit.submit("c", {"circuit.qasm": empty}, client=object())
    assert error.value.code == "SUBMISSION_ARTIFACT_EMPTY"
    with pytest.raises(_submit.SubmissionError, match="limit of 4 bytes") as error:
        _submit.submit("c", {"circuit.qasm": b"12345"}, client=object())
    assert error.value.code == "SUBMISSION_ARTIFACT_TOO_LARGE"
    assert error.value.extensions == {
        "artifact": "circuit.qasm",
        "size": 5,
        "maxArtifactSize": 4,
    }
    with pytest.raises(_submit.SubmissionError, match="given twice") as error:
        _submit.submit("c", {"layout": b"x"}, client=object(), layout=b"y")
    assert error.value.code == "DUPLICATE_ARTIFACT"
    assert error.value.extensions == {"artifact": "layout"}
    assert all("createSubmission" not in query for query in calls)


def test_submit_uploads_parts_and_submits(monkeypatch):
    from aqora.competitions import _submit

    monkeypatch.setattr(_submit, "PART_SIZE", 4)
    sent = []
    puts = []

    def fake_send(client, query, **variables):
        sent.append((query.split("(")[0].split()[-1], variables))
        if "competitionBySlug" in query:
            return {
                "competitionBySlug": {
                    "id": "C",
                    "slug": "c",
                    "artifacts": [{"name": "circuit.qasm", "contentType": "text/plain"}],
                }
            }
        if "createSubmissionArtifact" in query:
            return {"createSubmissionArtifact": {"id": "A"}}
        if "createSubmission" in query:
            return {"createSubmission": {"node": {"id": "S"}}}
        if "uploadSubmissionArtifactPart" in query:
            return {"uploadSubmissionArtifactPart": f"http://s3/part{variables['part']}"}
        if "completeSubmissionArtifact" in query:
            return {"completeSubmissionArtifact": {"id": "A"}}
        if "submitSubmission" in query:
            return {
                "submitSubmission": {
                    "id": "S",
                    "status": "SUBMITTED",
                    "result": _result("SUBMITTED"),
                }
            }
        raise AssertionError(query)

    class FakeClient:
        async def s3_put(self, url, body, content_type=None):
            puts.append((url, body))
            return f"etag-{url[-1]}"

    monkeypatch.setattr(_submit, "_send", fake_send)
    submission = _submit.submit("c", {"circuit.qasm": b"0123456789"}, client=FakeClient())
    assert submission.id == "S"
    assert submission.status == "SUBMITTED"
    assert submission.settled
    assert puts == [
        ("http://s3/part0", b"0123"),
        ("http://s3/part1", b"4567"),
        ("http://s3/part2", b"89"),
    ]
    complete = [v for name, v in sent if name == "CompleteSubmissionArtifact"]
    assert complete == [{"submissionArtifactId": "A", "eTags": ["etag-0", "etag-1", "etag-2"]}]
    assert [v["partSize"] for name, v in sent if name == "UploadSubmissionArtifactPart"] == [4, 4, 2]


def test_submit_deletes_the_draft_on_failure(monkeypatch):
    from aqora.competitions import _submit

    sent = []

    def fake_send(client, query, **variables):
        name = query.split("(")[0].split()[-1]
        sent.append(name)
        if name == "CompetitionSubmissionSpec":
            return {"competitionBySlug": {"id": "C", "artifacts": []}}
        if name == "CreateSubmission":
            return {"createSubmission": {"node": {"id": "S"}}}
        if name == "SubmitSubmission":
            raise _submit.SubmissionError(
                "The daily limit of 2 submissions is reached until tomorrow",
                code="SUBMISSION_LIMIT_REACHED",
                extensions={"code": "SUBMISSION_LIMIT_REACHED", "limit": 2},
            )
        return {"deleteSubmission": "S"}

    monkeypatch.setattr(_submit, "_send", fake_send)
    with pytest.raises(_submit.SubmissionError) as error:
        _submit.submit("c", client=object())
    assert error.value.code == "SUBMISSION_LIMIT_REACHED"
    assert error.value.extensions["limit"] == 2
    assert error.value.extensions["submission"] == {"id": "S", "deleted": True}
    assert isinstance(error.value.__cause__, _submit.SubmissionError)
    assert sent == ["CompetitionSubmissionSpec", "CreateSubmission", "SubmitSubmission", "DeleteSubmission"]


def _failing_submit(monkeypatch, failure, delete_fails=False):
    from aqora.competitions import _submit

    sent = []

    def fake_send(client, query, **variables):
        name = query.split("(")[0].split()[-1]
        sent.append(name)
        if name == "CompetitionSubmissionSpec":
            return {"competitionBySlug": {"id": "C", "artifacts": []}}
        if name == "CreateSubmission":
            return {"createSubmission": {"node": {"id": "S"}}}
        if name == "SubmitSubmission":
            raise failure
        if delete_fails:
            raise _submit.SubmissionError("Not a draft", code="SUBMISSION_NOT_A_DRAFT")
        return {"deleteSubmission": "S"}

    monkeypatch.setattr(_submit, "_send", fake_send)
    return sent


def test_submit_names_a_draft_it_could_not_delete(monkeypatch):
    from aqora import ClientError
    from aqora.competitions import _submit

    # Submitted after all, but the response was lost: no draft to delete.
    lost = ClientError("connection reset")
    _failing_submit(monkeypatch, lost, delete_fails=True)
    with pytest.raises(_submit.SubmissionError) as error:
        _submit.submit("c", client=object())
    assert error.value.code is None
    assert error.value.message == "connection reset"
    assert error.value.extensions == {"submission": {"id": "S", "deleted": False}}
    assert error.value.__cause__ is lost


def test_an_interrupted_submit_deletes_its_draft(monkeypatch):
    from aqora.competitions import _submit

    sent = _failing_submit(monkeypatch, KeyboardInterrupt())
    with pytest.raises(KeyboardInterrupt):
        _submit.submit("c", client=object())
    assert sent[-1] == "DeleteSubmission"


def test_waiting_on_a_draft_fails_at_once(monkeypatch):
    from aqora.competitions import _submit

    def refresh(self):
        self._data = {"status": "DRAFT", "result": _result("DRAFT")}
        return self

    monkeypatch.setattr(_submit.Submission, "refresh", refresh)
    monkeypatch.setattr(_submit.time, "sleep", lambda _: pytest.fail("waited on a draft"))
    with pytest.raises(_submit.SubmissionError) as error:
        _submit.Submission("S", client=object()).wait()  # type: ignore[arg-type]
    assert error.value.code == "SUBMISSION_NOT_SUBMITTED"


def test_only_transient_client_errors_are_retried():
    from aqora import ClientError
    from aqora.competitions import _submit

    def client_error(status=None, graphql_errors=None):
        error = ClientError("failed", graphql_errors)
        if status is not None:
            error.status = status
        return error

    assert _submit._is_transient(client_error())  # no answer: a network error
    for status in (500, 502, 503, 408, 429):
        assert _submit._is_transient(client_error(status))
    for status in (400, 401, 403, 404):
        assert not _submit._is_transient(client_error(status))
    assert not _submit._is_transient(client_error(graphql_errors=[{"message": "no"}]))


def test_math_is_finite_guard():
    # `float` metrics must be finite: infinities are refused like NaN.
    with pytest.raises(SystemExit, match="finite"):
        harness._metric_value(Metric("x", "float"), math.inf)


def test_documents_match_the_schema():
    graphql = pytest.importorskip("graphql")
    from aqora.competitions import _submit

    schema = graphql.build_schema((REPO / "schema.graphql").read_text())
    documents = [
        harness.REPORT_EVALUATION_MUTATION,
        _submit.COMPETITION_QUERY,
        _submit.SUBMISSION_QUERY,
        _submit.CREATE_SUBMISSION_MUTATION,
        _submit.CREATE_SUBMISSION_ARTIFACT_MUTATION,
        _submit.UPLOAD_SUBMISSION_ARTIFACT_PART_MUTATION,
        _submit.COMPLETE_SUBMISSION_ARTIFACT_MUTATION,
        _submit.SUBMIT_SUBMISSION_MUTATION,
        _submit.DELETE_SUBMISSION_MUTATION,
    ]
    for document in documents:
        assert graphql.validate(schema, graphql.parse(document)) == []


def test_submission_exposes_its_score() -> None:
    from aqora.competitions import Submission

    submission = Submission("U3VibWlzc2lvbjox", client=object())  # type: ignore[arg-type]
    submission._data = {"status": "SUBMITTED", "score": 7, "result": _result("ACCEPTED")}
    assert submission.score == 7.0
    assert "score=7.0" in repr(submission)
    submission._data = {"status": "SUBMITTED", "score": None, "result": _result("ACCEPTED")}
    assert submission.score is None


class _FlakyClient:
    def __init__(self, failures: int) -> None:
        self.failures = failures
        self.puts = 0

    async def s3_put(self, url, body, content_type=None):
        from aqora import ClientError

        self.puts += 1
        if self.puts <= self.failures:
            raise ClientError("connection reset")
        return "etag"


def test_part_uploads_are_retried(monkeypatch):
    from aqora import ClientError
    from aqora.competitions import _submit

    monkeypatch.setattr(_submit, "PART_UPLOAD_RETRY_DELAYS", (0.0, 0.0))
    client = _FlakyClient(failures=2)
    assert _submit._put_part(client, "http://s3/part0", b"x") == "etag"
    assert client.puts == 3
    client = _FlakyClient(failures=3)
    with pytest.raises(ClientError):
        _submit._put_part(client, "http://s3/part0", b"x")
    assert client.puts == 3


def test_wait_retries_transient_polling_errors(monkeypatch):
    from aqora import ClientError
    from aqora.competitions import _submit

    monkeypatch.setattr(_submit.time, "sleep", lambda _: None)
    settled = {"status": "SUBMITTED", "result": _result("ACCEPTED", metrics={"depth": 3})}
    pending = {"status": "SUBMITTED", "result": _result("RUNNING", settled=False)}
    polls = [pending, ClientError("connection refused"), _submit.SubmissionError(
        "oops", code="INTERNAL_SERVER_ERROR"
    ), settled]

    def refresh(self):
        item = polls.pop(0)
        if isinstance(item, BaseException):
            raise item
        self._data = item
        return self

    monkeypatch.setattr(_submit.Submission, "refresh", refresh)
    submission = _submit.Submission("S", client=object())  # type: ignore[arg-type]
    assert submission.wait(poll_interval=0) == EvaluationResult(
        "ACCEPTED", metrics={"depth": 3}, settled=True
    )
    assert not polls

    # A refusal is not retried.
    polls[:] = [_submit.SubmissionError("no", code="SUBMISSION_NOT_FOUND")]
    with pytest.raises(_submit.SubmissionError):
        submission.wait(poll_interval=0)

    # Nor is a platform that stays down.
    monkeypatch.setattr(_submit, "POLL_MAX_FAILURES", 3)
    polls[:] = [ClientError("down")] * 3
    with pytest.raises(ClientError):
        submission.wait(poll_interval=0)
    assert not polls


def test_an_unknown_protocol_is_refused(platform):
    with pytest.raises(SystemExit, match="update the `aqora`"):
        harness.read_context(environ(platform, AQORA_EVALUATION_PROTOCOL="2"))
