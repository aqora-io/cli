"""`aqora.competitions`: the evaluator contract, the evaluation harness and submissions.

The platform is played by a local `http.server` serving submitted files and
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

from aqora.competitions import EvaluationResult, Rejected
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
                        "authorization": self.headers.get("Authorization"),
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
    monkeypatch.setattr(harness, "RETRY_DELAYS", (0.0, 0.0, 0.0))
    monkeypatch.setattr(harness, "DOWNLOAD_RETRY_DELAYS", (0.0, 0.0))


CIRCUIT = "circuit.qasm"


def environ(platform: FakePlatform, **overrides: str) -> Dict[str, str]:
    env = {
        "AQORA_URL": platform.url,
        "AQORA_EVALUATION_PROTOCOL": "2",
        "AQORA_EVALUATION_ID": "RXZhbHVhdGlvbjox",
        "AQORA_EVALUATION_TOKEN": "secret-token",
        "AQORA_EVALUATION_KIND": "verifier",
        "AQORA_EVALUATION_STEPS": "verify,measure",
        "AQORA_SUBMISSION_ID": "U3VibWlzc2lvbjox",
        "AQORA_COMPETITION_ID": "Q29tcGV0aXRpb246MQ==",
        "AQORA_SUBMISSION_ARTIFACTS": json.dumps(
            {
                CIRCUIT: {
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


# An evaluator as the platform's template writes them: its own `Rejected`,
# and functions of the submission's directory. `fidelity` says whether it was
# a practice run.
PLAIN_EVALUATOR = """
    from dataclasses import dataclass
    from pathlib import Path

    class Rejected(Exception):
        pass

    @dataclass
    class Metrics:
        fidelity: float
        depth: int

    def verify(submission: Path, practice_run: bool = True):
        text = (submission / "circuit.qasm").read_text()
        if "OPENQASM" not in text:
            raise Rejected("Not a QASM circuit")
        return "Looks good"

    def measure(submission: Path, practice_run: bool = True) -> Metrics:
        depth = len((submission / "circuit.qasm").read_bytes())
        return Metrics(fidelity=0.25 if practice_run else 0.5, depth=depth)
"""

MARIMO_EVALUATOR = """
    # /// script
    # requires-python = ">=3.11"
    # dependencies = ["aqora>=0.41", "marimo>=0.23"]
    # ///
    import marimo
    app = marimo.App()

    with app.setup:
        from dataclasses import dataclass
        from pathlib import Path

        import marimo as mo

        class Rejected(Exception):
            \"\"\"Rejects a submission, for the reason the competitor reads.\"\"\"

    @app.class_definition
    @dataclass
    class Metrics:
        fidelity: float
        depth: int

    @app.function
    def verify(submission: Path, practice_run: bool = True) -> str | None:
        if "OPENQASM" not in (submission / "circuit.qasm").read_text():
            raise Rejected("Not a QASM circuit")
        return None

    @app.function
    def measure(submission: Path, practice_run: bool = True) -> Metrics:
        text = (submission / "circuit.qasm").read_text()
        return Metrics(fidelity=0.875 if not practice_run else 0.0, depth=depth_of(text))

    @app.function
    def depth_of(text: str) -> int:
        return text.count(";")

    @app.cell
    def _():
        raise RuntimeError("cells must not run in an evaluation")

    if __name__ == "__main__":
        app.run()
"""

# --- Rejected ----------------------------------------------------------------


def test_rejected_message():
    assert str(Rejected("too deep")) == "too deep"
    assert Rejected("too deep").reason == "too deep"


# --- Environment -------------------------------------------------------------


def test_read_context(platform):
    context = harness.read_context(environ(platform))
    assert context.steps == {"verify", "measure"}
    assert context.graphql_url == f"{platform.url}/graphql"
    assert list(context.artifacts) == [CIRCUIT]
    assert context.artifacts[CIRCUIT].content_type == "text/plain"
    assert context.artifacts[CIRCUIT].size == 13
    assert context.metrics == [Metric("fidelity", "float"), Metric("depth", "integer")]
    assert not context.allow_insecure_host
    # The URL's signature stays out of logs.
    assert "X-Amz-Signature" not in repr(context.artifacts[CIRCUIT])


def test_read_context_competition_artifacts(platform):
    assert harness.read_context(environ(platform)).competition_artifacts is None
    env = environ(
        platform,
        AQORA_COMPETITION_ARTIFACTS=json.dumps(
            [
                {"name": CIRCUIT, "content_type": "text/plain", "optional": False},
                {"name": "layout.json", "optional": True},
            ]
        ),
    )
    assert harness.read_context(env).competition_artifacts == [
        harness.CompetitionArtifact(CIRCUIT, "text/plain", optional=False),
        harness.CompetitionArtifact("layout.json", None, optional=True),
    ]
    with pytest.raises(SystemExit, match="bad artifact"):
        harness.read_context(environ(platform, AQORA_COMPETITION_ARTIFACTS='[{"x": 1}]'))


def test_read_context_accepts_bare_urls(platform):
    env = environ(platform, AQORA_SUBMISSION_ARTIFACTS=json.dumps({"c.qasm": "http://x/c"}))
    artifact = harness.read_context(env).artifacts["c.qasm"]
    assert artifact.url == "http://x/c"
    assert artifact.size is None


@pytest.mark.parametrize("name", ["../evil.py", "a/b", ".env", "", "/etc/passwd"])
def test_read_context_refuses_names_that_are_not_file_names(platform, name):
    # Each file is written under its artifact's name.
    env = environ(platform, AQORA_SUBMISSION_ARTIFACTS=json.dumps({name: "http://x/c"}))
    with pytest.raises(SystemExit, match="bad artifact name"):
        harness.read_context(env)
    env = environ(platform, AQORA_COMPETITION_ARTIFACTS=json.dumps([{"name": name}]))
    with pytest.raises(SystemExit, match="bad artifact name"):
        harness.read_context(env)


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


@pytest.mark.parametrize("protocol", ["1", "3", None])
def test_other_protocols_are_refused(platform, protocol):
    env = environ(platform)
    if protocol is None:
        del env["AQORA_EVALUATION_PROTOCOL"]
    else:
        env["AQORA_EVALUATION_PROTOCOL"] = protocol
    with pytest.raises(SystemExit, match="update the `aqora`"):
        harness.read_context(env)


# --- Contract ----------------------------------------------------------------

METRICS = [Metric("fidelity", "float"), Metric("depth", "integer")]


BOTH = ("verify", "measure")


def check(module, steps=BOTH, metrics=METRICS):
    return harness.check_contract(module, steps=steps, metrics=metrics)


def drift(tmp_path, source, **kwargs) -> str:
    module = module_of(tmp_path, source)
    with pytest.raises(SystemExit) as error:
        check(module, **kwargs)
    message = str(error.value.code)
    assert message.startswith("The evaluator is out of date with the competition: ")
    return message.split(": ", 1)[1]


def test_contract_accepts_the_plain_evaluator(tmp_path):
    evaluator = check(module_of(tmp_path, PLAIN_EVALUATOR))
    assert evaluator.verify is not None and evaluator.measure is not None
    assert evaluator.metrics_cls.__name__ == "Metrics"


def test_contract_accepts_string_annotations(tmp_path):
    source = "from __future__ import annotations\n" + textwrap.dedent(PLAIN_EVALUATOR)
    check(module_of(tmp_path, source))


def test_contract_ignores_an_input_dataclass(tmp_path):
    # Artifacts are files of the submission's directory now: nothing to check.
    source = PLAIN_EVALUATOR + """
    @dataclass
    class Input:
        something: str
"""
    check(module_of(tmp_path, source))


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


def test_contract_metrics_must_be_a_dataclass(tmp_path):
    source = """
        class Metrics:
            depth: int
    """
    assert drift(tmp_path, source) == "`Metrics` must be a dataclass"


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


def test_contract_rejections(tmp_path):
    own = check(module_of(tmp_path, PLAIN_EVALUATOR))
    assert len(own.rejections) == 2 and Rejected in own.rejections
    imported = check(
        module_of(tmp_path, "from aqora.competitions import Rejected\n", "imported.py"),
        metrics=[],
    )
    assert imported.rejections == (Rejected,)
    # A `Rejected` that is no exception class doesn't reject.
    odd = check(module_of(tmp_path, "Rejected = 'no'\n", "odd.py"), metrics=[])
    assert odd.rejections == (Rejected,)


# --- Evaluation outcomes -----------------------------------------------------


def submission_of(tmp_path: Path, files: Dict[str, bytes]) -> Path:
    directory = tmp_path / "submission"
    directory.mkdir(exist_ok=True)
    for name, content in files.items():
        (directory / name).write_bytes(content)
    return directory


def run_functions(tmp_path, source, *, steps=BOTH, body=b"OPENQASM 3;\nh q;\n", metrics=METRICS):
    submission = submission_of(tmp_path, {CIRCUIT: body})
    evaluator = check(module_of(tmp_path, source), steps=steps, metrics=metrics)
    return harness.evaluate(evaluator, steps=steps, submission=submission, metrics=metrics)


def test_outcome_passed(tmp_path):
    outcome = run_functions(tmp_path, PLAIN_EVALUATOR)
    # Not a practice run: `fidelity` is 0.5.
    assert outcome == harness.Outcome(
        accepted=True, message="Looks good", metrics={"fidelity": 0.5, "depth": 17}
    )


def test_outcome_rejected(tmp_path):
    outcome = run_functions(tmp_path, PLAIN_EVALUATOR, body=b"garbage")
    assert outcome == harness.Outcome(accepted=False, message="Not a QASM circuit")


def test_outcome_rejected_by_aqoras_rejected(tmp_path):
    source = PLAIN_EVALUATOR.replace(
        "raise Rejected(", "from aqora.competitions import Rejected as AqoraRejected\n"
        "            raise AqoraRejected("
    )
    outcome = run_functions(tmp_path, source, body=b"garbage")
    assert outcome == harness.Outcome(accepted=False, message="Not a QASM circuit")


def test_outcome_rejected_without_a_reason(tmp_path):
    source = PLAIN_EVALUATOR.replace('raise Rejected("Not a QASM circuit")', "raise Rejected")
    outcome = run_functions(tmp_path, source, body=b"garbage")
    assert outcome == harness.Outcome(accepted=False, message="The submission was rejected")


def test_outcome_rejected_from_measure(tmp_path):
    source = PLAIN_EVALUATOR.replace(
        "depth = len(", "raise Rejected('too deep')\n        depth = len("
    )
    outcome = run_functions(tmp_path, source)
    assert outcome == harness.Outcome(accepted=False, message="too deep")


def test_outcome_measure_skips_verify(tmp_path):
    outcome = run_functions(tmp_path, PLAIN_EVALUATOR, steps=("measure",), body=b"garbage")
    assert outcome.accepted and outcome.metrics == {"fidelity": 0.5, "depth": 7}
    assert outcome.message is None


def test_outcome_verify_only_skips_measure(tmp_path):
    source = PLAIN_EVALUATOR.replace(
        "depth = len(", "raise AssertionError('not called')\n        depth = len("
    )
    outcome = run_functions(tmp_path, source, steps=("verify",))
    assert outcome == harness.Outcome(accepted=True, message="Looks good")


def test_outcome_without_metrics_does_not_measure(tmp_path):
    source = """
        def verify(submission):
            return None

        def measure(submission):
            raise AssertionError("not called")
    """
    outcome = run_functions(tmp_path, source, metrics=[])
    assert outcome == harness.Outcome(accepted=True)


@pytest.mark.parametrize(
    "signature, expected",
    [
        # `practice_run=False` only when the function takes it.
        ("(submission)", {}),
        ("(submission, practice_run=True)", {"practice_run": False}),
        ("(submission, *, practice_run=True)", {"practice_run": False}),
        ("(submission, **options)", {"practice_run": False}),
        ("(*args, **kwargs)", {"practice_run": False}),
        ("(submission, practice_run=True, /)", {}),
    ],
)
def test_functions_are_called_with_what_they_take(tmp_path, signature, expected):
    namespace: Dict[str, Any] = {}
    exec(f"def verify{signature}: pass", namespace)
    assert harness._arguments(namespace["verify"], tmp_path) == ((tmp_path,), expected)


def test_functions_without_parameters_get_nothing(tmp_path):
    source = """
        def verify():
            return "fine"
    """
    outcome = run_functions(tmp_path, source, metrics=[])
    assert outcome == harness.Outcome(accepted=True, message="fine")


def test_the_submission_directory_holds_the_files(tmp_path):
    source = """
        def verify(submission, practice_run=True):
            return ",".join(sorted(p.name for p in submission.iterdir()))
    """
    outcome = run_functions(tmp_path, source, steps=("verify",), metrics=[])
    assert outcome.message == CIRCUIT


def test_outcome_exception(tmp_path, capsys):
    source = PLAIN_EVALUATOR.replace(
        'text = (submission / "circuit.qasm").read_text()',
        'text = (submission / "circuit.qasm").read_text()\n        1 / 0',
    )
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, source)
    assert error.value.code == (
        "verify raised ZeroDivisionError: division by zero (evaluator.py, line 15)"
    )
    assert "Traceback" in capsys.readouterr().err


def test_a_missing_file_is_the_evaluators_error(tmp_path):
    # E.g. an optional artifact the evaluator didn't expect to be absent.
    source = PLAIN_EVALUATOR.replace('"circuit.qasm").read_text()', '"layout.json").read_text()')
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, source)
    assert str(error.value.code).startswith("verify raised FileNotFoundError: ")


@pytest.mark.parametrize("code", [None, 0, 75, "bye"])
@pytest.mark.parametrize("step", ["verify", "measure"])
def test_evaluator_exits_fail_the_evaluation(tmp_path, step, code):
    # Not the harness's own exit status: 0 would look reported, 75 retried.
    line = 'text = (submission / "circuit.qasm").read_text()' if step == "verify" else "depth = len("
    source = PLAIN_EVALUATOR.replace(
        line, f"import sys; sys.exit({code!r})\n        {line}", 1
    )
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, source)
    called = "sys.exit()" if code is None else f"sys.exit({code!r})"
    assert error.value.code == f"{step} called {called}"


def test_evaluator_base_exceptions_fail_the_evaluation(tmp_path):
    source = PLAIN_EVALUATOR.replace(
        'text = (submission / "circuit.qasm").read_text()',
        "raise GeneratorExit('odd')",
    )
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, source)
    assert str(error.value.code).startswith("verify raised GeneratorExit: odd (evaluator.py, line ")


def test_keyboard_interrupts_are_not_the_evaluators(tmp_path):
    source = PLAIN_EVALUATOR.replace(
        'text = (submission / "circuit.qasm").read_text()',
        "raise KeyboardInterrupt",
    )
    with pytest.raises(KeyboardInterrupt):
        run_functions(tmp_path, source)


def test_notebook_exits_fail_the_import(tmp_path):
    path = write(tmp_path, "import sys\nsys.exit(75)\n")
    with pytest.raises(SystemExit) as error:
        harness.load_notebook(path)
    assert error.value.code == "Importing the evaluator notebook called sys.exit(75)"


@pytest.mark.parametrize(
    "returned, expected",
    [
        ("Metrics(fidelity=math.nan, depth=1)", "expected a finite number, got nan"),
        ("Metrics(fidelity='high', depth=1)", "expected a number, got 'high'"),
        ("Metrics(fidelity=1.0, depth=True)", "expected an integer, got True"),
        ("Metrics(fidelity=1.0, depth=2.0)", "expected an integer, got 2.0"),
    ],
)
def test_outcome_bad_metrics(tmp_path, returned, expected):
    source = PLAIN_EVALUATOR.replace(
        "return Metrics(fidelity=0.25 if practice_run else 0.5, depth=depth)",
        f"import math\n        return {returned}",
    )
    with pytest.raises(SystemExit) as error:
        run_functions(tmp_path, source)
    assert str(error.value.code).startswith("measure returned an invalid value for the metric `")
    assert str(error.value.code).endswith(expected)


def test_outcome_int_metric_for_float_is_converted(tmp_path):
    source = PLAIN_EVALUATOR.replace("else 0.5", "else 1")
    outcome = run_functions(tmp_path, source)
    assert outcome.metrics["fidelity"] == 1.0
    assert isinstance(outcome.metrics["fidelity"], float)


def test_outcome_measure_must_return_metrics(tmp_path):
    source = PLAIN_EVALUATOR.replace(
        "return Metrics(fidelity=0.25 if practice_run else 0.5, depth=depth)",
        "return {'fidelity': 0.5, 'depth': 1}",
    )
    with pytest.raises(SystemExit, match="measure must return a `Metrics` instance, not dict"):
        run_functions(tmp_path, source)


def test_outcome_verify_must_return_a_message(tmp_path):
    source = PLAIN_EVALUATOR.replace('return "Looks good"', "return True")
    with pytest.raises(SystemExit, match="verify must return None or a message"):
        run_functions(tmp_path, source)


def test_outcome_messages_are_truncated(tmp_path):
    source = PLAIN_EVALUATOR.replace('return "Looks good"', 'return "x" * 20000')
    outcome = run_functions(tmp_path, source)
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


# --- The submission's files --------------------------------------------------


def files_of(platform, **names: str) -> Dict[str, harness.SubmittedFile]:
    return {
        name: harness.SubmittedFile(name, f"{platform.url}/files/{path}?sig=1")
        for name, path in names.items()
    }


def test_download_submission(platform, tmp_path):
    platform.files["/files/a"] = b"OPENQASM 3;"
    platform.files["/files/b"] = b"{}"
    directory = harness.download_submission(
        {**files_of(platform, **{CIRCUIT: "a"}), **files_of(platform, **{"layout.json": "b"})},
        tmp_path / "submission",
    )
    assert sorted(p.name for p in directory.iterdir()) == [CIRCUIT, "layout.json"]
    assert (directory / CIRCUIT).read_bytes() == b"OPENQASM 3;"


def test_downloads_are_retried(platform, tmp_path, monkeypatch):
    summary = tmp_path / "summary"
    monkeypatch.setenv(harness.SUMMARY_FILE_ENV, str(summary))
    with pytest.raises(SystemExit) as error:
        harness.download_submission(files_of(platform, **{CIRCUIT: "gone"}), tmp_path / "s")
    # Never the contestant's fault: the platform runs the evaluation again.
    assert error.value.code == harness.EXIT_TRANSIENT
    assert platform.gets == ["/files/gone?sig=1"] * 3
    assert summary.read_text() == (
        "The submitted file for the artifact `circuit.qasm` could not be downloaded: HTTP 404"
    )


def test_optional_artifacts_may_be_missing(tmp_path, platform):
    platform.files["/files/circuit.qasm"] = b"OPENQASM 3;\nh q;\n"
    notebook = write(tmp_path, """
        def verify(submission, practice_run=True):
            return ",".join(sorted(p.name for p in submission.iterdir()))
    """)
    artifacts = json.loads(environ(platform)["AQORA_SUBMISSION_ARTIFACTS"])
    # A file the evaluator doesn't read is not downloaded.
    artifacts["stale.txt"] = {"url": f"{platform.url}/files/stale"}
    env = environ(
        platform,
        AQORA_COMPETITION_METRICS="[]",
        AQORA_SUBMISSION_ARTIFACTS=json.dumps(artifacts),
        AQORA_COMPETITION_ARTIFACTS=json.dumps(
            [
                {"name": CIRCUIT, "content_type": "text/plain", "optional": False},
                {"name": "layout.json", "content_type": "application/json", "optional": True},
            ]
        ),
    )
    outcome, status = harness.run(notebook, env)
    assert outcome == harness.Outcome(accepted=True, message=CIRCUIT)
    assert status == "PASSED"
    assert all("stale" not in get for get in platform.gets)


def test_a_missing_submission_artifact_is_its_own_error(tmp_path, platform):
    notebook = write(tmp_path, PLAIN_EVALUATOR)
    env = environ(
        platform,
        AQORA_COMPETITION_ARTIFACTS=json.dumps([{"name": CIRCUIT}, {"name": "layout.json"}]),
    )
    with pytest.raises(SystemExit) as error:
        harness.run(notebook, env)
    assert error.value.code == (
        "The submission has no file for the competition's artifact `layout.json`"
    )
    assert not platform.requests
    assert not platform.gets


def test_the_submission_directory_goes_once_evaluated(tmp_path, platform):
    platform.files["/files/circuit.qasm"] = b"OPENQASM 3;"
    notebook = write(tmp_path, """
        def verify(submission, practice_run=True):
            return str(submission)
    """)
    outcome, _ = harness.run(notebook, environ(platform, AQORA_COMPETITION_METRICS="[]"))
    submission = Path(outcome.message)
    assert submission.name == "submission"
    # Not next to the notebook, which may be read-only.
    assert tmp_path not in submission.parents
    assert not submission.exists()


def test_the_evaluator_is_checked_before_downloading(tmp_path, platform):
    notebook = write(tmp_path, PLAIN_EVALUATOR.replace("depth: int", "depth: str"))
    with pytest.raises(SystemExit, match="Metrics.depth must be annotated `int`"):
        harness.run(notebook, environ(platform))
    assert not platform.gets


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
    message = "The submitted file for the artifact `circuit.qasm` could not be downloaded: HTTP 404"
    assert summary.read_text() == message
    assert message in result.stderr
    assert not platform.requests


ENV_EVALUATOR = """
    import json, os, subprocess, sys

    def verify(submission, practice_run=True):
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


def test_marimo_practice_run(tmp_path, marimo):
    # Competitors run the notebook as is: its last cell evaluates `submission/`.
    notebook = write(tmp_path, MARIMO_EVALUATOR.replace(
        'raise RuntimeError("cells must not run in an evaluation")',
        'print("practice", verify(Path("submission")), measure(Path("submission")))',
    ))
    submission_of(tmp_path, {CIRCUIT: b"OPENQASM 3;\nh q;\n"})
    result = subprocess.run(
        [sys.executable, str(notebook)], cwd=tmp_path, capture_output=True, text=True, timeout=120
    )
    assert result.returncode == 0, result.stderr
    assert "practice None Metrics(fidelity=0.0, depth=2)" in result.stdout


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



def _recording_submit(monkeypatch, artifacts):
    """`submit` against a competition with `artifacts`, recording the files
    it uploads by name."""
    from aqora.competitions import _submit

    uploaded: Dict[str, bytes] = {}

    def fake_send(client, query, **variables):
        name = query.split("(")[0].split()[-1]
        if name == "CompetitionSubmissionSpec":
            return {"competitionBySlug": {"id": "C", "slug": "c", "artifacts": artifacts}}
        if name == "CreateSubmission":
            return {"createSubmission": {"node": {"id": "S"}}}
        if name == "SubmitSubmission":
            return {"submitSubmission": {"id": "S", "status": "SUBMITTED"}}
        raise AssertionError(name)

    def fake_upload(client, submission_id, name, source):
        uploaded[name] = Path(source).read_bytes()

    monkeypatch.setattr(_submit, "_send", fake_send)
    monkeypatch.setattr(_submit, "_upload", fake_upload)
    return uploaded


ARTIFACTS = [
    {"name": CIRCUIT, "contentType": "text/plain", "optional": False},
    {"name": "report.pdf", "contentType": "application/pdf", "optional": True},
]


def test_submit_a_directory(monkeypatch, tmp_path):
    from aqora.competitions import _submit

    uploaded = _recording_submit(monkeypatch, ARTIFACTS)
    directory = submission_of(tmp_path, {CIRCUIT: b"OPENQASM 3;", ".DS_Store": b"x"})
    (directory / ".ipynb_checkpoints").mkdir()
    submission = _submit.submit("c", directory, client=object())
    assert submission.id == "S"
    # Hidden files are left out, and the optional artifact may be missing.
    assert uploaded == {CIRCUIT: b"OPENQASM 3;"}

    uploaded.clear()
    report = tmp_path / "write-up.pdf"
    report.write_bytes(b"%PDF")
    _submit.submit("c", str(directory), client=object(), **{"report.pdf": report})
    assert uploaded == {CIRCUIT: b"OPENQASM 3;", "report.pdf": b"%PDF"}


def test_submit_a_directory_with_other_files(monkeypatch, tmp_path):
    from aqora.competitions import _submit

    _recording_submit(monkeypatch, ARTIFACTS)
    directory = submission_of(tmp_path, {"circut.qasm": b"OPENQASM 3;"})
    (directory / "notes").mkdir()
    with pytest.raises(_submit.SubmissionError) as error:
        _submit.submit("c", directory, client=object())
    assert error.value.code == "UNKNOWN_COMPETITION_ARTIFACT"
    assert error.value.extensions["artifacts"] == ["circut.qasm", "notes/"]
    # The message names what was expected, which catches the typo.
    assert "`circuit.qasm`, `report.pdf`" in error.value.message

    (directory / "circut.qasm").rename(directory / "report.pdf")
    (directory / "notes").rmdir()
    with pytest.raises(_submit.SubmissionError) as error:
        _submit.submit("c", directory, client=object())
    assert error.value.code == "MISSING_SUBMISSION_ARTIFACTS"
    assert error.value.extensions["artifacts"] == [CIRCUIT]

    with pytest.raises(_submit.SubmissionError, match="given twice"):
        _submit.submit("c", directory, client=object(), **{"report.pdf": b"x"})

    with pytest.raises(NotADirectoryError):
        _submit.submit("c", directory / "report.pdf", client=object())


# --- API keys ----------------------------------------------------------------


def _viewer_authorization(platform, cwd: Path, env: Dict[str, str]) -> Optional[str]:
    """The `Authorization` a default `aqora.Client` sends from `cwd`."""
    script = textwrap.dedent(
        """
        import asyncio
        from aqora import Client

        async def main():
            client = Client()
            await client.authenticate()
            await client.send("query { viewer { id } }")

        asyncio.run(main())
        """
    )
    full_env = {k: v for k, v in os.environ.items() if not k.startswith("AQORA_")}
    full_env.update(env)
    full_env["AQORA_ALLOW_INSECURE_HOST"] = "true"
    full_env["AQORA_CONFIG_HOME"] = str(cwd / "config")
    platform.responses.append((200, {"data": {"viewer": {"id": "1"}}}))
    result = subprocess.run(
        [sys.executable, "-c", script], cwd=cwd, env=full_env, capture_output=True, text=True, timeout=60
    )
    assert result.returncode == 0, result.stderr
    return platform.requests[-1]["authorization"]


def test_the_client_uses_aqora_api_key(platform, tmp_path):
    env = {"AQORA_URL": platform.url, "AQORA_API_KEY": "aq.from-env"}
    assert _viewer_authorization(platform, tmp_path, env) == "Bearer aq.from-env"


def test_the_client_reads_a_kits_dotenv(platform, tmp_path):
    # `python evaluator.py` in a kit, which nothing loads `.env` for.
    (tmp_path / ".env").write_text(
        f"# Your key: never share or commit it.\nAQORA_URL={platform.url}\nAQORA_API_KEY=aq.kit\n"
    )
    nested = tmp_path / "notebooks"
    nested.mkdir()
    assert _viewer_authorization(platform, nested, {}) == "Bearer aq.kit"
    # The environment wins.
    env = {"AQORA_API_KEY": "aq.from-env"}
    assert _viewer_authorization(platform, nested, env) == "Bearer aq.from-env"
