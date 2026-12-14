"""Run a competition's evaluator notebook on a submission and report the result.

The platform runs this as `python -m aqora.competitions.evaluate NOTEBOOK`
from the workspace root, in the notebook's environment. The notebook is
imported, not run: only its setup block and its `@app.function` /
`@app.class_definition` definitions execute, never its cells.

Its contract with the competition:

- `Input`: a dataclass with one `Artifact` field per competition artifact.
- `Metrics`: a dataclass with one field per competition metric, typed `int`,
  `float`, `bool` or `str` after the metric's kind.
- `verify(input)`: accepts the submission by returning (optionally a message
  for the contestant), rejects it by raising `Rejected(reason)`.
- `measure(input) -> Metrics`: measures the submission.

`AQORA_EVALUATION_STEPS` says which of them the run calls: `verify`,
`measure`, or `verify,measure` (measuring only a submission `verify`
accepted). Measuring only happens for a competition with metrics.

Exit statuses (the platform runs this as a kubimo NotebookJob in module mode):

- 0: the result was reported.
- 1, with a message (`SystemExit("...")`): the evaluation failed for good
  (a broken or out-of-date evaluator, a refused report); the message says why.
  Evaluator code that calls `sys.exit` fails it this way too, whatever the
  code it exits with.
- 75 (`EX_TEMPFAIL`): a transient infrastructure failure (a submitted file
  that could not be downloaded, a report the platform did not take after its
  retries); the platform runs the evaluation again. The message is written to
  the file named by `KUBIMO_SUMMARY_FILE` (kubimo's termination message) and
  to stderr.

Environment, besides the evaluation's own (`AQORA_URL`, `AQORA_EVALUATION_ID`,
`AQORA_EVALUATION_TOKEN`, `AQORA_EVALUATION_STEPS`, `AQORA_SUBMISSION_ID`,
`AQORA_COMPETITION_ID`, `AQORA_SUBMISSION_ARTIFACTS`,
`AQORA_COMPETITION_METRICS`): `AQORA_COMPETITION_ARTIFACTS`, optional, a JSON
array of the competition's artifacts in order (`{"name", "content_type"}`),
which `Input` is checked against; without it, against the submission's.
`AQORA_EVALUATION_TOKEN`, `AQORA_EVALUATION_ID` and
`AQORA_SUBMISSION_ARTIFACTS` are removed from the process environment once
read, so nothing the evaluator spawns inherits them.

The harness itself uses only the standard library, but it is part of the
`aqora` package, whose `__init__` loads the native `aqora` extension: the
evaluator's environment needs the `aqora-cli` package installed.

Evaluators must never execute submitted code: they read, parse and measure
the submitted files only.
"""

from __future__ import annotations

import dataclasses
import http.client
import importlib.util
import inspect
import ipaddress
import json
import math
import os
import socket
import sys
import time
import traceback
import typing
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from types import ModuleType
from typing import (
    Any,
    Callable,
    Collection,
    Dict,
    FrozenSet,
    List,
    Mapping,
    MutableMapping,
    Optional,
    Sequence,
    Tuple,
)

from ._artifact import Artifact, ArtifactUnavailable, Rejected

__all__ = [
    "EXIT_TRANSIENT",
    "EvaluationContext",
    "Metric",
    "Outcome",
    "check_contract",
    "evaluate",
    "load_notebook",
    "main",
    "read_context",
    "report",
    "run",
]

OUT_OF_DATE = "The evaluator is out of date with the competition"

#: The exit status of a transient failure (`EX_TEMPFAIL`): kubimo reports it as
#: a `TransientError`, which the platform retries.
EXIT_TRANSIENT = 75

#: Where kubimo's module mode reads a failed run's message from.
SUMMARY_FILE_ENV = "KUBIMO_SUMMARY_FILE"

# The longest summary kubimo keeps, in bytes.
MAX_SUMMARY_BYTES = 2048

#: Removed from the environment once read: secrets, and what only the harness
#: needs, which nothing the evaluator spawns should inherit.
SCRUBBED_ENV = ("AQORA_EVALUATION_TOKEN", "AQORA_SUBMISSION_ARTIFACTS", "AQORA_EVALUATION_ID")

# The longest message the platform accepts.
MAX_MESSAGE_LENGTH = 10_000

METRIC_TYPES: Dict[str, type] = {
    "integer": int,
    "float": float,
    "boolean": bool,
    "string": str,
}

REPORT_EVALUATION_MUTATION = """
mutation ReportEvaluation(
  $id: ID!,
  $accepted: Boolean!,
  $message: String,
  $metrics: JSON,
) {
  reportEvaluation(
    evaluationId: $id,
    accepted: $accepted,
    message: $message,
    metrics: $metrics,
  )
}
"""

# The header the evaluation's token goes in.
EVALUATION_TOKEN_HEADER = "X-Aqora-Evaluation-Token"

# The versions of the platform's evaluation protocol (AQORA_EVALUATION_PROTOCOL)
# this harness speaks.
SUPPORTED_PROTOCOLS = frozenset({"1"})

# Waits between report attempts after a transient failure.
RETRY_DELAYS: Sequence[float] = (1.0, 2.0, 4.0, 8.0, 16.0)
REPORT_TIMEOUT = 60.0


#: The steps a run may take.
STEPS = frozenset({"verify", "measure"})


@dataclasses.dataclass(frozen=True)
class Metric:
    name: str
    kind: str


@dataclasses.dataclass(frozen=True)
class CompetitionArtifact:
    name: str
    content_type: Optional[str] = None


@dataclasses.dataclass
class EvaluationContext:
    aqora_url: str
    evaluation_id: str
    token: str
    steps: FrozenSet[str]
    submission_id: str
    competition_id: str
    artifacts: Dict[str, Artifact]
    metrics: List[Metric]
    allow_insecure_host: bool = False
    #: The competition's artifacts, in order; None from a platform that does
    #: not send them, in which case the submission's stand in.
    competition_artifacts: Optional[List[CompetitionArtifact]] = None

    @property
    def graphql_url(self) -> str:
        return urllib.parse.urljoin(self.aqora_url, "/graphql")


@dataclasses.dataclass
class Outcome:
    accepted: bool
    message: Optional[str] = None
    metrics: Optional[Dict[str, Any]] = None


def _fail(message: str) -> "typing.NoReturn":
    raise SystemExit(message)


def _exit_transient(message: str) -> "typing.NoReturn":
    """Fail with `EXIT_TRANSIENT`: the platform runs the evaluation again.

    The message goes to stderr and, under kubimo, to its summary file, which
    becomes the run's termination message.
    """
    print(message, file=sys.stderr)
    summary = os.environ.get(SUMMARY_FILE_ENV)
    if summary:
        encoded = message.strip().encode("utf-8")
        if len(encoded) > MAX_SUMMARY_BYTES:
            encoded = encoded[: MAX_SUMMARY_BYTES - 3].decode("utf-8", "ignore").encode() + "…".encode()
        try:
            Path(summary).write_bytes(encoded)
        except OSError as error:
            print(f"warning: could not write {SUMMARY_FILE_ENV}: {error}", file=sys.stderr)
    raise SystemExit(EXIT_TRANSIENT)


def _out_of_date(detail: str) -> "typing.NoReturn":
    _fail(f"{OUT_OF_DATE}: {detail}")


def _names(names: Sequence[str]) -> str:
    return ", ".join(f"`{name}`" for name in names)


# --- Environment -------------------------------------------------------------


def _env(environ: Mapping[str, str], name: str) -> str:
    value = environ.get(name)
    if value is None or value == "":
        _fail(f"The evaluation environment is incomplete: `{name}` is not set")
    return value


def _env_json(environ: Mapping[str, str], name: str) -> Any:
    try:
        return json.loads(_env(environ, name))
    except json.JSONDecodeError as error:
        _fail(f"The evaluation environment is invalid: `{name}` is not JSON ({error})")


def _parse_artifacts(raw: Any) -> Dict[str, Artifact]:
    name = "AQORA_SUBMISSION_ARTIFACTS"
    if not isinstance(raw, dict):
        _fail(f"The evaluation environment is invalid: `{name}` is not a JSON object")
    artifacts: Dict[str, Artifact] = {}
    for artifact_name, spec in raw.items():
        if isinstance(spec, str):
            spec = {"url": spec}
        if not isinstance(spec, dict) or not isinstance(spec.get("url"), str):
            _fail(
                f"The evaluation environment is invalid: `{name}` has no URL "
                f"for artifact `{artifact_name}`"
            )
        size = spec.get("size")
        artifacts[artifact_name] = Artifact.from_url(
            artifact_name,
            spec["url"],
            content_type=spec.get("content_type") or None,
            size=size if isinstance(size, int) and not isinstance(size, bool) else None,
        )
    return artifacts


def _parse_metrics(raw: Any) -> List[Metric]:
    name = "AQORA_COMPETITION_METRICS"
    if not isinstance(raw, list):
        _fail(f"The evaluation environment is invalid: `{name}` is not a JSON array")
    metrics = []
    for entry in raw:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("name"), str)
            or str(entry.get("kind", "")).lower() not in METRIC_TYPES
        ):
            _fail(f"The evaluation environment is invalid: bad metric {entry!r} in `{name}`")
        metrics.append(Metric(entry["name"], str(entry["kind"]).lower()))
    return metrics


def _parse_competition_artifacts(raw: Any) -> List[CompetitionArtifact]:
    name = "AQORA_COMPETITION_ARTIFACTS"
    if not isinstance(raw, list):
        _fail(f"The evaluation environment is invalid: `{name}` is not a JSON array")
    artifacts = []
    for entry in raw:
        if not isinstance(entry, dict) or not isinstance(entry.get("name"), str):
            _fail(f"The evaluation environment is invalid: bad artifact {entry!r} in `{name}`")
        content_type = entry.get("content_type")
        artifacts.append(
            CompetitionArtifact(
                entry["name"], content_type if isinstance(content_type, str) else None
            )
        )
    return artifacts


def _truthy(value: Optional[str]) -> bool:
    return value is not None and value.strip().lower() in ("true", "1", "yes")


def read_context(environ: Optional[Mapping[str, str]] = None) -> EvaluationContext:
    """The evaluation the platform asks for, from the environment."""
    if environ is None:
        environ = os.environ
    protocol = environ.get("AQORA_EVALUATION_PROTOCOL", "1").strip()
    if protocol not in SUPPORTED_PROTOCOLS:
        _fail(
            f"This version of aqora can't evaluate for the platform (evaluation protocol "
            f"{protocol}): update the `aqora` the evaluator notebook depends on"
        )
    steps = frozenset(
        step.strip().lower() for step in _env(environ, "AQORA_EVALUATION_STEPS").split(",")
    )
    unknown = sorted(steps - STEPS)
    if unknown or not steps:
        _fail(
            "The evaluation environment is invalid: unknown evaluation step "
            f"`{', '.join(unknown) or '(none)'}`"
        )
    return EvaluationContext(
        aqora_url=_env(environ, "AQORA_URL"),
        evaluation_id=_env(environ, "AQORA_EVALUATION_ID"),
        token=_env(environ, "AQORA_EVALUATION_TOKEN"),
        steps=steps,
        submission_id=_env(environ, "AQORA_SUBMISSION_ID"),
        competition_id=_env(environ, "AQORA_COMPETITION_ID"),
        artifacts=_parse_artifacts(_env_json(environ, "AQORA_SUBMISSION_ARTIFACTS")),
        metrics=_parse_metrics(_env_json(environ, "AQORA_COMPETITION_METRICS")),
        allow_insecure_host=_truthy(environ.get("AQORA_ALLOW_INSECURE_HOST")),
        competition_artifacts=(
            _parse_competition_artifacts(_env_json(environ, "AQORA_COMPETITION_ARTIFACTS"))
            if environ.get("AQORA_COMPETITION_ARTIFACTS")
            else None
        ),
    )


def scrub_environ(environ: Optional[MutableMapping[str, str]] = None) -> None:
    """Remove `SCRUBBED_ENV` from the environment, once the context is read."""
    if environ is None:
        environ = os.environ
    for name in SCRUBBED_ENV:
        environ.pop(name, None)


# --- Notebook ----------------------------------------------------------------


def _module_name(path: Path) -> str:
    stem = "".join(c if c.isalnum() else "_" for c in path.stem)
    return f"aqora_evaluator_{stem}_{abs(hash(str(path))):x}"


def load_notebook(path: os.PathLike | str) -> ModuleType:
    """Import the notebook at `path` as a module, without running its cells."""
    path = Path(path).resolve()
    if not path.is_file():
        _fail(f"The evaluator notebook `{path}` does not exist")
    directory = str(path.parent)
    if directory in sys.path:
        sys.path.remove(directory)
    sys.path.insert(0, directory)
    name = _module_name(path)
    spec = importlib.util.spec_from_file_location(name, path)
    if spec is None or spec.loader is None:
        _fail(f"The evaluator notebook `{path.name}` can't be imported")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except KeyboardInterrupt:
        raise
    except SystemExit as exit:
        _fail(f"Importing the evaluator notebook called {_exit_call(exit)}")
    except BaseException as error:
        traceback.print_exc()
        detail = error.msg if isinstance(error, SyntaxError) else str(error)
        _fail(
            f"Importing the evaluator notebook failed: {type(error).__name__}: "
            f"{detail}{_notebook_line(error, path)}"
        )
    return module


def _exit_call(exit: SystemExit) -> str:
    """`sys.exit(code)`, for the evaluator code that raised `exit`: the
    harness's exit status is its own, never the evaluator's."""
    return "sys.exit()" if exit.code is None else f"sys.exit({exit.code!r})"


def _notebook_line(error: BaseException, path: Path) -> str:
    """` (notebook.py, line N)` for the innermost frame of `error` in the notebook."""
    line = None
    for frame in traceback.extract_tb(error.__traceback__):
        try:
            if Path(frame.filename).resolve() == path:
                line = frame.lineno
        except (OSError, ValueError):
            continue
    if line is None and isinstance(error, SyntaxError) and error.lineno:
        if error.filename and Path(error.filename).resolve() == path:
            line = error.lineno
    return f" ({path.name}, line {line})" if line is not None else ""


# --- Contract ----------------------------------------------------------------


def _type_name(annotation: Any) -> str:
    if isinstance(annotation, str):
        return annotation
    if isinstance(annotation, type):
        return annotation.__name__
    return str(annotation).replace("typing.", "")


def _field_types(cls: type) -> Dict[str, Any]:
    """The fields of the dataclass `cls` and their (resolved, if possible) types."""
    fields = [field for field in dataclasses.fields(cls) if field.init]
    try:
        hints = typing.get_type_hints(cls)
    except Exception:
        hints = {}
    return {field.name: hints.get(field.name, field.type) for field in fields}


def _matches(annotation: Any, expected: type) -> bool:
    if annotation is expected:
        return True
    if isinstance(annotation, str):
        name = annotation.strip().strip("'\"")
        return name == expected.__name__ or name.endswith("." + expected.__name__)
    return False


def _dataclass(module: ModuleType, name: str) -> Optional[type]:
    cls = getattr(module, name, None)
    if cls is None:
        return None
    if not (isinstance(cls, type) and dataclasses.is_dataclass(cls)):
        _out_of_date(f"`{name}` must be a dataclass")
    return cls


def _check_fields(
    cls_name: str,
    fields: Dict[str, Any],
    expected: Dict[str, type],
    what: str,
) -> None:
    missing = [name for name in expected if name not in fields]
    if missing:
        noun = "field" if len(missing) == 1 else "fields"
        _out_of_date(f"{cls_name} has no {noun} {_names(missing)}")
    extra = [name for name in fields if name not in expected]
    if extra:
        noun = "field" if len(extra) == 1 else "fields"
        verb = "is not" if len(extra) == 1 else "are not"
        _out_of_date(f"{cls_name} has the {noun} {_names(extra)}, which {verb} {what}")
    for name, kind in expected.items():
        if not _matches(fields[name], kind):
            _out_of_date(
                f"{cls_name}.{name} must be annotated `{kind.__name__}`, "
                f"not `{_type_name(fields[name])}`"
            )


def _function(module: ModuleType, name: str) -> Optional[Callable[..., Any]]:
    function = getattr(module, name, None)
    if function is not None and not callable(function):
        _out_of_date(f"`{name}` must be a function")
    return function


@dataclasses.dataclass
class Evaluator:
    input_cls: Optional[type]
    metrics_cls: Optional[type]
    verify: Optional[Callable[..., Any]]
    measure: Optional[Callable[..., Any]]
    path: Optional[Path] = None


def check_contract(
    module: ModuleType,
    *,
    steps: Collection[str],
    artifacts: Sequence[str],
    metrics: Sequence[Metric],
) -> Evaluator:
    """Check the notebook against the competition, failing with what drifted."""
    input_cls = _dataclass(module, "Input")
    if input_cls is None:
        if artifacts:
            _out_of_date(
                f"the notebook defines no `Input` dataclass, but the competition "
                f"has the artifacts {_names(artifacts)}"
            )
    else:
        _check_fields(
            "Input",
            _field_types(input_cls),
            {name: Artifact for name in artifacts},
            "an artifact of the competition",
        )

    metrics_cls = _dataclass(module, "Metrics")
    if metrics_cls is None:
        if metrics:
            _out_of_date(
                f"the notebook defines no `Metrics` dataclass, but the competition "
                f"has the metrics {_names([metric.name for metric in metrics])}"
            )
    else:
        _check_fields(
            "Metrics",
            _field_types(metrics_cls),
            {metric.name: METRIC_TYPES[metric.kind] for metric in metrics},
            "a metric of the competition",
        )

    verify = _function(module, "verify")
    measure = _function(module, "measure")
    if measure is None and "measure" in steps:
        if metrics:
            _out_of_date(
                f"the notebook defines no `measure` function, but the competition "
                f"has the metrics {_names([metric.name for metric in metrics])}"
            )
    file = getattr(module, "__file__", None)
    return Evaluator(
        input_cls=input_cls,
        metrics_cls=metrics_cls,
        verify=verify,
        measure=measure,
        path=Path(file).resolve() if file else None,
    )


# --- Evaluation --------------------------------------------------------------


def _call(name: str, function: Callable[..., Any], value: Any, path: Optional[Path]) -> Any:
    try:
        try:
            takes_input = len(inspect.signature(function).parameters) > 0
        except (TypeError, ValueError):
            takes_input = True
        return function(value) if takes_input else function()
    except (Rejected, KeyboardInterrupt):
        raise
    except SystemExit as exit:
        _fail(f"{name} called {_exit_call(exit)}")
    except BaseException as error:
        traceback.print_exc()
        unavailable = _unavailable_in(error)
        if unavailable is not None:
            _exit_transient(str(unavailable))
        message = f"{name} raised {type(error).__name__}"
        if str(error):
            message += f": {error}"
        if path is not None:
            message += _notebook_line(error, path)
        _fail(message)


def _unavailable_in(error: Optional[BaseException]) -> Optional[ArtifactUnavailable]:
    """The `ArtifactUnavailable` that is, or caused, `error`."""
    seen = set()
    while error is not None and id(error) not in seen:
        if isinstance(error, ArtifactUnavailable):
            return error
        seen.add(id(error))
        error = error.__cause__ or error.__context__
    return None


def _check_available(artifacts: Mapping[str, Artifact]) -> None:
    """Fail transiently if a submitted file could not be downloaded, whatever
    the evaluator made of it (caught, rejected, raised something else)."""
    for artifact in artifacts.values():
        if artifact.unavailable is not None:
            _exit_transient(str(artifact.unavailable))


def _make_input(input_cls: type, artifacts: Mapping[str, Artifact], path: Optional[Path]) -> Any:
    """`Input(**artifacts)`: `Rejected` from its `__post_init__` rejects the
    submission; anything else is the evaluator's error."""
    try:
        return input_cls(**artifacts)
    except (Rejected, KeyboardInterrupt):
        raise
    except SystemExit as exit:
        _fail(f"Creating the evaluator's `Input` called {_exit_call(exit)}")
    except BaseException as error:
        traceback.print_exc()
        unavailable = _unavailable_in(error)
        if unavailable is not None:
            _exit_transient(str(unavailable))
        message = f"Creating the evaluator's `Input` raised {type(error).__name__}"
        if str(error):
            message += f": {error}"
        if path is not None:
            message += _notebook_line(error, path)
        _fail(message)


def _metric_value(metric: Metric, value: Any) -> Any:
    def invalid(expected: str) -> "typing.NoReturn":
        _fail(
            f"measure returned an invalid value for the metric `{metric.name}`: "
            f"expected {expected}, got {value!r}"
        )

    if metric.kind == "integer":
        if isinstance(value, bool) or not isinstance(value, int):
            invalid("an integer")
        return value
    if metric.kind == "float":
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            invalid("a number")
        if not math.isfinite(value):
            invalid("a finite number")
        return float(value)
    if metric.kind == "boolean":
        if not isinstance(value, bool):
            invalid("a boolean")
        return value
    if not isinstance(value, str):
        invalid("a string")
    return value


def _truncate(message: Optional[str]) -> Optional[str]:
    if message is not None and len(message) > MAX_MESSAGE_LENGTH:
        return message[: MAX_MESSAGE_LENGTH - 1] + "…"
    return message


def evaluate(
    evaluator: Evaluator,
    *,
    steps: Collection[str],
    artifacts: Mapping[str, Artifact],
    metrics: Sequence[Metric],
) -> Outcome:
    """Run the evaluator's functions on the submission's artifacts.

    A submitted file that could not be downloaded fails the run transiently
    (`EXIT_TRANSIENT`), whatever the evaluator did about it.
    """
    try:
        outcome = _evaluate(evaluator, steps=steps, artifacts=artifacts, metrics=metrics)
    except SystemExit as exit:
        if exit.code != EXIT_TRANSIENT:
            _check_available(artifacts)
        raise
    _check_available(artifacts)
    return outcome


def _evaluate(
    evaluator: Evaluator,
    *,
    steps: Collection[str],
    artifacts: Mapping[str, Artifact],
    metrics: Sequence[Metric],
) -> Outcome:
    message: Optional[str] = None
    try:
        value: Any = None
        if evaluator.input_cls is not None:
            value = _make_input(evaluator.input_cls, artifacts, evaluator.path)
        if "verify" in steps and evaluator.verify is not None:
            verdict = _call("verify", evaluator.verify, value, evaluator.path)
            if verdict is not None and not isinstance(verdict, str):
                _fail(
                    "verify must return None or a message (str) to accept the "
                    f"submission, not {type(verdict).__name__}"
                )
            message = verdict or None
        reported: Optional[Dict[str, Any]] = None
        if "measure" in steps and metrics and evaluator.measure is not None:
            measured = _call("measure", evaluator.measure, value, evaluator.path)
            assert evaluator.metrics_cls is not None
            if not isinstance(measured, evaluator.metrics_cls):
                _fail(
                    "measure must return a `Metrics` instance, not "
                    f"{type(measured).__name__}"
                )
            reported = {
                metric.name: _metric_value(metric, getattr(measured, metric.name))
                for metric in metrics
            }
    except Rejected as rejection:
        reason = str(rejection) or "The submission was rejected"
        return Outcome(accepted=False, message=_truncate(reason))
    return Outcome(accepted=True, message=_truncate(message), metrics=reported)


# --- Report ------------------------------------------------------------------


def _is_secure(url: str) -> bool:
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme == "https":
        return True
    host = parsed.hostname
    if not host:
        return False
    try:
        infos = socket.getaddrinfo(host, parsed.port or 80)
    except OSError:
        return False
    addresses = {info[4][0] for info in infos}
    return bool(addresses) and all(
        ipaddress.ip_address(address.split("%", 1)[0]).is_loopback for address in addresses
    )


class _Transient(Exception):
    pass


def _post(url: str, body: bytes, token: str) -> Dict[str, Any]:
    request = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "aqora-evaluator",
            # Not a GraphQL argument, which query logs would show.
            EVALUATION_TOKEN_HEADER: token,
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=REPORT_TIMEOUT) as response:
            payload = response.read()
    except urllib.error.HTTPError as error:
        if error.code >= 500 or error.code in (408, 429):
            raise _Transient(f"HTTP {error.code}") from error
        try:
            payload = error.read()
        except (http.client.HTTPException, OSError) as read_error:
            raise _Transient(f"HTTP {error.code}: {type(read_error).__name__}") from read_error
        try:
            return json.loads(payload)
        except (json.JSONDecodeError, UnicodeDecodeError):
            _fail(f"Reporting the evaluation failed: HTTP {error.code}")
    except (urllib.error.URLError, OSError) as error:
        raise _Transient(str(getattr(error, "reason", error))) from error
    except http.client.HTTPException as error:
        # e.g. `IncompleteRead`: the connection dropped mid-response.
        raise _Transient(f"{type(error).__name__}: {error}") from error
    try:
        return json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise _Transient(f"invalid response ({error})") from error


def _internal_errors(response: Any) -> Optional[str]:
    """The messages of a response whose errors are all the platform's own
    (`INTERNAL_SERVER_ERROR`, returned with HTTP 200), or None."""
    errors = response.get("errors") if isinstance(response, dict) else None
    if not errors or not isinstance(errors, list):
        return None
    codes = [
        (error.get("extensions") or {}).get("code") if isinstance(error, dict) else None
        for error in errors
    ]
    if any(code != "INTERNAL_SERVER_ERROR" for code in codes):
        return None
    return "; ".join(
        str(error.get("message") or "internal server error") for error in errors
    ) + " (INTERNAL_SERVER_ERROR)"


def report(context: EvaluationContext, outcome: Outcome) -> str:
    """Report `outcome` to the platform, returning the evaluation's new status."""
    url = context.graphql_url
    if not _is_secure(url):
        if not context.allow_insecure_host:
            _fail(
                f"Refusing to report the evaluation to the insecure host {context.aqora_url}"
                " (set AQORA_ALLOW_INSECURE_HOST=true to allow it)"
            )
        print(f"warning: reporting to insecure host {context.aqora_url}", file=sys.stderr)
    variables: Dict[str, Any] = {
        "id": context.evaluation_id,
        "accepted": outcome.accepted,
        "message": outcome.message,
        "metrics": outcome.metrics if outcome.accepted else None,
    }
    body = json.dumps(
        {
            "query": REPORT_EVALUATION_MUTATION,
            "operationName": "ReportEvaluation",
            "variables": variables,
        }
    ).encode("utf-8")

    attempt = 0
    while True:
        try:
            response = _post(url, body, context.token)
            internal = _internal_errors(response)
            if internal:
                raise _Transient(internal)
            break
        except _Transient as error:
            if attempt >= len(RETRY_DELAYS):
                _exit_transient(
                    f"Reporting the evaluation failed after {attempt + 1} attempts: {error}"
                )
            delay = RETRY_DELAYS[attempt]
            print(
                f"warning: reporting the evaluation failed ({error}), retrying in {delay:g}s",
                file=sys.stderr,
            )
            time.sleep(delay)
            attempt += 1

    errors = response.get("errors") if isinstance(response, dict) else None
    if errors:
        codes = [((error.get("extensions") or {}).get("code")) for error in errors]
        # A retried report the platform already took: the first attempt landed
        # but its response was lost.
        if attempt > 0 and codes == ["EVALUATION_NOT_RUNNING"]:
            return "UNKNOWN"
        messages = "; ".join(
            f"{error.get('message') or 'unknown error'}"
            + (f" ({code})" if code else "")
            for error, code in zip(errors, codes)
        )
        _fail(f"Reporting the evaluation failed: {messages}")
    data = response.get("data") if isinstance(response, dict) else None
    if not isinstance(data, dict) or "reportEvaluation" not in data:
        _fail("Reporting the evaluation failed: the platform returned no result")
    return str(data["reportEvaluation"])


# --- Entry point -------------------------------------------------------------


def _competition_artifacts(context: EvaluationContext) -> Dict[str, Artifact]:
    """The submission's artifacts the evaluator receives: the competition's,
    in its order, when the platform says what they are (failing if the
    submission lacks one); else the submission's."""
    if context.competition_artifacts is None:
        return dict(context.artifacts)
    missing = [
        artifact.name
        for artifact in context.competition_artifacts
        if artifact.name not in context.artifacts
    ]
    if missing:
        noun = "artifact" if len(missing) == 1 else "artifacts"
        _fail(f"The submission has no file for the competition's {noun} {_names(missing)}")
    return {spec.name: context.artifacts[spec.name] for spec in context.competition_artifacts}


def run(notebook: os.PathLike | str, environ: Optional[Mapping[str, str]] = None) -> Tuple[Outcome, str]:
    context = read_context(environ)
    if environ is None:
        scrub_environ()
    artifacts = _competition_artifacts(context)
    module = load_notebook(notebook)
    evaluator = check_contract(
        module,
        steps=context.steps,
        artifacts=list(artifacts),
        metrics=context.metrics,
    )
    outcome = evaluate(
        evaluator,
        steps=context.steps,
        artifacts=artifacts,
        metrics=context.metrics,
    )
    status = report(context, outcome)
    return outcome, status


def main(argv: Optional[Sequence[str]] = None) -> None:
    args = list(sys.argv[1:] if argv is None else argv)
    if len(args) != 1:
        _fail("usage: python -m aqora.competitions.evaluate NOTEBOOK")
    outcome, status = run(args[0])
    verdict = "accepted" if outcome.accepted else "rejected"
    print(f"The submission was {verdict}; the evaluation is now {status}.")
    if outcome.message:
        print(outcome.message)
    if outcome.metrics:
        print(json.dumps(outcome.metrics, indent=2))


if __name__ == "__main__":
    main()
