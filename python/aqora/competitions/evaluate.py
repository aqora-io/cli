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
- `profile(input) -> Metrics`: measures the submission.

`AQORA_EVALUATION_STEPS` says which of them the run calls: `verify`,
`profile`, or `verify,profile` (profiling only a submission `verify`
accepted). Profiling only happens for a competition with metrics.

Exiting with a message (`SystemExit("...")`) fails the evaluation with that
message; exiting cleanly means the result was reported.

Standard library only.
"""

from __future__ import annotations

import dataclasses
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
from typing import Any, Callable, Collection, Dict, FrozenSet, List, Mapping, Optional, Sequence, Tuple

from ._artifact import Artifact, Rejected

__all__ = [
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
  $token: String!,
  $accepted: Boolean!,
  $message: String,
  $metrics: JSON,
) {
  reportEvaluation(
    evaluationId: $id,
    token: $token,
    accepted: $accepted,
    message: $message,
    metrics: $metrics,
  )
}
"""

# Waits between report attempts after a transient failure.
RETRY_DELAYS: Sequence[float] = (1.0, 2.0, 4.0, 8.0, 16.0)
REPORT_TIMEOUT = 60.0


#: The steps a run may take.
STEPS = frozenset({"verify", "profile"})


@dataclasses.dataclass(frozen=True)
class Metric:
    name: str
    kind: str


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


def _truthy(value: Optional[str]) -> bool:
    return value is not None and value.strip().lower() in ("true", "1", "yes")


def read_context(environ: Optional[Mapping[str, str]] = None) -> EvaluationContext:
    """The evaluation the platform asks for, from the environment."""
    if environ is None:
        environ = os.environ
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
    )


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
    except Exception as error:
        traceback.print_exc()
        detail = error.msg if isinstance(error, SyntaxError) else str(error)
        _fail(
            f"Importing the evaluator notebook failed: {type(error).__name__}: "
            f"{detail}{_notebook_line(error, path)}"
        )
    return module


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
    profile: Optional[Callable[..., Any]]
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
    profile = _function(module, "profile")
    if profile is None and "profile" in steps:
        if metrics:
            _out_of_date(
                f"the notebook defines no `profile` function, but the competition "
                f"has the metrics {_names([metric.name for metric in metrics])}"
            )
    file = getattr(module, "__file__", None)
    return Evaluator(
        input_cls=input_cls,
        metrics_cls=metrics_cls,
        verify=verify,
        profile=profile,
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
    except Rejected:
        raise
    except Exception as error:
        traceback.print_exc()
        message = f"{name} raised {type(error).__name__}"
        if str(error):
            message += f": {error}"
        if path is not None:
            message += _notebook_line(error, path)
        _fail(message)


def _metric_value(metric: Metric, value: Any) -> Any:
    def invalid(expected: str) -> "typing.NoReturn":
        _fail(
            f"profile returned an invalid value for the metric `{metric.name}`: "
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
    """Run the evaluator's functions on the submission's artifacts."""
    if evaluator.input_cls is not None:
        value: Any = evaluator.input_cls(**artifacts)
    else:
        value = None

    message: Optional[str] = None
    try:
        if "verify" in steps and evaluator.verify is not None:
            verdict = _call("verify", evaluator.verify, value, evaluator.path)
            if verdict is not None and not isinstance(verdict, str):
                _fail(
                    "verify must return None or a message (str) to accept the "
                    f"submission, not {type(verdict).__name__}"
                )
            message = verdict or None
        reported: Optional[Dict[str, Any]] = None
        if "profile" in steps and metrics and evaluator.profile is not None:
            measured = _call("profile", evaluator.profile, value, evaluator.path)
            assert evaluator.metrics_cls is not None
            if not isinstance(measured, evaluator.metrics_cls):
                _fail(
                    "profile must return a `Metrics` instance, not "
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


def _post(url: str, body: bytes) -> Dict[str, Any]:
    request = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "aqora-evaluator",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=REPORT_TIMEOUT) as response:
            payload = response.read()
    except urllib.error.HTTPError as error:
        if error.code >= 500 or error.code in (408, 429):
            raise _Transient(f"HTTP {error.code}") from error
        payload = error.read()
        try:
            return json.loads(payload)
        except (json.JSONDecodeError, UnicodeDecodeError):
            _fail(f"Reporting the evaluation failed: HTTP {error.code}")
    except (urllib.error.URLError, OSError) as error:
        raise _Transient(str(getattr(error, "reason", error))) from error
    try:
        return json.loads(payload)
    except (json.JSONDecodeError, UnicodeDecodeError) as error:
        raise _Transient(f"invalid response ({error})") from error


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
        "token": context.token,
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
            response = _post(url, body)
            break
        except _Transient as error:
            if attempt >= len(RETRY_DELAYS):
                _fail(f"Reporting the evaluation failed: {error}")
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


def run(notebook: os.PathLike | str, environ: Optional[Mapping[str, str]] = None) -> Tuple[Outcome, str]:
    context = read_context(environ)
    module = load_notebook(notebook)
    evaluator = check_contract(
        module,
        steps=context.steps,
        artifacts=list(context.artifacts),
        metrics=context.metrics,
    )
    outcome = evaluate(
        evaluator,
        steps=context.steps,
        artifacts=context.artifacts,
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
