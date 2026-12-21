"""Submitting to a competition from Python: `submit` and `Submission`."""

from __future__ import annotations

import dataclasses
import os
import time
from pathlib import Path
from typing import TYPE_CHECKING, Any, Dict, List, Mapping, Optional, Union

if TYPE_CHECKING:
    from aqora import Client

__all__ = [
    "EvaluationResult",
    "Submission",
    "SubmissionError",
    "submit",
]

ArtifactSource = Union[str, "os.PathLike[str]", bytes, bytearray, memoryview]

# S3 requires every part but the last to be at least 5 MiB.
PART_SIZE = 10 * 1024 * 1024

SUBMISSION_FIELDS = f"""
fragment SubmissionFields on Submission {{
  id
  status
  createdAt
  submittedAt
  score
  publicScore
  competition {{
    slug
  }}
  artifacts {{
    name
    contentType
    size
    uploaded
  }}
  result {{
    status
    settled
    metrics
    evaluation {{
      kind
      message
      attempt
    }}
  }}
}}
"""

COMPETITION_QUERY = """
query CompetitionSubmissionSpec($slug: String!) {
  competitionBySlug(slug: $slug) {
    id
    slug
    submissionDeadline
    maxArtifactSize
    artifacts {
      name
      contentType
      optional
    }
  }
}
"""

SUBMISSION_QUERY = (
    """
query Submission($id: ID!) {
  node(id: $id) {
    __typename
    ... on Submission {
      ...SubmissionFields
    }
  }
}
"""
    + SUBMISSION_FIELDS
)

CREATE_SUBMISSION_MUTATION = """
mutation CreateSubmission($competitionId: ID!) {
  createSubmission(competitionId: $competitionId) {
    node {
      id
    }
  }
}
"""

CREATE_SUBMISSION_ARTIFACT_MUTATION = """
mutation CreateSubmissionArtifact($submissionId: ID!, $name: String!, $contentType: String) {
  createSubmissionArtifact(submissionId: $submissionId, name: $name, contentType: $contentType) {
    id
  }
}
"""

UPLOAD_SUBMISSION_ARTIFACT_PART_MUTATION = """
mutation UploadSubmissionArtifactPart($submissionArtifactId: ID!, $part: Int!, $partSize: Int!) {
  uploadSubmissionArtifactPart(
    submissionArtifactId: $submissionArtifactId,
    part: $part,
    partSize: $partSize,
  )
}
"""

COMPLETE_SUBMISSION_ARTIFACT_MUTATION = """
mutation CompleteSubmissionArtifact($submissionArtifactId: ID!, $eTags: [String!]!) {
  completeSubmissionArtifact(submissionArtifactId: $submissionArtifactId, eTags: $eTags) {
    id
  }
}
"""

SUBMIT_SUBMISSION_MUTATION = (
    """
mutation SubmitSubmission($submissionId: ID!) {
  submitSubmission(submissionId: $submissionId) {
    ...SubmissionFields
  }
}
"""
    + SUBMISSION_FIELDS
)

DELETE_SUBMISSION_MUTATION = """
mutation DeleteSubmission($submissionId: ID!) {
  deleteSubmission(submissionId: $submissionId)
}
"""

_PENDING = ("QUEUED", "RUNNING")

# Attempts at each part upload, and the waits between them.
PART_UPLOAD_RETRY_DELAYS = (1.0, 4.0)
# While waiting: the first wait after a failed poll, its growth, its cap, and
# how many polls in a row may fail before the wait gives up.
POLL_RETRY_DELAY = 5.0
POLL_RETRY_MAX_DELAY = 60.0
POLL_MAX_FAILURES = 8


class SubmissionError(Exception):
    """The platform refused a submission step, or a submission failed.

    `code` is a machine-readable error code when there is one, e.g.
    `SUBMISSION_DEADLINE_PASSED`, `SUBMISSION_LIMIT_REACHED` (with
    `extensions["resetsAt"]`), `MISSING_SUBMISSION_ARTIFACTS` or
    `UNKNOWN_COMPETITION_ARTIFACT` (with `extensions["artifacts"]`),
    `DUPLICATE_ARTIFACT`, `SUBMISSION_ARTIFACT_EMPTY` or
    `SUBMISSION_ARTIFACT_TOO_LARGE` (with `extensions["artifact"]`), or `SUBMISSION_NOT_SUBMITTED` (waiting on a
    draft). When `submit` fails after creating its draft,
    `extensions["submission"]` is `{"id": ..., "deleted": ...}`: the draft,
    and whether it was deleted (it isn't when it was submitted after all), and
    the original error is the exception's `__cause__`.
    """

    def __init__(
        self,
        message: str,
        code: Optional[str] = None,
        extensions: Optional[Mapping[str, Any]] = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.extensions: Dict[str, Any] = dict(extensions or {})


def _send(client: "Client", query: str, **variables: Any) -> Any:
    from aqora import ClientError
    from aqora._provider.client import _run_sync

    try:
        return _run_sync(lambda: client.send(query, **variables))
    except ClientError as error:
        errors = getattr(error, "graphql_errors", None) or []
        if errors:
            first = errors[0]
            extensions = first.get("extensions") or {}
            raise SubmissionError(
                "; ".join(str(e.get("message", "")) for e in errors) or str(error),
                code=extensions.get("code"),
                extensions=extensions,
            ) from error
        raise


_TRANSIENT_STATUSES = (408, 429)


def _is_transient(error: BaseException) -> bool:
    """Whether `error` is worth retrying: a network error, an HTTP 5xx, 408 or
    429 from the platform, or the platform's own `INTERNAL_SERVER_ERROR`."""
    from aqora import ClientError

    if isinstance(error, SubmissionError):
        return error.code == "INTERNAL_SERVER_ERROR"
    if isinstance(error, ClientError):
        if getattr(error, "graphql_errors", None):
            return False
        status = getattr(error, "status", None)
        # No status: the request didn't get an answer.
        return status is None or status >= 500 or status in _TRANSIENT_STATUSES
    return isinstance(error, (ConnectionError, TimeoutError))


@dataclasses.dataclass(frozen=True)
class EvaluationResult:
    """Where a submission stands, as the platform's `Submission.result`.

    `status` is one of `DRAFT` (not submitted yet), `SUBMITTED` (not
    evaluated: the competition has no evaluator, or its evaluation isn't
    queued yet), `QUEUED`, `RUNNING`, `ACCEPTED`, `REJECTED`, `ERROR` (the
    evaluation couldn't run to completion) and `DISQUALIFIED` (the host took
    it off the leaderboard). `settled` is whether the status won't change on
    its own (it is neither queued nor running). `kind` (`VERIFIER` or
    `MEASURE`), `message` (what the evaluator said, e.g. why it rejected the
    submission) and `attempt` (how many times it was retried) come from the
    evaluation the status comes from, if any; `metrics` are the metrics
    measured last, by name.
    """

    status: str
    message: Optional[str] = None
    metrics: Optional[Dict[str, Any]] = None
    kind: Optional[str] = None
    attempt: Optional[int] = None
    settled: bool = None  # type: ignore[assignment]

    def __post_init__(self) -> None:
        if self.settled is None:
            object.__setattr__(self, "settled", self.status not in _PENDING)

    @classmethod
    def from_result(cls, result: Mapping[str, Any]) -> "EvaluationResult":
        """The result from the API's `Submission.result`."""
        evaluation = result.get("evaluation") or {}
        settled = result.get("settled")
        return cls(
            status=str(result.get("status")),
            message=evaluation.get("message"),
            metrics=result.get("metrics"),
            kind=evaluation.get("kind"),
            attempt=evaluation.get("attempt"),
            settled=None if settled is None else bool(settled),
        )


class Submission:
    """A submission to a competition, refreshed from the platform on demand."""

    def __init__(self, id: str, *, client: Optional["Client"] = None) -> None:
        self.id = id
        self._client = client
        self._data: Dict[str, Any] = {}

    @classmethod
    def from_id(cls, id: str, *, client: Optional["Client"] = None) -> "Submission":
        submission = cls(id, client=client)
        submission.refresh()
        return submission

    @property
    def client(self) -> "Client":
        if self._client is None:
            self._client = _default_client()
        return self._client

    def refresh(self) -> "Submission":
        data = _send(self.client, SUBMISSION_QUERY, id=self.id)
        node = data.get("node") if data else None
        if not node or node.get("__typename") != "Submission":
            raise SubmissionError(f"Submission {self.id} not found", code="SUBMISSION_NOT_FOUND")
        self._data = node
        return self

    def _ensure(self) -> Dict[str, Any]:
        if not self._data:
            self.refresh()
        return self._data

    @property
    def status(self) -> str:
        """`DRAFT` or `SUBMITTED`; see `evaluation` for where it stands."""
        return str(self._ensure().get("status"))

    @property
    def score(self) -> Optional[float]:
        """The weighted sum of the competition's weighted metrics and jury
        score (higher is better), or None until all of them are known."""
        score = self._ensure().get("score")
        return None if score is None else float(score)

    @property
    def public_score(self) -> Optional[float]:
        """The same as `score` of its public inputs only (no private metric),
        which ranks the leaderboard until the competition's results are
        published; `score` is None to competitors until then."""
        score = self._ensure().get("publicScore")
        return None if score is None else float(score)

    @property
    def evaluation(self) -> Optional[EvaluationResult]:
        """Where it stands (see `EvaluationResult`), or None if the platform
        didn't say."""
        result = self._ensure().get("result")
        return None if result is None else EvaluationResult.from_result(result)

    @property
    def settled(self) -> bool:
        """Whether it is submitted and its result won't change on its own
        (no evaluation is queued or running)."""
        evaluation = self.evaluation
        return self.status == "SUBMITTED" and (evaluation is None or evaluation.settled)

    def wait(
        self, timeout: Optional[float] = None, poll_interval: float = 5.0
    ) -> Optional[EvaluationResult]:
        """Poll until the submission is settled, returning its result.

        Raises `SubmissionError` with the code `SUBMISSION_NOT_SUBMITTED` for
        a draft, which would never settle. A poll that fails transiently (a network error, the platform briefly
        unavailable) is retried with exponential backoff; the wait gives up
        after `POLL_MAX_FAILURES` in a row, or at `timeout`.
        """
        deadline = None if timeout is None else time.monotonic() + timeout

        def timed_out() -> bool:
            return deadline is not None and time.monotonic() >= deadline

        def poll() -> None:
            failures = 0
            while True:
                try:
                    self.refresh()
                    return
                except Exception as error:
                    failures += 1
                    if not _is_transient(error) or failures >= POLL_MAX_FAILURES or timed_out():
                        raise
                    delay = min(POLL_RETRY_DELAY * 2 ** (failures - 1), POLL_RETRY_MAX_DELAY)
                    time.sleep(delay)

        poll()
        while not self.settled:
            if self.status == "DRAFT":
                raise SubmissionError(
                    f"Submission {self.id} is a draft: it was never submitted",
                    code="SUBMISSION_NOT_SUBMITTED",
                )
            if timed_out():
                raise TimeoutError(
                    f"Submission {self.id} was not evaluated within {timeout} seconds"
                )
            time.sleep(poll_interval)
            poll()
        return self.evaluation

    def __repr__(self) -> str:
        if not self._data:
            return f"Submission(id={self.id!r})"
        evaluation = self.evaluation
        return (
            f"Submission(id={self.id!r}, status={self.status!r}, "
            f"evaluation={evaluation!r}, score={self.score!r})"
        )


def _default_client() -> "Client":
    from aqora import Client
    from aqora._provider.client import _run_sync

    client = Client()
    if not client.authenticated:
        _run_sync(client.authenticate)
    return client


def _chunks(source: ArtifactSource):
    if isinstance(source, (bytes, bytearray, memoryview)):
        data = bytes(source)
        for start in range(0, len(data), PART_SIZE):
            yield data[start : start + PART_SIZE]
        return
    path = Path(source)
    with open(path, "rb") as file:
        while True:
            chunk = file.read(PART_SIZE)
            if not chunk:
                return
            yield chunk


def _source_size(name: str, source: ArtifactSource) -> int:
    if isinstance(source, (bytes, bytearray, memoryview)):
        return len(source)
    path = Path(source)
    if not path.is_file():
        raise FileNotFoundError(f"Artifact `{name}`: no file at {path}")
    return path.stat().st_size


def _put_part(client: "Client", url: str, chunk: bytes) -> str:
    """PUT one part, retrying a failed attempt; its ETag."""
    from aqora._provider.client import _run_sync

    attempt = 0
    while True:
        try:
            return _run_sync(lambda: client.s3_put(url, chunk), timeout=None)
        except Exception:
            if attempt >= len(PART_UPLOAD_RETRY_DELAYS):
                raise
            time.sleep(PART_UPLOAD_RETRY_DELAYS[attempt])
            attempt += 1


def _upload(client: "Client", submission_id: str, name: str, source: ArtifactSource) -> None:
    artifact_id = _send(
        client,
        CREATE_SUBMISSION_ARTIFACT_MUTATION,
        submissionId=submission_id,
        name=name,
        contentType=None,
    )["createSubmissionArtifact"]["id"]
    etags = []
    for part, chunk in enumerate(_chunks(source)):
        url = _send(
            client,
            UPLOAD_SUBMISSION_ARTIFACT_PART_MUTATION,
            submissionArtifactId=artifact_id,
            part=part,
            partSize=len(chunk),
        )["uploadSubmissionArtifactPart"]
        etags.append(_put_part(client, url, chunk))
    _send(
        client,
        COMPLETE_SUBMISSION_ARTIFACT_MUTATION,
        submissionArtifactId=artifact_id,
        eTags=etags,
    )


def _draft_error(error: Exception, submission_id: str, deleted: bool) -> SubmissionError:
    """`error`, which happened after the draft `submission_id` was created, as
    a `SubmissionError` naming the draft and whether it was deleted."""
    if isinstance(error, SubmissionError):
        message, code, extensions = error.message, error.code, dict(error.extensions)
    else:
        message, code, extensions = str(error) or type(error).__name__, None, {}
    extensions["submission"] = {"id": submission_id, "deleted": deleted}
    return SubmissionError(message, code=code, extensions=extensions)


def _quoted(names: List[str]) -> str:
    return ", ".join(f"`{name}`" for name in names) or "none"


def _directory_files(directory: Path, expected: List[str]) -> Dict[str, Path]:
    """The files of the submission `directory`, by artifact name: every entry
    but hidden ones (`.name`) must be the file of one of the `expected`
    artifacts, which catches a misnamed file before it is left out."""
    files: Dict[str, Path] = {}
    unexpected: List[str] = []
    for entry in sorted(directory.iterdir()):
        if entry.name.startswith("."):
            continue
        if entry.name in expected and entry.is_file():
            files[entry.name] = entry
        else:
            unexpected.append(entry.name + ("/" if entry.is_dir() else ""))
    if unexpected:
        noun = "is not an artifact" if len(unexpected) == 1 else "are not artifacts"
        raise SubmissionError(
            f"{_quoted(unexpected)} in {directory} {noun} of the competition "
            f"(expected: {_quoted(expected)})",
            code="UNKNOWN_COMPETITION_ARTIFACT",
            extensions={"artifacts": unexpected},
        )
    return files


def submit(
    competition: str,
    artifacts: Union[Mapping[str, ArtifactSource], str, "os.PathLike[str]", None] = None,
    /,
    *,
    wait: bool = False,
    timeout: Optional[float] = None,
    client: Optional["Client"] = None,
    **named: ArtifactSource,
) -> Submission:
    """Submit files to the competition with the slug `competition`.

    Pass a directory holding the files under their artifacts' names (see
    `aqora competition info`): `submit("my-competition", "submission/")`.
    Every file in it but hidden ones (`.name`) must be an artifact of the
    competition. Or pass each artifact as a path or as bytes, in a mapping:
    `submit("my-competition", {"circuit.qasm": "out/circuit.qasm"})`, or by
    keyword for names that are Python identifiers:
    `submit("my-competition", circuit=Path("circuit.qasm"))`. Keywords add to
    a directory or a mapping.

    The submission is created, its artifacts uploaded and it is submitted for
    evaluation. With `wait=True`, this returns once it is evaluated (see
    `Submission.wait`). Raises `SubmissionError` when the files don't fit the
    competition or the platform refuses them, e.g. after the deadline or once
    the daily limit is reached. If submitting fails after the draft was
    created, the draft is deleted and the `SubmissionError` names it (see
    `SubmissionError`); an interruption (`KeyboardInterrupt`) deletes it too.
    """
    directory: Optional[Path] = None
    if isinstance(artifacts, (str, os.PathLike)):
        directory = Path(artifacts)
        if not directory.is_dir():
            raise NotADirectoryError(
                f"{directory} is not a directory: pass the directory of the submission's "
                "files, or a mapping of artifact names to files"
            )
        artifacts = None

    client = client or _default_client()
    spec = _send(client, COMPETITION_QUERY, slug=competition).get("competitionBySlug")
    if not spec:
        raise SubmissionError(
            f"Competition `{competition}` not found", code="COMPETITION_NOT_FOUND"
        )
    expected = [artifact["name"] for artifact in spec.get("artifacts") or []]
    required = [
        artifact["name"]
        for artifact in spec.get("artifacts") or []
        if not artifact.get("optional")
    ]

    files: Dict[str, ArtifactSource] = {}
    if directory is not None:
        files.update(_directory_files(directory, expected))
    for name, source in [*(artifacts or {}).items(), *named.items()]:
        if name in files:
            raise SubmissionError(
                f"Artifact `{name}` is given twice",
                code="DUPLICATE_ARTIFACT",
                extensions={"artifact": name},
            )
        files[name] = source

    unknown = [name for name in files if name not in expected]
    if unknown:
        raise SubmissionError(
            f"The competition has no artifact named {_quoted(unknown)}"
            f" (expected: {_quoted(expected)})",
            code="UNKNOWN_COMPETITION_ARTIFACT",
            extensions={"artifacts": unknown},
        )
    missing = [name for name in required if name not in files]
    if missing:
        where = f" in {directory}" if directory is not None else ""
        raise SubmissionError(
            f"Missing artifacts{where}: {_quoted(missing)}",
            code="MISSING_SUBMISSION_ARTIFACTS",
            extensions={"artifacts": missing},
        )
    max_size = spec.get("maxArtifactSize")
    for name, source in files.items():
        size = _source_size(name, source)
        if size == 0:
            raise SubmissionError(
                f"Artifact `{name}` is empty",
                code="SUBMISSION_ARTIFACT_EMPTY",
                extensions={"artifact": name},
            )
        if max_size is not None and size > max_size:
            raise SubmissionError(
                f"Artifact `{name}` is {size} bytes, more than the competition's "
                f"limit of {max_size} bytes",
                code="SUBMISSION_ARTIFACT_TOO_LARGE",
                extensions={"artifact": name, "size": size, "maxArtifactSize": max_size},
            )

    submission_id = _send(client, CREATE_SUBMISSION_MUTATION, competitionId=spec["id"])[
        "createSubmission"
    ]["node"]["id"]
    try:
        for name in expected:
            if name in files:
                _upload(client, submission_id, name, files[name])
        data = _send(client, SUBMIT_SUBMISSION_MUTATION, submissionId=submission_id)
    except BaseException as error:
        # Don't leave a half-made draft behind. This fails if it was submitted
        # after all (the response was lost): it is no longer a draft.
        try:
            _send(client, DELETE_SUBMISSION_MUTATION, submissionId=submission_id)
            deleted = True
        except Exception:
            deleted = False
        if not isinstance(error, Exception):
            raise
        raise _draft_error(error, submission_id, deleted) from error

    submission = Submission(submission_id, client=client)
    submission._data = data["submitSubmission"]
    if wait:
        submission.wait(timeout=timeout)
    return submission
