"""Aqora competitions: evaluator notebooks and submissions.

A competition's evaluator notebook imports `Artifact` and `Rejected` from
here; the platform runs it with `python -m aqora.competitions.evaluate`.
Contestants submit with `submit`.
"""

from ._artifact import Artifact, ArtifactUnavailable, Rejected
from ._submit import EvaluationResult, Submission, SubmissionError, submit

__all__ = [
    "Artifact",
    "ArtifactUnavailable",
    "EvaluationResult",
    "Rejected",
    "Submission",
    "SubmissionError",
    "submit",
]
