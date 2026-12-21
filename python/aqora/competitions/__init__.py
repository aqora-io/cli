"""Aqora competitions: evaluator notebooks and submissions.

The platform runs a competition's evaluator notebook with
`python -m aqora.competitions.evaluate`, which calls its `verify` and
`measure` functions on the directory of a submission's files. Evaluators may
raise `Rejected` from here, or define their own. Contestants submit with
`submit`.
"""

from ._rejected import Rejected
from ._submit import EvaluationResult, Submission, SubmissionError, submit

__all__ = [
    "EvaluationResult",
    "Rejected",
    "Submission",
    "SubmissionError",
    "submit",
]
