"""The error every exercise stub raises until the owner writes the function."""

from __future__ import annotations


class NotStarted(NotImplementedError):
    """Raised by a function the owner has not written yet.

    The grader reports a test that meets it as "not started" (a skip); with
    ``--strict-stubs`` (the check that no grader passes on a stub) it fails.
    """
