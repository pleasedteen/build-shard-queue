"""Domain error hierarchy.

Every error carries an HTTP-like ``status`` so the API layer can map it
straight to a response without leaking storage details.
"""


class QueueError(Exception):
    status = 500
    code = "internal_error"

    def __init__(self, message: str = "", *, details=None):
        super().__init__(message or self.__class__.__doc__ or self.code)
        self.details = details or {}


class NotFound(QueueError):
    """Requested batch or task does not exist."""

    status = 404
    code = "not_found"


class Conflict(QueueError):
    """Request conflicts with the current state of the resource."""

    status = 409
    code = "conflict"


class InvalidRequest(QueueError):
    """Malformed or semantically invalid request body."""

    status = 400
    code = "invalid_request"


class LeaseLost(Conflict):
    """The claim has expired or the token does not match."""

    code = "lease_lost"
