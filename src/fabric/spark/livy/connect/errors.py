"""Safe, user-facing connector failures."""


class FabricSparkError(RuntimeError):
    """A connector failure whose message is safe to surface to the application."""


class FabricAuthenticationError(FabricSparkError):
    """Fabric credentials could not be acquired or were rejected."""


class FabricLivyError(FabricSparkError):
    """A Fabric Livy request or execution failed."""


class FabricRemoteError(FabricLivyError):
    """A remote failure described using only adapter-controlled diagnostics."""


class FabricRemoteAnalysisError(FabricRemoteError):
    """A recognized Spark analysis failure, with no remote message parameters."""

    def __init__(self, condition: str, summary: str, *, terminal: bool) -> None:
        self.condition = condition
        self.terminal = terminal
        super().__init__(
            f"Remote Spark analysis failed (AnalysisException) [{condition}]. {summary} "
            "See the Fabric Spark driver logs for full diagnostics."
        )


class FabricStreamingQueryError(FabricRemoteError):
    """A streaming query terminated with an exception; only Spark conditions are retained."""

    def __init__(self, error_class: str | None, cause: str | None) -> None:
        self.error_class = error_class
        self.cause = cause
        detail = f" [{cause}]" if cause else ""
        super().__init__(
            f"The remote streaming query failed{detail}. "
            "See the Fabric Spark driver logs for full diagnostics."
        )


class FabricTimeoutError(FabricLivyError):
    """A finite execution or session deadline expired."""


class FabricLivyRequestError(FabricLivyError):
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code
        super().__init__(f"Fabric Livy rejected the request (HTTP {status_code}).")


class FabricSessionReuseError(FabricSparkError):
    """Reusable-session identity, metadata, or locking could not be verified."""


class FabricUnknownOutcomeError(FabricLivyError):
    """A request may have executed and must not be blindly repeated."""


class FabricResultError(FabricLivyError):
    """A display payload is incomplete, malformed, or exceeds the allowed size."""


class FabricResultLimitError(FabricResultError):
    """A complete remote statement explicitly rejected its bounded result."""


class FabricPythonError(FabricLivyError):
    """An allowlisted remote Python compatibility or registration failure."""


class FabricLoggingError(FabricSparkError):
    """An explicitly requested diagnostic log could not be written."""


class UnsupportedOperationError(FabricSparkError):
    """The requested operation is outside the supported preview capabilities."""
