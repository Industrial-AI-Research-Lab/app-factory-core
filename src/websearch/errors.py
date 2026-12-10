from __future__ import annotations


class ProviderFailure(RuntimeError):
    def __init__(
        self, code: str, public_message: str, detail: str | None = None
    ) -> None:
        self.code = code
        self.public_message = public_message
        self.detail = detail
        super().__init__(f"{code}: {public_message}")

    def as_error(self) -> dict:
        error = {"code": self.code, "message": self.public_message}
        if self.detail is not None:
            error["detail"] = self.detail
        return error


class ProviderOutcomeUnknown(RuntimeError):
    """The provider answered and charged; what came after (ledger, artifact)
    did not finish."""

    def __init__(self, step: str) -> None:
        self.step = step
        super().__init__(step)
