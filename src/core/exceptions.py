"""Domain exceptions for ingestion and external API calls."""


class YumeException(Exception):
    def __init__(
        self,
        message: str,
        code: str = "ERROR",
        details: dict | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.code = code
        self.details = details or {}


class IngestionException(YumeException):
    pass


class ExternalAPIException(YumeException):
    pass


class ExternalAPIAuthenticationException(ExternalAPIException):
    pass


class ExternalAPIRateLimitException(ExternalAPIException):
    pass


class CacheConnectionException(YumeException):
    pass


class ExternalAPIResponseException(ExternalAPIException):
    def __init__(
        self,
        status_code: int,
        response_body: str,
        message: str = "External API error",
    ) -> None:
        super().__init__(message, code="EXTERNAL_API_ERROR", details={"status_code": status_code, "body": response_body[:500]})
        self.status_code = status_code
        self.response_body = response_body
