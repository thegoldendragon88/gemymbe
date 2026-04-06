from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, Generic, TypeVar

from sqlalchemy.ext.asyncio import AsyncSession

ModelT = TypeVar("ModelT")


class ProcessingResult:
    def __init__(
        self,
        total: int = 0,
        inserted: int = 0,
        skipped: int = 0,
        failed: int = 0,
        errors: list[str] | None = None,
    ) -> None:
        self.total = total
        self.inserted = inserted
        self.skipped = skipped
        self.failed = failed
        self.errors = errors or []
        self.processed_at = datetime.utcnow()

    def to_dict(self) -> dict[str, Any]:
        return {
            "total": self.total,
            "inserted": self.inserted,
            "skipped": self.skipped,
            "failed": self.failed,
            "errors": self.errors[:10],
            "processed_at": self.processed_at.isoformat(),
        }

    def __add__(self, other: "ProcessingResult") -> "ProcessingResult":
        return ProcessingResult(
            total=self.total + other.total,
            inserted=self.inserted + other.inserted,
            skipped=self.skipped + other.skipped,
            failed=self.failed + other.failed,
            errors=self.errors + other.errors,
        )


class BaseProcessor(ABC, Generic[ModelT]):
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    @abstractmethod
    async def process(self, records: list[dict[str, Any]]) -> ProcessingResult:
        pass

    @abstractmethod
    def transform_record(self, record: dict[str, Any]) -> ModelT:
        pass

    @abstractmethod
    async def get_existing_ids(self, records: list[dict[str, Any]]) -> set[Any]:
        pass
