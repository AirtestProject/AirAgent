from collections import Counter
from collections.abc import Iterable
from typing import Annotated, Literal, Optional
from uuid import UUID

from pydantic import BaseModel, Field, StringConstraints

NonEmptyText = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1)]


class TestCase(BaseModel):
    id: NonEmptyText
    title: NonEmptyText
    requirement_ids: list[NonEmptyText] = Field(min_length=1)
    preconditions: list[NonEmptyText] = Field(default_factory=list)
    steps: list[NonEmptyText] = Field(min_length=1)
    expected_result: NonEmptyText


class DeviceLease(BaseModel):
    lease_id: NonEmptyText
    client_ip: NonEmptyText
    status: Literal["allocated", "released"]


class TestResultLog(BaseModel):
    run_id: UUID
    client_ip: NonEmptyText
    action: NonEmptyText
    status: Literal["passed", "failed"]
    simulated: Literal[True]
    test_case_id: Optional[NonEmptyText] = None
    test_case_file: Optional[NonEmptyText] = None


class MockCaseResult(BaseModel):
    case: TestCase
    status: Literal["passed", "failed"]
    observed_result: str


class MockRun(BaseModel):
    run_id: UUID
    client_ip: str
    simulated: Literal[True]
    results: list[MockCaseResult] = Field(min_length=1)


def duplicate_ids(ids: Iterable[str]) -> list[str]:
    return sorted(item_id for item_id, count in Counter(ids).items() if count > 1)
