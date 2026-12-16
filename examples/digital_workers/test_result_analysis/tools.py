from json import dumps
from pathlib import Path
from uuid import UUID
from xml.etree import ElementTree

from ..contracts import TestResultLog
from ..storage import (
    TEST_CASE_DIR,
    TEST_REPORT_DIR,
    TEST_RESULT_DIR,
    find_test_case,
    next_report_file,
)


def _read_result_log(path: Path) -> TestResultLog:
    try:
        return TestResultLog.model_validate_json(path.read_text(encoding="utf-8"))
    except ValueError as error:
        raise ValueError(f"Invalid test-result log {path.name}.") from error


def _result_log_files() -> list[Path]:
    TEST_RESULT_DIR.mkdir(parents=True, exist_ok=True)
    return sorted(TEST_RESULT_DIR.glob("*.log"))


def list_test_cases() -> str:
    """List every saved test case and its XML file under workspace/test_cases."""
    TEST_CASE_DIR.mkdir(parents=True, exist_ok=True)
    cases = []
    for path in sorted(TEST_CASE_DIR.glob("TC-*.xml")):
        try:
            root = ElementTree.parse(path).getroot()
        except ElementTree.ParseError as error:
            raise ValueError(f"Invalid XML in test-case file {path.name}.") from error
        for case in root.findall("test_case"):
            cases.append(
                {
                    "test_case_id": case.get("id", ""),
                    "title": case.findtext("title", default="").strip(),
                    "file": path.name,
                }
            )
    return dumps({"case_count": len(cases), "cases": cases}, ensure_ascii=False)


def list_test_results() -> str:
    """List every saved test-result log and its run ID under workspace/test_results."""
    results = []
    for path in _result_log_files():
        result = _read_result_log(path)
        results.append(
            {
                "run_id": result.run_id.hex,
                "status": result.status,
                "test_case_id": result.test_case_id,
                "test_case_file": result.test_case_file,
                "file": path.name,
            }
        )
    return dumps({"result_count": len(results), "results": results}, ensure_ascii=False)


def read_test_case(test_case_id: str) -> str:
    """Read one saved XML test case by its case ID."""
    _, case = find_test_case(test_case_id)
    return ElementTree.tostring(case, encoding="unicode")


def read_test_result(run_id: str) -> str:
    """Read one simulated test-result log by its run ID."""
    try:
        run_uuid = UUID(run_id)
    except ValueError as error:
        raise ValueError(
            "run_id must be a valid UUID returned by test execution."
        ) from error
    log_file = TEST_RESULT_DIR / f"{run_uuid.hex}.log"
    try:
        result = _read_result_log(log_file)
    except FileNotFoundError as error:
        raise ValueError("No test result log exists for this run ID.") from error
    if result.run_id != run_uuid:
        raise ValueError("The test result log does not match the requested run ID.")
    return result.model_dump_json()


def save_test_report(report: str, run_ids: list[str] | None = None) -> str:
    """Save an analysis report with its source run IDs as a Markdown file.

    Omit run_ids to record every result log saved in workspace/test_results.
    """
    report_content = report.strip()
    if not report_content:
        raise ValueError("report must not be empty.")

    if run_ids is None:
        normalized_ids = [
            _read_result_log(path).run_id.hex for path in _result_log_files()
        ]
        if not normalized_ids:
            raise ValueError("No test result logs exist in workspace/test_results.")
    else:
        if not run_ids:
            raise ValueError(
                "Provide at least one run ID, or omit run_ids to use every saved log."
            )
        normalized_ids = []
        for run_id in run_ids:
            try:
                normalized_ids.append(UUID(run_id).hex)
            except ValueError as error:
                raise ValueError(f"Invalid run ID: {run_id!r}.") from error

    report_file = next_report_file()
    content = "\n".join(
        [
            "# 测试结果分析报告",
            "",
            "## 来源运行",
            "",
            *[f"- `{run_id}`" for run_id in normalized_ids],
            "",
            report_content,
            "",
        ]
    )
    report_file.write_text(content, encoding="utf-8", newline="\n")
    return dumps(
        {
            "report_file": report_file.relative_to(TEST_REPORT_DIR.parent).as_posix(),
            "run_ids": normalized_ids,
        },
        ensure_ascii=False,
    )
