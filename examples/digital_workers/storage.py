from pathlib import Path
import re
from xml.etree import ElementTree

ASSETS_DIR = Path(__file__).resolve().parent / "assets"
DESIGN_DOC_DIR = ASSETS_DIR / "design_docs"
WORKSPACE_DIR = ASSETS_DIR.parent / "workspace"
TEST_CASE_DIR = WORKSPACE_DIR / "test_cases"
TEST_RESULT_DIR = WORKSPACE_DIR / "test_results"
TEST_REPORT_DIR = WORKSPACE_DIR / "test_reports"

_DESIGN_DOC_SUFFIXES = (".md", ".txt", ".json", ".yaml", ".yml")
_TEST_CASE_FILE_PATTERN = re.compile(r"^TC-(\d{3})\.xml$")


def _clean_identifier(identifier: str, *, label: str) -> str:
    value = identifier.strip()
    if not value or Path(value).name != value or value in {".", ".."}:
        raise ValueError(f"{label} must be a non-empty file identifier.")
    return value


def _design_doc_path(requirement_id: str) -> Path:
    identifier = _clean_identifier(requirement_id, label="requirement_id")
    stem = Path(identifier).stem
    for suffix in _DESIGN_DOC_SUFFIXES:
        candidate = DESIGN_DOC_DIR / f"{stem}{suffix}"
        if candidate.is_file():
            return candidate
    raise FileNotFoundError(f"No design document found for requirement ID {stem!r}.")


def read_design_document(requirement_id: str) -> str:
    """Read the design document identified by a requirement ID."""
    path = _design_doc_path(requirement_id)
    return path.read_text(encoding="utf-8")


def next_test_case_file() -> Path:
    """Return the next sequential XML file path for a test-point document."""
    TEST_CASE_DIR.mkdir(parents=True, exist_ok=True)
    numbers = [
        int(match.group(1))
        for path in TEST_CASE_DIR.iterdir()
        if path.is_file() and (match := _TEST_CASE_FILE_PATTERN.match(path.name))
    ]
    number = max(numbers, default=0) + 1
    return TEST_CASE_DIR / f"TC-{number:03}.xml"


def test_case_file_path(file_name: str) -> Path:
    """Resolve a test-case XML filename within the local test-case directory."""
    name = _clean_identifier(file_name, label="test_case_file")
    if not name.endswith(".xml"):
        name = f"{name}.xml"
    if not _TEST_CASE_FILE_PATTERN.fullmatch(name):
        raise ValueError("test_case_file must use the TC-001.xml naming format.")
    path = (TEST_CASE_DIR / name).resolve()
    if path.parent != TEST_CASE_DIR.resolve():
        raise ValueError("test_case_file must stay inside the test-case directory.")
    return path


def find_test_case(test_case_id: str) -> tuple[Path, ElementTree.Element]:
    """Find a test case by ID in the sequential XML test-case files."""
    identifier = _clean_identifier(test_case_id, label="test_case_id")
    TEST_CASE_DIR.mkdir(parents=True, exist_ok=True)
    for path in sorted(TEST_CASE_DIR.glob("TC-*.xml")):
        try:
            root = ElementTree.parse(path).getroot()
        except ElementTree.ParseError as error:
            raise ValueError(f"Invalid XML in test-case file {path.name}.") from error
        for case in root.findall("test_case"):
            if case.get("id") == identifier:
                return path, case
    raise FileNotFoundError(f"No test case found for ID {identifier!r}.")


def next_report_file() -> Path:
    """Return the next sequential Markdown file path for a test report."""
    TEST_REPORT_DIR.mkdir(parents=True, exist_ok=True)
    numbers = []
    for path in TEST_REPORT_DIR.glob("REPORT-*.md"):
        try:
            numbers.append(int(path.stem.removeprefix("REPORT-")))
        except ValueError:
            continue
    return TEST_REPORT_DIR / f"REPORT-{max(numbers, default=0) + 1:03}.md"
