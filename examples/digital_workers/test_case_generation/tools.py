from json import dumps
from threading import Lock
from xml.etree import ElementTree

from ..contracts import TestCase
from ..storage import (
    TEST_CASE_DIR,
    find_test_case,
    next_test_case_file,
    read_design_document as _read_design_document,
    test_case_file_path,
)

_SAVE_LOCK = Lock()


def read_design_document(requirement_id: str) -> str:
    """Read the design document for a requirement ID from the assets directory."""
    return _read_design_document(requirement_id)


def _test_case_to_xml(test_case: TestCase) -> ElementTree.Element:
    case = ElementTree.Element("test_case", {"id": test_case.id})
    ElementTree.SubElement(case, "title").text = test_case.title
    requirements = ElementTree.SubElement(case, "requirement_ids")
    for requirement_id in test_case.requirement_ids:
        ElementTree.SubElement(requirements, "requirement_id").text = requirement_id
    preconditions = ElementTree.SubElement(case, "preconditions")
    for precondition in test_case.preconditions:
        ElementTree.SubElement(preconditions, "item").text = precondition
    steps = ElementTree.SubElement(case, "steps")
    for step in test_case.steps:
        ElementTree.SubElement(steps, "step").text = step
    ElementTree.SubElement(case, "expected_result").text = test_case.expected_result
    return case


def _find_test_point_file(test_point: str):
    for path in sorted(TEST_CASE_DIR.glob("TC-*.xml")):
        try:
            root = ElementTree.parse(path).getroot()
        except ElementTree.ParseError as error:
            raise ValueError(f"Invalid XML in test-case file {path.name}.") from error
        if root.tag == "test_cases" and root.get("test_point") == test_point:
            return path, root
    return None, None


def save_test_cases(test_point: str, test_cases: list[TestCase]) -> str:
    """Write all cases for one test point into one sequential XML file."""
    point = test_point.strip()
    if not point:
        raise ValueError("test_point must not be empty.")
    if not test_cases:
        raise ValueError("Provide at least one test case.")

    with _SAVE_LOCK:
        TEST_CASE_DIR.mkdir(parents=True, exist_ok=True)
        case_ids = [test_case.id for test_case in test_cases]
        if len(set(case_ids)) != len(case_ids):
            raise ValueError("Test case IDs must be unique within one save operation.")
        for case_id in case_ids:
            try:
                find_test_case(case_id)
            except FileNotFoundError:
                continue
            raise ValueError(f"Test case ID {case_id!r} already exists.")

        path, root = _find_test_point_file(point)
        if root is None:
            path = next_test_case_file()
            root = ElementTree.Element("test_cases", {"test_point": point})
        for test_case in test_cases:
            root.append(_test_case_to_xml(test_case))
        ElementTree.indent(root, space="  ")
        ElementTree.ElementTree(root).write(
            path, encoding="utf-8", xml_declaration=True
        )

    return dumps(
        {
            "test_case_file": path.name,
            "test_point": point,
            "case_ids": case_ids,
            "case_count": len(case_ids),
        },
        ensure_ascii=False,
    )


def validate_test_cases(test_case_file: str) -> str:
    """Validate XML structure and required fields for every saved test case."""
    errors: list[str] = []
    try:
        path = test_case_file_path(test_case_file)
        root = ElementTree.parse(path).getroot()
    except (FileNotFoundError, ValueError, ElementTree.ParseError) as error:
        return dumps({"valid": False, "errors": [str(error)], "case_count": 0})

    if root.tag != "test_cases" or not root.get("test_point"):
        errors.append("Root must be test_cases with a non-empty test_point.")
    cases = root.findall("test_case")
    if not cases:
        errors.append("At least one test_case is required.")
    seen_ids: set[str] = set()
    for index, case in enumerate(cases, start=1):
        prefix = f"test_case[{index}]"
        case_id = case.get("id", "").strip()
        if not case_id:
            errors.append(f"{prefix} requires an id.")
        elif case_id in seen_ids:
            errors.append(f"{prefix} has duplicate id {case_id!r}.")
        seen_ids.add(case_id)
        for field in (
            "title",
            "requirement_ids",
            "preconditions",
            "steps",
            "expected_result",
        ):
            element = case.find(field)
            if element is None:
                errors.append(f"{prefix} requires the {field} field.")
        steps = case.findall("./steps/step")
        if not any((step.text or "").strip() for step in steps):
            errors.append(f"{prefix} requires at least one execution step.")
        expected = case.findtext("expected_result", default="").strip()
        if not expected:
            errors.append(f"{prefix} requires an expected_result.")

    return dumps(
        {
            "valid": not errors,
            "errors": errors,
            "case_count": len(cases),
            "case_ids": sorted(seen_ids),
        },
        ensure_ascii=False,
    )
