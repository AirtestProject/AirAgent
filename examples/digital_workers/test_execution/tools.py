from hashlib import sha256
from json import dumps
from uuid import uuid4
from xml.etree import ElementTree

from agno.run import RunContext
from agno.workflow.types import StepInput

from ..contracts import DeviceLease, TestResultLog
from ..storage import TEST_CASE_DIR, TEST_RESULT_DIR, find_test_case

SIMULATED_CLIENT_IP = "192.0.2.10"
_DEVICE_STATE_KEY = "test_execution_device"


def _session_state(run_context: RunContext) -> dict[str, object]:
    """Return the workflow session state shared by all steps and tools."""
    state = run_context.session_state
    if state is None:
        raise RuntimeError("Workflow session state is not initialized.")
    return state


def _allocated_device(run_context: RunContext) -> DeviceLease:
    """Return the device allocated by the workflow's first step."""
    lease = _session_state(run_context).get(_DEVICE_STATE_KEY)
    if lease is None:
        raise RuntimeError("No test device is allocated.")
    return DeviceLease.model_validate(lease)


def list_test_cases() -> str:
    """List every saved test case under workspace/test_cases."""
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
                    "id": case.get("id", ""),
                    "title": case.findtext("title", default="").strip(),
                }
            )
    return dumps(
        {"case_count": len(cases), "cases": cases},
        ensure_ascii=False,
    )


def read_test_case(test_case_id: str) -> str:
    """Read one saved XML test case by its case ID."""
    _, case = find_test_case(test_case_id)
    return ElementTree.tostring(case, encoding="unicode")


def execute_test_case(
    test_case_id: str, action: str, run_context: RunContext
) -> str:
    """Simulate one saved test case on the allocated device and write a log."""
    case_file, case = find_test_case(test_case_id)
    lease = _allocated_device(run_context)
    normalized_action = action.strip()
    if not normalized_action:
        raise ValueError("action must not be empty.")
    recorded_case_id = case.get("id", test_case_id.strip())

    digest = sha256(f"{lease.client_ip}:{normalized_action}".encode()).digest()
    status = "failed" if digest[0] % 5 == 0 else "passed"
    result = TestResultLog(
        run_id=uuid4(),
        client_ip=lease.client_ip,
        action=normalized_action,
        status=status,
        simulated=True,
        test_case_id=recorded_case_id,
        test_case_file=case_file.name,
    )
    TEST_RESULT_DIR.mkdir(parents=True, exist_ok=True)
    log_file = TEST_RESULT_DIR / f"{result.run_id.hex}.log"
    log_file.write_text(result.model_dump_json(indent=2) + "\n", encoding="utf-8")
    return dumps(
        {
            "run_id": result.run_id.hex,
            "log_file": log_file.name,
            "test_case_id": recorded_case_id,
            "test_case_file": case_file.name,
            "client_ip": lease.client_ip,
            "status": status,
            "simulated": True,
        },
        ensure_ascii=False,
    )


def acquire_test_device(step_input: StepInput, run_context: RunContext) -> str:
    """Allocate the simulated device and forward the execution request.

    The next step runs an agent, and Agno replaces an agent step's message with
    the previous step's output, so the request travels with the allocation.
    """
    lease = DeviceLease(
        lease_id=f"LEASE-{uuid4().hex[:12]}",
        client_ip=SIMULATED_CLIENT_IP,
        status="allocated",
    )
    _session_state(run_context)[_DEVICE_STATE_KEY] = lease.model_dump()
    request = (step_input.get_input_as_string() or "").strip()
    if not request:
        raise ValueError(
            "Workflow input must be a natural-language test execution request."
        )
    return (
        f"A simulated test device is allocated at {lease.client_ip} "
        f"for this run.\n\nUser request:\n{request}"
    )


def release_test_device(_step_input: StepInput, run_context: RunContext) -> str:
    """Release the workflow's simulated test device after execution."""
    lease_value = _session_state(run_context).pop(_DEVICE_STATE_KEY, None)
    if lease_value is None:
        raise RuntimeError("No test device is allocated.")
    lease = DeviceLease.model_validate(lease_value)
    return dumps(
        {
            "lease_id": lease.lease_id,
            "client_ip": lease.client_ip,
            "status": "released",
        },
        ensure_ascii=False,
    )
