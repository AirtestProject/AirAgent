from ..storage import read_design_document as _read_design_document


def read_design_document(requirement_id: str) -> str:
    """Read the design document for a requirement ID from the assets directory."""
    return _read_design_document(requirement_id)
