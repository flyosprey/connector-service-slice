import json
from pathlib import Path

from .models import Invoice

DEFAULT_FIXTURE_PATH = Path(__file__).resolve().parent.parent / "fixtures" / "demo_invoices.json"


def load_fixture_invoices(path: Path | str = DEFAULT_FIXTURE_PATH) -> list[Invoice]:
    """Load demo invoices from a JSON fixture file so the invoice count is editable without code changes."""
    raw = json.loads(Path(path).read_text())
    return [Invoice(**item) for item in raw]
