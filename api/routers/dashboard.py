from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import HTMLResponse

router = APIRouter()

_TEMPLATE_PATH = Path(__file__).parent.parent / "templates" / "dashboard.html"


@router.get("/dashboard", response_class=HTMLResponse, include_in_schema=False)
def dashboard():
    """Serve the live sales dashboard."""
    return HTMLResponse(content=_TEMPLATE_PATH.read_text(encoding="utf-8"))
