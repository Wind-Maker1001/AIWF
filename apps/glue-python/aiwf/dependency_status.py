from __future__ import annotations

import importlib.util
import importlib
from typing import Any, Dict


def _module_status(name: str) -> dict[str, Any]:
    try:
        spec = importlib.util.find_spec(name)
    except ModuleNotFoundError:
        spec = None
    status = {"installed": spec is not None, "usable": False}
    if spec is None:
        status["error"] = "module not installed"
        return status
    try:
        module = importlib.import_module(name)
        status["usable"] = module is not None
        status["version"] = str(getattr(module, "__version__", "") or "")
    except Exception as exc:
        status["error"] = str(exc)
    return status


def dependency_status() -> Dict[str, Any]:
    return {
        "pandera": {**_module_status("pandera"), "required_for_quality_contract": True},
        "rapidfuzz": {**_module_status("rapidfuzz"), "required": True},
        "dateparser": {**_module_status("dateparser"), "required": True},
        "phonenumbers": {**_module_status("phonenumbers"), "required": True},
        "openpyxl": {**_module_status("openpyxl"), "required_for": ["xlsx"]},
        "pypdf": {**_module_status("pypdf"), "required_for": ["pdf_text"]},
        "python_docx": {**_module_status("docx"), "required_for": ["docx"]},
    }
