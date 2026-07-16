from __future__ import annotations

import argparse
import importlib
import json
import pathlib
import sys
from typing import Any


def build_spec(root: pathlib.Path) -> dict[str, Any]:
    app_root = root / "apps" / "glue-python"
    sys.path.insert(0, str(app_root))
    try:
        module = importlib.import_module("app")
        spec = module.app.openapi()
    finally:
        sys.path.pop(0)

    version = str(spec.get("openapi") or "")
    if not version.startswith("3.1"):
        raise ValueError(f"Glue must export OpenAPI 3.1, got {version!r}")

    seen: set[str] = set()
    for path, path_item in (spec.get("paths") or {}).items():
        for method in ("get", "post", "put", "delete", "patch"):
            operation = (path_item or {}).get(method)
            if not isinstance(operation, dict):
                continue
            operation_id = str(operation.get("operationId") or "").strip()
            if not operation_id:
                raise ValueError(f"Glue operationId missing: {method.upper()} {path}")
            if operation_id in seen:
                raise ValueError(f"Glue operationId duplicated: {operation_id}")
            seen.add(operation_id)

    # The generated artifact is portable; deployment topology comes from the
    # desktop runtime manifest, never from an OpenAPI server URL.
    spec.pop("servers", None)
    return spec


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", default=str(pathlib.Path(__file__).resolve().parents[2]))
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()

    root = pathlib.Path(args.root).resolve()
    output = root / "contracts" / "glue" / "openapi.v1.json"
    expected = json.dumps(build_spec(root), ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    current = output.read_text(encoding="utf-8") if output.exists() else ""
    if current == expected:
        return 0
    if args.check:
        print(f"stale server-generated OpenAPI: {output}", file=sys.stderr)
        return 1
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(expected, encoding="utf-8", newline="\n")
    print(f"generated: {output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
