"""Local reader compatibility checks for the ride contract."""

from typing import Any
import json
from pathlib import Path
from jsonschema import Draft202012Validator


def schema(version: int) -> dict[str, Any]:
    path = {1: "ride.v1.json", 2: "ride.json"}[version]
    return dict(json.loads(Path(__file__).with_name(path).read_text()))


def check() -> None:
    old, new = schema(1), schema(2)
    Draft202012Validator.check_schema(new)
    if set(new["required"]) - set(old["required"]):
        raise ValueError("New required field")
    for name, previous in old["properties"].items():
        current = new["properties"][name]
        if name == "status":
            if not set(previous["enum"]) <= set(current["enum"]):
                raise ValueError("Missing v1 status")
        elif previous != current:
            raise ValueError(f"Changed v1 field {name}")


if __name__ == "__main__":
    check()
