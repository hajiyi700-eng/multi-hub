"""Print bounded read-only evidence for a checker."""
import argparse
import hashlib
import json
from pathlib import Path


def _within(project, value):
    path = (project / value).resolve(strict=True)
    if not path.is_relative_to(project) or not path.is_file():
        raise ValueError(f"Expected a file inside the project: {value}")
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("project", type=Path)
    parser.add_argument("operation", choices=("hash", "tail"))
    parser.add_argument("files", nargs="+")
    args = parser.parse_args()
    project = args.project.resolve(strict=True)
    try:
        evidence = []
        for value in args.files:
            path = _within(project, value)
            with path.open("rb") as handle:
                if args.operation == "hash":
                    digest = hashlib.file_digest(handle, "sha256").hexdigest()
                    row = {"sha256": digest, "size": handle.tell()}
                else:
                    handle.seek(max(0, path.stat().st_size - 8192))
                    row = {"lines": handle.read(8192).decode("utf-8", errors="replace").splitlines()[-30:]}
            evidence.append({"path": path.relative_to(project).as_posix(), **row})
    except (OSError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")
    print(json.dumps(evidence, ensure_ascii=True, indent=2))


if __name__ == "__main__":
    main()
