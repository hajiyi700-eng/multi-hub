"""Generate or verify the installable skill's file manifest."""
import argparse
import hashlib
import json
from pathlib import Path


def file_hashes(root):
    return {
        path.relative_to(root).as_posix(): hashlib.sha256(path.read_bytes()).hexdigest()
        for path in sorted(root.rglob("*"))
        if path.is_file()
        and path.name != "release-manifest.json"
        and "__pycache__" not in path.parts
        and path.suffix != ".pyc"
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("record", "verify"))
    parser.add_argument("--version", default="abc-continuation-1")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    manifest = root / "release-manifest.json"
    actual = file_hashes(root)
    if args.action == "record":
        manifest.write_text(json.dumps({"version": args.version, "files": actual}, indent=2) + "\n", encoding="utf-8")
        return 0
    expected = json.loads(manifest.read_text(encoding="utf-8"))["files"]
    changed = sorted(key for key in actual.keys() | expected.keys() if actual.get(key) != expected.get(key))
    print(json.dumps({"valid": not changed, "changed": changed, "files": len(actual)}))
    return int(bool(changed))


if __name__ == "__main__":
    raise SystemExit(main())
