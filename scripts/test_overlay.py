#!/usr/bin/env python3
"""Expose tests/testdata files as Go test files beside their packages."""
import json
import pathlib
import sys

root = pathlib.Path(__file__).resolve().parent.parent
source = root / "tests" / "testdata"
replacement = {}
for test_file in source.rglob("*_test.go"):
    virtual_file = root / "src" / test_file.relative_to(source)
    replacement[str(virtual_file)] = str(test_file)
pathlib.Path(sys.argv[1]).write_text(json.dumps({"Replace": replacement}))
