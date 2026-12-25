#!/usr/bin/env python3
"""Self-check for release.yml: every install.sh asset name must be built.

CI is not available locally, so this verifies the contract that actually breaks
(a rename in one file and not the other) instead of trusting a YAML read-through.
"""
import re
import sys
from pathlib import Path

root = Path(__file__).resolve().parents[1]
install = (root / "install.sh").read_text()
workflow = (root / ".github" / "workflows" / "release.yml").read_text()

# install.sh builds the asset name from ${BIN} and ${GOARCH}.
binname = re.search(r'^BIN="([^"]+)"', install, re.M).group(1)

# Workflow: which arches it loops over, and what it names the output.
arches = re.findall(r'for arch in ([^;\n]+); do', workflow)
assert arches, "release.yml has no arch loop"
arches = arches[0].split()

built = set()
for arch in arches:
    built.add(f"{binname}-linux-{arch}")

# Workflow uploads these paths under files:.
uploaded = set()
for line in re.findall(r'dist/(kilo-relay-go-linux-[\w-]+)', workflow):
    uploaded.add(line)

# install.sh maps uname -m onto GOARCH values.
goarches = set(re.findall(r'GOARCH=(\w+)', install))
assert goarches, "install.sh defines no GOARCH mapping"

errors = []
if not goarches <= set(arches):
    errors.append(f"install.sh maps {sorted(goarches)}, workflow builds {sorted(arches)}")
if built != uploaded:
    errors.append(f"built {sorted(built)} but uploaded {sorted(uploaded)}")
if "SHA256SUMS" not in workflow:
    errors.append("no checksums published")

print("binary:", binname)
print("arches:", sorted(arches))
print("assets:", sorted(uploaded))
if errors:
    for e in errors:
        print("FAIL:", e)
    sys.exit(1)
print("OK: install.sh and release.yml agree")
