#!/usr/bin/env bash
# Install the built wheels into a clean environment and use them as a new user.
#
#   scripts/dev/wheel_smoke.sh DIST_DIR RUNTIME_ROOT
#
# DIST_DIR holds one equitylake_core and one cnequity wheel plus the cnequity
# sdist. Checks the release's dataset contract ships in both cnequity files,
# installs the two wheels into a new venv at RUNTIME_ROOT, and runs the
# offline sample from an empty working directory under a fresh HOME. CI runs it on every push so
# a release tag finds nothing new; release.yml runs it on what it uploads.
set -euo pipefail

dist=$(cd "$1" && pwd)
runtime=$2
root=$(cd "$(dirname "$0")/../.." && pwd)

version=$(python3 - "$root/pyproject.toml" <<'PY'
import sys, tomllib
with open(sys.argv[1], "rb") as fh:
    print(tomllib.load(fh)["project"]["version"])
PY
)
core=$(find "$dist" -maxdepth 1 -name 'equitylake_core-*.whl' -print -quit)
wheel=$(find "$dist" -maxdepth 1 -name 'cnequity-*.whl' -print -quit)
sdist=$(find "$dist" -maxdepth 1 -name 'cnequity-*.tar.gz' -print -quit)
test -n "$core" && test -n "$wheel" && test -n "$sdist"
tar -tzf "$sdist" | grep -Fx "cnequity-${version}/contracts/v${version}.json"
unzip -Z1 "$wheel" | grep -F "/share/cnequity/contracts/v${version}.json"

python3 -m venv "$runtime"
"$runtime/bin/python" -m pip install -q --upgrade pip
"$runtime/bin/pip" install -q "$core" "$wheel"

mkdir -p "$runtime/work" "$runtime/home"
cd "$runtime/work"
unset CNE_CONFIG PYTHONPATH XDG_CONFIG_HOME XDG_DATA_HOME XDG_CACHE_HOME XDG_STATE_HOME
export HOME="$runtime/home"
cne="$runtime/bin/cne"
"$cne" --version
"$cne" doctor
"$cne" config create --data-root "$runtime/production-layout"
"$cne" config validate
"$cne" init --layout-only
"$cne" init --profile sample \
  --data-root data/cnequity-sample --config-out configs/cnequity.sample.toml
"$cne" config validate --config configs/cnequity.sample.toml
"$cne" query --config configs/cnequity.sample.toml \
  --sql "SELECT symbol, trade_date, close, source FROM daily_bars LIMIT 5"
"$cne" status --config configs/cnequity.sample.toml --datasets
"$cne" verify --config configs/cnequity.sample.toml
"$cne" audit --config configs/cnequity.sample.toml --full --quality-only
"$runtime/bin/python" -I - <<'PY'
import sys
from pathlib import Path
import cnequity
from cnequity.query import load

assert Path(cnequity.__file__).resolve().is_relative_to(Path(sys.prefix).resolve())
bars = load("daily_bars", data_root="data/cnequity-sample")
assert bars.height == 150, bars.shape
assert bars["symbol"].n_unique() == 5
assert bars["trade_date"].n_unique() == 30
assert bars["source"].unique().to_list() == ["mock"]
print("Installed wheel: sample Parquet and Python query passed")
PY
