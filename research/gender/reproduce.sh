#!/usr/bin/env bash
# From repository root. An existing destination is never reused.
set -euo pipefail
umask 077
export OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1
study=research/gender
target=${1:-output/gender_study/reproduction}
mkdir -p "$(dirname "$target")"
mkdir "$target"
target=$(realpath "$target")
poetry run python -B "$study/inputs.py"
poetry run python -B "$study/study.py" "$target/round1"
poetry run python -B "$study/round2.py" --root "$target"
poetry run python -B "$study/diagnostics.py" --root "$target"
Rscript --vanilla "$study/selection.R" "$target"
poetry run python -B "$study/round2.py" --extended --root "$target"
poetry run python -B "$study/validate.py" --root "$target"
diff -r -x runtime.json "$study/results" "$target"
