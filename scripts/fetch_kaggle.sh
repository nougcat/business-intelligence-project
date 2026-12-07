#!/usr/bin/env bash
# Pobiera zbiór Kaggle (publiczny, bez logowania) i rozkłada pliki:
#   10 migawek -> data/raw/offers/, migawka 2024-06 -> data/demo_batch/ (na demo)
set -euo pipefail
cd "$(dirname "$0")/.."
python3 -m venv .venv-kaggle >/dev/null && .venv-kaggle/bin/pip -q install kagglehub
P=$(.venv-kaggle/bin/python -c "import kagglehub;print(kagglehub.dataset_download('krzysztofjamroz/apartment-prices-in-poland'))" | tail -1)
mkdir -p data/raw/offers data/demo_batch
for f in "$P"/apartments_pl_*.csv; do
  case "$f" in *2024_06*) cp "$f" data/demo_batch/;; *) cp "$f" data/raw/offers/;; esac
done
ls data/raw/offers data/demo_batch
