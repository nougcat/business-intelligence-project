#!/usr/bin/env bash
# Dwuklik w Finderze: przygotowanie środowiska przed zajęciami.
cd "$(dirname "$0")" && ./scripts/przygotuj.sh
echo; read -r -p "Naciśnij Enter, aby zamknąć okno…" _
