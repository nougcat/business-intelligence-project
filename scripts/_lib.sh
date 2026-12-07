# Wspólne funkcje skryptów demo (source).
set -uo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
B=$'\033[1m'; G=$'\033[32m'; Y=$'\033[33m'; R=$'\033[31m'; C=$'\033[36m'; N=$'\033[0m'
say()  { echo; echo "${B}${C}▶ $*${N}"; }
ok()   { echo "${G}✔ $*${N}"; }
warn() { echo "${Y}! $*${N}"; }
die()  { echo "${R}✘ $*${N}"; exit 1; }
pause(){ [ "${AUTO:-0}" = 1 ] && return; echo; read -r -p "${B}[Enter] dalej…${N} " _; }
af()   { docker compose exec -T airflow-scheduler airflow "$@" 2>/dev/null; }
sql()  { docker compose exec -T postgres psql -U postgres -d staging -P pager=off "$@"; }
sqlv() { sql -tAc "$1" 2>/dev/null | tr -d '[:space:]'; }

# stan ostatniego przebiegu DAG-a: "<run_id> <state>"
last_run() { af dags list-runs "$1" -o plain | awk 'NR==2{print $2, $3}'; }

# czeka, aż pojawi się NOWY przebieg DAG-a (inny niż $2) i się zakończy
wait_run() {
  local dag=$1 prev=$2 t=0 run state
  printf "  czekam na %s " "$dag"
  while :; do
    read -r run state <<<"$(last_run "$dag")"
    if [ -n "${run:-}" ] && [ "$run" != "$prev" ] && [[ "$state" =~ ^(success|failed)$ ]]; then
      echo; [ "$state" = success ] && ok "$dag: $state" || warn "$dag: $state"; return 0
    fi
    t=$((t+3)); [ $t -gt 300 ] && { echo; warn "$dag: przekroczony czas oczekiwania"; return 1; }
    printf "."; sleep 3
  done
}
