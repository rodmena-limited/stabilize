"""Commands as people write them take any text, also text with brackets and code in it."""

from __future__ import annotations

import os

import pytest

from stabilize.tasks.shell_placeholders import PlaceholderError, fill

TEXT = "see [the docs](https://e.org/a[1]) and run `make all` for $(cost) - [x] done"
COMMANDS = r"""
git commit -m {v}
git add -A && git commit -m {v} && git push origin HEAD
cd "$HOME/repo" && git log -1 --format=%H && gh pr create --title {v} --body {v}
set -euo pipefail; cd /srv/app; ./deploy.sh --message {v}
set -euo pipefail ~ IFS=$'\n\t' ~ curl -fsS -X POST "$HOOK_URL" -d {v}
curl -sS -H "Authorization: Bearer $TOKEN" -d {v} https://e.org/api | jq -r '.id'
curl -sS -H "Authorization: Bearer $TOKEN" --data-binary @- https://e.org <<EOF ~ {"text": "{v}"} ~ EOF
jq -n --arg text {v} '{text: $text}' | curl -d @- https://e.org
jq -n --arg t {v} '{a: [$t], b: ($t | length)}'
python3 -c 'import sys; print(len(sys.argv[1]))' {v}
python3 script.py --prompt {v} --n $N
source .venv/bin/activate && python -m app {v}
. ./env.sh && ./run {v}
. "$HOME/.nvm/nvm.sh" && nvm use 20 && node index.js {v}
for f in *.txt; do echo "$f"; done; echo {v}
for f in $(ls); do wc -l "$f"; done && notify {v}
for i in $(seq 1 3); do curl -s "$URL" && break || sleep 1; done; echo {v}
if [ -f a.txt ]; then cat a.txt; else echo {v}; fi
if [[ -f a.txt && "$MODE" == "prod" ]]; then echo {v}; fi
[ -z "$X" ] && X=1; echo "$X" {v}
test -d out || mkdir out; echo {v} > out/a.txt
echo {v} >> log.txt
echo {v} | tee -a log.txt | mail -s {v} team@e.org
printf '%s\n' {v} > /tmp/x
printf "%s: %s\n" "$(date)" {v}
printf "$(date) %s\n" {v}
docker run --rm -e MSG={v} image sh -c 'echo "$MSG"'
docker exec app sh -c 'cd /app && ./x "$1"' _ {v}
ssh host true && echo {v}
OUT=$(mktemp); trap 'rm -f "$OUT"' EXIT; echo {v} > "$OUT"; wc -c "$OUT"
D=$(cd "$(dirname "$0")" && pwd); "$D/tool" {v}
PY=$(which python3 || which python); "$PY" x.py {v}
PY=${PYTHON:-python3}; $PY x.py {v}
CMD="python3 -u"; $CMD x.py {v}
ARGS="--a --b"; tool $ARGS {v}
ARGS=(--a --b {v}); tool "${ARGS[@]}"
args=(); args+=(--x); args+=({v}); tool "${args[@]}"
psql "$DSN" -v ON_ERROR_STOP=1 -c 'select 1' && echo {v}
awk -F, '{ print $1 }' f.csv; echo {v}
awk '{ s += $1 } END { print s }' f.csv; echo {v}
sed -i 's/a/b/' f && echo {v}
grep -q "[0-9]" f || echo {v}
grep -E '^(a|b)[0-9]+$' f; echo {v}
find . -name '*.py' -exec wc -l {} \; ; echo {v}
find . -name '*.py' | xargs grep -n foo; echo {v}
tar czf out-$(date +%F).tgz dir && echo {v}
export MSG={v}; ./tool
MSG={v} ./tool
MSG={v}; ./tool "$MSG"
MSG={v}; echo "${MSG}"; echo "$MSG" | wc -c
MSG={v}; echo "${MSG:0:50}"
MSG={v}; echo "${MSG//a/b}"
MSG={v}; [ -n "$MSG" ] && ./tool "$MSG"
MSG={v}; [[ -n $MSG ]] && ./tool "$MSG"
case "$ENV" in prod) echo p;; *) echo {v};; esac
cat <<'EOF' > cfg ~ [section] ~ key=value ~ EOF ~ echo {v}
cat <<EOF > cfg ~ [section] ~ key={v} ~ EOF
claude -p {v} --output-format json
timeout 60 ./tool {v} 2>&1 | tail -n 5
(cd sub && make) && echo {v}
{ echo a; echo {v}; } > f
make -j$(nproc) MSG={v}
npm run build -- --message {v}
"$(npm bin)/eslint" --fix && echo {v}
log() { echo "[$(date +%T)] $*"; }; log start; ./x {v}; log done
log() { echo "[$(date +%T)] $*"; }; log {v}
die() { echo "$1" >&2; exit 1; }; [ -f x ] || die {v}
retry() { local n=0; until "$@"; do sleep 1; done; }; retry curl -d {v} https://e.org
x=$(cat f); echo "$x" {v}
while read -r line; do echo "$line"; done < f; echo done
sleep 1 & wait; echo {v}
cp a b; chmod +x b; ./b {v}
bash -lc 'source ~/.profile && tool "$1"' _ {v}
bash -c 'set -e; for i in 1 2; do echo "$i"; done; echo "$1"' _ {v}
sh -c 'exec tool "$@"' _ {v}
kubectl exec pod -- sh -c 'echo "$0"' {v}
sudo -u app bash -c 'tool "$1"' _ {v}
[[ -n $A && ( $B == x || "$C" != y ) ]] && echo {v}
while [[ $A -nt $B || "$C" ]]; do break; done; echo {v}
"""


def commands() -> list[str]:
    """The commands, one in each line. `` ~ `` stands for a new line in a command."""
    return [line.replace(" ~ ", "\n") for line in COMMANDS.strip().splitlines()]


@pytest.mark.parametrize("command", commands(), ids=lambda command: command.split()[0])
def test_a_usual_command_takes_text_with_brackets_and_code(command: str) -> None:
    assert "{v}" not in fill(command, {"v": TEXT}, "bash", os.environ)
    with pytest.raises(PlaceholderError, match="command substitution"):
        fill(f"{command}\nx={{v}}; (( x ))", {"v": TEXT}, "bash", os.environ)
