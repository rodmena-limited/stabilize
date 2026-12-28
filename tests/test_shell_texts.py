from __future__ import annotations

import base64
import subprocess
from pathlib import Path

import pytest

from stabilize.models.status import WorkflowStatus as S
from tests.test_shell_reach import BEHIND, END, LISTED, run, runs_unchecked

SPLIT = "a[$-(touch MARK)]"
SLASHED = r"a[$\(touch MARK)]"
BESIDE = r"b[$\(touch MARK)]"
UPPER = r"a[\X24(touch MARK)]"
WORDS = base64.b64encode(LISTED.encode()).decode()
HEX = LISTED.encode().hex()
OCTAL = "".join(f"{byte:03o}" for byte in LISTED.encode())
BITS = "".join(f"{byte:08b}" for byte in LISTED.encode())
NUMBERS = " ".join(str(byte) for byte in LISTED.encode())
CODES = "".join(f"\\x{byte:02x}" for byte in LISTED.encode())
WEB = "".join(f"%{byte:02x}" for byte in LISTED.encode())

FORMS = {
    "arithmetic behind a brace": ("x={v}; {((x))}", LISTED),
    "a comparison on the next line": ("x={v}\n[[\n$x -eq 1 ]]", LISTED),
    "a comparison on the line behind and": ("x={v}\n[[ 1 = 1 &&\n1 -lt $x ]]", LISTED),
    "a name on the next line": ("x={v}\n[[ !\n-v $x ]]", LISTED),
    "a target joined to its option": ("read x <<< {v}; printf -v'a[x]' 1", BESIDE),
    "a target in the quotes of its option": ("read x <<< {v}; printf '-va[x]' 1", BESIDE),
    "a subscript over two words of a list": ("x={v}; a=([x]=1 [0]=2)", LISTED),
    "arithmetic in a here-document": ("x={v}; cat <<E\n$((x))\nE", LISTED),
    "arithmetic in the default of a variable": ('x={v}; echo "${y:-$((x))}"', LISTED),
    "arithmetic in a pattern": ('x={v}; echo "${PWD#$((x))}"', LISTED),
    "arithmetic for a descriptor": ("x={v}; echo a >&$((x))", LISTED),
    "arithmetic in a case": ("x={v}; case $((x)) in 1) ;; esac", LISTED),
    "arithmetic in a list of a loop": ("x={v}; for i in $((x)); do :; done", LISTED),
}
WAYS = {
    "a pipe behind or": ("x=$(echo {v} | tr -d - || :|wc -l); (( x ))", SPLIT),
    "a function with the name of a program": ("wc() { tr -d -; }; x=$(echo {v} | wc -l); (( x ))", SPLIT),
    "a function with a hyphen": ("my-fn() { echo {v} | tr -d -; }; x=$(my-fn); (( x ))", SPLIT),
    "a bracket from a file name": ("b=$(echo /usr/bin/?); b=${b%% *}; x=$(echo {v}); (( a${b##*/}$x ))", END),
    "a bracket from braces": ("b=$(echo {Z..a}); x=$(echo {v}); (( z${b:2:1}$x ))", END),
    "a file with a number for a name": ("echo {v} > 1; read x < 1; (( x ))", SLASHED),
    "a file with an underscore for a name": ("echo {v} > _; x=$(tr -d - < _); (( x ))", SPLIT),
    "a file whose name is put together": ("p=a; q=b; echo {v} > $p$q; x=$(tr -d - < ab); (( x ))", SPLIT),
    "a file that is moved": ("echo {v} > f; mv f g; x=$(tr -d - < g); (( x ))", SPLIT),
    "a file with a copy": ("echo {v} | tee f > /dev/null; cp f g; read x < g; (( x ))", SLASHED),
    "a builtin from a list": ('c=([0]=let); read x <<< {v}; $c "$x"', SLASHED),
    "a builtin from a word of a string": ('set -- echo let; x={v}; $2 "$x"', LISTED),
    "a word that a shell splits": ("touch {v}; set -- $(wc -l {v}); (( $2 ))", "a[$(>MARK)]"),
    "an argument of a function that calls itself": ('f() { [ $# -gt 1 ] && (( $2 )) || f 1 "$@"; }; f {v}', LISTED),
    "a variable of a subshell": ("x={v}; ( y=$x; (( y )) )", LISTED),
    "a variable that a function sets for its caller": ("f() { y={v}; }; f; (( y ))", LISTED),
    "a variable that is set after its use in a loop": ("for i in 1 2; do (( y )); y={v}; done", LISTED),
    "a word of a variable with a prefix": ("AB={v}; for n in ${!A*}; do (( n )); done", LISTED),
    "the last argument": ("echo {v}; (( _ ))", LISTED),
    "an exported variable of a shell": ("export x={v}; bash -c '(( x ))'", LISTED),
    "a variable given to a shell": ("x={v} bash -c 'let x'", LISTED),
    "code that is put together": ("x={v}; c='(( '; eval \"$c x ))\"", LISTED),
    "code from a file of the command": ("echo '(( $1 ))' > s; bash s {v}", LISTED),
    "code in a here-document": ("bash -s {v} <<'E'\n(( $1 ))\nE", LISTED),
    "a list that is read": ("mapfile -t l <<< {v}; (( l[0] ))", LISTED),
    "a sum of a list": ('l=({v}); s=0; for i in "${l[@]}"; do (( s += i )); done', LISTED),
    "a name in a second value": ("x={v}; y={b}; (( $y ))", LISTED),
}
CHANGES = {
    "small letters": ('x={v}; x=${x,,}; let "${x@E}"', UPPER),
    "a variable with small letters": ('declare -l x={v}; let "${x@E}"', UPPER),
    "small letters by a program": ('x=$(echo {v} | tr A-Z a-z); y=$(echo -e "$x"); (( y ))', UPPER),
    "a zero byte between two parts": ('x={v}; y=$(printf \'%s\\0%s \' "${x%-*}" "${x#*-}"); (( y ))', SPLIT),
    "a list that is joined": ('x={v}; a=("${x%-*}" "${x#*-}"); IFS=; y="${a[*]}"; (( y ))', SPLIT),
    "two files": ('x={v}; let "$(cat <(echo -n "${x%-*}") <(echo "${x#*-}"))"', SPLIT),
    "a format in quotes": ("x={v}; y=$(p'r'intf '%s%s' \"${x%-*}\" \"${x#*-}\"); (( y ))", SPLIT),
    "a program from a variable": ("c=cut; x=$(echo {v} | $c -c1-3,5-); (( x ))", SPLIT),
    "a backquote that is put in": ('x={v}; x=${x//q/\\`}; let "a[$x]"', "qtouch MARKq"),
    "a dollar that is put in": ("d='$'; x={v}; x=${x/Q/$d}; (( x ))", "a[Q(touch MARK)]"),
    "a dollar that sed puts in": ("x=$(sed 's/Q/$/' <<< {v}); (( x ))", "a[Q(touch MARK)]"),
    "a dollar that awk puts in": ("x=$(awk '{gsub(/Q/, \"$\"); print}' <<< {v}); (( x ))", "a[Q(touch MARK)]"),
    "parts in another order": ("x={v}; (( ${x#*,}${x%,*} ))", "(touch MARK)],a[$"),
    "a line that is turned": ("x=$(rev <<< {v}); (( x ))", LISTED[::-1]),
    "columns that are joined": ("x=$(paste -d '' <(echo 'a[$') <(echo {v})); (( x ))", BEHIND),
    "code that is not run": ("d='$'; x={v}; false && echo ${ :; }; x=${x/Q/$d}; (( x ))", "a[Q(touch MARK)]"),
}
WRITINGS = {
    "base64": ("n=$(echo {v} | base64 -d); (( n > 3 ))", WORDS),
    "base64 with a variable for its option": ("f=-d; n=$(base64 $f <<< {v}); (( n > 3 ))", WORDS),
    "base64 in a function": ("d() { base64 --decode; }; n=$(echo {v} | d); (( n > 3 ))", WORDS),
    "base64 of a file": ("echo {v} > f; base64 -d f > g; read -r n < g; (( n > 3 ))", WORDS),
    "base64 in Python": (
        "n=$(python3 -c 'import base64, sys; print(base64.b64decode(sys.argv[1]).decode())' {v}); (( n > 3 ))",
        WORDS,
    ),
    "base64 in a script of the command": (
        "cat > d.py <<'E'\nimport base64, sys\nprint(base64.b64decode(sys.argv[1]).decode())\nE\n"
        "n=$(python3 d.py {v}); (( n > 3 ))",
        WORDS,
    ),
    "numbers of characters in awk": (
        "n=$(awk '{for (i = 1; i <= NF; i++) printf \"%c\", $i}' <<< {v}); (( n > 3 ))",
        NUMBERS,
    ),
    "hexadecimal digits": (
        'h={v}; n=; for ((i=0; i<${#h}; i+=2)); do n+=$(printf "\\\\x${h:i:2}"); done; (( n > 3 ))',
        HEX,
    ),
    "octal digits": (
        'h={v}; n=; for ((i=0; i<${#h}; i+=3)); do n+=$(printf "\\\\${h:i:3}"); done; (( n > 3 ))',
        OCTAL,
    ),
    "binary digits": (
        'h={v}; n=; for ((i=0; i<${#h}; i+=8)); do n+=$(printf "\\\\x$(printf %x $((2#${h:i:8})))"); done; (( n > 3 ))',
        BITS,
    ),
    "codes that xargs passes on": ("n=$(xargs printf '%b' <<< {v}); (( n > 3 ))", CODES.replace("\\", "\\\\")),
    "codes of an address": ("u={v}; printf -v u '%b' \"${u//%/\\\\x}\"; (( u > 3 ))", WEB),
}
CASES = [
    pytest.param(command, value, id=name)
    for group in (FORMS, WAYS, CHANGES, WRITINGS)
    for name, (command, value) in group.items()
]


@pytest.mark.parametrize(("command", "value"), CASES)
def test_a_value_does_not_become_a_command_in_evaluated_text(command: str, value: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    ran = runs_unchecked(command, value, unchecked, b="x")
    assert ran or (unchecked / "mark").exists(), "the hidden command does not run here, the case is empty"
    result, error = run(command, checked, v=value, b="x")
    assert not list(checked.glob("[mM][aA][rR][kK]")), f"{value!r} ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


ZSH = {
    'setopt promptsubst; d="$"; x={v}; print -P "$d$x"': BEHIND,
    "setopt promptsubst; d='$'; x={v}; print -P \"${x/Q/$d}\"": "Q(touch MARK)",
    'setopt promptsubst; typeset -l x={v}; print -P "${(g::)x}"': r"\X24(touch MARK)",
}


@pytest.mark.parametrize("command", ZSH)
def test_a_value_does_not_become_a_command_in_zsh(command: str, tmp_path: Path) -> None:
    unchecked, checked = tmp_path / "unchecked", tmp_path / "checked"
    unchecked.mkdir()
    checked.mkdir()
    ran = runs_unchecked(command, ZSH[command], unchecked, shell="zsh")
    assert ran or (unchecked / "mark").exists(), "the hidden command does not run here, the case is empty"
    result, error = run(command, checked, shell="zsh", v=ZSH[command])
    assert not list(checked.glob("[mM][aA][rR][kK]"))
    assert result.status is S.TERMINAL and "was not run" in error, error


SCRIPT = 'for f in a b; do echo "$f-$(echo c)"; done'
PRINTED = "a-c\nb-c\n"
CODE = [
    "bash -c {v}",
    "eval {v}",
    'bash -c "set -e; {v}"',
    'bash -c "true && {v}"',
    "bash <<EOF\nset -e\n{v}\nEOF",
    "bash <<< {v}",
    "echo {v} | bash",
    "echo {v} | tee s.sh | bash",
    "echo {v} > s.sh; bash s.sh",
    "printf '%s\\n' {v} > run.sh && sh run.sh",
    "timeout 60 bash -c {v}",
    "env X=1 sh -c {v}",
    "trap {v} EXIT",
    'x={v}; bash -c "$x"',
    "bash -c 'eval \"$1\"' _ {v}",
    "n=3; (( n > 2 )) && bash -c {v}",
    "bash -c {v} && [[ $(date +%u) -gt 0 ]]",
]


@pytest.mark.parametrize("command", CODE)
def test_a_value_that_is_the_code_of_a_shell_runs(command: str, tmp_path: Path) -> None:
    result, error = run(command, tmp_path, v=SCRIPT)
    assert result.status is S.SUCCEEDED, error
    assert result.outputs["stdout"].strip() == PRINTED.strip()


ORDINARY = [
    "n=$(echo {v} | tr -d '\\r' | jq -R 'length'); if (( n > 3 )); then echo many; fi",
    "n=$(echo {v} | sed -n 's/.*count=\\([0-9]*\\).*/\\1/p'); [[ $n -gt 3 ]] && echo many || true",
    "n=$(echo {v} | tr -cd 0-9); (( ${n:-0} > 3 )) && echo x || true",
    'u={v}; u=${u//+/ }; printf -v u \'%b\' "${u//%/\\\\x}"; echo "$u"; (( ${#u} > 100 )) && echo long || true',
    "t=$(echo {v} | awk -F: '{print $2}'); [[ $t -gt 3 ]] && echo x || true",
    "t=$(echo {v} | awk '{s+=NF} END{print s}'); (( t > 3 )) && echo x || true",
    "n=$(python3 -c 'import sys; print(len(sys.argv[1]))' {v}); (( n > 3 )) && echo x || true",
    'awk \'{print "(" $0 ")"}\' <<< {v}; i=0; while (( i < 2 )); do i=$((i+1)); done; echo $i',
    "echo {v} | sed 's/.*/`&`/'; n=$(echo {v} | wc -l); (( n > 1 )) && echo many || true",
    "for i in 1 2; do echo {v} | tr -d '\\r' && break; sleep $(( i * 2 )); done",
    "read -ra w <<< {v}; echo ${#w[@]}; (( ${#w[@]} > 3 )) && echo many || true",
    "mapfile -t l <<< {v}; for (( i=0; i<${#l[@]}; i++ )); do printf '%s\\n' \"${l[i]}\"; done",
    'n=$(echo {v} | base64 -w0); echo "$n"; for ((i=0; i<2; i++)); do echo $i; done',
    "n=$(echo {v} | wc -c); (( n > 10 )) && echo long || true",
    "echo {v} > f; gzip -kn f; n=$(gunzip -c f.gz | wc -c); (( n > 10 )) && echo long || true",
    'x={v}; echo "${x@Q}"; for i in 1 2; do (( i > 1 )) && echo $i; done',
]
TEXTS = ["hello", "see (the docs) for 24", "2026-12-28 12:00:10", 'it\'s "fine" & 60%', "count=5 id:7 [ok]"]


@pytest.mark.parametrize("command", ORDINARY)
@pytest.mark.parametrize("value", TEXTS)
def test_a_command_that_calculates_beside_a_text_prints_what_bash_prints(
    command: str, value: str, tmp_path: Path
) -> None:
    plain, checked = tmp_path / "plain", tmp_path / "checked"
    plain.mkdir()
    checked.mkdir()
    quoted = "'" + value.replace("'", "'\\''") + "'"
    expected = subprocess.run(["bash", "-c", command.replace("{v}", quoted)], cwd=plain, capture_output=True, text=True)
    result, error = run(command, checked, v=value)
    assert not error, error
    assert result.outputs["stdout"].strip() == expected.stdout.strip()
