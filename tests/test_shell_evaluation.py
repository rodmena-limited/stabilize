from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pytest

from stabilize.models.status import WorkflowStatus as S
from stabilize.tasks.shell import ShellTask
from tests.flow_engine import stage

HIDDEN = "a[$(touch MARK)]"
TEXT = "see [the docs](https://example.com) and run `make all` for $(cost)"


def run(command: str, cwd: Path, shell: str = "bash", **values: Any) -> tuple[Any, str]:
    executable = shutil.which(shell)
    if executable is None:
        pytest.skip(f"no {shell} here")
    context = {"command": command, "shell": executable, "cwd": str(cwd), "stdin": "", **values}
    result = ShellTask().execute(stage("s", "x", context=context))
    return result, str(result.context.get("error") or "") if result.status == S.TERMINAL else ""


SPELLINGS = {
    "an option in quotes": ("x={v}; printf '-v' \"$x\" 1", HIDDEN),
    "an option in dollar quotes": ("x={v}; printf $'\\x2dv' \"$x\" 1", HIDDEN),
    "a quote inside the word": ("x={v}; r'e'ad \"$x\" <<<1", HIDDEN),
    "a continued line": ('x={v}; printf \\\n-v "$x" 1', HIDDEN),
    "an option in the value": ('x={v}; printf "$x" 1', "-v" + HIDDEN),
    "an option that the shell splits off": ("x={v}; [ $x ]", "-v a[$(touch${IFS}MARK)]"),
    "a word in a variable": ('c=printf; x={v}; $c -v "$x" 1', HIDDEN),
    "a separator in quotes": ('x={v}; read -p "a;b" "$x" <<<1', HIDDEN),
    "joined options": ('x={v}; true & wait -np "$x"', HIDDEN),
    "an offset of the arguments": ("x={v}; echo ${@:$x}", HIDDEN),
    "a key in a list": ("x={v}; list=([$x]=1)", "$(touch MARK)"),
    "a list for a variable that has one": ("r=(1); declare r={v}", "($(touch MARK))"),
    "a list around the value": ('x={v}; declare -a r="($x)"', "$(touch MARK)"),
    "a subscript in quotes": ("x={v}; a=(1); unset 'a[$x + 1]'", HIDDEN),
    "a loop over a number of the shell": ("for RANDOM in {v}; do :; done", HIDDEN),
    "arithmetic after an exclamation mark": ("!(( {v} ))", HIDDEN),
    "a word of two variables": ('a=pri; b=ntf; x={v}; $a$b -v "$x" 1', HIDDEN),
    "a word with an empty variable": ('x={v}; l${NOTSET}et "$x"', HIDDEN),
    "a word with an empty substitution": ('x={v}; l$()et "$x"', HIDDEN),
    "a command and its option in a variable": ('c="printf -v"; x={v}; $c "$x" 1', HIDDEN),
    "a command and its option in a list": ('c=(printf -v); x={v}; "${c[@]}" "$x" 1', HIDDEN),
    "a word in a second variable": ('c=let; d=$c; x={v}; "$d" "$x"', HIDDEN),
    "a word that is a default": ('x={v}; ${NOTSET:-let} "$x"', HIDDEN),
    "a word that grows": ('c=l; c+=et; x={v}; $c "$x"', HIDDEN),
    "a word of a loop": ('x={v}; for c in let; do $c "$x"; done', HIDDEN),
    "a word that a command prints": ('x={v}; $(printf l)et "$x"', HIDDEN),
    "a word in an alias": ('x={v}; shopt -s expand_aliases; alias q=let\nq "$x"', HIDDEN),
    "an option among the arguments": ('x={v}; set -- -v; printf "$@" "$x" 1', HIDDEN),
    "words for a completion": ('x={v}; compgen -W "$x"', "$(touch MARK)"),
    "arithmetic over two lines": ("(\\\n( {v} ))", HIDDEN),
    "a variable in arithmetic over two lines": ("x={v}; echo $\\\n((x))", HIDDEN),
    "old arithmetic over two lines": ("x={v}; echo $\\\n[ x ]", HIDDEN),
    "a prompt over two lines": ("x={v}; echo ${x\\\n@P}", "$(touch MARK)"),
    "an indirect name over two lines": ("x={v}; echo $\\\n{!x}", HIDDEN),
    "a prompt in backquotes": ('x={v}; echo `echo "${x\\\\\n@P}"`', "$(touch MARK)"),
    "a list named by a variable": ('n=a; x={v}; printf -v "${n}[$x]" 1', "$(touch MARK)"),
    "a list named by a variable around the value": ('n=a; read "${n}[{v}]" <<<1', "$(touch MARK)"),
    "a bracket in a variable": ('x={v}; b="["; c="a$b$x]"; (( c ))', "$(touch MARK)"),
    "a bracket behind quotes": ('x={v}; k="a""[$x]"; (( k ))', "$(touch MARK)"),
    "a bracket in the last word": ('x={v}; : "["; c="a$_$x]"; (( c ))', "$(touch MARK)"),
    "a bracket that a function prints": ('f() { echo "["; }; x={v}; c="a$(f)$x]"; (( c ))', "$(touch MARK)"),
    "a bracket in a here-document": ("b=$(cat <<'E'\n[\nE\n); x={v}; c=\"a$b$x]\"; (( c ))", "$(touch MARK)"),
    "a bracket as a number": ('x={v}; b=$(printf "\\133"); c="a$b$x]"; (( c ))', "$(touch MARK)"),
    "a word behind five variables": ('a=let; b=$a; c=$b; d=$c; e=$d; x={v}; $e "$x"', HIDDEN),
    "a part of a word": ('w=XletY; x={v}; ${w:1:3} "$x"', HIDDEN),
    "a word in small letters": ('w=LET; x={v}; ${w,,} "$x"', HIDDEN),
    "a word with a replaced letter": ('w=lXt; x={v}; ${w/X/e} "$x"', HIDDEN),
    "a word in braces": ('x={v}; {let,"$x"}', HIDDEN),
    "a word that braces complete": ('x={v}; {l,}et "$x"', HIDDEN),
    "the last word of the command before": ('x={v}; : let; $_ "$x"', HIDDEN),
    "the arguments of a function": ('f() { "$@"; }; set -- a; x={v}; f let "$x"', HIDDEN),
    "the arguments after a shift": ('x={v}; set -- a let "$x"; shift; "$@"', HIDDEN),
    "a word of a variable that is unset": ('x={v}; p=z; unset p; l${p}et "$x"', HIDDEN),
    "an option that a command prints": ('x={v}; o=$(echo -v); printf "$o" "$x" 1', HIDDEN),
    "an option of test that a command prints": ('x={v}; o=$(echo -v); [ "$o" "$x" ]', HIDDEN),
    "a wrapper": ('run() { "$@"; }; run ls; x={v}; run let "$x"', HIDDEN),
    "a wrapper that drops a word": ('run() { shift; "$@"; }; x={v}; run -q printf -v "$x" 1', HIDDEN),
    "a wrapper in a variable": ('run() { "$@"; }; r=run; run true; x={v}; $r let "$x"', HIDDEN),
    "a wrapper of a wrapper": ('run() { "$@"; }; quiet() { run "$@"; }; x={v}; quiet let "$x"', HIDDEN),
    "a function that names the command first": ('function f { $1 -v "$2" 1; }; f printf {v}', HIDDEN),
    "a loop over the arguments": ('f() { for i; do let "$i"; done; }; f {v}', HIDDEN),
    "words with another separator": ("IFS=,; c=let,x; x={v}; $c", HIDDEN),
    "words with a separator in a variable": ('s=:; IFS=$s; c=printf:-v; x={v}; $c "$x" 1', HIDDEN),
    "a word that is set under a condition": ('[ -n "" ] && e=echo; x={v}; $e let "$x"', HIDDEN),
    "a word that is set later": ('x={v}; $e let "$x"; e=echo', HIDDEN),
    "a word that is unset again": ('e=echo; unset e; x={v}; $e let "$x"', HIDDEN),
    "a word that read leaves empty": ('read -r e </dev/null; x={v}; $e let "$x"', HIDDEN),
    "a program that is missing": ('e=$(command -v no-such-program); x={v}; $e let "$x"', HIDDEN),
    "a name for a variable in parts": ('n=o; export "tw$n=let"; x={v}; $two "$x"', HIDDEN),
    "an option in braces": ('n=a; x={v}; printf {-v,} "${n}[$x]" 1', "$(touch MARK)"),
    "an option in a variable": ("o=ai; x={v}; declare -$o n; n=$x", HIDDEN),
    "a list for a word in braces": ("f() { {local,} -a l={v}; }; f", "($(touch MARK))"),
    "a list for a word in small letters": ('w=DECLARE; x={v}; ${w,,} -a l="$x"', "($(touch MARK))"),
    "a list for an option in small letters": ('w=-A; x={v}; declare ${w,,} l="$x"', "($(touch MARK))"),
    "words for a word in small letters": ('w=COMPGEN; x={v}; ${w,,} -W "$x"', "$(touch MARK)"),
    "a bracket in the last word over two lines": ('x={v}; : "["; c="a$\\\n_$x]"; (( c ))', "$(touch MARK)"),
    "code for a trap": ("x={v}; trap 'echo $((x))' EXIT", HIDDEN),
    "code for a trap in double quotes": ('x={v}; trap "echo \\$((x))" EXIT', HIDDEN),
    "code for eval": ("x={v}; eval 'read \"$x\" <<<1'", HIDDEN),
    "code for eval in a variable": ("x={v}; e=eval; c='(( x ))'; $e \"$c\"", HIDDEN),
    "code for another shell": ("bash -c 'echo $(( $1 ))' _ {v}", HIDDEN),
    "code for another shell in double quotes": ('bash -c "let \\"\\$1\\"" _ {v}', HIDDEN),
    "code for a shell in a variable": ("s=/bin/bash; $s -c 'let \"$1\"' _ {v}", HIDDEN),
    "code whose first word is an argument": ("bash -c '\"$@\"' _ let {v}", HIDDEN),
    "code in a here-document": ("export x={v}; bash <<'E'\necho $((x))\nE", HIDDEN),
    "code in a here-document that expands": ("export x={v}; bash <<E\necho \\$((x))\nE", HIDDEN),
    "code from a pipe": ("export x={v}; echo 'echo $((x))' | bash", HIDDEN),
    "code from a file": ("x={v}; echo '((x))' >code; . ./code", HIDDEN),
    "code from a program that the command writes": (
        "export x={v}; printf '#!/bin/bash\\nlet x' >code; chmod +x code; ./code",
        HIDDEN,
    ),
    "code with a prompt": ("x={v}; eval 'echo ${x@P}'", "$(touch MARK)"),
    "code with a list": ("x={v}; eval 'declare -a l=\"$x\"'", "($(touch MARK))"),
    "code behind xargs": ("printf '%s\\0' {v} | xargs -0 bash -c 'let \"$1\"' _", HIDDEN),
    "a job": ('w=LET; x={v}; jobs -x ${w,,} "$x"', HIDDEN),
    "a substitution that begins in the command": ("x='a[$'{v}']'; (( x ))", "(touch MARK)"),
    "a word among many": (
        "x={v}; "
        + "".join(f"{n}=;{n}=l;{n}=e;{n}=t;" for n in "abcd")
        + '$a$b$c$d "$x"; a=l b=e c=t d=; $a$b$c$d "$x"',
        HIDDEN,
    ),
}


@pytest.mark.parametrize("spelling", list(SPELLINGS))
def test_a_command_that_evaluates_a_variable_refuses_a_hidden_command(tmp_path: Path, spelling: str) -> None:
    command, value = SPELLINGS[spelling]
    result, error = run(command, tmp_path, v=value)
    assert not (tmp_path / "MARK").exists(), f"{value!r} ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


@pytest.mark.parametrize(
    ("command", "first", "second"),
    [
        ('b={b}; a={a}; x="$a$b"; (( x ))', "a[", "$(touch MARK)]"),
        ('b={b}; a={a}; x="$a$b"; (( x ))', "a[$", "(touch MARK)]"),
        ("[ {a} {b} ]", "-v", HIDDEN),
        ('a={a}; b={b}; printf "$a$b" x', "-", "v" + HIDDEN),
    ],
    ids=["the subscript", "the substitution", "the option", "half of the option"],
)
def test_two_values_cannot_form_a_hidden_command(tmp_path: Path, command: str, first: str, second: str) -> None:
    result, error = run(command, tmp_path, a=first, b=second)
    assert not (tmp_path / "MARK").exists(), f"{first!r} and {second!r} ran in {command!r}"
    assert result.status is S.TERMINAL and "was not run" in error, error


def test_a_word_in_the_environment_of_the_stage_counts(tmp_path: Path) -> None:
    result, error = run('x={v}; $WORD "$x"', tmp_path, v=HIDDEN, env={"WORD": "let"})
    assert not (tmp_path / "MARK").exists()
    assert result.status is S.TERMINAL and "was not run" in error, error
    result, error = run("$WORD {v}", tmp_path, v=TEXT, env={"WORD": "echo"})
    assert (result.outputs or {}).get("stdout") == TEXT, error


def test_a_word_in_the_environment_of_the_worker_counts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("STABILIZE_TASK_INHERIT_ENV", "WORD")
    monkeypatch.setenv("WORD", "let")
    result, error = run('x={v}; $WORD "$x"', tmp_path, v=HIDDEN)
    assert not (tmp_path / "MARK").exists()
    assert result.status is S.TERMINAL and "was not run" in error, error
    monkeypatch.setenv("WORD", "echo")
    result, error = run("$WORD {v}", tmp_path, v=TEXT)
    assert (result.outputs or {}).get("stdout") == TEXT, error


def test_code_without_a_bracket_reaches_a_script_that_counts(tmp_path: Path) -> None:
    text = "run `make all` for $(cost)"
    scripts = {
        "n=1; n=$((n+1)); if [ $n -gt 1 ]; then echo {v}; fi": text,
        "n=1; (( n++ )); [[ $n -eq 2 ]] && echo {v}": text,
        'read -r a b <<<"1 2"; [ "$b" = 2 ] && echo {v}': text,
        'n=1; n=$((n+1)); echo "[$n] {v}"': f"[2] {text}",
        "n=1; n=$((n+1)); printf '[%s] %s\\n' $n {v} >&2; echo {v}": text,
    }
    got = {command: run(command, tmp_path, v=text) for command in scripts}
    assert {c: (r.outputs or {}).get("stdout") or e for c, (r, e) in got.items()} == scripts


def test_text_with_brackets_and_code_reaches_an_ordinary_script(tmp_path: Path) -> None:
    hidden, _ = run("x={v}; [ '-v' \"$x\" ]", tmp_path, v=HIDDEN)
    assert not (tmp_path / "MARK").exists() and hidden.status is S.TERMINAL
    scripts = {
        "if [[ -n {v} ]]; then echo {v}; fi": TEXT,
        "if [ -n {v} ]; then echo {v}; fi": TEXT,
        "printf '%s\\n' {v} | grep -v '^#'": TEXT,
        'read -r first rest <<< {v}; echo "$first"': "see",
        'args=(-n -e); echo "${args[@]}" {v}': TEXT,
        "x=abcdef; echo ${x:0:3} {v}": f"abc {TEXT}",
        "export NODE_ENV=test; echo {v}": TEXT,
        'tool=/usr/bin/printf; "$tool" %s {v}': TEXT,
        'flags="-n -e"; for one in a b; do echo $flags {v}; done': TEXT + TEXT,
        'dir=$(pwd); [ -d "$dir" ] && echo {v}': TEXT,
        'name=test; mode=read; echo "$name-$mode" {v}': f"test-read {TEXT}",
        "cat <<E\n[[ {v} ]] ((x))\nE": f"[[ {TEXT} ]] ((x))",
        "echo a | awk '{ n[$1]=1; print length(n) }'; echo {v}": f"1\n{TEXT}",
        "while read -r line; do echo {v}; done < <(echo 1)": TEXT,
        "echo 'a1' | grep -o '[0-9]' >/dev/null; [ $(echo 5) -gt 3 ] && echo {v}": TEXT,
        '[ "$(id -u)" = none ] || echo {v}': TEXT,
        'd=$(dirname /bin/echo); "$d/echo" {v}': TEXT,
        "$(command -v env) echo {v}": TEXT,
        "tool-$(uname) {v} 2>/dev/null || echo {v}": TEXT,
        "sleep 0 & wait $!; echo {v}": TEXT,
        'if [[ -n a && "$MODE" != "test" ]]; then echo {v}; fi': TEXT,
        '[[ -z a || ( "$MODE" != "test" && -n a ) ]] && echo {v}': TEXT,
        '[[ -n a &&\n"$MODE" != "test" ]] && echo {v}': TEXT,
        "cp /dev/null a.txt; cp a.txt{,.bak}; echo {v}": TEXT,
        "echo $$ >/dev/null; echo {v}": TEXT,
        "echo one \\\n  {v}": f"one {TEXT}",
        'run() { echo "+ $1"; "$@"; }; run echo {v}': f"+ echo\n{TEXT}",
        "trap 'rm -f \"$f\"' EXIT; f=$(mktemp); echo {v}": TEXT,
        "trap 'echo \"failed in line $LINENO\" >&2' ERR; echo {v}": TEXT,
        "bash -c 'echo \"$1\"' _ {v}": TEXT,
        'bash -c \'cd "$1" && for i in "${@:2}"; do echo "$i"; done\' _ / {v}': TEXT,
        "echo a=1 >code; . ./code; echo $a {v}": f"1 {TEXT}",
        'eval "$(echo a=1)"; echo $a {v}': f"1 {TEXT}",
        "cat <<'E' | sh\necho please read this\nE\necho {v}": f"please read this\n{TEXT}",
        'run() { "$@"; }; run true; run printf "%s\\n" {v}': TEXT,
        "tool=$(command -v no-such-program || command -v echo); $tool {v}": TEXT,
        "tool=echo; file=$(echo a | tr a b); $tool $file {v}": f"b {TEXT}",
        "for i in 1 2; do :; done; tool=echo; other=$tool; $other $(echo c | tr c d) {v}": f"d {TEXT}",
        "if true; then :; fi; tool=echo; part=abcdef; $tool ${part:0:3} {v}": f"abc {TEXT}",
        "e${nothing}cho {v}": TEXT,
        "IFS=$'\\n'; for one in {v}; do echo \"$one\"; done": TEXT,
        'while IFS= read -r line; do echo "$line" {v}; done < <(echo 1)': f"1 {TEXT}",
    }
    got = {command: run(command, tmp_path, v=TEXT) for command in scripts}
    wrong = {c: (r.outputs or {}).get("stdout") or e for c, (r, e) in got.items() if r.status is not S.SUCCEEDED}
    assert not wrong, wrong
    assert {command: result.outputs["stdout"] for command, (result, _) in got.items()} == scripts


def test_a_shell_whose_words_are_not_known_refuses_every_hidden_command(tmp_path: Path) -> None:
    forms = {"a=(1 2); x={v}; echo $a[$x]": HIDDEN, 'x={v}; setopt promptsubst; print -P "$x"': "$(touch MARK)"}
    for command, value in forms.items():
        result, error = run(command, tmp_path, "zsh", v=value)
        assert not (tmp_path / "MARK").exists(), f"{value!r} ran in {command!r}"
        assert result.status is S.TERMINAL and "was not run" in error, error
    refused, error = run("echo {v}", tmp_path, "zsh", v="it's $5; `x`")
    assert refused.status is S.TERMINAL and "only to sh, bash and dash" in error, error
    plain, error = run("n=$((1+1)); echo $n {v}", tmp_path, "zsh", v="it's $5; [x] \\ & \"y\"")
    assert (plain.outputs or {}).get("stdout") == "2 it's $5; [x] \\ & \"y\"", error


def test_a_program_that_reads_quotes_in_its_own_way_takes_plain_values_only(tmp_path: Path) -> None:
    program = tmp_path / "reads-its-own-way"
    program.write_text('#!/bin/sh\nprintf "%s" "$2"\n')
    program.chmod(0o755)
    context = {"command": "say {v}", "shell": str(program), "v": "\\'; touch MARK; '"}
    refused = ShellTask().execute(stage("s", "x", context=context))
    assert refused.status is S.TERMINAL, refused.outputs
    assert "reads-its-own-way does not read quotes as sh does" in str(refused.context["error"])
    passed = ShellTask().execute(stage("s", "x", context={**context, "v": "v1.2-rc/3"}))
    assert passed.outputs["stdout"] == "say v1.2-rc/3"


def test_a_secret_number_is_a_number(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level("DEBUG", logger="stabilize.tasks.shell"):
        result, error = run("echo $(( {pin} + 1 ))", tmp_path, pin="4711", secrets=["pin"])
    assert result.status is S.SUCCEEDED, error
    assert result.outputs["stdout"] == "4712"
    logged = [record.getMessage() for record in caplog.records if "executing" in record.getMessage()]
    assert len(logged) == 1 and "4711" not in logged[0], logged
