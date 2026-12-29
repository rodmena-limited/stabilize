"""The words of a program are taken apart as the program does it, and what is not known counts as not known."""

from __future__ import annotations

import pytest

from stabilize.tasks.shell_options import MANY, options
from stabilize.tasks.shell_outputs import own_names, prints_digits, writes_files


@pytest.mark.parametrize(
    ("name", "words", "letters", "given", "others"),
    [
        ("grep", ["-oe", ".*", "f"], "oe", [("e", ".*")], ["f"]),
        ("grep", ["-o", "-e.*", "f"], "oe", [("e", ".*")], ["f"]),
        ("grep", ["-c", "--regexp=x", "--", "-f"], "ce", [("e", "x")], ["-f"]),
        ("sort", ["f", "-uo", "g"], "uo", [("o", "g")], ["f"]),
        ("sed", ["-ne", "p", "-i.b", "f"], "nei", [("e", "p"), ("i", ".b")], ["f"]),
        ("sed", ["--in-place", "p", "f"], "i", [("i", "")], ["p", "f"]),
        ("nl", ["-p", "f"], "p", [], ["f"]),
        ("jq", ["-r", "--arg", "a", "b", ".x"], "r", [("", "a"), ("", "b")], [".x"]),
        ("env", ["-u", "a", "b=1", "sort", "-r"], "u", [("u", "a")], ["b=1", "sort", "-r"]),
        ("tr", ["-cd", "0-9"], "cd", [], ["0-9"]),
        ("tr", ["--", "-cd", "0-9"], "", [], ["-cd", "0-9"]),
        ("xargs", ["-0", "-n", "1", "grep", "-n"], "0n", [("n", "1")], ["grep", "-n"]),
    ],
)
def test_words_are_taken_apart(
    name: str, words: list[str], letters: str, given: list[tuple[str, str]], others: list[str]
) -> None:
    found = options(name, words)
    assert found.known
    assert (found.letters, [(letter, text) for letter, _, text in found.given]) == (letters, given)
    assert [words[at] for at in found.others] == others


@pytest.mark.parametrize(
    ("name", "words"),
    [
        ("jq", ["-rf", "length"]),
        ("jq", ["--from-file", "length"]),
        ("grep", ["--color=always", "x"]),
        ("grep", ["--label=x", "x"]),
        ("gawk", ["-e", "{print}", "f"]),
        ("stat", ["-f", "%s"]),
        ("sort", ["--files0-from=f"]),
        ("sort", ["-o"]),
        ("curl", ["-s", "-K", "f"]),
        ("another", ["f"]),
    ],
)
def test_other_options_are_not_known(name: str, words: list[str]) -> None:
    assert not options(name, words).listed


@pytest.mark.parametrize(("name", "words"), [("cat", [None]), ("wc", ["-l", MANY]), ("head", ["-n", MANY])])
def test_a_word_that_can_be_an_option_is_not_certain(name: str, words: list[str | None]) -> None:
    found = options(name, words)
    assert found.listed and not found.certain


@pytest.mark.parametrize(
    ("name", "good", "bad"),
    [
        ("grep", ["-o", "[0-9]"], ["-o", "-e", ".*", "[0-9]"]),
        ("grep", ["-c", "x"], ["-cH", "x"]),
        ("sed", ["s/[^0-9]//g"], ["-e", "p", "s/[^0-9]//g"]),
        ("awk", ["{print NR}"], ["-f", "p", "{print NR}"]),
        ("tr", ["-cd", "0-9"], ["--", "-cd", "0-9"]),
        ("stat", ["-c", "%s", "f"], ["-c", "%s", "--printf=x", "f"]),
        ("date", ["-r", "f", "+%s"], ["-r", "+0", "+x"]),
        ("jq", ["length"], ["-f", "length"]),
        ("curl", ["-so", "f", "-w", "%{http_code}", "u"], ["-so", "f", "-w", "%{http_code}", "-wx", "u"]),
        ("curl", ["-so", "f", "-w", "%{http_code}", "u"], ["-so", "f", "-w", "%{http_code}", "u", "u"]),
        ("curl", ["-so", "f", "-w", "%{http_code}", "u"], ["-so", "/dev/stdout", "-w", "%{http_code}", "u"]),
        ("seq", ["1", "2"], ["-s", "x", "1", "2"]),
        ("expr", ["1", "+", "1"], ["1", "+", "1", "|", "x"]),
    ],
)
def test_only_known_forms_print_digits(name: str, good: list[str], bad: list[str]) -> None:
    assert prints_digits(name, good)
    assert not prints_digits(name, bad)
    assert not prints_digits(name, [*good, MANY])


@pytest.mark.parametrize(
    ("name", "words", "writes"),
    [
        ("curl", ["-o", "/dev/null", "u"], False),
        ("curl", ["--output=/dev/null", "-A", "agent", "u"], False),
        ("curl", ["-o", "f", "-A", "/dev/null", "u"], True),
        ("curl", ["-so", "/dev/null", "-T", "f", "u"], True),
        ("curl", ["-so", "/dev/null", "-D", "f", "u"], True),
        ("time", ["-f", "x", "true"], False),
        ("time", ["-ao", "f", "true"], True),
        ("time", ["--output=f", "true"], True),
    ],
)
def test_a_program_that_writes_a_file_by_an_option_is_known(name: str, words: list[str], writes: bool) -> None:
    assert writes_files(name, words) is writes


@pytest.mark.parametrize(
    ("name", "words", "names"),
    [
        ("wc", ["-l", "f"], set()),
        ("wc", ["-l", "f", "g"], {"total"}),
        ("wc", ["-l", MANY], {"total"}),
        ("head", ["-n", "1", "f"], set()),
        ("head", ["-v", "f"], {"standard", "input"}),
        ("grep", ["-c", "x", "f"], set()),
        ("grep", ["-H", "x"], {"Binary", "file", "matches", "standard", "input"}),
        ("seq", ["1", "3"], {"nan", "inf", "NAN", "INF"}),
        ("jq", [".x"], {"null", "true", "false"}),
    ],
)
def test_the_words_that_a_program_prints_by_itself_are_known(name: str, words: list[str], names: set[str]) -> None:
    assert own_names(name, words) == names
