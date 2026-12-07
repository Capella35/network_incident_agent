from __future__ import annotations

import pytest

from agent.service import EVAL_OPERATOR
from console import auth

PASSWORD = "correct horse battery"  # noqa: S105 - a test fixture, never a real login


def test_an_entry_verifies_its_password_only() -> None:
    operators = auth.parse(auth.entry("ops.anna", PASSWORD))
    assert set(operators) == {"ops.anna"}
    assert auth.verify(operators, "ops.anna", PASSWORD)
    assert not auth.verify(operators, "ops.anna", PASSWORD + "!")
    assert not auth.verify(operators, "someone", PASSWORD)  # an unknown name never logs in
    assert not auth.verify(operators, "", "")


def test_entries_are_hex_and_colons_only_so_a_shell_can_source_them() -> None:
    line = auth.entry("ops.anna", PASSWORD)
    name, salt, key = line.split(":")
    assert name == "ops.anna"
    assert bytes.fromhex(salt) and bytes.fromhex(key)  # raises unless hex
    assert auth.entry("ops.anna", PASSWORD) != line  # a fresh salt each time


def test_several_operators_comma_separated() -> None:
    value = ",".join(auth.entry(n, PASSWORD) for n in ("ops.anna", "ops.ben"))
    assert set(auth.parse(f" {value} ,")) == {"ops.anna", "ops.ben"}


@pytest.mark.parametrize(
    ("name", "password", "match"),
    [
        ("Anna", PASSWORD, "operator name"),
        ("x", PASSWORD, "operator name"),
        ("anna", "short", "12"),
    ],
)
def test_entry_refuses_bad_names_and_short_passwords(name: str, password: str, match: str) -> None:
    with pytest.raises(auth.OperatorConfigError, match=match):
        auth.entry(name, password)


@pytest.mark.parametrize(
    "value",
    [
        "anna",
        "anna:00",
        "anna:zz:" + "00" * 32,
        "anna:00:" + "00" * 31,  # key too short
        "anna::" + "00" * 32,  # no salt
        "Anna:00:" + "00" * 32,
        "anna:00:" + "00" * 32 + ":extra",
    ],
)
def test_malformed_entries_are_refused_without_echoing_them(value: str) -> None:
    with pytest.raises(auth.OperatorConfigError, match="entry 1 is malformed") as exc:
        auth.parse(value)
    assert "00" not in str(exc.value)


def test_a_name_listed_twice_is_refused() -> None:
    line = auth.entry("anna", PASSWORD)
    with pytest.raises(auth.OperatorConfigError, match="twice"):
        auth.parse(f"{line},{line}")


def test_no_operators_is_a_setup_error() -> None:
    with pytest.raises(auth.OperatorConfigError, match="make console-user"):
        auth.from_env({auth.ENV_VAR: ""})
    line = auth.entry("anna", PASSWORD)
    assert set(auth.from_env({auth.ENV_VAR: line})) == {"anna"}


def test_cli_prints_an_entry(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setattr(auth.getpass, "getpass", lambda _prompt: PASSWORD)
    assert auth.main(["anna"]) == 0
    line = capsys.readouterr().out.splitlines()[-1]
    assert auth.verify(auth.parse(line), "anna", PASSWORD)


def test_cli_refuses_differing_or_short_passwords(monkeypatch: pytest.MonkeyPatch) -> None:
    answers = iter([PASSWORD, PASSWORD + "x"])
    monkeypatch.setattr(auth.getpass, "getpass", lambda _prompt: next(answers))
    assert auth.main(["anna"]) == 1
    monkeypatch.setattr(auth.getpass, "getpass", lambda _prompt: "short")
    assert auth.main(["anna"]) == 1


def test_no_operator_can_take_the_agent_evals_name() -> None:
    with pytest.raises(auth.OperatorConfigError):
        auth.entry(EVAL_OPERATOR, "x" * auth.MIN_PASSWORD)
