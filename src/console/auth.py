"""Console operator logins (milestone 4, step 6; DECISIONS.md 2026-11-29: local operators,
hashed passwords in the env file, no external identity provider).

`CONSOLE_OPERATORS` holds comma-separated entries `<name>:<salt hex>:<scrypt hash hex>`, made
with `make console-user` (prompts for the password, prints the entry; the user pastes it into
the env file). Hex and `:` only, so the value survives the Makefile sourcing the env file in a
shell. Every console action is taken in the name of the operator who logged in (the human gate,
Rule 4): there is no other way to act.

    python -m console.auth <name>     # prints one CONSOLE_OPERATORS entry
"""

from __future__ import annotations

import argparse
import getpass
import hashlib
import hmac
import os
import re
import secrets
import sys
from collections.abc import Mapping

ENV_VAR = "CONSOLE_OPERATORS"
MIN_PASSWORD = 12  # as the stack's own passwords (infra/preflight.sh)
_NAME = re.compile(r"[a-z][a-z0-9_.-]{1,31}")
# scrypt cost: 16 MiB per check, ~50 ms; fixed, so an entry needs no parameters of its own.
_N, _R, _P = 2**14, 8, 1
_SALT_BYTES, _KEY_BYTES = 16, 32


class OperatorConfigError(ValueError):
    pass


def _key(password: str, salt: bytes) -> bytes:
    return hashlib.scrypt(
        password.encode(), salt=salt, n=_N, r=_R, p=_P, maxmem=64 * 2**20, dklen=_KEY_BYTES
    )


def entry(name: str, password: str) -> str:
    """One `CONSOLE_OPERATORS` entry for `name`. Raises OperatorConfigError for a bad name or
    a password shorter than `MIN_PASSWORD`."""
    if not _NAME.fullmatch(name):
        raise OperatorConfigError(f"operator name must match {_NAME.pattern}")
    if len(password) < MIN_PASSWORD:
        raise OperatorConfigError(f"password must be at least {MIN_PASSWORD} characters")
    salt = secrets.token_bytes(_SALT_BYTES)
    return f"{name}:{salt.hex()}:{_key(password, salt).hex()}"


def parse(value: str) -> dict[str, tuple[bytes, bytes]]:
    """Operator name -> (salt, key) from a `CONSOLE_OPERATORS` value. Raises
    OperatorConfigError on a malformed or duplicate entry (never echoing the entry)."""
    operators: dict[str, tuple[bytes, bytes]] = {}
    for n, raw in enumerate(filter(None, (e.strip() for e in value.split(","))), start=1):
        malformed = OperatorConfigError(f"{ENV_VAR}: entry {n} is malformed")
        try:  # a wrong number of fields or bad hex: both ValueError
            name, salt_hex, key_hex = raw.split(":")
            salt, key = bytes.fromhex(salt_hex), bytes.fromhex(key_hex)
        except ValueError:
            raise malformed from None
        if not _NAME.fullmatch(name) or len(key) != _KEY_BYTES or not salt:
            raise malformed
        if name in operators:
            raise OperatorConfigError(f"{ENV_VAR}: operator {name!r} listed twice")
        operators[name] = (salt, key)
    return operators


def from_env(env: Mapping[str, str] | None = None) -> dict[str, tuple[bytes, bytes]]:
    """The operators in `CONSOLE_OPERATORS`. Raises OperatorConfigError if there are none: a
    console nobody can log in to is a setup error, not an open door."""
    env = os.environ if env is None else env
    operators = parse(env.get(ENV_VAR, ""))
    if not operators:
        raise OperatorConfigError(f"{ENV_VAR} is empty; add an operator with make console-user")
    return operators


def verify(operators: Mapping[str, tuple[bytes, bytes]], name: str, password: str) -> bool:
    """Whether `password` is `name`'s. An unknown name costs the same hash, so timing does not
    tell which names exist."""
    salt, key = operators.get(name, (b"\0" * _SALT_BYTES, b""))
    return hmac.compare_digest(_key(password, salt), key)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Print a CONSOLE_OPERATORS entry.")
    parser.add_argument("name", help="operator login name (lowercase)")
    args = parser.parse_args(argv)
    password = getpass.getpass(f"password for {args.name}: ")
    if getpass.getpass("again: ") != password:
        print("passwords differ", file=sys.stderr)
        return 1
    try:
        line = entry(args.name, password)
    except OperatorConfigError as exc:
        print(exc, file=sys.stderr)
        return 1
    print(f"Add to {ENV_VAR} in the env file (comma-separated entries):")
    print(line)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
