"""A canonical policy name stands for one rule: the rule cannot change under the same name.

Receipts and revision records name the policy that chose each row, so a read
of the same snapshot under the same policy name returns the same rows. This
pins every dataset's rule definition (its SQL form, key, source ranking and
carried evidence) and the shared selection code, including the modules that
build the Polars form, to its
name in ``canonical_policies.txt``. When a fingerprint moves:

* the chosen rows can change -> give the policy a new name (``..._v2``) and
  update its line;
* they cannot (a refactor) -> update the fingerprint only.

Regenerate with ``python tests/unit/test_canonical_policy_versions.py``.
"""

from __future__ import annotations

import ast
import hashlib
import inspect
from pathlib import Path

from cnequity.domain import action_evidence, canonical, evidence_rules, trading_status
from cnequity.domain.canonical import (
    canonical_policy,
    evidence_rule,
    merge_group,
    source_rank_sql,
)
from cnequity.domain.datasets import DATASETS, PIT_DATASET_NAMES
from cnequity.domain.pit import PIT_STORAGE_DTYPES
from cnequity.domain.schemas import DATASET_SCHEMAS, PRIMARY_KEYS

GOLDEN = Path(__file__).with_name("canonical_policies.txt")
SHARED = "(shared selection code)"


def _digest(text: str) -> str:
    return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]


def _carried(carried, schema) -> str:
    if carried is None:
        return "None"
    # The predicate is a function: render what it computes, not where it lives.
    valid = carried.valid() if callable(carried.valid) else carried.valid
    return f"{carried.columns} {carried.terms} {valid} {carried.valid_sql}"


def _rule_definition(name: str) -> str:
    spec = DATASETS[name]
    schema = dict(DATASET_SCHEMAS.get(name, {}))
    if name in PIT_DATASET_NAMES:
        schema.update(PIT_STORAGE_DTYPES)
    rule = evidence_rule(name)
    parts = [
        f"key={PRIMARY_KEYS.get(name)}",
        f"merge_group={merge_group(name)}",
        f"source_rank={source_rank_sql(name, schema)}",
        f"carried={_carried(spec.canonical.carried_evidence, schema)}",
        f"authoritative={spec.canonical.authoritative_sources}",
        f"combined_share={spec.canonical.combined_share_sources}",
    ]
    if rule is not None:
        # The Polars form is pinned through its modules below: its rendering
        # truncates lists and follows set order.
        parts.append(f"sql={rule.sql(list(schema))}")
    return "\n".join(parts)


def _module_definition(module) -> str:
    """The module's code without docstrings, comments or formatting."""
    tree = ast.parse(inspect.getsource(module))
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if (
            isinstance(body, list)
            and body
            and isinstance(body[0], ast.Expr)
            and isinstance(body[0].value, ast.Constant)
            and isinstance(body[0].value.value, str)
        ):
            body.pop(0)
    return _stable_dump(tree)


def _stable_dump(node) -> str:
    """``ast.dump`` without the fields a Python version adds empty.

    3.12 gave every function and class an empty ``type_params``, so the plain
    dump moved between interpreters while the code stood still.
    """
    if isinstance(node, ast.AST):
        fields = []
        for name, value in ast.iter_fields(node):
            if value is None or value == []:
                continue
            fields.append(f"{name}={_stable_dump(value)}")
        return f"{type(node).__name__}({', '.join(fields)})"
    if isinstance(node, list):
        return f"[{', '.join(_stable_dump(item) for item in node)}]"
    return repr(node)


def current() -> dict[str, tuple[str, str]]:
    lines = {
        name: (canonical_policy(name), _digest(_rule_definition(name))) for name in sorted(DATASETS)
    }
    shared = "\n".join(
        _module_definition(m) for m in (canonical, evidence_rules, action_evidence, trading_status)
    )
    lines[SHARED] = ("-", _digest(shared))
    return lines


def _render(lines: dict[str, tuple[str, str]]) -> str:
    return "".join(f"{name} {policy} {digest}\n" for name, (policy, digest) in lines.items())


def _golden() -> dict[str, tuple[str, str]]:
    out = {}
    for line in GOLDEN.read_text(encoding="utf-8").splitlines():
        name, policy, digest = line.rsplit(" ", 2)
        out[name] = (policy, digest)
    return out


def test_every_rule_change_is_named_or_acknowledged():
    golden, now = _golden(), current()
    assert golden.keys() == now.keys(), "datasets changed: regenerate canonical_policies.txt"
    for name, (policy, digest) in now.items():
        old_policy, old_digest = golden[name]
        if digest != old_digest and policy == old_policy:
            raise AssertionError(
                f"{name}: the canonical rule changed under the same name {policy!r}. If the "
                "chosen rows can change, name a new policy version; otherwise regenerate the "
                "fingerprint (see this module's docstring)."
            )
        assert (policy, digest) == (old_policy, old_digest), (
            f"{name}: policy {old_policy!r} -> {policy!r}; regenerate canonical_policies.txt"
        )


def test_a_policy_name_means_one_rule():
    """Two datasets sharing a policy name must share its meaning, not just its spelling."""
    by_policy: dict[str, set[str]] = {}
    for name in DATASETS:
        rule = evidence_rule(name)
        if rule is None:
            continue
        schema = dict(DATASET_SCHEMAS.get(name, {}))
        if name in PIT_DATASET_NAMES:
            schema.update(PIT_STORAGE_DTYPES)
        by_policy.setdefault(canonical_policy(name), set()).add(rule.sql(list(schema)) or "")
    for policy, rules in by_policy.items():
        assert len(rules) == 1, f"{policy!r} names {len(rules)} different evidence rules"


if __name__ == "__main__":
    GOLDEN.write_text(_render(current()), encoding="utf-8")
    print(f"wrote {GOLDEN}")
