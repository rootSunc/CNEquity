"""EquityLake Core: the market-neutral lake engine.

Nothing in this package may know which market it serves. It imports no
``cnequity`` module; market packages depend on it, never the reverse.

The public API is what each module lists in ``__all__``. Any other name, with
or without a leading underscore, is internal and may change in any release.
"""

__all__: list[str] = []
