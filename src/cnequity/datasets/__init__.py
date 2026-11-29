"""Datasets on the core source protocol, one package each (stage 4).

A dataset's package says what to ask for a set of gaps and what an answer
holds (``source.py``: ``plan`` and ``parse``, both pure), and fetches through
``equitylake_core.source.gather``, or reads a window through a source's own
helper (``sources.eastmoney_dc``, ``sources.exchange``). The transports live in
``cnequity.sources``; the steps that run each dataset in ``cnequity.steps``.
"""
