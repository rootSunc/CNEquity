"""Realtime A-share quotes on the core's realtime interface (:mod:`equitylake_core.realtime`).

Three sources, preferred in this order: TDX (:mod:`.tdx`), Sina (:mod:`.sina`)
and Tencent (:mod:`.tencent`); :func:`.sources.open_sources` builds them on
one fetcher. Nothing here writes to the lake.
"""

__all__: list[str] = []
