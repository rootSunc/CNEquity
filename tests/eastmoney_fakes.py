"""A datacenter for tests: one report's pages, by ``pageNumber``, with the URLs asked."""

from __future__ import annotations

import json
import re
from types import SimpleNamespace
from urllib.parse import unquote


class Datacenter:
    """Answers *pages* (per page: rows, an exception, ``"busy"`` or a refusal's own words)."""

    def __init__(self, *pages, count=None):
        self.pages = list(pages)
        lists = [p for p in pages if isinstance(p, list)]
        self.count = count if count is not None else sum(len(p) for p in lists)
        self.urls: list[str] = []
        self.config = None

    def get(self, url):
        self.urls.append(url)
        page = int(re.search(r"pageNumber=(\d+)", url).group(1))
        answer = self.pages[page - 1] if page <= len(self.pages) else []
        if isinstance(answer, Exception):
            raise answer
        if isinstance(answer, str):
            message = "服务器繁忙" if answer == "busy" else answer
            body = {"success": False, "message": message, "code": 9999}
        elif not self.count:
            body = {"success": False, "message": "返回数据为空", "code": 9201}
        else:
            body = {
                "success": True,
                "result": {"pages": len(self.pages), "count": self.count, "data": answer},
            }
        return SimpleNamespace(status_code=200, content=json.dumps(body).encode())

    def close(self):
        return None

    def filters(self):
        return [unquote(re.search(r"filter=([^&]*)", u).group(1)) for u in self.urls]
