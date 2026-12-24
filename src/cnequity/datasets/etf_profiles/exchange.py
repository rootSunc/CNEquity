"""Official current ETF directories from the Shanghai and Shenzhen exchanges.

SSE publishes an explicit asset-market subclass. SZSE ETF membership, stock
fund category and a separately archived, code-matched official index
methodology are all required before a Shenzhen row becomes eligible.
"""

from __future__ import annotations

import io
import json
import logging
import re
import warnings
from datetime import date
from hashlib import sha256
from typing import Any

import httpx
import polars as pl

from cnequity._lazy import lazy_attribute, lazy_module
from cnequity.config import Config
from cnequity.domain.schemas import frame_from_rows

pd = lazy_module("pandas")
PdfReader = lazy_attribute("pypdf", "PdfReader")

logger = logging.getLogger(__name__)

SSE_URL = "https://query.sse.com.cn/commonSoaQuery.do"
SZSE_URL = "https://www.szse.cn/api/report/ShowReport"
SSE_REFERER = "https://www.sse.com.cn/assortment/fund/etf/list/"
SZSE_REFERER = "https://fund.szse.cn/marketdata/etf/"
SZSE_FUNDS_REFERER = "https://fund.szse.cn/marketdata/fundslist/"
# A fund being wound up can briefly appear with blank fields; more than this
# many such rows means the directory format changed, not a single delisting.
SSE_MAX_BLANK_ROWS = 3
SSE_DOMESTIC_EQUITY_SUBCLASSES = frozenset({"01", "03", "09", "31"})
SSE_EXCLUDED_SUBCLASSES = frozenset({"02", "06", "08", "32", "33", "37"})
SZSE_NON_STOCK_CATEGORIES = frozenset({"债券基金", "货币市场基金", "其它基金", "混合基金", "ABS"})
# Each entry is an individually verified methodology, not an index-code range.
# The Chinese document is the one the publisher's own page links; the English
# one of 399006 and 399330 was withdrawn in 2026-12. A changed document must
# pass the exact code and A-share universe checks before use.
CNI_DOMESTIC_INDEX_METHODOLOGIES = {
    code: tuple(f"https://www.cnindex.com.cn/docs/gz_{code}{name}.pdf" for name in ("", "_e"))
    for code in ("399006", "399330", "399673")
}
# (Chinese, English) wording of each index universe, compared without spaces:
# where a PDF breaks its lines is not part of the sentence.
_CNI_UNIVERSES = {
    "399006": (
        "在深圳证券交易所创业板上市交易且满足下列条件的所有A股",  # i18n-ignore
        "All A shares listed on the ChiNext Market of Shenzhen Stock Exchange",
    ),
    "399330": (
        "在深圳证券交易所上市交易且满足下列条件的所有A股",  # i18n-ignore
        "All A shares listed on Shenzhen Stock Exchange",
    ),
    "399673": (
        "选样空间创业板指数样本股",  # i18n-ignore
        "Index Universe Constituents of the ChiNext Index",
    ),
}


class MethodologyMismatch(ValueError):
    """A readable methodology that does not establish an A-share universe."""


def _get_official_response(
    config: Config,
    client: httpx.Client,
    url: str,
    *,
    params: dict[str, str] | None = None,
    referer: str | None = None,
) -> tuple[str, bytes]:
    """(the URL as sent, the body) on the core protocol (``sources.exchange``)."""
    from cnequity.sources import exchange

    body = exchange.get(config, url, params=params, referer=referer, client=client)
    return exchange.full_url(url, params), body


def _pdf_text(payload: bytes) -> str:
    """The document's text on one line; ``ValueError`` when it is not a whole PDF."""
    from pypdf.errors import PyPdfError

    if not payload.startswith(b"%PDF-"):
        raise ValueError("unrecognized official index methodology: not a PDF")
    try:
        pages = PdfReader(io.BytesIO(payload)).pages
        text = " ".join(" ".join(page.extract_text() or "" for page in pages).split())
    except PyPdfError as exc:
        raise ValueError(f"unreadable index methodology: {exc}") from exc
    if not text:
        raise ValueError("index methodology has no text")
    return text


def parse_cni_domestic_index_methodology(
    payload: bytes, index_code: str, url: str, *, index_evidence: dict | None = None
) -> dict:
    """Accept only a code-matched official methodology with an A-share universe.

    :class:`MethodologyMismatch` when the document says something else; a plain
    ``ValueError`` when there is no readable document.
    """
    if index_code not in CNI_DOMESTIC_INDEX_METHODOLOGIES:
        raise ValueError("unrecognized official index methodology")
    if url not in CNI_DOMESTIC_INDEX_METHODOLOGIES[index_code]:
        raise ValueError("index methodology URL does not match its code")
    text = _pdf_text(payload)
    label = r"(?:Index Code|指数代码)\s*[:：]\s*"  # i18n-ignore
    if not re.search(rf"{label}{index_code}(?!\d)", text):
        raise MethodologyMismatch(f"index methodology does not identify {index_code}")
    spaceless = "".join(text.split()).lower()
    if not any(
        "".join(wording.split()).lower() in spaceless for wording in _CNI_UNIVERSES[index_code]
    ):
        raise MethodologyMismatch(
            f"index methodology of {index_code} does not establish its A-share universe"
        )
    parent = None
    if index_code == "399673":
        parent = (index_evidence or {}).get("399006")
        if (
            not parent
            or parent.get("index_code") != "399006"
            or parent.get("asset_scope") != "domestic_a_shares"
            or parent.get("source_url") not in CNI_DOMESTIC_INDEX_METHODOLOGIES["399006"]
            or not re.fullmatch(r"[0-9a-f]{64}", parent.get("payload_sha256", ""))
        ):
            raise MethodologyMismatch("ChiNext 50 requires the archived 399006 A-share methodology")
    evidence = {
        "index_code": index_code,
        "asset_scope": "domestic_a_shares",
        "source_url": url,
        "payload_sha256": sha256(payload).hexdigest(),
    }
    if parent:
        evidence["parent_index_code"] = "399006"
        evidence["parent_payload_sha256"] = parent["payload_sha256"]
    return evidence


def _archived_methodology(config: Config, index_code: str, index_evidence: dict) -> dict | None:
    """The newest archived methodology that still passes the checks, dated by its capture."""
    from cnequity.storage.raw_archive import RawPayloadArchive

    archive = RawPayloadArchive(config.meta_root, datasets=["etf_profiles"])
    urls = CNI_DOMESTIC_INDEX_METHODOLOGIES[index_code]
    kept = [
        (record["captured_at"], record["url"], path)
        for path, record in archive.sidecars("etf_profiles", "exchange")
        if record.get("url") in urls
    ]
    for captured_at, url, path in sorted(kept, reverse=True):
        try:
            evidence = parse_cni_domestic_index_methodology(
                archive.read(archive.record(path)), index_code, url, index_evidence=index_evidence
            )
        except (OSError, ValueError) as exc:
            logger.warning("archived %s methodology %s is unusable: %s", index_code, path, exc)
            continue
        return {**evidence, "archived_on": captured_at[:10]}
    return None


def _index_methodology(
    config: Config, client: httpx.Client, index_code: str, index_evidence: dict
) -> tuple[dict | None, tuple[str, bytes] | None, str]:
    """(evidence, the wire answer behind it, what went wrong) for one tracked index.

    A document that cannot be had now is replaced by the archived one; a
    document that no longer says what it said is not.
    """
    from equitylake_core.source import FetchError

    problems = []
    for url in CNI_DOMESTIC_INDEX_METHODOLOGIES[index_code]:
        try:
            sent, content = _get_official_response(config, client, url)
            evidence = parse_cni_domestic_index_methodology(
                content, index_code, url, index_evidence=index_evidence
            )
        except MethodologyMismatch as exc:
            return None, None, str(exc)
        except (FetchError, ValueError) as exc:
            problems.append(f"{url}: {exc}")
        else:
            return evidence, (sent, content), ""
    return _archived_methodology(config, index_code, index_evidence), None, "; ".join(problems)


def _methodology_finding(index_code: str, evidence: dict | None, problem: str) -> dict:
    outcome = (
        f"the document archived on {evidence['archived_on']} was used"
        if evidence
        else "ETFs tracking it are left unverified in this snapshot"
    )
    return {
        "dataset": "etf_profiles",
        "severity": "info" if evidence else "warning",
        "check": "index_methodology_unavailable",
        "message": f"etf_profiles: no current methodology for index {index_code} ({problem}); {outcome}",
        "index_code": index_code,
    }


def _code(value: object) -> str:
    code = str(value or "").strip()
    if not re.fullmatch(r"[0-9]{6}", code):
        raise ValueError(f"exchange ETF directory contains invalid code {value!r}")
    return code


def _text(value: object) -> str | None:
    text = str(value or "").strip()
    return text if text and text != "-" else None


def _tracked_index(value: object) -> tuple[str | None, str | None]:
    """Split the SZSE workbook's optional ``code name`` display field."""
    raw = _text(value)
    if raw is None:
        return None, None
    match = re.fullmatch(r"([A-Za-z0-9.]+)(?:\s+(.+))?", raw)
    if match is None:
        raise ValueError(f"SZSE ETF directory contains invalid tracked index {raw!r}")
    return match.group(1), match.group(2)


def _workbook_records(payload: bytes) -> list[dict[str, Any]]:
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Workbook contains no default style")
        frame = pd.read_excel(io.BytesIO(payload), dtype=str)
    return frame.where(pd.notna(frame), None).to_dict("records")


def parse_sse_profiles(payload: bytes, observed: date) -> list[dict[str, Any]]:
    response = json.loads(payload)
    if response.get("actionErrors") or response.get("fieldErrors"):
        raise ValueError("SSE rejected the ETF directory query")
    rows = response.get("result")
    page = response.get("pageHelp") or {}
    if not isinstance(rows, list) or not rows or int(page.get("total") or 0) != len(rows):
        raise ValueError("SSE ETF directory is empty or incomplete")
    out = []
    blank = []
    for item in rows:
        code = _code(item.get("fundCode"))
        subclass = str(item.get("subClass") or "").strip()
        name = _text(item.get("secNameFull"))
        if not name or str(item.get("fundType") or "") != "00":
            blank.append(code)
            continue
        listed = _text(item.get("listingDate"))
        list_date = (
            date.fromisoformat(f"{listed[:4]}-{listed[4:6]}-{listed[6:8]}") if listed else None
        )
        status = (
            "eligible"
            if subclass in SSE_DOMESTIC_EQUITY_SUBCLASSES
            else "excluded"
            if subclass in SSE_EXCLUDED_SUBCLASSES
            else "unverified"
        )
        index_code = _text(item.get("INDEX_CODE"))
        index_name = _text(item.get("INDEX_NAME"))
        if status == "eligible" and (not index_code or not index_name):
            status = "unverified"
        out.append(
            {
                "symbol": f"{code}.SH",
                "as_of_date": observed,
                "exchange": "SH",
                "name": name,
                "list_date": list_date,
                "tracking_index_code": index_code,
                "tracking_index_name": index_name,
                "fund_category": "ETF",
                "investment_category": None,
                "eligibility_status": status,
                "classification_basis": (
                    f"sse_official_subclass:{subclass or 'missing'}"
                    + (
                        ":index_missing"
                        if status == "unverified" and subclass in SSE_DOMESTIC_EQUITY_SUBCLASSES
                        else ""
                    )
                ),
                "source_url": SSE_REFERER,
                "source": "exchange",
            }
        )
    if len(blank) > SSE_MAX_BLANK_ROWS:
        raise ValueError(f"SSE ETF directory has {len(blank)} rows without name or ETF fund type")
    if blank:
        logger.warning("SSE ETF directory: skipped row(s) without name or ETF fund type: %s", blank)
    return out


def parse_szse_fund_classes(payload: bytes) -> dict[str, dict[str, Any]]:
    """Read the separate official all-funds directory before classifying ETFs."""
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Workbook contains no default style")
        frame = pd.read_excel(io.BytesIO(payload), dtype=str)
    required = {"基金代码", "基金类别", "投资类别", "上市日期"}
    if frame.empty or not required <= set(frame.columns):
        raise ValueError("SZSE all-funds workbook is empty or missing classification columns")
    out = {}
    for item in frame.where(pd.notna(frame), None).to_dict("records"):
        if _text(item.get("基金类别")) != "ETF":
            continue
        code = _code(item.get("基金代码"))
        if code in out:
            raise ValueError(f"SZSE all-funds workbook duplicates ETF {code}")
        out[code] = {
            "fund_category": "ETF",
            "investment_category": _text(item.get("投资类别")),
            "list_date": date.fromisoformat(item["上市日期"])
            if _text(item.get("上市日期"))
            else None,
        }
    if not out:
        raise ValueError("SZSE all-funds workbook has no ETFs")
    return out


def parse_szse_profiles(
    payload: bytes,
    observed: date,
    *,
    fund_classes: dict[str, dict[str, Any]] | None = None,
    index_evidence: dict[str, dict[str, str]] | None = None,
) -> list[dict[str, Any]]:
    with warnings.catch_warnings():
        warnings.filterwarnings("ignore", message="Workbook contains no default style")
        frame = pd.read_excel(io.BytesIO(payload), dtype=str)
    required = {"证券代码", "证券简称", "拟合指数"}
    if frame.empty or not required <= set(frame.columns):
        raise ValueError("SZSE ETF workbook is empty or missing identity/index columns")
    codes = {_code(value) for value in frame["证券代码"]}
    if fund_classes is not None and codes != fund_classes.keys():
        raise ValueError("SZSE ETF and all-funds directories disagree on ETF membership")
    out = []
    for item in frame.where(pd.notna(frame), None).to_dict("records"):
        code = _code(item.get("证券代码"))
        name = _text(item.get("证券简称"))
        if not name:
            raise ValueError(f"SZSE ETF {code} has no name")
        classification = fund_classes[code] if fund_classes is not None else {}
        category = classification.get("investment_category")
        status = "excluded" if category in SZSE_NON_STOCK_CATEGORIES else "unverified"
        index_code, index_name = _tracked_index(item.get("拟合指数"))
        evidence = (index_evidence or {}).get(index_code or "")
        if (
            status == "unverified"
            and category == "股票基金"
            and evidence is not None
            and evidence.get("index_code") == index_code
            and evidence.get("asset_scope") == "domestic_a_shares"
            and evidence.get("source_url") in CNI_DOMESTIC_INDEX_METHODOLOGIES.get(index_code, ())
            and re.fullmatch(r"[0-9a-f]{64}", evidence.get("payload_sha256", ""))
            and (
                index_code != "399673"
                or (
                    evidence.get("parent_index_code") == "399006"
                    and evidence.get("parent_payload_sha256")
                    == (index_evidence or {}).get("399006", {}).get("payload_sha256")
                )
            )
        ):
            status = "eligible"
        out.append(
            {
                "symbol": f"{code}.SZ",
                "as_of_date": observed,
                "exchange": "SZ",
                "name": name,
                "list_date": classification.get("list_date"),
                "tracking_index_code": index_code,
                "tracking_index_name": index_name,
                "fund_category": classification.get("fund_category", "ETF"),
                "investment_category": category,
                "eligibility_status": status,
                "classification_basis": (
                    f"szse_official_investment_category:{category}:non_stock"
                    if status == "excluded"
                    else (
                        f"szse_official_index_methodology:{index_code}:"
                        f"sha256={evidence['payload_sha256']}:url={evidence['source_url']}"
                        + (
                            f":archived={evidence['archived_on']}"
                            if "archived_on" in evidence
                            else ""
                        )
                        + (
                            f":parent=399006:parent_sha256={evidence['parent_payload_sha256']}"
                            if index_code == "399673"
                            else ""
                        )
                    )
                    if status == "eligible"
                    else "szse_official_etf_listing:index_asset_class_unverified"
                ),
                "source_url": SZSE_FUNDS_REFERER if fund_classes is not None else SZSE_REFERER,
                "source": "exchange",
            }
        )
    return out


def fetch_exchange_etf_profiles(
    config: Config, observed: date, *, client: httpx.Client | None = None
) -> tuple[pl.DataFrame, list[tuple[str, bytes, dict[str, str], str]], list[dict]]:
    """(rows, wire answers for one atomic archive, findings) of today's directories.

    The three directories are required. An index methodology only decides which
    Shenzhen ETFs are ``eligible``, so one that is missing is a finding.
    """
    own_client = client is None
    client = client or httpx.Client(timeout=30.0, headers={"User-Agent": "Mozilla/5.0"})
    sse_params = {
        "isPagination": "true",
        "pageHelp.pageSize": "2000",
        "pageHelp.pageNo": "1",
        "sqlId": "FUND_LIST",
        "fundType": "00",
        "subClass": "",
    }
    szse_params = {"SHOWTYPE": "xlsx", "CATALOGID": "fund_etf", "TABKEY": "tab1"}
    try:
        wire = []
        for url, params, referer, kind in (
            (SSE_URL, sse_params, SSE_REFERER, "json"),
            (SZSE_URL, szse_params, SZSE_REFERER, "xlsx"),
            (
                SZSE_URL,
                {"SHOWTYPE": "xlsx", "CATALOGID": "1000_lf", "TABKEY": "tab1"},
                SZSE_FUNDS_REFERER,
                "xlsx",
            ),
        ):
            sent, content = _get_official_response(
                config, client, url, params=params, referer=referer
            )
            if not content:
                raise ValueError(f"empty exchange ETF directory: {url}")
            wire.append((sent, content, params, kind))
        classes = parse_szse_fund_classes(wire[2][1])
        tracked_codes = {
            _tracked_index(item.get("拟合指数"))[0] for item in _workbook_records(wire[1][1])
        }
        if "399673" in tracked_codes:
            tracked_codes.add("399006")  # required parent scope, even without a 399006 ETF
        index_evidence = {}
        findings = []
        for index_code in CNI_DOMESTIC_INDEX_METHODOLOGIES:
            if index_code not in tracked_codes:
                continue
            evidence, answer, problem = _index_methodology(
                config, client, index_code, index_evidence
            )
            if evidence is not None:
                index_evidence[index_code] = evidence
            if answer is not None:
                wire.append((*answer, {"index_code": index_code}, "pdf"))
            else:
                finding = _methodology_finding(index_code, evidence, problem)
                logger.warning("%s", finding["message"])
                findings.append(finding)
        rows = parse_sse_profiles(wire[0][1], observed) + parse_szse_profiles(
            wire[1][1], observed, fund_classes=classes, index_evidence=index_evidence
        )
        frame = frame_from_rows(rows, "etf_profiles")
        if frame["symbol"].n_unique() != frame.height:
            raise ValueError("exchange ETF directories contain duplicate symbols")
        return frame, wire, findings
    finally:
        if own_client:
            client.close()
