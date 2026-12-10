# -*- coding: utf-8 -*-
"""EGX Fundamental Analyzer v0.8.1 - single-file Streamlit application."""
from __future__ import annotations
import io, re, json, csv, html as html_lib, time, sqlite3, hashlib, calendar
from pathlib import Path
from datetime import date, datetime, timedelta
from dataclasses import dataclass, asdict
from typing import Any, Dict, List
from urllib.parse import urljoin, urlparse, quote
from concurrent.futures import ThreadPoolExecutor
import pandas as pd
import requests
from bs4 import BeautifulSoup
import streamlit as st
APP_NAME = "EGX Fundamental Analyzer"
APP_VERSION = "0.8.1-single"
BASE_CURRENCY = "EGP"
STARTER_SECTOR = "BANKS"
STARTER_TICKER = "COMI"
ROOT = Path(__file__).resolve().parent
DATA_DIR = ROOT / "data"
RAW = DATA_DIR / "raw"
PROCESSED = DATA_DIR / "processed"
DB_DIR = DATA_DIR / "database"
for _p in (RAW, PROCESSED, DB_DIR): _p.mkdir(parents=True, exist_ok=True)


# ===== Embedded module: sources/banks_registry.py =====
"""EGX bank-sector issuer registry. Listing coverage is deliberately auditable."""

@dataclass(frozen=True)
class BankProfile:
    ticker: str
    name_ar: str
    name_en: str
    investor_relations_urls: tuple[str, ...]
    status_note: str = "مصدر رسمي محدد — يحتاج اختبار اتصال حي"
    aliases: tuple[str, ...] = ()

# 14 distinct issuers in the union of current EGX sector lists. FAITA is a
# second USD-denominated listing class of Faisal Islamic Bank, not a 14th bank.
# NBKE is included as a monitored EGX bank listing where sector vendor lists differ.
BANKS = (
    BankProfile("COMI", "البنك التجاري الدولي", "Commercial International Bank (CIB)",
                ("https://www.cibeg.com/en/investor-relations/ir-library/financial-statements",)),
    BankProfile("QNBE", "بنك قطر الوطني الأهلي", "Qatar National Bank Alahli",
                ("https://www.qnbalahli.com/sites/qnb/qnbegypt/page/en/eninvestorrelations.html", "https://www.qnbalahli.com/"),
                "رابط علاقات المستثمرين يحتاج تأكيدًا آليًا", ("QNBA",)),
    BankProfile("HDBK", "بنك التعمير والإسكان", "Housing and Development Bank",
                ("https://www.hdb-egy.com/IR/en/results-center/",)),
    BankProfile("BQDC", "بنك القاهرة", "Banque du Caire",
                ("https://www.bdc.com.eg/bdcwebsite/root-nav/investor-relations/financial-results.html", "https://www.bdc.com.eg/"),
                "الموقع الرسمي معروف؛ مسار مكتبة القوائم يحتاج تأكيدًا آليًا"),
    BankProfile("ADIB", "مصرف أبوظبي الإسلامي - مصر", "Abu Dhabi Islamic Bank Egypt",
                ("https://www.adib.eg/investor-relations/financial-results",)),
    BankProfile("CANA", "بنك قناة السويس", "Suez Canal Bank",
                ("https://scbank.com.eg/Financial_Menu.aspx",)),
    BankProfile("FAIT", "بنك فيصل الإسلامي المصري", "Faisal Islamic Bank of Egypt",
                ("https://www.faisalbank.com.eg/en/Retail/reports",),
                "FAITA فئة تداول بالدولار لنفس البنك وليست شركة مستقلة", ("FAITA",)),
    BankProfile("CIEB", "كريدي أجريكول مصر", "Credit Agricole Egypt",
                ("https://www.ca-egypt.com/en/investor-relation/financial-information/financial-statements/",), "صفحة القوائم الرسمية منفصلة ومجمعة"),
    BankProfile("EXPA", "البنك المصري لتنمية الصادرات", "Export Development Bank of Egypt / EBank",
                ("https://ebank.com.eg/financial-statements-and-auditors-report/", "https://ebank.com.eg/financial-year-2026/", "https://ebank.com.eg/financial-year-2025/"), "صفحة القوائم وتقارير المراجعين الرسمية"),
    BankProfile("UBEE", "المصرف المتحد", "The United Bank",
                ("https://www.theubank.com.eg/",), "يلزم تحديد صفحة علاقات المستثمرين داخل الموقع الرسمي"),
    BankProfile("SAUD", "بنك البركة مصر", "Al Baraka Bank Egypt",
                ("https://www.albaraka.com.eg/about/consolidated-quarterly-financial-statements/",)),
    BankProfile("EGBE", "البنك المصري الخليجي", "Egyptian Gulf Bank",
                ("https://www.eg-bank.com/",), "يلزم تحديد صفحة التقارير المالية داخل الموقع الرسمي"),
    BankProfile("SAIB", "بنك الشركة المصرفية العربية الدولية", "SAIB Bank",
                ("https://www.saib.com.eg/en/investors-relations/reports/",)),
    BankProfile("NBKE", "بنك الكويت الوطني - مصر", "National Bank of Kuwait Egypt",
                ("https://www.nbk.com/egypt/About/financial-reports.html",),
                "مراقب ضمن بنوك EGX؛ تحقق من التصنيف القطاعي الحالي"),
)

BANK_BY_TICKER = {b.ticker: b for b in BANKS}
for _bank in BANKS:
    for _alias in _bank.aliases:
        BANK_BY_TICKER[_alias] = _bank
BANK_BY_TICKER["FAITA"] = next(b for b in BANKS if b.ticker == "FAIT")

def get_bank(ticker: str) -> BankProfile:
    key = str(ticker).upper().replace(".CA", "")
    if key not in BANK_BY_TICKER:
        raise KeyError(f"رمز بنك غير موجود في سجل القطاع: {ticker}")
    return BANK_BY_TICKER[key]

def bank_options():
    return [f"{b.ticker} — {b.name_ar}" for b in BANKS]


# ===== Embedded module: engines/financial_data_contract.py =====
"""Canonical source-traceable contract for financial statement observations."""
REQUIRED_COLUMNS = [
    "ticker", "period_start", "period_end", "period_type", "statement_scope",
    "statement_name", "line_item", "value", "unit", "currency", "source_name",
    "source_url", "source_document", "source_page", "note_ref", "publication_date",
    "assurance_level", "value_status", "review_status", "extraction_method", "derivation_note"
]

# period_type: سنوي | ربع سنوي
# statement_scope: مجمعة | مستقلة
# statement_name: قائمة المركز المالي | قائمة الدخل | الدخل الشامل | التدفقات النقدية | التغيرات في حقوق الملكية | الإيضاحات
# assurance_level: مدققة | مراجعة محدودة | غير مدققة | غير محدد
# value_status: منشور | مشتق | تقديري
# review_status: غير مراجع | مراجع يدويًا | مشتق — يحتاج مراجعة | معتمد بعد الفحوص
# source_page: page number for published values; derived values cite both source pages in derivation_note


# ===== Embedded module: engines/bank_valuation.py =====
"""Bank equity valuation using a multi-stage residual-income model.

Forecasts are scenario assumptions, not guarantees. Only reviewed, traceable
financial inputs should be passed to this engine.
"""


@dataclass
class ValuationInputs:
    book_value_per_share: float
    current_price: float
    shares_outstanding_m: float
    roe: float
    cost_of_equity: float
    near_term_growth: float
    terminal_growth: float
    payout_ratio: float
    roe_fade: float = 0.25


def _validate(x: ValuationInputs):
    if x.book_value_per_share <= 0 or x.current_price <= 0:
        raise ValueError("القيمة الدفترية وسعر السوق لازم يكونوا أكبر من صفر")
    if x.shares_outstanding_m <= 0:
        raise ValueError("عدد الأسهم لازم يكون أكبر من صفر")
    if not (0 <= x.payout_ratio < 1):
        raise ValueError("نسبة التوزيع لازم تكون من 0 إلى أقل من 100%")
    if not (0 <= x.terminal_growth < x.cost_of_equity):
        raise ValueError("النمو النهائي لازم يكون أقل من تكلفة حقوق الملكية")
    if not (0 < x.cost_of_equity < 1):
        raise ValueError("تكلفة حقوق الملكية لازم تكون بين 0% و100%")
    if not (0 < x.roe < 1.5):
        raise ValueError("العائد على حقوق الملكية خارج النطاق المقبول")
    if not (0 <= x.near_term_growth < 1):
        raise ValueError("النمو السنوي المفترض لازم يكون من 0% إلى أقل من 100%")
    if not (0 <= x.roe_fade <= 1):
        raise ValueError("معدل تراجع العائد لازم يكون من 0% إلى 100%")


def residual_income_fair_value(book_value: float, roe: float,
                               cost_of_equity: float, terminal_growth: float) -> float:
    """Steady-state residual-income value per share."""
    if book_value <= 0 or not (0 < cost_of_equity < 1) or not (0 <= terminal_growth < cost_of_equity):
        raise ValueError("مدخلات نموذج الدخل المتبقي غير صالحة")
    return book_value + ((roe - cost_of_equity) * book_value) / (cost_of_equity - terminal_growth)


def _project(x: ValuationInputs, years: int = 3) -> Dict:
    """Value today as BV0 + PV(explicit residual income) + PV(terminal RI)."""
    _validate(x)
    if years not in (1, 2, 3):
        raise ValueError("الفترة المتاحة سنة أو سنتين أو 3 سنوات")

    bv0 = x.book_value_per_share
    bv = bv0
    roe = x.roe
    pv_ri = 0.0
    path: List[dict] = []
    for year in range(1, years + 1):
        beginning_bv = bv
        net_income_per_share = roe * beginning_bv
        residual_income = net_income_per_share - x.cost_of_equity * beginning_bv
        pv_ri += residual_income / ((1 + x.cost_of_equity) ** year)
        retained_growth = max(0.0, roe * (1 - x.payout_ratio))
        book_growth = min(x.near_term_growth, retained_growth) if x.near_term_growth > 0 else retained_growth
        bv = beginning_bv * (1 + book_growth)
        next_roe = roe + (x.cost_of_equity - roe) * x.roe_fade
        path.append({
            "year": year,
            "beginning_book_value_per_share": beginning_bv,
            "book_value_per_share": bv,
            "forecast_roe": roe,
            "next_roe": next_roe,
            "net_income_per_share": net_income_per_share,
            "residual_income_per_share": residual_income,
            "book_growth_pct": (bv / beginning_bv - 1) * 100,
            "steady_state_fair_value": residual_income_fair_value(bv, next_roe, x.cost_of_equity, x.terminal_growth),
        })
        roe = next_roe

    terminal_ri = (path[-1]["next_roe"] - x.cost_of_equity) * bv
    terminal_value = terminal_ri / (x.cost_of_equity - x.terminal_growth)
    pv_terminal = terminal_value / ((1 + x.cost_of_equity) ** years)
    current_fv = max(0.0, bv0 + pv_ri + pv_terminal)
    for row in path:
        row["price_return_pct"] = (row["steady_state_fair_value"] / x.current_price - 1) * 100

    return {
        "current_fair_value": current_fv,
        "current_upside_pct": (current_fv / x.current_price - 1) * 100,
        "present_value_explicit_residual_income": pv_ri,
        "present_value_terminal_residual_income": pv_terminal,
        "forecasts": path,
    }


def forecast_scenario(x: ValuationInputs, years: int = 3) -> Dict:
    return _project(x, years)


def run_three_scenarios(base: ValuationInputs) -> Dict[str, Dict]:
    _validate(base)
    scenarios = {
        "متحفظ": ValuationInputs(**{**base.__dict__, "roe": max(0.001, base.roe * 0.85),
            "near_term_growth": base.near_term_growth * 0.60,
            "cost_of_equity": min(0.95, base.cost_of_equity + 0.03),
            "terminal_growth": max(0.0, base.terminal_growth * 0.70)}),
        "أساسي": base,
        "متفائل": ValuationInputs(**{**base.__dict__, "roe": min(1.49, base.roe * 1.10),
            "near_term_growth": min(0.99, base.near_term_growth * 1.25),
            "cost_of_equity": max(0.01, base.cost_of_equity - 0.01),
            "terminal_growth": min(base.terminal_growth + 0.005, max(0.0, base.cost_of_equity - 0.02))}),
    }
    out = {}
    for name, params in scenarios.items():
        if params.terminal_growth >= params.cost_of_equity:
            params.terminal_growth = max(0.0, params.cost_of_equity - 0.01)
        out[name] = forecast_scenario(params, 3)
    return out


# ===== Embedded module: engines/financial_repository.py =====
"""Source-traceable financial statement extraction, validation and SQLite storage."""

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "data" / "database" / "fundamentals.sqlite"
OBS_COLUMNS = ["ticker","period_start","period_end","period_type","statement_scope","statement_name","line_item","raw_label","value","unit","currency","source_name","source_url","source_document","source_page","note_ref","publication_date","assurance_level","value_status","review_status","extraction_method","derivation_note"]


def init_db(path: Path = DB_PATH):
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as con:
        con.execute("""CREATE TABLE IF NOT EXISTS observations (
          id INTEGER PRIMARY KEY, ticker TEXT, period_start TEXT, period_end TEXT, period_type TEXT,
          statement_scope TEXT, statement_name TEXT, line_item TEXT, raw_label TEXT, value REAL,
          unit TEXT, currency TEXT, source_name TEXT, source_url TEXT, source_document TEXT,
          source_page INTEGER, note_ref TEXT, publication_date TEXT, assurance_level TEXT,
          value_status TEXT, review_status TEXT, extraction_method TEXT, derivation_note TEXT,
          created_at TEXT DEFAULT CURRENT_TIMESTAMP,
          UNIQUE(ticker,period_end,period_type,statement_scope,statement_name,line_item,source_document,source_page)
        )""")


def _clean_number(value):
    if value is None: return None
    s = str(value).strip().replace(",", "").replace("−", "-").replace("٪", "%")
    if s in {"", "-", "—", "–", "N/A", "n/a"}: return None
    s = s.replace("(", "-").replace(")", "")
    s = re.sub(r"[^0-9.\-]", "", s)
    try: return float(s) if s not in {"", "-", "."} else None
    except ValueError: return None


def _looks_like_header(cells: list[str]) -> bool:
    text = " ".join(cells).lower()
    keywords = ("202", "quarter", "year", "period", "ended", "months", "السنة", "الفترة", "المنتهية", "الشهور", "الربع")
    has_keyword = any(k in text for k in keywords)
    numeric_cells = sum(_clean_number(x) is not None for x in cells)
    return has_keyword and numeric_cells <= max(1, len(cells) // 3)


def extract_pdf_candidates(pdf_bytes: bytes, filename: str, metadata: dict) -> pd.DataFrame:
    """Extract every numeric table cell as a traceable candidate, without auto-approving it.

    Multi-column rows are expanded into one candidate per numeric column. This avoids
    silently choosing between current quarter, YTD and comparative periods.
    """
    try: import pdfplumber
    except ImportError as e: raise RuntimeError("ثبت مكتبة pdfplumber من requirements.txt") from e
    rows=[]
    with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
        for page_no, page in enumerate(pdf.pages, start=1):
            tables = page.extract_tables() or []
            for table_no, table in enumerate(tables, start=1):
                normalized = [[" ".join(str(c or "").split()) for c in (r or [])] for r in table]
                header_row = normalized[0] if normalized and _looks_like_header(normalized[0]) else []
                data_rows = normalized[1:] if header_row else normalized
                for row_no, cells in enumerate(data_rows, start=2 if header_row else 1):
                    if not cells or not any(cells): continue
                    label = cells[0]
                    if not label or len(label) > 180: continue
                    numeric = [(i, _clean_number(c)) for i,c in enumerate(cells[1:], start=1)]
                    numeric = [(i,v) for i,v in numeric if v is not None]
                    if not numeric: continue
                    for candidate_no, (col_idx, value) in enumerate(numeric, start=1):
                        header = header_row[col_idx] if col_idx < len(header_row) else ""
                        rows.append({**metadata,"source_document":filename,"source_page":page_no,"raw_label":label,
                                     "table_no":table_no,"row_no":row_no,"column_index":col_idx,
                                     "column_header":header,"candidate_no":candidate_no,
                                     "candidate_value":value,"value":value if len(numeric)==1 else None,
                                     "candidate_count":len(numeric),
                                     "table_headers":" | ".join(header_row),
                                     "candidate_values":" | ".join(f"col{i}={v}" for i,v in numeric),
                                     "raw_cells":" | ".join(cells),
                                     "extraction_method":"pdfplumber_table_cell","review_status":"غير مراجع"})
            if not tables:
                text = page.extract_text() or ""
                for row_no, line in enumerate(text.splitlines(), start=1):
                    nums = re.findall(r"\(?-?[\d,]+(?:\.\d+)?\)?", line)
                    if not nums: continue
                    label = re.sub(r"\(?-?[\d,]+(?:\.\d+)?\)?", " ", line).strip(" :|\t")
                    if not label or len(label)>180: continue
                    vals=[_clean_number(x) for x in nums]
                    vals=[v for v in vals if v is not None]
                    for candidate_no, value in enumerate(vals, start=1):
                        rows.append({**metadata,"source_document":filename,"source_page":page_no,"raw_label":label,
                                     "row_no":row_no,"column_index":candidate_no,"column_header":"",
                                     "candidate_no":candidate_no,"candidate_value":value,
                                     "value":value if len(vals)==1 else None,"candidate_count":len(vals),
                                     "candidate_values":" | ".join(map(str,vals)),"extraction_method":"pdf_text_line_cell",
                                     "review_status":"غير مراجع"})
    return pd.DataFrame(rows)


def normalize_uploaded_table(df: pd.DataFrame, metadata: dict) -> pd.DataFrame:
    out=df.copy()
    aliases={"period":"period_end","date":"period_end","scope":"statement_scope","item":"line_item","amount":"value","page":"source_page"}
    out=out.rename(columns={c:aliases.get(str(c).strip().lower(),c) for c in out.columns})
    for c,v in metadata.items():
        if c not in out.columns: out[c]=v
    for c in OBS_COLUMNS:
        if c not in out.columns: out[c]=None
    out["value"]=pd.to_numeric(out["value"],errors="coerce")
    return out[OBS_COLUMNS]


def validate_observations(df: pd.DataFrame) -> pd.DataFrame:
    issues=[]
    for idx,row in df.iterrows():
        if not row.get("ticker"): issues.append((idx,"رمز السهم مفقود"))
        if not row.get("period_end"): issues.append((idx,"تاريخ نهاية الفترة مفقود"))
        if pd.isna(row.get("line_item")) or not str(row.get("line_item", "")).strip(): issues.append((idx,"بند القوائم غير محدد"))
        if pd.isna(row.get("value")): issues.append((idx,"القيمة غير رقمية أو مفقودة"))
        if pd.isna(row.get("statement_name")) or not str(row.get("statement_name", "")).strip(): issues.append((idx,"نوع القائمة (دخل/مركز مالي/تدفقات) غير محدد"))
        if pd.isna(row.get("unit")) or not str(row.get("unit", "")).strip(): issues.append((idx,"وحدة القياس غير محددة"))
        if pd.isna(row.get("currency")) or not str(row.get("currency", "")).strip(): issues.append((idx,"العملة غير محددة"))
        if pd.isna(row.get("source_url")) or not str(row.get("source_url", "")).strip(): issues.append((idx,"رابط المصدر مفقود"))
        if row.get("value_status") != "مشتق" and pd.isna(row.get("source_page")): issues.append((idx,"رقم الصفحة مفقود"))
        if row.get("value_status") == "مشتق" and (pd.isna(row.get("derivation_note")) or not str(row.get("derivation_note", "")).strip()): issues.append((idx,"طريقة اشتقاق القيمة ومراجعها مفقودة"))
    report=pd.DataFrame(issues,columns=["row_index","issue"])
    return report


def save_observations(df: pd.DataFrame, path: Path = DB_PATH) -> tuple[int,int]:
    init_db(path)
    clean=df.copy()
    for c in OBS_COLUMNS:
        if c not in clean: clean[c]=None
    clean=clean[OBS_COLUMNS]
    with sqlite3.connect(path) as con:
        before=con.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
        clean.to_sql("_incoming",con,if_exists="replace",index=False)
        con.execute("""INSERT OR IGNORE INTO observations (
          ticker,period_start,period_end,period_type,statement_scope,statement_name,line_item,raw_label,value,unit,currency,source_name,source_url,source_document,source_page,note_ref,publication_date,assurance_level,value_status,review_status,extraction_method,derivation_note)
          SELECT ticker,period_start,period_end,period_type,statement_scope,statement_name,line_item,raw_label,value,unit,currency,source_name,source_url,source_document,source_page,note_ref,publication_date,assurance_level,value_status,review_status,extraction_method,derivation_note FROM _incoming""")
        con.execute("DROP TABLE _incoming")
        after=con.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
    return after-before, after


def load_observations(path: Path = DB_PATH) -> pd.DataFrame:
    if not path.exists(): return pd.DataFrame(columns=OBS_COLUMNS)
    with sqlite3.connect(path) as con: return pd.read_sql_query("SELECT * FROM observations",con)


def derive_quarter_from_ytd(df: pd.DataFrame, ticker: str, scope: str, line_item: str, year: int, quarter: int, statement_name: str | None = None) -> dict:
    """Derive Q2/Q3/Q4 flow value from current and previous YTD; never for balance sheet."""
    if quarter not in (2,3,4): raise ValueError("الاشتقاق متاح للربع الثاني أو الثالث أو الرابع فقط")
    item_norm = line_item.lower()
    balance_terms = ("asset", "liabilit", "equity", "deposit", "loan", "cash balance", "أصول", "الاصول", "الأصول", "خصوم", "التزامات", "حقوق الملكية", "ودائع", "قروض", "أرصدة نقدية")
    if any(k in item_norm for k in balance_terms):
        raise ValueError("لا يجوز اشتقاق بنود المركز المالي بالطرح؛ هي أرصدة في تاريخ محدد.")
    end_month=quarter*3
    current_end=f"{year}-{end_month:02d}-" + ("31" if end_month in (3,12) else "30")
    prev_end=f"{year}-{(quarter-1)*3:02d}-" + ("31" if (quarter-1)*3==3 else "30")
    sub=df[(df.ticker==ticker)&(df.statement_scope==scope)&(df.line_item==line_item)]
    if statement_name and "statement_name" in sub.columns:
        sub=sub[sub.statement_name==statement_name]
    cur=sub[sub.period_end.astype(str)==current_end]
    prev=sub[sub.period_end.astype(str)==prev_end]
    if cur.empty or prev.empty: raise ValueError("لا توجد قيم YTD للفترتين المطلوبتين بنفس نوع القائمة والبند.")
    cur_row, prev_row = cur.iloc[-1], prev.iloc[-1]
    for col in ("unit", "currency"):
        if col in cur_row.index and col in prev_row.index and pd.notna(cur_row.get(col)) and pd.notna(prev_row.get(col)) and cur_row.get(col) != prev_row.get(col):
            raise ValueError(f"وحدة القياس أو العملة مختلفة بين الفترتين ({col})؛ لا يجوز الطرح قبل توحيدها.")
    a=float(cur_row.value); b=float(prev_row.value)
    current_label = "السنة المالية" if quarter == 4 else "YTD"
    derivation = (f"{current_label} {current_end} ({a}) - YTD {prev_end} ({b}) = {a-b}. "
                  f"المصدر الحالي: {cur_row.get('source_document')} ص{cur_row.get('source_page')}؛ "
                  f"المصدر السابق: {prev_row.get('source_document')} ص{prev_row.get('source_page')}.")
    urls = " | ".join(str(x) for x in [cur_row.get("source_url"), prev_row.get("source_url")] if pd.notna(x))
    quarter_start=(date_cls.fromisoformat(prev_end)+timedelta(days=1)).isoformat()
    return {"value":a-b,"period_start":quarter_start,"period_end":current_end,"period_type":"ربع سنوي","value_status":"مشتق","review_status":"مشتق — يحتاج مراجعة","source_url":urls,"source_name":"اشتقاق من قوائم CIB منشورة","source_page":None,"source_document":f"{cur_row.get('source_document')} + {prev_row.get('source_document')}","derivation_note":derivation}


def quality_checks(df: pd.DataFrame) -> pd.DataFrame:
    """Dataset-level checks; findings are warnings until canonical mapping is approved."""
    checks=[]
    if df.empty:
        return pd.DataFrame([["وجود سجلات مالية","لم يبدأ","لا توجد سجلات محفوظة"]],columns=["الاختبار","النتيجة","التفاصيل"])
    checks.append(["اكتمال السجلات", "مقبول" if df.ticker.notna().all() and df.period_end.notna().all() and df.value.notna().all() else "تحذير",
                   f"{int(df.value.notna().sum())}/{len(df)} قيمة رقمية؛ {int(df.source_url.notna().sum())}/{len(df)} رابط مصدر"])
    required=["statement_scope","statement_name","line_item","unit","currency","source_url"]
    missing=sum(int(df[c].isna().sum()) for c in required if c in df.columns)
    checks.append(["حقول التعريف والمصدر", "مقبول" if missing==0 else "تحذير", f"عدد الخانات الناقصة عبر الحقول الأساسية: {missing}"])
    key_cols=[c for c in ["ticker","period_end","period_type","statement_scope","statement_name","line_item"] if c in df.columns]
    dup=int(df.duplicated(key_cols,keep=False).sum()) if key_cols else 0
    checks.append(["تكرار نفس البند داخل نفس الفترة والنطاق", "مقبول" if dup==0 else "تحذير", f"{dup} صف متأثر؛ قد يكون تكرارًا أو مصدرين متعارضين ويحتاج مراجعة"])
    if "publication_date" in df.columns:
        pub=pd.to_datetime(df.publication_date,errors="coerce")
        end=pd.to_datetime(df.period_end,errors="coerce")
        future=int(((pub.notna())&(end.notna())&(pub<end)).sum())
        checks.append(["تاريخ النشر مقابل نهاية الفترة", "مقبول" if future==0 else "تحذير", f"{future} حالة تاريخ نشر أسبق من نهاية الفترة"])
    if {"unit","currency","period_end","statement_scope","statement_name"}.issubset(df.columns):
        unit_groups=df.groupby(["period_end","statement_scope","statement_name"],dropna=False)[["unit","currency"]].nunique(dropna=True)
        inconsistent=int(((unit_groups.unit>1)|(unit_groups.currency>1)).sum())
        checks.append(["اتساق وحدة القياس والعملة", "مقبول" if inconsistent==0 else "تحذير", f"{inconsistent} مجموعة بها أكثر من وحدة أو عملة"])
    # Balance-sheet equation check only when comparable canonical totals exist.
    balance_findings=[]
    approved=df[df.get("review_status",pd.Series(index=df.index,dtype=str)).isin(["مراجع يدويًا","معتمد بعد الفحوص"])].copy()
    if not approved.empty:
        for keys, grp in approved.groupby(["ticker","period_end","statement_scope","unit","currency"], dropna=False):
            vals={str(r.line_item):float(r.value) for _,r in grp.iterrows() if pd.notna(r.value)}
            assets=vals.get("total_assets"); liabilities=vals.get("total_liabilities")
            equity=vals.get("total_equity")
            if equity is None and keys[2] == "مجمعة" and "equity_attributable_to_owners" in vals and "non_controlling_interests" in vals:
                equity=vals["equity_attributable_to_owners"]+vals["non_controlling_interests"]
            if assets is not None and liabilities is not None and equity is not None and assets:
                diff=assets-liabilities-equity
                pct=abs(diff)/abs(assets)*100
                if pct > 1.0:
                    balance_findings.append(f"{keys[0]} {keys[1]} ({keys[2]}): فرق {diff:,.2f} ({pct:.2f}% من الأصول)")
        checks.append(["معادلة المركز المالي", "مقبول" if not balance_findings else "تحذير",
                       "لم تظهر فروق تتجاوز 1% في المجموعات القابلة للمقارنة" if not balance_findings else "؛ ".join(balance_findings[:5])])
    derived=int((df.get("value_status",pd.Series(index=df.index,dtype=str))=="مشتق").sum())
    checks.append(["تمييز القيم المشتقة", "مقبول" if derived==0 or df.loc[df.value_status=="مشتق","derivation_note"].notna().all() else "تحذير", f"{derived} قيمة مشتقة؛ لا تُخلط بالقيم المنشورة"])
    return pd.DataFrame(checks,columns=["الاختبار","النتيجة","التفاصيل"])


# ===== Embedded module: engines/bank_line_items.py =====
"""Conservative bank statement label suggestions; never treats suggestions as approved mappings."""

BANK_LINE_ITEMS = {
    "total_assets": ("إجمالي الأصول", [r"total assets", r"إجمالي الأصول", r"اجمالي الاصول"]),
    "total_liabilities": ("إجمالي الالتزامات", [r"total liabilities", r"إجمالي الالتزامات", r"اجمالي الالتزامات"]),
    "equity_attributable_to_owners": ("حقوق الملكية العائدة لمساهمي البنك", [r"equity attributable to (?:the )?owners", r"equity attributable to owners of the parent", r"حقوق الملكية العائدة.*المساهمين", r"حقوق مساهمي البنك"]),
    "non_controlling_interests": ("حقوق غير المسيطرين", [r"non.?controlling interests", r"حقوق غير المسيطرين"]),
    "total_equity": ("إجمالي حقوق الملكية", [r"total equity", r"total shareholders.? equity", r"إجمالي حقوق الملكية", r"اجمالي حقوق الملكية"]),
    "shares_outstanding": ("عدد الأسهم القائمة", [r"number of (?:issued and paid.?up )?shares", r"shares outstanding", r"عدد الأسهم القائمة", r"عدد الأسهم المصدرة"]),
    "operating_income": ("إجمالي الدخل التشغيلي", [r"total operating income", r"operating income", r"إجمالي الدخل التشغيلي"]),
    "operating_expenses": ("المصروفات التشغيلية", [r"operating expenses", r"administrative expenses", r"المصروفات التشغيلية"]),
    "non_performing_loans": ("القروض غير المنتظمة", [r"non.?performing loans", r"NPLs?", r"القروض غير المنتظمة"]),
    "loan_loss_allowance": ("مخصص خسائر الائتمان", [r"allowance for impairment", r"loan loss allowance", r"مخصص خسائر الائتمان"]),
    "risk_weighted_assets": ("الأصول المرجحة بالمخاطر", [r"risk weighted assets", r"الأصول المرجحة بالمخاطر"]),
    "capital_adequacy_ratio": ("معيار كفاية رأس المال", [r"capital adequacy ratio", r"CAR", r"كفاية رأس المال"]),
    "customer_deposits": ("ودائع العملاء", [r"due to customers", r"customer deposits", r"ودائع العملاء"]),
    "net_loans": ("صافي القروض والتسهيلات", [r"loans and advances to customers,? net", r"net loans", r"صافي القروض"]),
    "net_interest_income": ("صافي الدخل من العائد", [r"net interest income", r"صافي الدخل من العائد"]),
    "net_fee_income": ("صافي الدخل من الأتعاب والعمولات", [r"net fee and commission income", r"صافي الدخل من الأتعاب"]),
    "profit_before_tax": ("الربح قبل ضريبة الدخل", [r"profit before income tax", r"profit before tax", r"الربح قبل الضريبة"]),
    "net_profit": ("صافي الربح", [r"net profit for the period", r"net profit for the year", r"صافي الربح للفترة", r"صافي الربح للسنة"]),
    "parent_net_profit": ("صافي ربح مساهمي البنك", [r"bank.?s shareholders", r"profit attributable to owners", r"صافي ربح مساهمي البنك"]),
    "basic_eps": ("ربحية السهم الأساسية", [r"basic earnings per share", r"basic eps", r"ربحية السهم الأساسية"]),
    "diluted_eps": ("ربحية السهم المخفضة", [r"diluted earnings per share", r"diluted eps", r"ربحية السهم المخفضة"]),
    "operating_cash_flow": ("صافي التدفقات من التشغيل", [r"net cash generated from.*operating activities", r"صافي التدفقات.*التشغيل"]),
    "investing_cash_flow": ("صافي التدفقات من الاستثمار", [r"net cash generated from.*investing activities", r"صافي التدفقات.*الاستثمار"]),
    "financing_cash_flow": ("صافي التدفقات من التمويل", [r"net cash generated from.*financing activities", r"صافي التدفقات.*التمويل"]),
    "dividends_paid": ("التوزيعات المدفوعة", [r"dividends paid", r"dividends", r"التوزيعات المدفوعة"]),
}


def suggest_line_item(raw_label: str) -> tuple[str, str] | None:
    text = re.sub(r"\s+", " ", str(raw_label or "").strip().lower())
    for code, (label, patterns) in BANK_LINE_ITEMS.items():
        if any(re.search(pattern, text, flags=re.I) for pattern in patterns):
            return code, label
    return None


# ===== Embedded module: engines/data_validation.py =====
"""Compatibility facade for source-aware financial data validation."""


def validate_schema(df: pd.DataFrame) -> list[str]:
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    return [f"Missing required column: {c}" for c in missing]


def balance_sheet_difference(assets: float, liabilities: float, equity: float) -> float:
    return float(assets) - (float(liabilities) + float(equity))


def validate_financial_rows(df: pd.DataFrame) -> pd.DataFrame:
    return validate_observations(df)


def dataset_quality_report(df: pd.DataFrame) -> pd.DataFrame:
    return quality_checks(df)


# ===== Embedded module: engines/bank_analysis.py =====
"""Explainable bank financial analytics built only from reviewed observations."""

ALIASES = {
    "assets": {"total_assets"},
    "equity": {"equity_attributable_to_owners", "parent_equity", "equity_attributable_to_parent", "total_equity"},
    "profit": {"parent_net_profit", "net_profit_attributable_to_owners", "net_profit", "net_profit_after_tax"},
    "interest_income_net": {"net_interest_income"},
    "fee_income_net": {"net_fee_income"},
    "deposits": {"customer_deposits"},
    "loans": {"net_loans"},
    "operating_expenses": {"operating_expenses"},
    "operating_income": {"operating_income", "total_operating_income"},
    "npl": {"non_performing_loans", "npl"},
    "loan_loss_allowance": {"loan_loss_allowance", "impairment_allowance"},
    "risk_weighted_assets": {"risk_weighted_assets"},
    "capital_adequacy": {"capital_adequacy_ratio", "car"},
}


def _amount(row):
    if row is None: return None
    v = float(row.value)
    u = str(row.unit or "").lower()
    if "ألف" in u or "thousand" in u: return v / 1000
    if "مليون" in u or "million" in u: return v
    if "جنيه" in u or "egp" in u: return v / 1_000_000
    return None


def _latest(df, codes, period_type=None):
    x=df[df.line_item.astype(str).isin(codes)].copy()
    if period_type: x=x[x.period_type.astype(str)==period_type]
    if x.empty: return None
    x["_d"]=pd.to_datetime(x.period_end,errors="coerce")
    return x.sort_values("_d").iloc[-1]


def analyze_bank(observations: pd.DataFrame, ticker: str, scope: str="مجمعة") -> dict:
    """Return traceable latest metrics, trends and explicit missing-data blockers."""
    out={"ticker":ticker,"scope":scope,"metrics":{},"missing":[],"warnings":[],"period_end":None,"records_used":0}
    if observations is None or observations.empty:
        out["missing"].append("لا توجد بيانات محفوظة"); return out
    df=observations[(observations.ticker.astype(str).str.upper()==ticker.upper()) &
                    (observations.statement_scope.astype(str)==scope) &
                    (observations.review_status.astype(str).isin({"مراجع يدويًا","معتمد بعد الفحوص"}))].copy()
    if df.empty:
        out["missing"].append("لا توجد بيانات مراجعة ومعتمدة لهذا البنك والنطاق"); return out
    out["records_used"]=len(df)
    df["_end"]=pd.to_datetime(df.period_end,errors="coerce")
    out["period_end"]=str(df._end.max().date()) if df._end.notna().any() else None
    chosen={k:_latest(df,v) for k,v in ALIASES.items()}
    # Flow ratios must use same period and scope; stock ratios use matching balance-sheet date.
    for key, row in chosen.items():
        if row is not None: out["metrics"][key]={"value":float(row.value),"unit":str(row.unit),"period_end":str(row.period_end),"source_page":row.source_page,"source_document":str(row.source_document)}
    def ratio(num, den, scale=100):
        a,b=chosen.get(num),chosen.get(den)
        if a is None or b is None: return None
        av,bv=_amount(a),_amount(b)
        if av is None or bv in (None,0): return None
        return av/bv*scale
    profit=chosen.get("profit"); equity=chosen.get("equity"); assets=chosen.get("assets")
    if profit is not None and equity is not None:
        p,e=_amount(profit),_amount(equity)
        if p is not None and e and e>0: out["metrics"]["profit_to_latest_equity_pct"]=p/e*100
    if profit is not None and assets is not None:
        p,a=_amount(profit),_amount(assets)
        if p is not None and a and a>0: out["metrics"]["profit_to_assets_pct"]=p/a*100
    out["metrics"]["loans_to_deposits_pct"]=ratio("loans","deposits")
    out["metrics"]["net_interest_to_assets_pct"]=ratio("interest_income_net","assets")
    out["metrics"]["cost_to_income_pct"]=ratio("operating_expenses","operating_income")
    out["metrics"]["npl_to_loans_pct"]=ratio("npl","loans")
    out["metrics"]["allowance_to_npl_pct"]=ratio("loan_loss_allowance","npl")
    for required in ("assets","equity","profit","deposits","loans","interest_income_net"):
        if chosen.get(required) is None: out["missing"].append(f"بيانات {required} غير متاحة أو غير معتمدة")
    # Trend: compare most recent two annual values for core flow metrics.
    trends={}
    for key,codes in (("profit",ALIASES["profit"]),("net_interest_income",ALIASES["interest_income_net"]),("net_fee_income",ALIASES["fee_income_net"])):
        x=df[df.line_item.astype(str).isin(codes)&(df.period_type.astype(str)=="سنوي")].copy()
        x=x.sort_values("_end")
        if len(x)>=2:
            prev,cur=x.iloc[-2],x.iloc[-1]
            pv,cv=_amount(prev),_amount(cur)
            if pv not in (None,0) and cv is not None and str(prev.unit)==str(cur.unit):
                trends[key]={"previous_period":str(prev.period_end),"current_period":str(cur.period_end),"growth_pct":(cv/pv-1)*100}
    out["trends"]=trends
    if not trends: out["warnings"].append("لا توجد فترتان سنويتان معتمدتان لحساب نمو سنوي موثوق")
    out["interpretation"]="؛ ".join(out["missing"][:3]) if out["missing"] else "البيانات الأساسية متاحة؛ راجع اتساق الفترات والوحدات قبل اتخاذ قرار استثماري"
    return out


def analyze_sector(observations: pd.DataFrame, banks, scope="مجمعة") -> pd.DataFrame:
    rows=[]
    for bank in banks:
        a=analyze_bank(observations,bank.ticker,scope)
        m=a["metrics"]
        rows.append({"الرمز":bank.ticker,"البنك":bank.name_ar,"آخر فترة":a["period_end"],
                     "سجلات معتمدة":a["records_used"],"نمو الربح %":a.get("trends",{}).get("profit",{}).get("growth_pct"),
                     "ربح/الأصول %":m.get("profit_to_assets_pct"),"قروض/ودائع %":m.get("loans_to_deposits_pct"),
                     "تكلفة/دخل %":m.get("cost_to_income_pct"),"NPL/قروض %":m.get("npl_to_loans_pct"),
                     "جاهزية البيانات":"مكتملة جزئيًا" if not a["missing"] else "بيانات ناقصة"})
    return pd.DataFrame(rows)


# ===== Embedded module: engines/valuation_data.py =====
"""Build valuation inputs only from reviewed, source-traceable bank observations."""

APPROVED_STATUSES = {"مراجع يدويًا", "معتمد بعد الفحوص"}


def _latest(df: pd.DataFrame, codes: set[str], *, period_type: str | None = None,
            period_end: str | None = None) -> pd.Series | None:
    part = df[df.line_item.astype(str).isin(codes)].copy()
    if period_type:
        part = part[part.period_type.astype(str) == period_type]
    if period_end:
        part = part[part.period_end.astype(str) == period_end]
    if part.empty:
        return None
    part["_end"] = pd.to_datetime(part.period_end, errors="coerce")
    part = part.sort_values(["_end", "publication_date"], na_position="first")
    return part.iloc[-1]


def _to_egp_millions(value: float, unit: str) -> float:
    u = str(unit or "").strip().lower()
    if "ألف" in u or "thousand" in u:
        return float(value) / 1000.0
    if "مليون" in u or "million" in u:
        return float(value)
    if "جنيه" in u or "egp" in u:
        return float(value) / 1_000_000.0
    raise ValueError(f"وحدة قيمة مالية غير مدعومة: {unit}")


def _to_million_shares(value: float, unit: str) -> float:
    u = str(unit or "").strip().lower()
    if "مليون" in u or "million" in u:
        return float(value)
    if "ألف" in u or "thousand" in u:
        return float(value) / 1000.0
    if "سهم" in u or "share" in u or "stock" in u:
        return float(value) / 1_000_000.0
    raise ValueError(f"وحدة عدد الأسهم غير مدعومة: {unit}")


def build_valuation_snapshot(observations: pd.DataFrame, ticker: str, scope: str,
                             current_price: float | None, price_date: str | None = None) -> dict:
    """Return complete inputs or explicit blockers; never fills missing financial data."""
    result = {"ticker": ticker, "scope": scope, "ready": False, "financial_ready": False, "missing": [], "warnings": [],
              "inputs": None, "metrics": {}, "sources": [], "confidence": 0}
    if observations is None or observations.empty:
        result["missing"].append("لا توجد سجلات مالية محفوظة")
        return result
    df = observations.copy()
    df = df[(df.ticker.astype(str).str.upper() == ticker.upper()) &
            (df.statement_scope.astype(str) == scope) &
            (df.review_status.astype(str).isin(APPROVED_STATUSES))].copy()
    if price_date:
        df = df[pd.to_datetime(df.period_end, errors="coerce") <= pd.to_datetime(price_date)]
    if df.empty:
        result["missing"].append("لا توجد بيانات مالية مراجعة يدويًا أو معتمدة لهذا البنك والنطاق")
        return result

    equity_codes = {"equity_attributable_to_owners", "total_equity_attributable"}
    if scope == "مستقلة":
        equity_codes |= {"total_equity", "total_equity_including_profit"}
    else:
        # Consolidated total equity can include non-controlling interests; do not substitute it.
        equity_codes |= {"parent_equity", "equity_attributable_to_parent"}
    equity = _latest(df, equity_codes)
    roe = None
    equity_same_date = None
    equity_prior = None
    if equity is None:
        result["missing"].append("حقوق الملكية العائدة لمساهمي البنك — بنفس النطاق")

    shares = _latest(df, {"shares_outstanding", "issued_shares", "number_of_shares"})
    if shares is None:
        result["missing"].append("عدد الأسهم القائمة/المصدرة مع وحدة واضحة")

    profit_code = {"parent_net_profit", "net_profit_attributable_to_owners"} if scope == "مجمعة" else {"net_profit", "net_profit_after_tax"}
    annual_profits = df[df.line_item.astype(str).isin(profit_code) & (df.period_type.astype(str) == "سنوي")].copy()
    if annual_profits.empty:
        result["missing"].append("صافي ربح سنوي مناسب للنطاق (ربح مساهمي البنك للمجمع)")
        profit = None
    else:
        annual_profits["_end"] = pd.to_datetime(annual_profits.period_end, errors="coerce")
        annual_profits = annual_profits.sort_values("_end")
        profit = annual_profits.iloc[-1]

    if equity is not None and profit is not None:
        profit_end = str(profit.period_end)
        equity_same_date = _latest(df, equity_codes, period_end=profit_end)
        prior_end = f"{int(profit_end[:4])-1}-12-31" if len(profit_end) >= 4 else ""
        equity_prior = _latest(df, equity_codes, period_end=prior_end)
        if equity_same_date is None or equity_prior is None:
            result["missing"].append("حقوق ملكية أول وآخر السنة لحساب ROE على متوسط حقوق الملكية")
        else:
            try:
                if str(equity_same_date.unit) != str(equity_prior.unit) or str(profit.unit) != str(equity_same_date.unit):
                    raise ValueError("وحدة صافي الربح وحقوق الملكية غير متطابقة")
                avg_equity = (_to_egp_millions(float(equity_same_date.value), equity_same_date.unit) +
                              _to_egp_millions(float(equity_prior.value), equity_prior.unit)) / 2
                net_income = _to_egp_millions(float(profit.value), profit.unit)
                if avg_equity <= 0 or net_income <= 0:
                    raise ValueError("صافي الربح أو متوسط حقوق الملكية غير موجب")
                roe = net_income / avg_equity
                if roe >= 1.5:
                    raise ValueError("ROE المحسوب يتجاوز 150%؛ راجع الوحدات أو البنود المختارة")
            except Exception as exc:
                result["missing"].append(f"تعذر حساب ROE: {exc}")
                roe = None
    else:
        roe = None

    if equity is not None and shares is not None:
        try:
            equity_m = _to_egp_millions(float(equity.value), equity.unit)
            shares_m = _to_million_shares(float(shares.value), shares.unit)
            if equity_m <= 0 or shares_m <= 0:
                raise ValueError("حقوق الملكية أو عدد الأسهم غير موجب")
            bvps = equity_m / shares_m
        except Exception as exc:
            result["missing"].append(f"تعذر حساب القيمة الدفترية للسهم: {exc}")
            bvps = None
    else:
        bvps = None

    financial_missing = list(result["missing"])
    if financial_missing:
        result["metrics"] = {"book_value_per_share": bvps, "roe": roe,
                             "equity_date": str(equity.period_end) if equity is not None else None,
                             "profit_date": str(profit.period_end) if profit is not None else None}
        return result

    sources = [equity, shares, profit]
    if equity_same_date is not None: sources.append(equity_same_date)
    if equity_prior is not None: sources.append(equity_prior)
    result["sources"] = [{"line_item": str(r.line_item), "value": float(r.value), "unit": str(r.unit),
                          "period_end": str(r.period_end), "source_document": str(r.source_document),
                          "source_page": r.source_page, "source_url": str(r.source_url),
                          "assurance_level": str(r.assurance_level)} for r in sources]
    score = 70
    if all(str(r.assurance_level) == "مدققة" for r in sources): score += 10
    elif all(str(r.assurance_level) in {"مدققة", "مراجعة محدودة"} for r in sources): score += 5
    latest_date = pd.to_datetime(equity.period_end, errors="coerce")
    if str(equity.period_end) != str(profit.period_end):
        result["warnings"].append("القيمة الدفترية مبنية على أحدث حقوق ملكية، بينما ROE مبني على آخر سنة ربحية مكتملة؛ راجع اختلاف تاريخي القياس.")
    shares_date = pd.to_datetime(shares.period_end, errors="coerce")
    if pd.notna(shares_date) and (pd.Timestamp.today().normalize() - shares_date).days > 450:
        result["warnings"].append("بيانات عدد الأسهم أقدم من 15 شهرًا؛ يلزم التحقق من أي زيادات أو تخفيضات رأس المال.")
    if pd.notna(latest_date):
        age = (pd.Timestamp.today().normalize() - latest_date).days
        score += 10 if age <= 180 else 5 if age <= 365 else 0
        if age > 450: result["warnings"].append("حقوق الملكية أقدم من 15 شهرًا؛ الثقة منخفضة حتى تحديث القوائم")
    if scope == "مجمعة" and str(equity.line_item) not in {"equity_attributable_to_owners", "total_equity_attributable", "parent_equity", "equity_attributable_to_parent"}:
        result["warnings"].append("حقوق الملكية المجمعة قد تشمل حقوق الأقلية")
        score -= 20
    result["confidence"] = max(0, min(100, score))
    result["financial_ready"] = True
    result["metrics"] = {"book_value_per_share": bvps, "roe": roe,
                         "shares_outstanding_m": shares_m, "current_price": current_price,
                         "equity_date": str(equity.period_end), "profit_date": str(profit.period_end),
                         "price_date": price_date}
    if current_price is None or current_price <= 0:
        result["missing"].append("سعر إغلاق حديث موثق من Investing.com")
        return result
    result["ready"] = True
    result["inputs"] = {"book_value_per_share": bvps, "current_price": current_price,
                        "shares_outstanding_m": shares_m, "roe": roe}
    return result


# ===== Embedded module: sources/bank_documents.py =====
"""Generic discovery/download layer for official EGX bank financial PDFs."""

HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; EGXFundamentalAnalyzer/0.6; financial-research)"}

@dataclass
class BankDocument:
    ticker: str
    bank_name: str
    label: str
    url: str
    source_page: str
    period_label: str | None
    period_end: str | None
    period_type: str
    statement_scope: str
    scope_confidence: str
    discovery_status: str = "مرشح — يلزم مراجعة المستند"

    def to_dict(self):
        return asdict(self)


def _period(text: str):
    s = (text or "").lower().replace("–", "-").replace("—", "-")
    m = re.search(r"\b(?:q|quarter)\s*([1-4])\s*[- /]?\s*(20\d{2})\b", s)
    if not m:
        m = re.search(r"\b(20\d{2})\s*[- /]?\s*(?:q|quarter)\s*([1-4])\b", s)
        if m: year, q = int(m.group(1)), int(m.group(2))
        else: year = q = None
    else: q, year = int(m.group(1)), int(m.group(2))
    if not q:
        # Date patterns such as 30-09-2026 / 2026-09-30 / 30/9/2026.
        d = re.search(r"(\d{1,2})[/-](\d{1,2})[/-](20\d{2})", s)
        iso = re.search(r"(20\d{2})[-_](\d{1,2})[-_](\d{1,2})", s)
        if d:
            day, month, year = map(int, d.groups())
        elif iso:
            year, month, day = map(int, iso.groups())
        else:
            y = re.search(r"\b(20\d{2})\b", s)
            if not y: return None, None, "غير محدد"
            year = int(y.group(1)); month = 12
        q = (month - 1) // 3 + 1
    month = q * 3
    end = date(year, month, calendar.monthrange(year, month)[1]).isoformat()
    return f"{q}Q{year}", end, "سنوي" if q == 4 else "ربع سنوي"


def _scope(text: str):
    s = (text or "").lower()
    separate = any(x in s for x in ("standalone", "stand-alone", "separate", "مستقلة", "منفردة"))
    consolidated = any(x in s for x in ("consolidated", "consolidation", "مجمعة", "المجمعة"))
    if separate and not consolidated: return "مستقلة", "واضح من اسم الرابط/الملف"
    if consolidated and not separate: return "مجمعة", "واضح من اسم الرابط/الملف"
    if separate and consolidated: return "مجمعة ومستقلة", "يحتوي النوعين أو وصف مختلط — مراجعة لازمة"
    return "غير محدد", "لم يظهر نوع القائمة في الرابط — مراجعة لازمة"


def _official_host_allowed(url: str, bank) -> bool:
    host = (urlparse(url).hostname or "").lower().removeprefix("www.")
    allowed = {(urlparse(u).hostname or "").lower().removeprefix("www.") for u in bank.investor_relations_urls}
    return any(host == domain or host.endswith("." + domain) for domain in allowed if domain)


def discover_bank_documents(ticker: str, timeout: int = 15) -> list[BankDocument]:
    bank = get_bank(ticker)
    found = {}
    errors = []
    queue = list(bank.investor_relations_urls)
    scanned = set()
    # Follow official financial-year/report landing pages one level deeper.
    # Hard limits avoid crawling an entire bank website.
    while queue and len(scanned) < 20:
        page_url = queue.pop(0)
        if page_url in scanned or not _official_host_allowed(page_url, bank):
            continue
        scanned.add(page_url)
        try:
            response = requests.get(page_url, headers=HEADERS, timeout=timeout)
            response.raise_for_status()
            if "pdf" in str(getattr(response, "headers", {}).get("Content-Type", "")).lower():
                continue
            soup = BeautifulSoup(response.text, "html.parser")
            for a in soup.select("a[href]"):
                href = urljoin(response.url or page_url, a.get("href", ""))
                if not _official_host_allowed(href, bank):
                    continue
                label = " ".join(a.get_text(" ", strip=True).split())
                item_container = a.find_parent(["li", "td", "p"])
                item_text = " ".join(item_container.get_text(" ", strip=True).split()) if item_container else ""
                heading = a.find_previous(["h1", "h2", "h3", "h4"])
                heading_text = " ".join(heading.get_text(" ", strip=True).split()) if heading else ""
                context = " ".join([label, href, item_text, heading_text])
                is_pdf = ".pdf" in href.lower() or ".pdf?" in href.lower()
                if is_pdf:
                    period_label, period_end, ptype = _period(context)
                    if not period_end:
                        # If the filename is generic, use a nearby report heading only.
                        period_label, period_end, ptype = _period(heading_text or item_text)
                    if not period_end:
                        continue
                    scope, confidence = _scope(context)
                    key = (href, period_end, scope)
                    found[key] = BankDocument(bank.ticker, bank.name_ar, label or href.rsplit("/",1)[-1], href,
                                              page_url, period_label, period_end, ptype, scope, confidence)
                elif any(k in context.lower() for k in ("financial year", "financial statements", "financial statement", "financial reports", "القوائم المالية", "التقارير المالية")):
                    # Landing pages only; never expose HTML as a downloadable statement.
                    if href not in scanned and href not in queue:
                        queue.append(href)
        except Exception as exc:
            errors.append(f"{page_url}: {type(exc).__name__}: {exc}")
    docs = sorted(found.values(), key=lambda d: (d.period_end or "", d.statement_scope), reverse=True)
    if not docs and errors:
        raise RuntimeError("تعذر اكتشاف ملفات البنك من المصادر المسجلة. " + " | ".join(errors[:2]))
    return docs


def discover_sector_documents(tickers=None, timeout: int = 15):
    selected = [str(x).upper() for x in (tickers or [b.ticker for b in BANKS])]
    results, failures = [], []
    # Four concurrent issuers keep the free Streamlit deployment responsive
    # without opening an excessive number of connections.
    with ThreadPoolExecutor(max_workers=4) as pool:
        futures = {ticker: pool.submit(discover_bank_documents, ticker, timeout) for ticker in selected}
        for ticker in selected:
            try:
                docs = futures[ticker].result()
                results.extend(d.to_dict() for d in docs)
                if not docs:
                    failures.append({"ticker": ticker, "error": "لم يتم العثور على PDF مطابق؛ راجع رابط المصدر الرسمي"})
            except Exception as exc:
                failures.append({"ticker": ticker, "error": str(exc)})
    return results, failures


def download_bank_pdf(ticker: str, url: str, timeout: int = 60) -> bytes:
    bank = get_bank(ticker)
    # Permit the bank's official domain and its subdomains only.
    if not url.startswith("https://") or not _official_host_allowed(url, bank):
        raise ValueError("رابط التنزيل لا يطابق نطاق المصدر الرسمي المسجل لهذا البنك.")
    r = requests.get(url, headers=HEADERS, timeout=timeout)
    r.raise_for_status()
    if not r.content.startswith(b"%PDF"):
        raise ValueError("الرابط لم يُرجع ملف PDF صالحًا.")
    return r.content


# ===== Embedded module: sources/cib_documents.py =====
"""Discover and download CIB official financial-statement PDFs."""

INDEX_URL = "https://www.cibeg.com/en/investor-relations/ir-library/financial-statements"
HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; EGXFundamentalAnalyzer/0.3; research)"}

@dataclass
class CIBDocument:
    label: str
    url: str
    period_label: str
    period_end: str
    scope: str
    period_type: str


def discover_cib_statements(timeout: int = 25) -> list[CIBDocument]:
    r = requests.get(INDEX_URL, headers=HEADERS, timeout=timeout)
    r.raise_for_status()
    soup = BeautifulSoup(r.text, "html.parser")
    found = {}
    for a in soup.select("a[href]"):
        href = urljoin(INDEX_URL, a.get("href", ""))
        label = " ".join(a.get_text(" ", strip=True).split())
        if not (href.lower().endswith(".pdf") or ".pdf?" in href.lower()):
            continue
        # The quarter/year is held in the nearest preceding section heading;
        # scope is explicit in the PDF link label.
        heading = a.find_previous(["h1", "h2", "h3", "h4"])
        heading_text = " ".join(heading.get_text(" ", strip=True).split()) if heading else ""
        context = f"{heading_text} {label} {href}"
        m = re.search(r"Q([1-4])\s*[- ]?\s*(20\d{2})", context, re.I)
        if not m:
            m = re.search(r"(20\d{2})\s*[-_/ ]\s*Q([1-4])", context, re.I)
            if m:
                year, q = int(m.group(1)), int(m.group(2))
            else:
                continue
        else:
            q, year = int(m.group(1)), int(m.group(2))
        low_label = label.lower()
        if "consolidated" in low_label or "مجمعة" in low_label:
            scope = "مجمعة"
        elif "standalone" in low_label or "مستقلة" in low_label:
            scope = "مستقلة"
        else:
            continue
        month = q * 3
        end = date(year, month, calendar.monthrange(year, month)[1]).isoformat()
        ptype = "سنوي" if q == 4 else "ربع سنوي"
        key = (end, scope)
        found[key] = CIBDocument(label or f"CIB {q}Q{year} {scope}", href, f"{q}Q{year}", end, scope, ptype)
    if not found:
        # Verified official CIB links as a safe bootstrap if the site's page markup changes.
        seed = [
            CIBDocument("Consolidated.pdf", "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-consolidation-3q26-english.pdf", "3Q2026", "2026-09-30", "مجمعة", "ربع سنوي"),
            CIBDocument("Standalone.pdf", "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-standalone-3q26-english.pdf", "3Q2026", "2026-09-30", "مستقلة", "ربع سنوي"),
            CIBDocument("Consolidated.pdf", "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2025/q4/cib-consolidation-condensed-financial-statements-december-2025-english.pdf", "4Q2025", "2025-12-31", "مجمعة", "سنوي"),
        ]
        return seed
    return sorted(found.values(), key=lambda x: (x.period_end, x.scope), reverse=True)


def download_pdf(url: str, timeout: int = 60) -> bytes:
    host = urlparse(url).hostname or ""
    if not host.endswith("cibeg.com"):
        raise ValueError("مسموح بتنزيل مستندات CIB الرسمية فقط.")
    r = requests.get(url, headers=HEADERS, timeout=timeout)
    r.raise_for_status()
    if not r.content.startswith(b"%PDF"):
        raise ValueError("الرابط لم يُرجع ملف PDF صالحًا.")
    return r.content


# ===== Embedded module: sources/cib_verified_seed.py =====
"""Small, source-traceable COMI starter dataset transcribed from official CIB PDFs.

These are published values, not an exhaustive extraction of the reports. Each row
retains its official document URL, reporting period, scope, unit and page locator.
Rows are intentionally marked as requiring in-app review before valuation use.
"""

Q3_CON = "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-consolidation-3q26-english.pdf"
Q3_SEP = "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-standalone-3q26-english.pdf"
FY25_CON = "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2025/q4/cib-consolidation-condensed-financial-statements-december-2025-english.pdf"
FY25_ANNUAL = "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/annual-reports/2025/cib-ar25----final.pdf"


def _row(scope, period_start, period_end, period_type, statement_name, code, label,
         value, url, doc, page, publication_date, assurance, note=""):
    return {
        "ticker": "COMI", "period_start": period_start, "period_end": period_end,
        "period_type": period_type, "statement_scope": scope,
        "statement_name": statement_name, "line_item": code, "raw_label": label,
        "value": float(value), "unit": "جنيه للسهم" if code in {"basic_eps", "diluted_eps"} else "ألف جنيه مصري", "currency": "EGP",
        "source_name": "CIB Investor Relations", "source_url": url,
        "source_document": doc, "source_page": page, "note_ref": note or None,
        "publication_date": publication_date, "assurance_level": assurance,
        "value_status": "منشور", "review_status": "مستخرج من المصدر الرسمي — يحتاج مراجعة التطبيق",
        "extraction_method": "official_pdf_transcription", "derivation_note": None,
    }


def verified_comi_seed() -> pd.DataFrame:
    rows=[]
    # 9M 2026 interim statements: point-in-time balance sheet.
    for scope, url, doc, page, assets, liabilities, equity, deposits in [
        ("مجمعة", Q3_CON, "CIB Consolidated Financial Statements Sep-2026", 5, 1826177132, 1567728748, 258407715, 1448932282),
        ("مستقلة", Q3_SEP, "CIB Separate Financial Statements Sep-2026", 3, 1825740719, 1569137215, 256603504, 1452466360),
    ]:
        for code,label,val in [
            ("total_assets","Total assets",assets),
            ("total_liabilities","Total liabilities",liabilities),
            ("total_equity_including_profit","Total equity and net profit for the period / year",equity),
            ("customer_deposits","Due to customers",deposits),
        ]:
            rows.append(_row(scope,None,"2026-09-30","ربع سنوي","مركز مالي",code,label,val,url,doc,page,"2026-11-09","مراجعة محدودة","قيمة رصيد في تاريخ 30-09-2026؛ ليست تدفقًا ربع سنويًا."))

    # Q3 2026 income statement: both 3-month and 9-month columns are preserved separately.
    q3_income = {
        "مجمعة": (Q3_CON,"CIB Consolidated Financial Statements Sep-2026",5,{
            "net_interest_income":("Net interest income",32429232,93255380),
            "net_fee_income":("Net fee and commission income",3294833,9122754),
            "profit_before_tax":("Profit before income tax",32904178,87063222),
            "net_profit":("Net profit for the period",23765630,63079356),
            "parent_net_profit":("Bank's shareholders",23763601,63077060),
            "basic_eps":("Earnings per share — Basic",6.25,16.66),
        }),
        "مستقلة": (Q3_SEP,"CIB Separate Financial Statements Sep-2026",3,{
            "net_interest_income":("Net interest income",32245201,92721363),
            "net_fee_income":("Net fee and commission income",3260726,9021895),
            "profit_before_tax":("Profit before income tax",32871643,86952237),
            "net_profit":("Net profit for the period",23738430,62973508),
            "basic_eps":("Earnings per share — Basic",6.25,16.66),
        }),
    }
    for scope,(url,doc,page,items) in q3_income.items():
        for code,(label,q3,ytd) in items.items():
            rows.append(_row(scope,"2026-07-01","2026-09-30","ربع سنوي","قائمة دخل",code,label,q3,url,doc,page,"2026-11-09","مراجعة محدودة","عمود آخر 3 شهور كما ورد في قائمة الدخل."))
            rows.append(_row(scope,"2026-01-01","2026-09-30","تراكمي 9 شهور","قائمة دخل",code,label,ytd,url,doc,page,"2026-11-09","مراجعة محدودة","عمود آخر 9 شهور تراكمي؛ لا يعامل كقيمة ربع منفرد."))

    # Audited FY2025 consolidated statements.
    for code,label,val in [
        ("total_assets","Total assets",1442494120),
        ("total_liabilities","Total liabilities",1210979902),
    ]:
        rows.append(_row("مجمعة","2025-01-01","2025-12-31","سنوي","مركز مالي",code,label,val,FY25_CON,"CIB Consolidated Financial Statements Dec-2025",6,"2026-02-09","مدققة"))
    for code,label,val in [
        ("net_interest_income","Net interest income",107699631),
        ("net_fee_income","Net fee and commission income",9219043),
        ("profit_before_tax","Profit before income tax",111582021),
        ("net_profit","Net profit for the year",82258815),
        ("parent_net_profit","Bank's shareholders",82238852),
        ("basic_eps","Earnings per share — Basic",18.25),
    ]:
        rows.append(_row("مجمعة","2025-01-01","2025-12-31","سنوي","قائمة دخل",code,label,val,FY25_CON,"CIB Consolidated Financial Statements Dec-2025",5,"2026-02-09","مدققة"))

    # Audited FY2025 separate statements, taken from the separate section of CIB's annual report.
    for code,label,val in [
        ("total_assets","Total assets",1436152831),
        ("net_profit","Net profit after tax",81809652),
    ]:
        rows.append(_row("مستقلة","2025-01-01","2025-12-31","سنوي","مركز مالي" if code=="total_assets" else "قائمة دخل",code,label,val,FY25_ANNUAL,"CIB Annual Report 2025 — Separate Financial Statements",239,"2026-02-09","مدققة","رقم الصفحة المطبوعة في التقرير السنوي: 239 تقريبًا؛ راجع موضع البند داخل الملف."))

    df=pd.DataFrame(rows)
    for c in OBS_COLUMNS:
        if c not in df.columns: df[c]=None
    return df[OBS_COLUMNS]


# ===== Embedded module: sources/cib.py =====
"""Official CIB investor-relations source registry for COMI."""
CIB_SOURCES = {
    "financial_statements_index": "https://www.cibeg.com/en/investor-relations/ir-library/financial-statements",
    "investor_toolkit": "https://www.cibeg.com/en/investor-relations/ir-library/investor-toolkit",
    "annual_report_2025": "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/annual-reports/2025/cib-ar-2025-final.pdf",
    "q3_2026_consolidated": "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-consolidation-3q26-english.pdf",
    "q3_2026_standalone": "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-standalone-3q26-english.pdf",
    "q4_2025_consolidated": "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2025/q4/cib-consolidation-condensed-financial-statements-december-2025-english.pdf",
    "q4_2025_standalone": "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2025/q4/cib-separate-condensed-financial-statements-december-2025-english.pdf",
}


# ===== Embedded module: sources/investing_prices.py =====
"""Fetch the latest available daily OHLCV candle from Investing.com.

Uses the same public website interface as the standalone EGX candle collector:
- resolve instrument id from Investing.com search/equity page
- POST HistoricalDataAjax with interval_sec=Daily
- parse the returned history table without filling missing values

This is an unofficial website interface, not a supported public API. It may change
or temporarily block automated requests.
"""

BASE = "https://www.investing.com"
SEARCH_URL = f"{BASE}/search/?q={{query}}"
HISTORY_URL = f"{BASE}/instruments/HistoricalDataAjax"
MAPPING_FILE = Path(__file__).resolve().parents[1] / "data" / "investing_mapping.csv"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Accept": "text/html,application/json, text/javascript, */*; q=0.01",
    "Accept-Language": "en-US,en;q=0.9",
    "X-Requested-With": "XMLHttpRequest",
    "Origin": BASE,
    "Referer": BASE + "/",
}

@dataclass
class DailyCandle:
    ticker: str
    date: str
    open: float
    high: float
    low: float
    close: float
    volume: float | None
    source: str = "Investing.com"
    method: str = "HistoricalDataAjax / interval_sec=Daily"
    retrieved_at: str = ""
    instrument_url: str = ""


def normalize_ticker(ticker: str) -> str:
    value = str(ticker).strip().upper()
    for suffix in (".CA", ".EGX", ".EG"):
        if value.endswith(suffix):
            value = value[:-len(suffix)]
    return {"GLAXO": "BIOC"}.get(value, value)


def _read_mapping() -> dict[str, dict[str, str]]:
    if not MAPPING_FILE.exists():
        return {}
    try:
        with MAPPING_FILE.open("r", encoding="utf-8-sig", newline="") as f:
            return {r["ticker"].upper(): r for r in csv.DictReader(f) if r.get("ticker") and r.get("curr_id")}
    except Exception:
        return {}


def _write_mapping(rows: dict[str, dict[str, str]]) -> None:
    MAPPING_FILE.parent.mkdir(parents=True, exist_ok=True)
    with MAPPING_FILE.open("w", encoding="utf-8-sig", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["ticker", "slug", "curr_id", "header", "instrument_url"])
        writer.writeheader()
        for key in sorted(rows):
            writer.writerow(rows[key])


def _extract_instrument_id(text: str) -> str | None:
    patterns = [
        r'"pair_id"\s*:\s*"?(\d+)', r'"pairId"\s*:\s*"?(\d+)',
        r'"curr_id"\s*:\s*"?(\d+)', r'"instrumentId"\s*:\s*"?(\d+)',
        r'data-instrument-id=["\'](\d+)', r'pair_id["\']?\s*[:=]\s*["\']?(\d+)',
    ]
    for pattern in patterns:
        match = re.search(pattern, text, flags=re.I)
        if match:
            return match.group(1)
    return None


def resolve_instrument(ticker: str, session: requests.Session) -> dict[str, str]:
    symbol = normalize_ticker(ticker)
    cached = _read_mapping().get(symbol)
    if cached:
        return cached

    # Search service first; accept only an exact symbol with Egyptian market context.
    candidates: list[tuple[str, str, str]] = []
    try:
        response = session.post(
            BASE + "/search/service/searchTopBar",
            data={"search_text": symbol, " Term": ""},
            headers={**HEADERS, "Referer": SEARCH_URL.format(query=quote(symbol))},
            timeout=20,
        )
        if response.ok:
            payload = response.json()
            blob = json.dumps(payload, ensure_ascii=False)
            for item in _walk_dicts(payload):
                sym = str(item.get("symbol") or item.get("ticker") or "").upper()
                name = str(item.get("name") or item.get("title") or "")
                country = str(item.get("country") or item.get("exchange") or item.get("market") or "")
                iid = item.get("pairId") or item.get("pair_id") or item.get("id")
                url = item.get("url") or item.get("link") or ""
                if sym == symbol and iid and ("egypt" in (country + name + url).lower() or "cairo" in (country + name + url).lower() or "egx" in (country + name + url).lower()):
                    candidates.append((str(iid), str(url), name or f"{symbol} Historical Data"))
            if not candidates:
                _ = blob
    except (requests.RequestException, ValueError, TypeError):
        pass

    # Search result page fallback, then inspect the matching equity page.
    if not candidates:
        search_url = SEARCH_URL.format(query=quote(symbol))
        r = session.get(search_url, headers=HEADERS, timeout=25)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")
        links = []
        for a in soup.select('a[href*="/equities/"]'):
            href = a.get("href", "")
            label = " ".join(a.get_text(" ", strip=True).split())
            if href and (symbol in label.upper() or symbol.lower() in href.lower()):
                links.append((urljoin(BASE, href.split("?")[0]), label))
        # A symbol-specific slug can sometimes be embedded in page JSON even when
        # the visible result label omits the ticker; only inspect equity links.
        for url, label in links[:8]:
            page = session.get(url, headers={**HEADERS, "Referer": search_url}, timeout=25)
            if not page.ok:
                continue
            iid = _extract_instrument_id(page.text)
            context = (url + " " + label + " " + page.text[:120000]).lower()
            if iid and ("egypt" in context or "cairo" in context or "egx" in context):
                candidates.append((iid, url, label or f"{symbol} Historical Data"))
                break

    if not candidates:
        raise RuntimeError(f"تعذر تحديد أداة {symbol} على Investing.com بشكل موثوق؛ لم يتم تخمين رقم الأداة.")

    iid, url, title = candidates[0]
    record = {"ticker": symbol, "slug": url.rstrip("/").split("/")[-1], "curr_id": iid,
              "header": title or f"{symbol} Historical Data", "instrument_url": url}
    mappings = _read_mapping()
    mappings[symbol] = record
    _write_mapping(mappings)
    return record


def _walk_dicts(obj: Any):
    if isinstance(obj, dict):
        yield obj
        for value in obj.values():
            yield from _walk_dicts(value)
    elif isinstance(obj, list):
        for value in obj:
            yield from _walk_dicts(value)


def _parse_date(value: str) -> date | None:
    value = html_lib.unescape(str(value)).strip()
    value = re.sub(r"\s+", " ", value)
    for fmt in ("%b %d, %Y", "%B %d, %Y", "%d/%m/%Y", "%m/%d/%Y", "%Y-%m-%d", "%d-%m-%Y"):
        try:
            return datetime.strptime(value, fmt).date()
        except ValueError:
            continue
    match = re.search(r"(\d{4}-\d{2}-\d{2})", value)
    if match:
        return date.fromisoformat(match.group(1))
    return None


def _number(cell) -> float | None:
    raw = cell.get("data-real-value")
    if raw is None:
        raw = cell.get_text(" ", strip=True)
    raw = str(raw).strip().replace(",", "").replace("%", "").replace("−", "-")
    if raw in {"", "-", "N/A", "n/a"}:
        return None
    match = re.search(r"-?\d+(?:\.\d+)?", raw)
    return float(match.group(0)) if match else None


def _parse_history_html(raw_html: str, ticker: str, instrument_url: str) -> list[DailyCandle]:
    soup = BeautifulSoup(raw_html, "html.parser")
    table = soup.select_one("#curr_table") or soup.select_one("table")
    if table is None:
        return []
    headers = [" ".join(th.get_text(" ", strip=True).lower().split()) for th in table.select("thead th")]
    rows: list[DailyCandle] = []
    for tr in table.select("tbody tr"):
        cells = tr.find_all("td")
        if len(cells) < 6:
            continue
        values = [_number(c) for c in cells]
        raw_date = cells[0].get("data-real-value") or cells[0].get_text(" ", strip=True)
        candle_date = _parse_date(raw_date)
        if candle_date is None:
            # Investing often renders the visible date while real-value is a timestamp.
            candle_date = _parse_date(cells[0].get_text(" ", strip=True))
        if candle_date is None:
            continue
        # Standard Investing history order: Date, Price, Open, High, Low, Vol, Change %.
        # Header-driven mapping is preferred; positional mapping is fallback.
        index = {h: i for i, h in enumerate(headers)}
        def pick(key: str, fallback: int):
            idx = next((i for h, i in index.items() if key in h), fallback)
            return values[idx] if idx < len(values) else None
        close = pick("price", 1)
        opn = pick("open", 2)
        high = pick("high", 3)
        low = pick("low", 4)
        volume = pick("vol", 5)
        if None in (close, opn, high, low):
            continue
        if min(opn, high, low, close) <= 0 or high < max(opn, low, close) or low > min(opn, high, close):
            continue
        rows.append(DailyCandle(ticker, candle_date.isoformat(), opn, high, low, close, volume,
                                retrieved_at=datetime.now().astimezone().isoformat(timespec="seconds"),
                                instrument_url=instrument_url))
    return sorted(rows, key=lambda x: x.date)


def fetch_daily_history(ticker: str, days_back: int = 45, timeout: int = 30) -> list[DailyCandle]:
    symbol = normalize_ticker(ticker)
    with requests.Session() as session:
        session.headers.update(HEADERS)
        instrument = resolve_instrument(symbol, session)
        end = datetime.now(ZoneInfo("Africa/Cairo")).date()
        start = end - timedelta(days=days_back)
        payload = {
            "curr_id": instrument["curr_id"],
            "smlID": str(int(time.time() * 1000)),
            "header": instrument.get("header") or f"{symbol} Historical Data",
            "st_date": start.strftime("%m/%d/%Y"),
            "end_date": end.strftime("%m/%d/%Y"),
            "interval_sec": "Daily",
            "sort_col": "date",
            "sort_ord": "DESC",
            "action": "historical_data",
        }
        response = session.post(HISTORY_URL, data=payload,
                                headers={**HEADERS, "Referer": instrument["instrument_url"]}, timeout=timeout)
        response.raise_for_status()
        try:
            body = response.json()
            raw_html = body.get("html") or body.get("data", {}).get("html") or ""
            if not raw_html and isinstance(body.get("historyRows"), str):
                raw_html = body["historyRows"]
        except ValueError:
            raw_html = response.text
        candles = _parse_history_html(raw_html, symbol, instrument["instrument_url"])
        if not candles:
            raise RuntimeError("Investing.com رجّع استجابة بدون شموع يومية قابلة للتحقق.")
        return candles


def latest_completed_daily_candle(ticker: str) -> DailyCandle:
    candles = fetch_daily_history(ticker)
    # EGX regular session closes at 14:30 Cairo time. Avoid treating today's
    # still-forming candle as a completed close before 14:45 local time.
    now_egypt = datetime.now(ZoneInfo("Africa/Cairo"))
    eligible = []
    for candle in candles:
        d = date.fromisoformat(candle.date)
        if d == now_egypt.date() and now_egypt.hour * 60 + now_egypt.minute < 14 * 60 + 45:
            continue
        if d <= now_egypt.date():
            eligible.append(candle)
    if not eligible:
        raise RuntimeError("لا توجد شمعة يومية مكتملة متاحة حتى الآن.")
    return max(eligible, key=lambda x: x.date)


# ===== Streamlit interface =====
st.set_page_config(page_title="EGX Fundamental Analyzer", page_icon="📊", layout="wide")
st.title("📊 EGX Fundamental Analyzer")
st.caption("محلل مالي مستقل لأسهم البورصة المصرية — إصدار موحد في ملف Python واحد")
_tabs = st.tabs(["الرئيسية", "قطاع البنوك وجمع القوائم", "القيمة العادلة والتوقعات", "البيانات المالية"])

with _tabs[0]:
    # -*- coding: utf-8 -*-
    """EGX Fundamental Analyzer v0.8.1 - single-file Streamlit application."""
    APP_NAME = "EGX Fundamental Analyzer"
    APP_VERSION = "0.8.1-single"
    BASE_CURRENCY = "EGP"
    STARTER_SECTOR = "BANKS"
    STARTER_TICKER = "COMI"
    DATA_DIR = ROOT / "data"
    RAW = DATA_DIR / "raw"
    PROCESSED = DATA_DIR / "processed"
    DB_DIR = DATA_DIR / "database"
    for _p in (RAW, PROCESSED, DB_DIR): _p.mkdir(parents=True, exist_ok=True)


    # ===== Embedded module: sources/banks_registry.py =====
    """EGX bank-sector issuer registry. Listing coverage is deliberately auditable."""

    @dataclass(frozen=True)
    class BankProfile:
        ticker: str
        name_ar: str
        name_en: str
        investor_relations_urls: tuple[str, ...]
        status_note: str = "مصدر رسمي محدد — يحتاج اختبار اتصال حي"
        aliases: tuple[str, ...] = ()

    # 14 distinct issuers in the union of current EGX sector lists. FAITA is a
    # second USD-denominated listing class of Faisal Islamic Bank, not a 14th bank.
    # NBKE is included as a monitored EGX bank listing where sector vendor lists differ.
    BANKS = (
        BankProfile("COMI", "البنك التجاري الدولي", "Commercial International Bank (CIB)",
                    ("https://www.cibeg.com/en/investor-relations/ir-library/financial-statements",)),
        BankProfile("QNBE", "بنك قطر الوطني الأهلي", "Qatar National Bank Alahli",
                    ("https://www.qnbalahli.com/sites/qnb/qnbegypt/page/en/eninvestorrelations.html", "https://www.qnbalahli.com/"),
                    "رابط علاقات المستثمرين يحتاج تأكيدًا آليًا", ("QNBA",)),
        BankProfile("HDBK", "بنك التعمير والإسكان", "Housing and Development Bank",
                    ("https://www.hdb-egy.com/IR/en/results-center/",)),
        BankProfile("BQDC", "بنك القاهرة", "Banque du Caire",
                    ("https://www.bdc.com.eg/bdcwebsite/root-nav/investor-relations/financial-results.html", "https://www.bdc.com.eg/"),
                    "الموقع الرسمي معروف؛ مسار مكتبة القوائم يحتاج تأكيدًا آليًا"),
        BankProfile("ADIB", "مصرف أبوظبي الإسلامي - مصر", "Abu Dhabi Islamic Bank Egypt",
                    ("https://www.adib.eg/investor-relations/financial-results",)),
        BankProfile("CANA", "بنك قناة السويس", "Suez Canal Bank",
                    ("https://scbank.com.eg/Financial_Menu.aspx",)),
        BankProfile("FAIT", "بنك فيصل الإسلامي المصري", "Faisal Islamic Bank of Egypt",
                    ("https://www.faisalbank.com.eg/en/Retail/reports",),
                    "FAITA فئة تداول بالدولار لنفس البنك وليست شركة مستقلة", ("FAITA",)),
        BankProfile("CIEB", "كريدي أجريكول مصر", "Credit Agricole Egypt",
                    ("https://www.ca-egypt.com/en/investor-relation/financial-information/financial-statements/",), "صفحة القوائم الرسمية منفصلة ومجمعة"),
        BankProfile("EXPA", "البنك المصري لتنمية الصادرات", "Export Development Bank of Egypt / EBank",
                    ("https://ebank.com.eg/financial-statements-and-auditors-report/", "https://ebank.com.eg/financial-year-2026/", "https://ebank.com.eg/financial-year-2025/"), "صفحة القوائم وتقارير المراجعين الرسمية"),
        BankProfile("UBEE", "المصرف المتحد", "The United Bank",
                    ("https://www.theubank.com.eg/",), "يلزم تحديد صفحة علاقات المستثمرين داخل الموقع الرسمي"),
        BankProfile("SAUD", "بنك البركة مصر", "Al Baraka Bank Egypt",
                    ("https://www.albaraka.com.eg/about/consolidated-quarterly-financial-statements/",)),
        BankProfile("EGBE", "البنك المصري الخليجي", "Egyptian Gulf Bank",
                    ("https://www.eg-bank.com/",), "يلزم تحديد صفحة التقارير المالية داخل الموقع الرسمي"),
        BankProfile("SAIB", "بنك الشركة المصرفية العربية الدولية", "SAIB Bank",
                    ("https://www.saib.com.eg/en/investors-relations/reports/",)),
        BankProfile("NBKE", "بنك الكويت الوطني - مصر", "National Bank of Kuwait Egypt",
                    ("https://www.nbk.com/egypt/About/financial-reports.html",),
                    "مراقب ضمن بنوك EGX؛ تحقق من التصنيف القطاعي الحالي"),
    )

    BANK_BY_TICKER = {b.ticker: b for b in BANKS}
    for _bank in BANKS:
        for _alias in _bank.aliases:
            BANK_BY_TICKER[_alias] = _bank
    BANK_BY_TICKER["FAITA"] = next(b for b in BANKS if b.ticker == "FAIT")

    def get_bank(ticker: str) -> BankProfile:
        key = str(ticker).upper().replace(".CA", "")
        if key not in BANK_BY_TICKER:
            raise KeyError(f"رمز بنك غير موجود في سجل القطاع: {ticker}")
        return BANK_BY_TICKER[key]

    def bank_options():
        return [f"{b.ticker} — {b.name_ar}" for b in BANKS]


    # ===== Embedded module: engines/financial_data_contract.py =====
    """Canonical source-traceable contract for financial statement observations."""
    REQUIRED_COLUMNS = [
        "ticker", "period_start", "period_end", "period_type", "statement_scope",
        "statement_name", "line_item", "value", "unit", "currency", "source_name",
        "source_url", "source_document", "source_page", "note_ref", "publication_date",
        "assurance_level", "value_status", "review_status", "extraction_method", "derivation_note"
    ]

    # period_type: سنوي | ربع سنوي
    # statement_scope: مجمعة | مستقلة
    # statement_name: قائمة المركز المالي | قائمة الدخل | الدخل الشامل | التدفقات النقدية | التغيرات في حقوق الملكية | الإيضاحات
    # assurance_level: مدققة | مراجعة محدودة | غير مدققة | غير محدد
    # value_status: منشور | مشتق | تقديري
    # review_status: غير مراجع | مراجع يدويًا | مشتق — يحتاج مراجعة | معتمد بعد الفحوص
    # source_page: page number for published values; derived values cite both source pages in derivation_note


    # ===== Embedded module: engines/bank_valuation.py =====
    """Bank equity valuation using a multi-stage residual-income model.

    Forecasts are scenario assumptions, not guarantees. Only reviewed, traceable
    financial inputs should be passed to this engine.
    """


    @dataclass
    class ValuationInputs:
        book_value_per_share: float
        current_price: float
        shares_outstanding_m: float
        roe: float
        cost_of_equity: float
        near_term_growth: float
        terminal_growth: float
        payout_ratio: float
        roe_fade: float = 0.25


    def _validate(x: ValuationInputs):
        if x.book_value_per_share <= 0 or x.current_price <= 0:
            raise ValueError("القيمة الدفترية وسعر السوق لازم يكونوا أكبر من صفر")
        if x.shares_outstanding_m <= 0:
            raise ValueError("عدد الأسهم لازم يكون أكبر من صفر")
        if not (0 <= x.payout_ratio < 1):
            raise ValueError("نسبة التوزيع لازم تكون من 0 إلى أقل من 100%")
        if not (0 <= x.terminal_growth < x.cost_of_equity):
            raise ValueError("النمو النهائي لازم يكون أقل من تكلفة حقوق الملكية")
        if not (0 < x.cost_of_equity < 1):
            raise ValueError("تكلفة حقوق الملكية لازم تكون بين 0% و100%")
        if not (0 < x.roe < 1.5):
            raise ValueError("العائد على حقوق الملكية خارج النطاق المقبول")
        if not (0 <= x.near_term_growth < 1):
            raise ValueError("النمو السنوي المفترض لازم يكون من 0% إلى أقل من 100%")
        if not (0 <= x.roe_fade <= 1):
            raise ValueError("معدل تراجع العائد لازم يكون من 0% إلى 100%")


    def residual_income_fair_value(book_value: float, roe: float,
                                   cost_of_equity: float, terminal_growth: float) -> float:
        """Steady-state residual-income value per share."""
        if book_value <= 0 or not (0 < cost_of_equity < 1) or not (0 <= terminal_growth < cost_of_equity):
            raise ValueError("مدخلات نموذج الدخل المتبقي غير صالحة")
        return book_value + ((roe - cost_of_equity) * book_value) / (cost_of_equity - terminal_growth)


    def _project(x: ValuationInputs, years: int = 3) -> Dict:
        """Value today as BV0 + PV(explicit residual income) + PV(terminal RI)."""
        _validate(x)
        if years not in (1, 2, 3):
            raise ValueError("الفترة المتاحة سنة أو سنتين أو 3 سنوات")

        bv0 = x.book_value_per_share
        bv = bv0
        roe = x.roe
        pv_ri = 0.0
        path: List[dict] = []
        for year in range(1, years + 1):
            beginning_bv = bv
            net_income_per_share = roe * beginning_bv
            residual_income = net_income_per_share - x.cost_of_equity * beginning_bv
            pv_ri += residual_income / ((1 + x.cost_of_equity) ** year)
            retained_growth = max(0.0, roe * (1 - x.payout_ratio))
            book_growth = min(x.near_term_growth, retained_growth) if x.near_term_growth > 0 else retained_growth
            bv = beginning_bv * (1 + book_growth)
            next_roe = roe + (x.cost_of_equity - roe) * x.roe_fade
            path.append({
                "year": year,
                "beginning_book_value_per_share": beginning_bv,
                "book_value_per_share": bv,
                "forecast_roe": roe,
                "next_roe": next_roe,
                "net_income_per_share": net_income_per_share,
                "residual_income_per_share": residual_income,
                "book_growth_pct": (bv / beginning_bv - 1) * 100,
                "steady_state_fair_value": residual_income_fair_value(bv, next_roe, x.cost_of_equity, x.terminal_growth),
            })
            roe = next_roe

        terminal_ri = (path[-1]["next_roe"] - x.cost_of_equity) * bv
        terminal_value = terminal_ri / (x.cost_of_equity - x.terminal_growth)
        pv_terminal = terminal_value / ((1 + x.cost_of_equity) ** years)
        current_fv = max(0.0, bv0 + pv_ri + pv_terminal)
        for row in path:
            row["price_return_pct"] = (row["steady_state_fair_value"] / x.current_price - 1) * 100

        return {
            "current_fair_value": current_fv,
            "current_upside_pct": (current_fv / x.current_price - 1) * 100,
            "present_value_explicit_residual_income": pv_ri,
            "present_value_terminal_residual_income": pv_terminal,
            "forecasts": path,
        }


    def forecast_scenario(x: ValuationInputs, years: int = 3) -> Dict:
        return _project(x, years)


    def run_three_scenarios(base: ValuationInputs) -> Dict[str, Dict]:
        _validate(base)
        scenarios = {
            "متحفظ": ValuationInputs(**{**base.__dict__, "roe": max(0.001, base.roe * 0.85),
                "near_term_growth": base.near_term_growth * 0.60,
                "cost_of_equity": min(0.95, base.cost_of_equity + 0.03),
                "terminal_growth": max(0.0, base.terminal_growth * 0.70)}),
            "أساسي": base,
            "متفائل": ValuationInputs(**{**base.__dict__, "roe": min(1.49, base.roe * 1.10),
                "near_term_growth": min(0.99, base.near_term_growth * 1.25),
                "cost_of_equity": max(0.01, base.cost_of_equity - 0.01),
                "terminal_growth": min(base.terminal_growth + 0.005, max(0.0, base.cost_of_equity - 0.02))}),
        }
        out = {}
        for name, params in scenarios.items():
            if params.terminal_growth >= params.cost_of_equity:
                params.terminal_growth = max(0.0, params.cost_of_equity - 0.01)
            out[name] = forecast_scenario(params, 3)
        return out


    # ===== Embedded module: engines/financial_repository.py =====
    """Source-traceable financial statement extraction, validation and SQLite storage."""

    DB_PATH = ROOT / "data" / "database" / "fundamentals.sqlite"
    OBS_COLUMNS = ["ticker","period_start","period_end","period_type","statement_scope","statement_name","line_item","raw_label","value","unit","currency","source_name","source_url","source_document","source_page","note_ref","publication_date","assurance_level","value_status","review_status","extraction_method","derivation_note"]


    def init_db(path: Path = DB_PATH):
        path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(path) as con:
            con.execute("""CREATE TABLE IF NOT EXISTS observations (
              id INTEGER PRIMARY KEY, ticker TEXT, period_start TEXT, period_end TEXT, period_type TEXT,
              statement_scope TEXT, statement_name TEXT, line_item TEXT, raw_label TEXT, value REAL,
              unit TEXT, currency TEXT, source_name TEXT, source_url TEXT, source_document TEXT,
              source_page INTEGER, note_ref TEXT, publication_date TEXT, assurance_level TEXT,
              value_status TEXT, review_status TEXT, extraction_method TEXT, derivation_note TEXT,
              created_at TEXT DEFAULT CURRENT_TIMESTAMP,
              UNIQUE(ticker,period_end,period_type,statement_scope,statement_name,line_item,source_document,source_page)
            )""")


    def _clean_number(value):
        if value is None: return None
        s = str(value).strip().replace(",", "").replace("−", "-").replace("٪", "%")
        if s in {"", "-", "—", "–", "N/A", "n/a"}: return None
        s = s.replace("(", "-").replace(")", "")
        s = re.sub(r"[^0-9.\-]", "", s)
        try: return float(s) if s not in {"", "-", "."} else None
        except ValueError: return None


    def _looks_like_header(cells: list[str]) -> bool:
        text = " ".join(cells).lower()
        keywords = ("202", "quarter", "year", "period", "ended", "months", "السنة", "الفترة", "المنتهية", "الشهور", "الربع")
        has_keyword = any(k in text for k in keywords)
        numeric_cells = sum(_clean_number(x) is not None for x in cells)
        return has_keyword and numeric_cells <= max(1, len(cells) // 3)


    def extract_pdf_candidates(pdf_bytes: bytes, filename: str, metadata: dict) -> pd.DataFrame:
        """Extract every numeric table cell as a traceable candidate, without auto-approving it.

        Multi-column rows are expanded into one candidate per numeric column. This avoids
        silently choosing between current quarter, YTD and comparative periods.
        """
        try: import pdfplumber
        except ImportError as e: raise RuntimeError("ثبت مكتبة pdfplumber من requirements.txt") from e
        rows=[]
        with pdfplumber.open(io.BytesIO(pdf_bytes)) as pdf:
            for page_no, page in enumerate(pdf.pages, start=1):
                tables = page.extract_tables() or []
                for table_no, table in enumerate(tables, start=1):
                    normalized = [[" ".join(str(c or "").split()) for c in (r or [])] for r in table]
                    header_row = normalized[0] if normalized and _looks_like_header(normalized[0]) else []
                    data_rows = normalized[1:] if header_row else normalized
                    for row_no, cells in enumerate(data_rows, start=2 if header_row else 1):
                        if not cells or not any(cells): continue
                        label = cells[0]
                        if not label or len(label) > 180: continue
                        numeric = [(i, _clean_number(c)) for i,c in enumerate(cells[1:], start=1)]
                        numeric = [(i,v) for i,v in numeric if v is not None]
                        if not numeric: continue
                        for candidate_no, (col_idx, value) in enumerate(numeric, start=1):
                            header = header_row[col_idx] if col_idx < len(header_row) else ""
                            rows.append({**metadata,"source_document":filename,"source_page":page_no,"raw_label":label,
                                         "table_no":table_no,"row_no":row_no,"column_index":col_idx,
                                         "column_header":header,"candidate_no":candidate_no,
                                         "candidate_value":value,"value":value if len(numeric)==1 else None,
                                         "candidate_count":len(numeric),
                                         "table_headers":" | ".join(header_row),
                                         "candidate_values":" | ".join(f"col{i}={v}" for i,v in numeric),
                                         "raw_cells":" | ".join(cells),
                                         "extraction_method":"pdfplumber_table_cell","review_status":"غير مراجع"})
                if not tables:
                    text = page.extract_text() or ""
                    for row_no, line in enumerate(text.splitlines(), start=1):
                        nums = re.findall(r"\(?-?[\d,]+(?:\.\d+)?\)?", line)
                        if not nums: continue
                        label = re.sub(r"\(?-?[\d,]+(?:\.\d+)?\)?", " ", line).strip(" :|\t")
                        if not label or len(label)>180: continue
                        vals=[_clean_number(x) for x in nums]
                        vals=[v for v in vals if v is not None]
                        for candidate_no, value in enumerate(vals, start=1):
                            rows.append({**metadata,"source_document":filename,"source_page":page_no,"raw_label":label,
                                         "row_no":row_no,"column_index":candidate_no,"column_header":"",
                                         "candidate_no":candidate_no,"candidate_value":value,
                                         "value":value if len(vals)==1 else None,"candidate_count":len(vals),
                                         "candidate_values":" | ".join(map(str,vals)),"extraction_method":"pdf_text_line_cell",
                                         "review_status":"غير مراجع"})
        return pd.DataFrame(rows)


    def normalize_uploaded_table(df: pd.DataFrame, metadata: dict) -> pd.DataFrame:
        out=df.copy()
        aliases={"period":"period_end","date":"period_end","scope":"statement_scope","item":"line_item","amount":"value","page":"source_page"}
        out=out.rename(columns={c:aliases.get(str(c).strip().lower(),c) for c in out.columns})
        for c,v in metadata.items():
            if c not in out.columns: out[c]=v
        for c in OBS_COLUMNS:
            if c not in out.columns: out[c]=None
        out["value"]=pd.to_numeric(out["value"],errors="coerce")
        return out[OBS_COLUMNS]


    def validate_observations(df: pd.DataFrame) -> pd.DataFrame:
        issues=[]
        for idx,row in df.iterrows():
            if not row.get("ticker"): issues.append((idx,"رمز السهم مفقود"))
            if not row.get("period_end"): issues.append((idx,"تاريخ نهاية الفترة مفقود"))
            if pd.isna(row.get("line_item")) or not str(row.get("line_item", "")).strip(): issues.append((idx,"بند القوائم غير محدد"))
            if pd.isna(row.get("value")): issues.append((idx,"القيمة غير رقمية أو مفقودة"))
            if pd.isna(row.get("statement_name")) or not str(row.get("statement_name", "")).strip(): issues.append((idx,"نوع القائمة (دخل/مركز مالي/تدفقات) غير محدد"))
            if pd.isna(row.get("unit")) or not str(row.get("unit", "")).strip(): issues.append((idx,"وحدة القياس غير محددة"))
            if pd.isna(row.get("currency")) or not str(row.get("currency", "")).strip(): issues.append((idx,"العملة غير محددة"))
            if pd.isna(row.get("source_url")) or not str(row.get("source_url", "")).strip(): issues.append((idx,"رابط المصدر مفقود"))
            if row.get("value_status") != "مشتق" and pd.isna(row.get("source_page")): issues.append((idx,"رقم الصفحة مفقود"))
            if row.get("value_status") == "مشتق" and (pd.isna(row.get("derivation_note")) or not str(row.get("derivation_note", "")).strip()): issues.append((idx,"طريقة اشتقاق القيمة ومراجعها مفقودة"))
        report=pd.DataFrame(issues,columns=["row_index","issue"])
        return report


    def save_observations(df: pd.DataFrame, path: Path = DB_PATH) -> tuple[int,int]:
        init_db(path)
        clean=df.copy()
        for c in OBS_COLUMNS:
            if c not in clean: clean[c]=None
        clean=clean[OBS_COLUMNS]
        with sqlite3.connect(path) as con:
            before=con.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
            clean.to_sql("_incoming",con,if_exists="replace",index=False)
            con.execute("""INSERT OR IGNORE INTO observations (
              ticker,period_start,period_end,period_type,statement_scope,statement_name,line_item,raw_label,value,unit,currency,source_name,source_url,source_document,source_page,note_ref,publication_date,assurance_level,value_status,review_status,extraction_method,derivation_note)
              SELECT ticker,period_start,period_end,period_type,statement_scope,statement_name,line_item,raw_label,value,unit,currency,source_name,source_url,source_document,source_page,note_ref,publication_date,assurance_level,value_status,review_status,extraction_method,derivation_note FROM _incoming""")
            con.execute("DROP TABLE _incoming")
            after=con.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
        return after-before, after


    def load_observations(path: Path = DB_PATH) -> pd.DataFrame:
        if not path.exists(): return pd.DataFrame(columns=OBS_COLUMNS)
        with sqlite3.connect(path) as con: return pd.read_sql_query("SELECT * FROM observations",con)


    def derive_quarter_from_ytd(df: pd.DataFrame, ticker: str, scope: str, line_item: str, year: int, quarter: int, statement_name: str | None = None) -> dict:
        """Derive Q2/Q3/Q4 flow value from current and previous YTD; never for balance sheet."""
        if quarter not in (2,3,4): raise ValueError("الاشتقاق متاح للربع الثاني أو الثالث أو الرابع فقط")
        item_norm = line_item.lower()
        balance_terms = ("asset", "liabilit", "equity", "deposit", "loan", "cash balance", "أصول", "الاصول", "الأصول", "خصوم", "التزامات", "حقوق الملكية", "ودائع", "قروض", "أرصدة نقدية")
        if any(k in item_norm for k in balance_terms):
            raise ValueError("لا يجوز اشتقاق بنود المركز المالي بالطرح؛ هي أرصدة في تاريخ محدد.")
        end_month=quarter*3
        current_end=f"{year}-{end_month:02d}-" + ("31" if end_month in (3,12) else "30")
        prev_end=f"{year}-{(quarter-1)*3:02d}-" + ("31" if (quarter-1)*3==3 else "30")
        sub=df[(df.ticker==ticker)&(df.statement_scope==scope)&(df.line_item==line_item)]
        if statement_name and "statement_name" in sub.columns:
            sub=sub[sub.statement_name==statement_name]
        cur=sub[sub.period_end.astype(str)==current_end]
        prev=sub[sub.period_end.astype(str)==prev_end]
        if cur.empty or prev.empty: raise ValueError("لا توجد قيم YTD للفترتين المطلوبتين بنفس نوع القائمة والبند.")
        cur_row, prev_row = cur.iloc[-1], prev.iloc[-1]
        for col in ("unit", "currency"):
            if col in cur_row.index and col in prev_row.index and pd.notna(cur_row.get(col)) and pd.notna(prev_row.get(col)) and cur_row.get(col) != prev_row.get(col):
                raise ValueError(f"وحدة القياس أو العملة مختلفة بين الفترتين ({col})؛ لا يجوز الطرح قبل توحيدها.")
        a=float(cur_row.value); b=float(prev_row.value)
        current_label = "السنة المالية" if quarter == 4 else "YTD"
        derivation = (f"{current_label} {current_end} ({a}) - YTD {prev_end} ({b}) = {a-b}. "
                      f"المصدر الحالي: {cur_row.get('source_document')} ص{cur_row.get('source_page')}؛ "
                      f"المصدر السابق: {prev_row.get('source_document')} ص{prev_row.get('source_page')}.")
        urls = " | ".join(str(x) for x in [cur_row.get("source_url"), prev_row.get("source_url")] if pd.notna(x))
        quarter_start=(date_cls.fromisoformat(prev_end)+timedelta(days=1)).isoformat()
        return {"value":a-b,"period_start":quarter_start,"period_end":current_end,"period_type":"ربع سنوي","value_status":"مشتق","review_status":"مشتق — يحتاج مراجعة","source_url":urls,"source_name":"اشتقاق من قوائم CIB منشورة","source_page":None,"source_document":f"{cur_row.get('source_document')} + {prev_row.get('source_document')}","derivation_note":derivation}


    def quality_checks(df: pd.DataFrame) -> pd.DataFrame:
        """Dataset-level checks; findings are warnings until canonical mapping is approved."""
        checks=[]
        if df.empty:
            return pd.DataFrame([["وجود سجلات مالية","لم يبدأ","لا توجد سجلات محفوظة"]],columns=["الاختبار","النتيجة","التفاصيل"])
        checks.append(["اكتمال السجلات", "مقبول" if df.ticker.notna().all() and df.period_end.notna().all() and df.value.notna().all() else "تحذير",
                       f"{int(df.value.notna().sum())}/{len(df)} قيمة رقمية؛ {int(df.source_url.notna().sum())}/{len(df)} رابط مصدر"])
        required=["statement_scope","statement_name","line_item","unit","currency","source_url"]
        missing=sum(int(df[c].isna().sum()) for c in required if c in df.columns)
        checks.append(["حقول التعريف والمصدر", "مقبول" if missing==0 else "تحذير", f"عدد الخانات الناقصة عبر الحقول الأساسية: {missing}"])
        key_cols=[c for c in ["ticker","period_end","period_type","statement_scope","statement_name","line_item"] if c in df.columns]
        dup=int(df.duplicated(key_cols,keep=False).sum()) if key_cols else 0
        checks.append(["تكرار نفس البند داخل نفس الفترة والنطاق", "مقبول" if dup==0 else "تحذير", f"{dup} صف متأثر؛ قد يكون تكرارًا أو مصدرين متعارضين ويحتاج مراجعة"])
        if "publication_date" in df.columns:
            pub=pd.to_datetime(df.publication_date,errors="coerce")
            end=pd.to_datetime(df.period_end,errors="coerce")
            future=int(((pub.notna())&(end.notna())&(pub<end)).sum())
            checks.append(["تاريخ النشر مقابل نهاية الفترة", "مقبول" if future==0 else "تحذير", f"{future} حالة تاريخ نشر أسبق من نهاية الفترة"])
        if {"unit","currency","period_end","statement_scope","statement_name"}.issubset(df.columns):
            unit_groups=df.groupby(["period_end","statement_scope","statement_name"],dropna=False)[["unit","currency"]].nunique(dropna=True)
            inconsistent=int(((unit_groups.unit>1)|(unit_groups.currency>1)).sum())
            checks.append(["اتساق وحدة القياس والعملة", "مقبول" if inconsistent==0 else "تحذير", f"{inconsistent} مجموعة بها أكثر من وحدة أو عملة"])
        # Balance-sheet equation check only when comparable canonical totals exist.
        balance_findings=[]
        approved=df[df.get("review_status",pd.Series(index=df.index,dtype=str)).isin(["مراجع يدويًا","معتمد بعد الفحوص"])].copy()
        if not approved.empty:
            for keys, grp in approved.groupby(["ticker","period_end","statement_scope","unit","currency"], dropna=False):
                vals={str(r.line_item):float(r.value) for _,r in grp.iterrows() if pd.notna(r.value)}
                assets=vals.get("total_assets"); liabilities=vals.get("total_liabilities")
                equity=vals.get("total_equity")
                if equity is None and keys[2] == "مجمعة" and "equity_attributable_to_owners" in vals and "non_controlling_interests" in vals:
                    equity=vals["equity_attributable_to_owners"]+vals["non_controlling_interests"]
                if assets is not None and liabilities is not None and equity is not None and assets:
                    diff=assets-liabilities-equity
                    pct=abs(diff)/abs(assets)*100
                    if pct > 1.0:
                        balance_findings.append(f"{keys[0]} {keys[1]} ({keys[2]}): فرق {diff:,.2f} ({pct:.2f}% من الأصول)")
            checks.append(["معادلة المركز المالي", "مقبول" if not balance_findings else "تحذير",
                           "لم تظهر فروق تتجاوز 1% في المجموعات القابلة للمقارنة" if not balance_findings else "؛ ".join(balance_findings[:5])])
        derived=int((df.get("value_status",pd.Series(index=df.index,dtype=str))=="مشتق").sum())
        checks.append(["تمييز القيم المشتقة", "مقبول" if derived==0 or df.loc[df.value_status=="مشتق","derivation_note"].notna().all() else "تحذير", f"{derived} قيمة مشتقة؛ لا تُخلط بالقيم المنشورة"])
        return pd.DataFrame(checks,columns=["الاختبار","النتيجة","التفاصيل"])


    # ===== Embedded module: engines/bank_line_items.py =====
    """Conservative bank statement label suggestions; never treats suggestions as approved mappings."""

    BANK_LINE_ITEMS = {
        "total_assets": ("إجمالي الأصول", [r"total assets", r"إجمالي الأصول", r"اجمالي الاصول"]),
        "total_liabilities": ("إجمالي الالتزامات", [r"total liabilities", r"إجمالي الالتزامات", r"اجمالي الالتزامات"]),
        "equity_attributable_to_owners": ("حقوق الملكية العائدة لمساهمي البنك", [r"equity attributable to (?:the )?owners", r"equity attributable to owners of the parent", r"حقوق الملكية العائدة.*المساهمين", r"حقوق مساهمي البنك"]),
        "non_controlling_interests": ("حقوق غير المسيطرين", [r"non.?controlling interests", r"حقوق غير المسيطرين"]),
        "total_equity": ("إجمالي حقوق الملكية", [r"total equity", r"total shareholders.? equity", r"إجمالي حقوق الملكية", r"اجمالي حقوق الملكية"]),
        "shares_outstanding": ("عدد الأسهم القائمة", [r"number of (?:issued and paid.?up )?shares", r"shares outstanding", r"عدد الأسهم القائمة", r"عدد الأسهم المصدرة"]),
        "operating_income": ("إجمالي الدخل التشغيلي", [r"total operating income", r"operating income", r"إجمالي الدخل التشغيلي"]),
        "operating_expenses": ("المصروفات التشغيلية", [r"operating expenses", r"administrative expenses", r"المصروفات التشغيلية"]),
        "non_performing_loans": ("القروض غير المنتظمة", [r"non.?performing loans", r"NPLs?", r"القروض غير المنتظمة"]),
        "loan_loss_allowance": ("مخصص خسائر الائتمان", [r"allowance for impairment", r"loan loss allowance", r"مخصص خسائر الائتمان"]),
        "risk_weighted_assets": ("الأصول المرجحة بالمخاطر", [r"risk weighted assets", r"الأصول المرجحة بالمخاطر"]),
        "capital_adequacy_ratio": ("معيار كفاية رأس المال", [r"capital adequacy ratio", r"CAR", r"كفاية رأس المال"]),
        "customer_deposits": ("ودائع العملاء", [r"due to customers", r"customer deposits", r"ودائع العملاء"]),
        "net_loans": ("صافي القروض والتسهيلات", [r"loans and advances to customers,? net", r"net loans", r"صافي القروض"]),
        "net_interest_income": ("صافي الدخل من العائد", [r"net interest income", r"صافي الدخل من العائد"]),
        "net_fee_income": ("صافي الدخل من الأتعاب والعمولات", [r"net fee and commission income", r"صافي الدخل من الأتعاب"]),
        "profit_before_tax": ("الربح قبل ضريبة الدخل", [r"profit before income tax", r"profit before tax", r"الربح قبل الضريبة"]),
        "net_profit": ("صافي الربح", [r"net profit for the period", r"net profit for the year", r"صافي الربح للفترة", r"صافي الربح للسنة"]),
        "parent_net_profit": ("صافي ربح مساهمي البنك", [r"bank.?s shareholders", r"profit attributable to owners", r"صافي ربح مساهمي البنك"]),
        "basic_eps": ("ربحية السهم الأساسية", [r"basic earnings per share", r"basic eps", r"ربحية السهم الأساسية"]),
        "diluted_eps": ("ربحية السهم المخفضة", [r"diluted earnings per share", r"diluted eps", r"ربحية السهم المخفضة"]),
        "operating_cash_flow": ("صافي التدفقات من التشغيل", [r"net cash generated from.*operating activities", r"صافي التدفقات.*التشغيل"]),
        "investing_cash_flow": ("صافي التدفقات من الاستثمار", [r"net cash generated from.*investing activities", r"صافي التدفقات.*الاستثمار"]),
        "financing_cash_flow": ("صافي التدفقات من التمويل", [r"net cash generated from.*financing activities", r"صافي التدفقات.*التمويل"]),
        "dividends_paid": ("التوزيعات المدفوعة", [r"dividends paid", r"dividends", r"التوزيعات المدفوعة"]),
    }


    def suggest_line_item(raw_label: str) -> tuple[str, str] | None:
        text = re.sub(r"\s+", " ", str(raw_label or "").strip().lower())
        for code, (label, patterns) in BANK_LINE_ITEMS.items():
            if any(re.search(pattern, text, flags=re.I) for pattern in patterns):
                return code, label
        return None


    # ===== Embedded module: engines/data_validation.py =====
    """Compatibility facade for source-aware financial data validation."""


    def validate_schema(df: pd.DataFrame) -> list[str]:
        missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
        return [f"Missing required column: {c}" for c in missing]


    def balance_sheet_difference(assets: float, liabilities: float, equity: float) -> float:
        return float(assets) - (float(liabilities) + float(equity))


    def validate_financial_rows(df: pd.DataFrame) -> pd.DataFrame:
        return validate_observations(df)


    def dataset_quality_report(df: pd.DataFrame) -> pd.DataFrame:
        return quality_checks(df)


    # ===== Embedded module: engines/bank_analysis.py =====
    """Explainable bank financial analytics built only from reviewed observations."""

    ALIASES = {
        "assets": {"total_assets"},
        "equity": {"equity_attributable_to_owners", "parent_equity", "equity_attributable_to_parent", "total_equity"},
        "profit": {"parent_net_profit", "net_profit_attributable_to_owners", "net_profit", "net_profit_after_tax"},
        "interest_income_net": {"net_interest_income"},
        "fee_income_net": {"net_fee_income"},
        "deposits": {"customer_deposits"},
        "loans": {"net_loans"},
        "operating_expenses": {"operating_expenses"},
        "operating_income": {"operating_income", "total_operating_income"},
        "npl": {"non_performing_loans", "npl"},
        "loan_loss_allowance": {"loan_loss_allowance", "impairment_allowance"},
        "risk_weighted_assets": {"risk_weighted_assets"},
        "capital_adequacy": {"capital_adequacy_ratio", "car"},
    }


    def _amount(row):
        if row is None: return None
        v = float(row.value)
        u = str(row.unit or "").lower()
        if "ألف" in u or "thousand" in u: return v / 1000
        if "مليون" in u or "million" in u: return v
        if "جنيه" in u or "egp" in u: return v / 1_000_000
        return None


    def _latest(df, codes, period_type=None):
        x=df[df.line_item.astype(str).isin(codes)].copy()
        if period_type: x=x[x.period_type.astype(str)==period_type]
        if x.empty: return None
        x["_d"]=pd.to_datetime(x.period_end,errors="coerce")
        return x.sort_values("_d").iloc[-1]


    def analyze_bank(observations: pd.DataFrame, ticker: str, scope: str="مجمعة") -> dict:
        """Return traceable latest metrics, trends and explicit missing-data blockers."""
        out={"ticker":ticker,"scope":scope,"metrics":{},"missing":[],"warnings":[],"period_end":None,"records_used":0}
        if observations is None or observations.empty:
            out["missing"].append("لا توجد بيانات محفوظة"); return out
        df=observations[(observations.ticker.astype(str).str.upper()==ticker.upper()) &
                        (observations.statement_scope.astype(str)==scope) &
                        (observations.review_status.astype(str).isin({"مراجع يدويًا","معتمد بعد الفحوص"}))].copy()
        if df.empty:
            out["missing"].append("لا توجد بيانات مراجعة ومعتمدة لهذا البنك والنطاق"); return out
        out["records_used"]=len(df)
        df["_end"]=pd.to_datetime(df.period_end,errors="coerce")
        out["period_end"]=str(df._end.max().date()) if df._end.notna().any() else None
        chosen={k:_latest(df,v) for k,v in ALIASES.items()}
        # Flow ratios must use same period and scope; stock ratios use matching balance-sheet date.
        for key, row in chosen.items():
            if row is not None: out["metrics"][key]={"value":float(row.value),"unit":str(row.unit),"period_end":str(row.period_end),"source_page":row.source_page,"source_document":str(row.source_document)}
        def ratio(num, den, scale=100):
            a,b=chosen.get(num),chosen.get(den)
            if a is None or b is None: return None
            av,bv=_amount(a),_amount(b)
            if av is None or bv in (None,0): return None
            return av/bv*scale
        profit=chosen.get("profit"); equity=chosen.get("equity"); assets=chosen.get("assets")
        if profit is not None and equity is not None:
            p,e=_amount(profit),_amount(equity)
            if p is not None and e and e>0: out["metrics"]["profit_to_latest_equity_pct"]=p/e*100
        if profit is not None and assets is not None:
            p,a=_amount(profit),_amount(assets)
            if p is not None and a and a>0: out["metrics"]["profit_to_assets_pct"]=p/a*100
        out["metrics"]["loans_to_deposits_pct"]=ratio("loans","deposits")
        out["metrics"]["net_interest_to_assets_pct"]=ratio("interest_income_net","assets")
        out["metrics"]["cost_to_income_pct"]=ratio("operating_expenses","operating_income")
        out["metrics"]["npl_to_loans_pct"]=ratio("npl","loans")
        out["metrics"]["allowance_to_npl_pct"]=ratio("loan_loss_allowance","npl")
        for required in ("assets","equity","profit","deposits","loans","interest_income_net"):
            if chosen.get(required) is None: out["missing"].append(f"بيانات {required} غير متاحة أو غير معتمدة")
        # Trend: compare most recent two annual values for core flow metrics.
        trends={}
        for key,codes in (("profit",ALIASES["profit"]),("net_interest_income",ALIASES["interest_income_net"]),("net_fee_income",ALIASES["fee_income_net"])):
            x=df[df.line_item.astype(str).isin(codes)&(df.period_type.astype(str)=="سنوي")].copy()
            x=x.sort_values("_end")
            if len(x)>=2:
                prev,cur=x.iloc[-2],x.iloc[-1]
                pv,cv=_amount(prev),_amount(cur)
                if pv not in (None,0) and cv is not None and str(prev.unit)==str(cur.unit):
                    trends[key]={"previous_period":str(prev.period_end),"current_period":str(cur.period_end),"growth_pct":(cv/pv-1)*100}
        out["trends"]=trends
        if not trends: out["warnings"].append("لا توجد فترتان سنويتان معتمدتان لحساب نمو سنوي موثوق")
        out["interpretation"]="؛ ".join(out["missing"][:3]) if out["missing"] else "البيانات الأساسية متاحة؛ راجع اتساق الفترات والوحدات قبل اتخاذ قرار استثماري"
        return out


    def analyze_sector(observations: pd.DataFrame, banks, scope="مجمعة") -> pd.DataFrame:
        rows=[]
        for bank in banks:
            a=analyze_bank(observations,bank.ticker,scope)
            m=a["metrics"]
            rows.append({"الرمز":bank.ticker,"البنك":bank.name_ar,"آخر فترة":a["period_end"],
                         "سجلات معتمدة":a["records_used"],"نمو الربح %":a.get("trends",{}).get("profit",{}).get("growth_pct"),
                         "ربح/الأصول %":m.get("profit_to_assets_pct"),"قروض/ودائع %":m.get("loans_to_deposits_pct"),
                         "تكلفة/دخل %":m.get("cost_to_income_pct"),"NPL/قروض %":m.get("npl_to_loans_pct"),
                         "جاهزية البيانات":"مكتملة جزئيًا" if not a["missing"] else "بيانات ناقصة"})
        return pd.DataFrame(rows)


    # ===== Embedded module: engines/valuation_data.py =====
    """Build valuation inputs only from reviewed, source-traceable bank observations."""

    APPROVED_STATUSES = {"مراجع يدويًا", "معتمد بعد الفحوص"}


    def _latest(df: pd.DataFrame, codes: set[str], *, period_type: str | None = None,
                period_end: str | None = None) -> pd.Series | None:
        part = df[df.line_item.astype(str).isin(codes)].copy()
        if period_type:
            part = part[part.period_type.astype(str) == period_type]
        if period_end:
            part = part[part.period_end.astype(str) == period_end]
        if part.empty:
            return None
        part["_end"] = pd.to_datetime(part.period_end, errors="coerce")
        part = part.sort_values(["_end", "publication_date"], na_position="first")
        return part.iloc[-1]


    def _to_egp_millions(value: float, unit: str) -> float:
        u = str(unit or "").strip().lower()
        if "ألف" in u or "thousand" in u:
            return float(value) / 1000.0
        if "مليون" in u or "million" in u:
            return float(value)
        if "جنيه" in u or "egp" in u:
            return float(value) / 1_000_000.0
        raise ValueError(f"وحدة قيمة مالية غير مدعومة: {unit}")


    def _to_million_shares(value: float, unit: str) -> float:
        u = str(unit or "").strip().lower()
        if "مليون" in u or "million" in u:
            return float(value)
        if "ألف" in u or "thousand" in u:
            return float(value) / 1000.0
        if "سهم" in u or "share" in u or "stock" in u:
            return float(value) / 1_000_000.0
        raise ValueError(f"وحدة عدد الأسهم غير مدعومة: {unit}")


    def build_valuation_snapshot(observations: pd.DataFrame, ticker: str, scope: str,
                                 current_price: float | None, price_date: str | None = None) -> dict:
        """Return complete inputs or explicit blockers; never fills missing financial data."""
        result = {"ticker": ticker, "scope": scope, "ready": False, "financial_ready": False, "missing": [], "warnings": [],
                  "inputs": None, "metrics": {}, "sources": [], "confidence": 0}
        if observations is None or observations.empty:
            result["missing"].append("لا توجد سجلات مالية محفوظة")
            return result
        df = observations.copy()
        df = df[(df.ticker.astype(str).str.upper() == ticker.upper()) &
                (df.statement_scope.astype(str) == scope) &
                (df.review_status.astype(str).isin(APPROVED_STATUSES))].copy()
        if price_date:
            df = df[pd.to_datetime(df.period_end, errors="coerce") <= pd.to_datetime(price_date)]
        if df.empty:
            result["missing"].append("لا توجد بيانات مالية مراجعة يدويًا أو معتمدة لهذا البنك والنطاق")
            return result

        equity_codes = {"equity_attributable_to_owners", "total_equity_attributable"}
        if scope == "مستقلة":
            equity_codes |= {"total_equity", "total_equity_including_profit"}
        else:
            # Consolidated total equity can include non-controlling interests; do not substitute it.
            equity_codes |= {"parent_equity", "equity_attributable_to_parent"}
        equity = _latest(df, equity_codes)
        roe = None
        equity_same_date = None
        equity_prior = None
        if equity is None:
            result["missing"].append("حقوق الملكية العائدة لمساهمي البنك — بنفس النطاق")

        shares = _latest(df, {"shares_outstanding", "issued_shares", "number_of_shares"})
        if shares is None:
            result["missing"].append("عدد الأسهم القائمة/المصدرة مع وحدة واضحة")

        profit_code = {"parent_net_profit", "net_profit_attributable_to_owners"} if scope == "مجمعة" else {"net_profit", "net_profit_after_tax"}
        annual_profits = df[df.line_item.astype(str).isin(profit_code) & (df.period_type.astype(str) == "سنوي")].copy()
        if annual_profits.empty:
            result["missing"].append("صافي ربح سنوي مناسب للنطاق (ربح مساهمي البنك للمجمع)")
            profit = None
        else:
            annual_profits["_end"] = pd.to_datetime(annual_profits.period_end, errors="coerce")
            annual_profits = annual_profits.sort_values("_end")
            profit = annual_profits.iloc[-1]

        if equity is not None and profit is not None:
            profit_end = str(profit.period_end)
            equity_same_date = _latest(df, equity_codes, period_end=profit_end)
            prior_end = f"{int(profit_end[:4])-1}-12-31" if len(profit_end) >= 4 else ""
            equity_prior = _latest(df, equity_codes, period_end=prior_end)
            if equity_same_date is None or equity_prior is None:
                result["missing"].append("حقوق ملكية أول وآخر السنة لحساب ROE على متوسط حقوق الملكية")
            else:
                try:
                    if str(equity_same_date.unit) != str(equity_prior.unit) or str(profit.unit) != str(equity_same_date.unit):
                        raise ValueError("وحدة صافي الربح وحقوق الملكية غير متطابقة")
                    avg_equity = (_to_egp_millions(float(equity_same_date.value), equity_same_date.unit) +
                                  _to_egp_millions(float(equity_prior.value), equity_prior.unit)) / 2
                    net_income = _to_egp_millions(float(profit.value), profit.unit)
                    if avg_equity <= 0 or net_income <= 0:
                        raise ValueError("صافي الربح أو متوسط حقوق الملكية غير موجب")
                    roe = net_income / avg_equity
                    if roe >= 1.5:
                        raise ValueError("ROE المحسوب يتجاوز 150%؛ راجع الوحدات أو البنود المختارة")
                except Exception as exc:
                    result["missing"].append(f"تعذر حساب ROE: {exc}")
                    roe = None
        else:
            roe = None

        if equity is not None and shares is not None:
            try:
                equity_m = _to_egp_millions(float(equity.value), equity.unit)
                shares_m = _to_million_shares(float(shares.value), shares.unit)
                if equity_m <= 0 or shares_m <= 0:
                    raise ValueError("حقوق الملكية أو عدد الأسهم غير موجب")
                bvps = equity_m / shares_m
            except Exception as exc:
                result["missing"].append(f"تعذر حساب القيمة الدفترية للسهم: {exc}")
                bvps = None
        else:
            bvps = None

        financial_missing = list(result["missing"])
        if financial_missing:
            result["metrics"] = {"book_value_per_share": bvps, "roe": roe,
                                 "equity_date": str(equity.period_end) if equity is not None else None,
                                 "profit_date": str(profit.period_end) if profit is not None else None}
            return result

        sources = [equity, shares, profit]
        if equity_same_date is not None: sources.append(equity_same_date)
        if equity_prior is not None: sources.append(equity_prior)
        result["sources"] = [{"line_item": str(r.line_item), "value": float(r.value), "unit": str(r.unit),
                              "period_end": str(r.period_end), "source_document": str(r.source_document),
                              "source_page": r.source_page, "source_url": str(r.source_url),
                              "assurance_level": str(r.assurance_level)} for r in sources]
        score = 70
        if all(str(r.assurance_level) == "مدققة" for r in sources): score += 10
        elif all(str(r.assurance_level) in {"مدققة", "مراجعة محدودة"} for r in sources): score += 5
        latest_date = pd.to_datetime(equity.period_end, errors="coerce")
        if str(equity.period_end) != str(profit.period_end):
            result["warnings"].append("القيمة الدفترية مبنية على أحدث حقوق ملكية، بينما ROE مبني على آخر سنة ربحية مكتملة؛ راجع اختلاف تاريخي القياس.")
        shares_date = pd.to_datetime(shares.period_end, errors="coerce")
        if pd.notna(shares_date) and (pd.Timestamp.today().normalize() - shares_date).days > 450:
            result["warnings"].append("بيانات عدد الأسهم أقدم من 15 شهرًا؛ يلزم التحقق من أي زيادات أو تخفيضات رأس المال.")
        if pd.notna(latest_date):
            age = (pd.Timestamp.today().normalize() - latest_date).days
            score += 10 if age <= 180 else 5 if age <= 365 else 0
            if age > 450: result["warnings"].append("حقوق الملكية أقدم من 15 شهرًا؛ الثقة منخفضة حتى تحديث القوائم")
        if scope == "مجمعة" and str(equity.line_item) not in {"equity_attributable_to_owners", "total_equity_attributable", "parent_equity", "equity_attributable_to_parent"}:
            result["warnings"].append("حقوق الملكية المجمعة قد تشمل حقوق الأقلية")
            score -= 20
        result["confidence"] = max(0, min(100, score))
        result["financial_ready"] = True
        result["metrics"] = {"book_value_per_share": bvps, "roe": roe,
                             "shares_outstanding_m": shares_m, "current_price": current_price,
                             "equity_date": str(equity.period_end), "profit_date": str(profit.period_end),
                             "price_date": price_date}
        if current_price is None or current_price <= 0:
            result["missing"].append("سعر إغلاق حديث موثق من Investing.com")
            return result
        result["ready"] = True
        result["inputs"] = {"book_value_per_share": bvps, "current_price": current_price,
                            "shares_outstanding_m": shares_m, "roe": roe}
        return result


    # ===== Embedded module: sources/bank_documents.py =====
    """Generic discovery/download layer for official EGX bank financial PDFs."""

    HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; EGXFundamentalAnalyzer/0.6; financial-research)"}

    @dataclass
    class BankDocument:
        ticker: str
        bank_name: str
        label: str
        url: str
        source_page: str
        period_label: str | None
        period_end: str | None
        period_type: str
        statement_scope: str
        scope_confidence: str
        discovery_status: str = "مرشح — يلزم مراجعة المستند"

        def to_dict(self):
            return asdict(self)


    def _period(text: str):
        s = (text or "").lower().replace("–", "-").replace("—", "-")
        m = re.search(r"\b(?:q|quarter)\s*([1-4])\s*[- /]?\s*(20\d{2})\b", s)
        if not m:
            m = re.search(r"\b(20\d{2})\s*[- /]?\s*(?:q|quarter)\s*([1-4])\b", s)
            if m: year, q = int(m.group(1)), int(m.group(2))
            else: year = q = None
        else: q, year = int(m.group(1)), int(m.group(2))
        if not q:
            # Date patterns such as 30-09-2026 / 2026-09-30 / 30/9/2026.
            d = re.search(r"(\d{1,2})[/-](\d{1,2})[/-](20\d{2})", s)
            iso = re.search(r"(20\d{2})[-_](\d{1,2})[-_](\d{1,2})", s)
            if d:
                day, month, year = map(int, d.groups())
            elif iso:
                year, month, day = map(int, iso.groups())
            else:
                y = re.search(r"\b(20\d{2})\b", s)
                if not y: return None, None, "غير محدد"
                year = int(y.group(1)); month = 12
            q = (month - 1) // 3 + 1
        month = q * 3
        end = date(year, month, calendar.monthrange(year, month)[1]).isoformat()
        return f"{q}Q{year}", end, "سنوي" if q == 4 else "ربع سنوي"


    def _scope(text: str):
        s = (text or "").lower()
        separate = any(x in s for x in ("standalone", "stand-alone", "separate", "مستقلة", "منفردة"))
        consolidated = any(x in s for x in ("consolidated", "consolidation", "مجمعة", "المجمعة"))
        if separate and not consolidated: return "مستقلة", "واضح من اسم الرابط/الملف"
        if consolidated and not separate: return "مجمعة", "واضح من اسم الرابط/الملف"
        if separate and consolidated: return "مجمعة ومستقلة", "يحتوي النوعين أو وصف مختلط — مراجعة لازمة"
        return "غير محدد", "لم يظهر نوع القائمة في الرابط — مراجعة لازمة"


    def _official_host_allowed(url: str, bank) -> bool:
        host = (urlparse(url).hostname or "").lower().removeprefix("www.")
        allowed = {(urlparse(u).hostname or "").lower().removeprefix("www.") for u in bank.investor_relations_urls}
        return any(host == domain or host.endswith("." + domain) for domain in allowed if domain)


    def discover_bank_documents(ticker: str, timeout: int = 15) -> list[BankDocument]:
        bank = get_bank(ticker)
        found = {}
        errors = []
        queue = list(bank.investor_relations_urls)
        scanned = set()
        # Follow official financial-year/report landing pages one level deeper.
        # Hard limits avoid crawling an entire bank website.
        while queue and len(scanned) < 20:
            page_url = queue.pop(0)
            if page_url in scanned or not _official_host_allowed(page_url, bank):
                continue
            scanned.add(page_url)
            try:
                response = requests.get(page_url, headers=HEADERS, timeout=timeout)
                response.raise_for_status()
                if "pdf" in str(getattr(response, "headers", {}).get("Content-Type", "")).lower():
                    continue
                soup = BeautifulSoup(response.text, "html.parser")
                for a in soup.select("a[href]"):
                    href = urljoin(response.url or page_url, a.get("href", ""))
                    if not _official_host_allowed(href, bank):
                        continue
                    label = " ".join(a.get_text(" ", strip=True).split())
                    item_container = a.find_parent(["li", "td", "p"])
                    item_text = " ".join(item_container.get_text(" ", strip=True).split()) if item_container else ""
                    heading = a.find_previous(["h1", "h2", "h3", "h4"])
                    heading_text = " ".join(heading.get_text(" ", strip=True).split()) if heading else ""
                    context = " ".join([label, href, item_text, heading_text])
                    is_pdf = ".pdf" in href.lower() or ".pdf?" in href.lower()
                    if is_pdf:
                        period_label, period_end, ptype = _period(context)
                        if not period_end:
                            # If the filename is generic, use a nearby report heading only.
                            period_label, period_end, ptype = _period(heading_text or item_text)
                        if not period_end:
                            continue
                        scope, confidence = _scope(context)
                        key = (href, period_end, scope)
                        found[key] = BankDocument(bank.ticker, bank.name_ar, label or href.rsplit("/",1)[-1], href,
                                                  page_url, period_label, period_end, ptype, scope, confidence)
                    elif any(k in context.lower() for k in ("financial year", "financial statements", "financial statement", "financial reports", "القوائم المالية", "التقارير المالية")):
                        # Landing pages only; never expose HTML as a downloadable statement.
                        if href not in scanned and href not in queue:
                            queue.append(href)
            except Exception as exc:
                errors.append(f"{page_url}: {type(exc).__name__}: {exc}")
        docs = sorted(found.values(), key=lambda d: (d.period_end or "", d.statement_scope), reverse=True)
        if not docs and errors:
            raise RuntimeError("تعذر اكتشاف ملفات البنك من المصادر المسجلة. " + " | ".join(errors[:2]))
        return docs


    def discover_sector_documents(tickers=None, timeout: int = 15):
        selected = [str(x).upper() for x in (tickers or [b.ticker for b in BANKS])]
        results, failures = [], []
        # Four concurrent issuers keep the free Streamlit deployment responsive
        # without opening an excessive number of connections.
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = {ticker: pool.submit(discover_bank_documents, ticker, timeout) for ticker in selected}
            for ticker in selected:
                try:
                    docs = futures[ticker].result()
                    results.extend(d.to_dict() for d in docs)
                    if not docs:
                        failures.append({"ticker": ticker, "error": "لم يتم العثور على PDF مطابق؛ راجع رابط المصدر الرسمي"})
                except Exception as exc:
                    failures.append({"ticker": ticker, "error": str(exc)})
        return results, failures


    def download_bank_pdf(ticker: str, url: str, timeout: int = 60) -> bytes:
        bank = get_bank(ticker)
        # Permit the bank's official domain and its subdomains only.
        if not url.startswith("https://") or not _official_host_allowed(url, bank):
            raise ValueError("رابط التنزيل لا يطابق نطاق المصدر الرسمي المسجل لهذا البنك.")
        r = requests.get(url, headers=HEADERS, timeout=timeout)
        r.raise_for_status()
        if not r.content.startswith(b"%PDF"):
            raise ValueError("الرابط لم يُرجع ملف PDF صالحًا.")
        return r.content


    # ===== Embedded module: sources/cib_documents.py =====
    """Discover and download CIB official financial-statement PDFs."""

    INDEX_URL = "https://www.cibeg.com/en/investor-relations/ir-library/financial-statements"
    HEADERS = {"User-Agent": "Mozilla/5.0 (compatible; EGXFundamentalAnalyzer/0.3; research)"}

    @dataclass
    class CIBDocument:
        label: str
        url: str
        period_label: str
        period_end: str
        scope: str
        period_type: str


    def discover_cib_statements(timeout: int = 25) -> list[CIBDocument]:
        r = requests.get(INDEX_URL, headers=HEADERS, timeout=timeout)
        r.raise_for_status()
        soup = BeautifulSoup(r.text, "html.parser")
        found = {}
        for a in soup.select("a[href]"):
            href = urljoin(INDEX_URL, a.get("href", ""))
            label = " ".join(a.get_text(" ", strip=True).split())
            if not (href.lower().endswith(".pdf") or ".pdf?" in href.lower()):
                continue
            # The quarter/year is held in the nearest preceding section heading;
            # scope is explicit in the PDF link label.
            heading = a.find_previous(["h1", "h2", "h3", "h4"])
            heading_text = " ".join(heading.get_text(" ", strip=True).split()) if heading else ""
            context = f"{heading_text} {label} {href}"
            m = re.search(r"Q([1-4])\s*[- ]?\s*(20\d{2})", context, re.I)
            if not m:
                m = re.search(r"(20\d{2})\s*[-_/ ]\s*Q([1-4])", context, re.I)
                if m:
                    year, q = int(m.group(1)), int(m.group(2))
                else:
                    continue
            else:
                q, year = int(m.group(1)), int(m.group(2))
            low_label = label.lower()
            if "consolidated" in low_label or "مجمعة" in low_label:
                scope = "مجمعة"
            elif "standalone" in low_label or "مستقلة" in low_label:
                scope = "مستقلة"
            else:
                continue
            month = q * 3
            end = date(year, month, calendar.monthrange(year, month)[1]).isoformat()
            ptype = "سنوي" if q == 4 else "ربع سنوي"
            key = (end, scope)
            found[key] = CIBDocument(label or f"CIB {q}Q{year} {scope}", href, f"{q}Q{year}", end, scope, ptype)
        if not found:
            # Verified official CIB links as a safe bootstrap if the site's page markup changes.
            seed = [
                CIBDocument("Consolidated.pdf", "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-consolidation-3q26-english.pdf", "3Q2026", "2026-09-30", "مجمعة", "ربع سنوي"),
                CIBDocument("Standalone.pdf", "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-standalone-3q26-english.pdf", "3Q2026", "2026-09-30", "مستقلة", "ربع سنوي"),
                CIBDocument("Consolidated.pdf", "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2025/q4/cib-consolidation-condensed-financial-statements-december-2025-english.pdf", "4Q2025", "2025-12-31", "مجمعة", "سنوي"),
            ]
            return seed
        return sorted(found.values(), key=lambda x: (x.period_end, x.scope), reverse=True)


    def download_pdf(url: str, timeout: int = 60) -> bytes:
        host = urlparse(url).hostname or ""
        if not host.endswith("cibeg.com"):
            raise ValueError("مسموح بتنزيل مستندات CIB الرسمية فقط.")
        r = requests.get(url, headers=HEADERS, timeout=timeout)
        r.raise_for_status()
        if not r.content.startswith(b"%PDF"):
            raise ValueError("الرابط لم يُرجع ملف PDF صالحًا.")
        return r.content


    # ===== Embedded module: sources/cib_verified_seed.py =====
    """Small, source-traceable COMI starter dataset transcribed from official CIB PDFs.

    These are published values, not an exhaustive extraction of the reports. Each row
    retains its official document URL, reporting period, scope, unit and page locator.
    Rows are intentionally marked as requiring in-app review before valuation use.
    """

    Q3_CON = "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-consolidation-3q26-english.pdf"
    Q3_SEP = "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-standalone-3q26-english.pdf"
    FY25_CON = "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2025/q4/cib-consolidation-condensed-financial-statements-december-2025-english.pdf"
    FY25_ANNUAL = "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/annual-reports/2025/cib-ar25----final.pdf"


    def _row(scope, period_start, period_end, period_type, statement_name, code, label,
             value, url, doc, page, publication_date, assurance, note=""):
        return {
            "ticker": "COMI", "period_start": period_start, "period_end": period_end,
            "period_type": period_type, "statement_scope": scope,
            "statement_name": statement_name, "line_item": code, "raw_label": label,
            "value": float(value), "unit": "جنيه للسهم" if code in {"basic_eps", "diluted_eps"} else "ألف جنيه مصري", "currency": "EGP",
            "source_name": "CIB Investor Relations", "source_url": url,
            "source_document": doc, "source_page": page, "note_ref": note or None,
            "publication_date": publication_date, "assurance_level": assurance,
            "value_status": "منشور", "review_status": "مستخرج من المصدر الرسمي — يحتاج مراجعة التطبيق",
            "extraction_method": "official_pdf_transcription", "derivation_note": None,
        }


    def verified_comi_seed() -> pd.DataFrame:
        rows=[]
        # 9M 2026 interim statements: point-in-time balance sheet.
        for scope, url, doc, page, assets, liabilities, equity, deposits in [
            ("مجمعة", Q3_CON, "CIB Consolidated Financial Statements Sep-2026", 5, 1826177132, 1567728748, 258407715, 1448932282),
            ("مستقلة", Q3_SEP, "CIB Separate Financial Statements Sep-2026", 3, 1825740719, 1569137215, 256603504, 1452466360),
        ]:
            for code,label,val in [
                ("total_assets","Total assets",assets),
                ("total_liabilities","Total liabilities",liabilities),
                ("total_equity_including_profit","Total equity and net profit for the period / year",equity),
                ("customer_deposits","Due to customers",deposits),
            ]:
                rows.append(_row(scope,None,"2026-09-30","ربع سنوي","مركز مالي",code,label,val,url,doc,page,"2026-11-09","مراجعة محدودة","قيمة رصيد في تاريخ 30-09-2026؛ ليست تدفقًا ربع سنويًا."))

        # Q3 2026 income statement: both 3-month and 9-month columns are preserved separately.
        q3_income = {
            "مجمعة": (Q3_CON,"CIB Consolidated Financial Statements Sep-2026",5,{
                "net_interest_income":("Net interest income",32429232,93255380),
                "net_fee_income":("Net fee and commission income",3294833,9122754),
                "profit_before_tax":("Profit before income tax",32904178,87063222),
                "net_profit":("Net profit for the period",23765630,63079356),
                "parent_net_profit":("Bank's shareholders",23763601,63077060),
                "basic_eps":("Earnings per share — Basic",6.25,16.66),
            }),
            "مستقلة": (Q3_SEP,"CIB Separate Financial Statements Sep-2026",3,{
                "net_interest_income":("Net interest income",32245201,92721363),
                "net_fee_income":("Net fee and commission income",3260726,9021895),
                "profit_before_tax":("Profit before income tax",32871643,86952237),
                "net_profit":("Net profit for the period",23738430,62973508),
                "basic_eps":("Earnings per share — Basic",6.25,16.66),
            }),
        }
        for scope,(url,doc,page,items) in q3_income.items():
            for code,(label,q3,ytd) in items.items():
                rows.append(_row(scope,"2026-07-01","2026-09-30","ربع سنوي","قائمة دخل",code,label,q3,url,doc,page,"2026-11-09","مراجعة محدودة","عمود آخر 3 شهور كما ورد في قائمة الدخل."))
                rows.append(_row(scope,"2026-01-01","2026-09-30","تراكمي 9 شهور","قائمة دخل",code,label,ytd,url,doc,page,"2026-11-09","مراجعة محدودة","عمود آخر 9 شهور تراكمي؛ لا يعامل كقيمة ربع منفرد."))

        # Audited FY2025 consolidated statements.
        for code,label,val in [
            ("total_assets","Total assets",1442494120),
            ("total_liabilities","Total liabilities",1210979902),
        ]:
            rows.append(_row("مجمعة","2025-01-01","2025-12-31","سنوي","مركز مالي",code,label,val,FY25_CON,"CIB Consolidated Financial Statements Dec-2025",6,"2026-02-09","مدققة"))
        for code,label,val in [
            ("net_interest_income","Net interest income",107699631),
            ("net_fee_income","Net fee and commission income",9219043),
            ("profit_before_tax","Profit before income tax",111582021),
            ("net_profit","Net profit for the year",82258815),
            ("parent_net_profit","Bank's shareholders",82238852),
            ("basic_eps","Earnings per share — Basic",18.25),
        ]:
            rows.append(_row("مجمعة","2025-01-01","2025-12-31","سنوي","قائمة دخل",code,label,val,FY25_CON,"CIB Consolidated Financial Statements Dec-2025",5,"2026-02-09","مدققة"))

        # Audited FY2025 separate statements, taken from the separate section of CIB's annual report.
        for code,label,val in [
            ("total_assets","Total assets",1436152831),
            ("net_profit","Net profit after tax",81809652),
        ]:
            rows.append(_row("مستقلة","2025-01-01","2025-12-31","سنوي","مركز مالي" if code=="total_assets" else "قائمة دخل",code,label,val,FY25_ANNUAL,"CIB Annual Report 2025 — Separate Financial Statements",239,"2026-02-09","مدققة","رقم الصفحة المطبوعة في التقرير السنوي: 239 تقريبًا؛ راجع موضع البند داخل الملف."))

        df=pd.DataFrame(rows)
        for c in OBS_COLUMNS:
            if c not in df.columns: df[c]=None
        return df[OBS_COLUMNS]


    # ===== Embedded module: sources/cib.py =====
    """Official CIB investor-relations source registry for COMI."""
    CIB_SOURCES = {
        "financial_statements_index": "https://www.cibeg.com/en/investor-relations/ir-library/financial-statements",
        "investor_toolkit": "https://www.cibeg.com/en/investor-relations/ir-library/investor-toolkit",
        "annual_report_2025": "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/annual-reports/2025/cib-ar-2025-final.pdf",
        "q3_2026_consolidated": "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-consolidation-3q26-english.pdf",
        "q3_2026_standalone": "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2026/q3/cib-condensed-financial-statements-standalone-3q26-english.pdf",
        "q4_2025_consolidated": "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2025/q4/cib-consolidation-condensed-financial-statements-december-2025-english.pdf",
        "q4_2025_standalone": "https://www.cibeg.com/-/media/project/downloads/investor-relations/ir-library/financial-statements/2025/q4/cib-separate-condensed-financial-statements-december-2025-english.pdf",
    }


    # ===== Embedded module: sources/investing_prices.py =====
    """Fetch the latest available daily OHLCV candle from Investing.com.

    Uses the same public website interface as the standalone EGX candle collector:
    - resolve instrument id from Investing.com search/equity page
    - POST HistoricalDataAjax with interval_sec=Daily
    - parse the returned history table without filling missing values

    This is an unofficial website interface, not a supported public API. It may change
    or temporarily block automated requests.
    """

    BASE = "https://www.investing.com"
    SEARCH_URL = f"{BASE}/search/?q={{query}}"
    HISTORY_URL = f"{BASE}/instruments/HistoricalDataAjax"
    MAPPING_FILE = Path(__file__).resolve().parents[1] / "data" / "investing_mapping.csv"

    HEADERS = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
        "Accept": "text/html,application/json, text/javascript, */*; q=0.01",
        "Accept-Language": "en-US,en;q=0.9",
        "X-Requested-With": "XMLHttpRequest",
        "Origin": BASE,
        "Referer": BASE + "/",
    }

    @dataclass
    class DailyCandle:
        ticker: str
        date: str
        open: float
        high: float
        low: float
        close: float
        volume: float | None
        source: str = "Investing.com"
        method: str = "HistoricalDataAjax / interval_sec=Daily"
        retrieved_at: str = ""
        instrument_url: str = ""


    def normalize_ticker(ticker: str) -> str:
        value = str(ticker).strip().upper()
        for suffix in (".CA", ".EGX", ".EG"):
            if value.endswith(suffix):
                value = value[:-len(suffix)]
        return {"GLAXO": "BIOC"}.get(value, value)


    def _read_mapping() -> dict[str, dict[str, str]]:
        if not MAPPING_FILE.exists():
            return {}
        try:
            with MAPPING_FILE.open("r", encoding="utf-8-sig", newline="") as f:
                return {r["ticker"].upper(): r for r in csv.DictReader(f) if r.get("ticker") and r.get("curr_id")}
        except Exception:
            return {}


    def _write_mapping(rows: dict[str, dict[str, str]]) -> None:
        MAPPING_FILE.parent.mkdir(parents=True, exist_ok=True)
        with MAPPING_FILE.open("w", encoding="utf-8-sig", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=["ticker", "slug", "curr_id", "header", "instrument_url"])
            writer.writeheader()
            for key in sorted(rows):
                writer.writerow(rows[key])


    def _extract_instrument_id(text: str) -> str | None:
        patterns = [
            r'"pair_id"\s*:\s*"?(\d+)', r'"pairId"\s*:\s*"?(\d+)',
            r'"curr_id"\s*:\s*"?(\d+)', r'"instrumentId"\s*:\s*"?(\d+)',
            r'data-instrument-id=["\'](\d+)', r'pair_id["\']?\s*[:=]\s*["\']?(\d+)',
        ]
        for pattern in patterns:
            match = re.search(pattern, text, flags=re.I)
            if match:
                return match.group(1)
        return None


    def resolve_instrument(ticker: str, session: requests.Session) -> dict[str, str]:
        symbol = normalize_ticker(ticker)
        cached = _read_mapping().get(symbol)
        if cached:
            return cached

        # Search service first; accept only an exact symbol with Egyptian market context.
        candidates: list[tuple[str, str, str]] = []
        try:
            response = session.post(
                BASE + "/search/service/searchTopBar",
                data={"search_text": symbol, " Term": ""},
                headers={**HEADERS, "Referer": SEARCH_URL.format(query=quote(symbol))},
                timeout=20,
            )
            if response.ok:
                payload = response.json()
                blob = json.dumps(payload, ensure_ascii=False)
                for item in _walk_dicts(payload):
                    sym = str(item.get("symbol") or item.get("ticker") or "").upper()
                    name = str(item.get("name") or item.get("title") or "")
                    country = str(item.get("country") or item.get("exchange") or item.get("market") or "")
                    iid = item.get("pairId") or item.get("pair_id") or item.get("id")
                    url = item.get("url") or item.get("link") or ""
                    if sym == symbol and iid and ("egypt" in (country + name + url).lower() or "cairo" in (country + name + url).lower() or "egx" in (country + name + url).lower()):
                        candidates.append((str(iid), str(url), name or f"{symbol} Historical Data"))
                if not candidates:
                    _ = blob
        except (requests.RequestException, ValueError, TypeError):
            pass

        # Search result page fallback, then inspect the matching equity page.
        if not candidates:
            search_url = SEARCH_URL.format(query=quote(symbol))
            r = session.get(search_url, headers=HEADERS, timeout=25)
            r.raise_for_status()
            soup = BeautifulSoup(r.text, "html.parser")
            links = []
            for a in soup.select('a[href*="/equities/"]'):
                href = a.get("href", "")
                label = " ".join(a.get_text(" ", strip=True).split())
                if href and (symbol in label.upper() or symbol.lower() in href.lower()):
                    links.append((urljoin(BASE, href.split("?")[0]), label))
            # A symbol-specific slug can sometimes be embedded in page JSON even when
            # the visible result label omits the ticker; only inspect equity links.
            for url, label in links[:8]:
                page = session.get(url, headers={**HEADERS, "Referer": search_url}, timeout=25)
                if not page.ok:
                    continue
                iid = _extract_instrument_id(page.text)
                context = (url + " " + label + " " + page.text[:120000]).lower()
                if iid and ("egypt" in context or "cairo" in context or "egx" in context):
                    candidates.append((iid, url, label or f"{symbol} Historical Data"))
                    break

        if not candidates:
            raise RuntimeError(f"تعذر تحديد أداة {symbol} على Investing.com بشكل موثوق؛ لم يتم تخمين رقم الأداة.")

        iid, url, title = candidates[0]
        record = {"ticker": symbol, "slug": url.rstrip("/").split("/")[-1], "curr_id": iid,
                  "header": title or f"{symbol} Historical Data", "instrument_url": url}
        mappings = _read_mapping()
        mappings[symbol] = record
        _write_mapping(mappings)
        return record


    def _walk_dicts(obj: Any):
        if isinstance(obj, dict):
            yield obj
            for value in obj.values():
                yield from _walk_dicts(value)
        elif isinstance(obj, list):
            for value in obj:
                yield from _walk_dicts(value)


    def _parse_date(value: str) -> date | None:
        value = html_lib.unescape(str(value)).strip()
        value = re.sub(r"\s+", " ", value)
        for fmt in ("%b %d, %Y", "%B %d, %Y", "%d/%m/%Y", "%m/%d/%Y", "%Y-%m-%d", "%d-%m-%Y"):
            try:
                return datetime.strptime(value, fmt).date()
            except ValueError:
                continue
        match = re.search(r"(\d{4}-\d{2}-\d{2})", value)
        if match:
            return date.fromisoformat(match.group(1))
        return None


    def _number(cell) -> float | None:
        raw = cell.get("data-real-value")
        if raw is None:
            raw = cell.get_text(" ", strip=True)
        raw = str(raw).strip().replace(",", "").replace("%", "").replace("−", "-")
        if raw in {"", "-", "N/A", "n/a"}:
            return None
        match = re.search(r"-?\d+(?:\.\d+)?", raw)
        return float(match.group(0)) if match else None


    def _parse_history_html(raw_html: str, ticker: str, instrument_url: str) -> list[DailyCandle]:
        soup = BeautifulSoup(raw_html, "html.parser")
        table = soup.select_one("#curr_table") or soup.select_one("table")
        if table is None:
            return []
        headers = [" ".join(th.get_text(" ", strip=True).lower().split()) for th in table.select("thead th")]
        rows: list[DailyCandle] = []
        for tr in table.select("tbody tr"):
            cells = tr.find_all("td")
            if len(cells) < 6:
                continue
            values = [_number(c) for c in cells]
            raw_date = cells[0].get("data-real-value") or cells[0].get_text(" ", strip=True)
            candle_date = _parse_date(raw_date)
            if candle_date is None:
                # Investing often renders the visible date while real-value is a timestamp.
                candle_date = _parse_date(cells[0].get_text(" ", strip=True))
            if candle_date is None:
                continue
            # Standard Investing history order: Date, Price, Open, High, Low, Vol, Change %.
            # Header-driven mapping is preferred; positional mapping is fallback.
            index = {h: i for i, h in enumerate(headers)}
            def pick(key: str, fallback: int):
                idx = next((i for h, i in index.items() if key in h), fallback)
                return values[idx] if idx < len(values) else None
            close = pick("price", 1)
            opn = pick("open", 2)
            high = pick("high", 3)
            low = pick("low", 4)
            volume = pick("vol", 5)
            if None in (close, opn, high, low):
                continue
            if min(opn, high, low, close) <= 0 or high < max(opn, low, close) or low > min(opn, high, close):
                continue
            rows.append(DailyCandle(ticker, candle_date.isoformat(), opn, high, low, close, volume,
                                    retrieved_at=datetime.now().astimezone().isoformat(timespec="seconds"),
                                    instrument_url=instrument_url))
        return sorted(rows, key=lambda x: x.date)


    def fetch_daily_history(ticker: str, days_back: int = 45, timeout: int = 30) -> list[DailyCandle]:
        symbol = normalize_ticker(ticker)
        with requests.Session() as session:
            session.headers.update(HEADERS)
            instrument = resolve_instrument(symbol, session)
            end = datetime.now(ZoneInfo("Africa/Cairo")).date()
            start = end - timedelta(days=days_back)
            payload = {
                "curr_id": instrument["curr_id"],
                "smlID": str(int(time.time() * 1000)),
                "header": instrument.get("header") or f"{symbol} Historical Data",
                "st_date": start.strftime("%m/%d/%Y"),
                "end_date": end.strftime("%m/%d/%Y"),
                "interval_sec": "Daily",
                "sort_col": "date",
                "sort_ord": "DESC",
                "action": "historical_data",
            }
            response = session.post(HISTORY_URL, data=payload,
                                    headers={**HEADERS, "Referer": instrument["instrument_url"]}, timeout=timeout)
            response.raise_for_status()
            try:
                body = response.json()
                raw_html = body.get("html") or body.get("data", {}).get("html") or ""
                if not raw_html and isinstance(body.get("historyRows"), str):
                    raw_html = body["historyRows"]
            except ValueError:
                raw_html = response.text
            candles = _parse_history_html(raw_html, symbol, instrument["instrument_url"])
            if not candles:
                raise RuntimeError("Investing.com رجّع استجابة بدون شموع يومية قابلة للتحقق.")
            return candles


    def latest_completed_daily_candle(ticker: str) -> DailyCandle:
        candles = fetch_daily_history(ticker)
        # EGX regular session closes at 14:30 Cairo time. Avoid treating today's
        # still-forming candle as a completed close before 14:45 local time.
        now_egypt = datetime.now(ZoneInfo("Africa/Cairo"))
        eligible = []
        for candle in candles:
            d = date.fromisoformat(candle.date)
            if d == now_egypt.date() and now_egypt.hour * 60 + now_egypt.minute < 14 * 60 + 45:
                continue
            if d <= now_egypt.date():
                eligible.append(candle)
        if not eligible:
            raise RuntimeError("لا توجد شمعة يومية مكتملة متاحة حتى الآن.")
        return max(eligible, key=lambda x: x.date)


    # ===== Streamlit interface =====

    st.title("📊 EGX Fundamental Analyzer")
    st.caption("محلل مالي مستقل لأسهم البورصة المصرية — إصدار موحد في ملف Python واحد")
    _tabs = st.tabs(["الرئيسية", "قطاع البنوك وجمع القوائم", "القيمة العادلة والتوقعات", "البيانات المالية"])

    with _tabs[0]:


        st.title("EGX Fundamental Analyzer")
        st.caption("منصة مستقلة للتحليل المالي لأسهم البورصة المصرية — البنوك أولًا")

        with st.sidebar:
            st.header("إعدادات التحليل")
            st.selectbox("القطاع", ["البنوك"])
            st.selectbox("السهم", [f"{b.ticker} — {b.name_ar}" for b in BANKS])
            st.caption("القوائم السنوية والربع سنوية — مجمعة ومستقلة كلٌ على حدة")

        records = load_observations()
        reviewed = int((records.get("review_status", pd.Series(dtype=str)) == "مراجع يدويًا").sum()) if not records.empty else 0
        c1,c2,c3,c4=st.columns(4)
        c1.metric("السهم التجريبي","COMI")
        c2.metric("السجلات المحفوظة",f"{len(records):,}")
        c3.metric("سجلات تمت مراجعتها",f"{reviewed:,}")
        c4.metric("حالة التقييم","غير معتمد" if records.empty or reviewed == 0 else "يحتاج فحوص اكتمال")

        st.info("ابدأ من صفحة **قطاع البنوك** لفحص مصادر البنوك واكتشاف القوائم الرسمية، ثم نزّل المستند وراجع القيم قبل حفظها. بيانات CIB المرجعية موجودة في صفحة جامع القوائم.")
        st.markdown("### مراحل البناء")
        steps=pd.DataFrame([
            ["1. جمع المستندات الرسمية","تغطية متعددة البنوك","اكتشاف روابط PDF من صفحات علاقات المستثمرين المسجلة"],
            ["2. استخراج صفوف القوائم","استخراج مرشح متعدد الأعمدة","استخراج كل الخلايا الرقمية مع الصفحة ورقم الجدول والعمود؛ لا اعتماد آلي"],
            ["3. توحيد البنود والوحدات","اقتراحات آلية + مراجعة","قاموس بنود موحد واقتراحات أسماء؛ يلزم مراجعة الوحدة والفترة"],
            ["4. التحليل المالي","متاح على السجلات المعتمدة","نمو الربح، ربح/الأصول، قروض/ودائع، تكلفة/دخل، ومؤشرات جودة الأصول عند توافرها"],
            ["5. محرك القيمة العادلة","نسخة أولية متصلة بالبيانات","Residual Income متعدد المراحل؛ يمنع التقييم عند نقص البيانات أو عدم مراجعتها"],
        ],columns=["المرحلة","الحالة","التفاصيل"])
        st.dataframe(steps,use_container_width=True,hide_index=True)

        if not records.empty:
            st.subheader("تغطية السجلات المحفوظة")
            st.dataframe(records.groupby(["period_type","statement_scope","review_status"],dropna=False).size().rename("عدد السجلات").reset_index(),use_container_width=True,hide_index=True)

        st.caption(f"الإصدار {APP_VERSION}. لا يعرض التطبيق توصية استثمارية أو قيمة عادلة معتمدة قبل اكتمال تدقيق البيانات.")

    with _tabs[1]:

        RAW.mkdir(parents=True, exist_ok=True)
        st.title("🏦 جامع القوائم المالية — قطاع البنوك")
        st.caption("اكتشاف ملفات القوائم الرسمية لكل بنك، تنزيلها، واستخراج الصفوف للمراجعة. لا يتم اعتماد الأرقام تلقائيًا.")

        bank_rows = [{"الرمز": b.ticker, "البنك": b.name_ar, "المصدر المسجل": " | ".join(b.investor_relations_urls), "ملاحظة": b.status_note} for b in BANKS]
        records = load_observations()
        coverage = records.groupby("ticker").size().to_dict() if not records.empty else {}
        c1,c2,c3 = st.columns(3)
        c1.metric("البنوك في سجل التغطية", len(BANKS))
        c2.metric("بنوك لها بيانات محفوظة", sum(1 for b in BANKS if coverage.get(b.ticker, 0) > 0))
        c3.metric("إجمالي السجلات المالية", f"{len(records):,}")
        with st.expander("قائمة البنوك وأكواد التداول المعتمدة داخل المشروع", expanded=False):
            st.dataframe(pd.DataFrame(bank_rows), use_container_width=True, hide_index=True)
            st.info("FAITA فئة تداول بالدولار لنفس بنك فيصل FAIT، وليست بنكًا إضافيًا. NBKE مضاف للمراقبة لأن بعض قوائم القطاع المنشورة تختلف في إدراجه؛ راجع حالة القيد/التصنيف من EGX عند تحديث السجل.")

        st.subheader("1) اكتشاف مستندات القطاع")
        if st.button("فحص جميع البنوك", type="primary"):
            with st.spinner("بيتم فحص صفحات علاقات المستثمرين المسجلة بنكًا بنكًا..."):
                docs, failures = discover_sector_documents()
            st.session_state.sector_docs = docs
            st.session_state.sector_failures = failures
            st.success(f"تم العثور على {len(docs)} مستندًا مرشحًا من {len(BANKS)} بنك.")

        docs = st.session_state.get("sector_docs", [])
        failures = st.session_state.get("sector_failures", [])
        if docs:
            df = pd.DataFrame(docs)
            st.caption("كل صف مستند مرشح من صفحة البنك الرسمية؛ وجود الملف لا يعني اكتمال كل الفترات أو صحة تصنيف مجمع/مستقل.")
            st.dataframe(df[["ticker", "period_label", "period_end", "period_type", "statement_scope", "scope_confidence", "label", "url"]], use_container_width=True, hide_index=True)
            if st.button("تنزيل أرشيف كل ملفات PDF المكتشفة"):
                progress = st.progress(0.0)
                downloaded, download_errors = [], []
                for i, doc in enumerate(docs):
                    try:
                        payload = download_bank_pdf(doc["ticker"], doc["url"])
                        scope_tag = "CONSOLIDATED" if doc["statement_scope"] == "مجمعة" else "STANDALONE" if doc["statement_scope"] == "مستقلة" else "UNCLASSIFIED"
                        period_tag = re.sub(r"[^A-Za-z0-9_-]", "_", str(doc.get("period_label") or doc.get("period_end") or "period"))
                        filename = f"{doc['ticker']}_{period_tag}_{scope_tag}.pdf"
                        (RAW / filename).write_bytes(payload)
                        sidecar_meta = dict(doc)
                        if sidecar_meta.get("period_type") != "سنوي":
                            sidecar_meta["period_type"] = "غير محدد — راجع أساس الفترة"
                        (RAW / f"{filename}.json").write_text(json.dumps(sidecar_meta, ensure_ascii=False, indent=2), encoding="utf-8")
                        downloaded.append({"ticker": doc["ticker"], "period": doc.get("period_label"), "scope": doc["statement_scope"], "file": filename})
                    except Exception as exc:
                        download_errors.append({"ticker": doc["ticker"], "url": doc["url"], "error": str(exc)})
                    progress.progress((i + 1) / max(1, len(docs)))
                st.session_state.bulk_downloaded = downloaded
                st.session_state.bulk_download_errors = download_errors
                st.success(f"تم تنزيل {len(downloaded)} ملف PDF من أصل {len(docs)} مستند مرشح.")
        if st.session_state.get("bulk_downloaded"):
            with st.expander("نتيجة تنزيل الأرشيف", expanded=False):
                st.dataframe(pd.DataFrame(st.session_state.bulk_downloaded), use_container_width=True, hide_index=True)
                if st.session_state.get("bulk_download_errors"):
                    st.warning("بعض الروابط لم تسمح بالتنزيل أو لم تكن PDF مباشرًا.")
                    st.dataframe(pd.DataFrame(st.session_state.bulk_download_errors), use_container_width=True, hide_index=True)
        if failures:
            st.warning(f"تعذر فحص {len(failures)} بنك/مصدر أو لم يظهر ملف مطابق.")
            st.dataframe(pd.DataFrame(failures), use_container_width=True, hide_index=True)

        st.divider()
        st.subheader("2) تنزيل مستند بنك واستخراج صفوفه")
        selected_bank = st.selectbox("اختار البنك", BANKS, format_func=lambda b: f"{b.ticker} — {b.name_ar}")
        ticker = selected_bank.ticker
        if st.button("اكتشاف مستندات البنك المختار"):
            try:
                found = [d.to_dict() for d in discover_bank_documents(ticker)]
                st.session_state[f"docs_{ticker}"] = found
                st.success(f"تم العثور على {len(found)} مستندًا.")
            except Exception as exc:
                st.error(f"فشل الاكتشاف: {exc}")

        bank_docs = st.session_state.get(f"docs_{ticker}", [])
        if bank_docs:
            labels = {f"{d['period_label']} | {d['statement_scope']} | {d['label']}": d for d in bank_docs}
            chosen_label = st.selectbox("المستند المراد تنزيله", list(labels))
            chosen = labels[chosen_label]
            st.write(f"المصدر: {chosen['source_page']}")
            scope_choice = st.selectbox("تأكيد نوع القائمة قبل الاستخراج", ["مجمعة", "مستقلة", "غير محدد — لا تحفظ قبل المراجعة"], index=0 if chosen["statement_scope"] == "مجمعة" else 1 if chosen["statement_scope"] == "مستقلة" else 2)
            if st.button("تنزيل PDF واستخراج الصفوف المرشحة"):
                try:
                    content = download_bank_pdf(ticker, chosen["url"])
                    safe_period = re.sub(r"[^A-Za-z0-9_-]", "_", str(chosen.get("period_label") or chosen["period_end"]))
                    safe_scope = "CONSOLIDATED" if scope_choice == "مجمعة" else "STANDALONE" if scope_choice == "مستقلة" else "UNCLASSIFIED"
                    filename = f"{ticker}_{safe_period}_{safe_scope}.pdf"
                    (RAW / filename).write_bytes(content)
                    meta = {"ticker": ticker, "period_end": chosen["period_end"], "period_start": None,
                            "period_type": "سنوي" if chosen["period_type"] == "سنوي" else "غير محدد — راجع أساس الفترة",
                            "statement_scope": scope_choice, "statement_name": "قوائم مالية", "source_name": f"{selected_bank.name_en} Investor Relations",
                            "source_url": chosen["url"], "publication_date": None, "assurance_level": "غير محدد", "value_status": "منشور"}
                    (RAW / f"{filename}.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
                    candidates = extract_pdf_candidates(content, filename, meta)
                    st.session_state["sector_candidates"] = candidates
                    st.session_state["sector_candidates_filename"] = filename
                    st.success(f"تم تنزيل الملف واستخراج {len(candidates)} صفًا مرشحًا. راجع البنود والأعمدة قبل اعتماد أي قيمة.")
                except Exception as exc:
                    st.error(f"تعذر التنزيل أو الاستخراج: {exc}")

        st.divider()
        st.subheader("استخراج دفعة واحدة من أرشيف البنك")
        local_pdfs = sorted(RAW.glob("*.pdf"))
        st.caption(f"ملفات PDF الموجودة محليًا: {len(local_pdfs)} — لازم يكون لكل ملف ملف JSON جانبي اتولد أثناء التنزيل عشان نحتفظ بالمصدر والنطاق والفترة.")
        if st.button("استخراج كل ملفات PDF المحفوظة", disabled=not local_pdfs):
            batch_frames, batch_errors = [], []
            progress = st.progress(0.0)
            for i, pdf_path in enumerate(local_pdfs):
                sidecar = pdf_path.with_name(pdf_path.name + ".json")
                try:
                    if not sidecar.exists():
                        raise ValueError("ملف بيانات المصدر JSON غير موجود؛ أعد تنزيل المستند من التطبيق")
                    meta = json.loads(sidecar.read_text(encoding="utf-8"))
                    candidates = extract_pdf_candidates(pdf_path.read_bytes(), pdf_path.name, meta)
                    if not candidates.empty:
                        batch_frames.append(candidates)
                except Exception as exc:
                    batch_errors.append({"الملف": pdf_path.name, "الخطأ": str(exc)})
                progress.progress((i + 1) / max(1, len(local_pdfs)))
            if batch_frames:
                st.session_state.sector_candidates = pd.concat(batch_frames, ignore_index=True)
                st.session_state.sector_candidates_filename = "BATCH_EXTRACTION"
                st.success(f"استخراج {sum(len(x) for x in batch_frames):,} خلية رقمية مرشحة من {len(batch_frames)} ملف.")
            else:
                st.warning("لم يتم استخراج مرشحين. راجع الملفات والأخطاء.")
            if batch_errors:
                st.dataframe(pd.DataFrame(batch_errors), use_container_width=True, hide_index=True)

        if "sector_candidates" in st.session_state and not st.session_state.sector_candidates.empty:
            st.subheader("3) مراجعة القيم المستخرجة")
            cand = st.session_state.sector_candidates.copy()
            suggestions = cand["raw_label"].apply(suggest_line_item)
            cand["suggested_code"] = [x[0] if x else "غير معروف — راجع يدويًا" for x in suggestions]
            cand["line_item"] = [x[1] if x else raw for x, raw in zip(suggestions, cand["raw_label"])]
            if "value" not in cand.columns:
                cand["value"] = None
            cand["قرار المراجعة"] = cand.apply(lambda r: "قيمة وحيدة — راجعها" if pd.notna(r.get("value")) else "اختار العمود الصحيح من المرشحين", axis=1)
            edited = st.data_editor(cand, use_container_width=True, num_rows="dynamic",
                column_config={"value": st.column_config.NumberColumn("القيمة بعد مراجعة عمودها"), "line_item": st.column_config.TextColumn("البند الموحد"), "period_type": st.column_config.SelectboxColumn("أساس الفترة", options=["سنوي", "ربع سنوي", "تراكمي 6 شهور", "تراكمي 9 شهور", "غير محدد — راجع أساس الفترة"]), "period_start": st.column_config.TextColumn("بداية الفترة (YYYY-MM-DD)")},
                disabled=[c for c in cand.columns if c not in ("line_item", "value", "unit", "currency", "note_ref", "publication_date", "assurance_level", "statement_name", "period_start", "period_type")],
                key="sector_candidate_editor")
            st.caption("لا تحفظ قيمة قبل التأكد من العمود والفترة والوحدة. لو المستند يعرض أكثر من عمود (ربع/تراكمي/مقارن)، حدد القيمة الصحيحة يدويًا.")
            if st.button("فحص وحفظ القيم التي راجعتها"):
                ready=[]
                for _, row in edited.iterrows():
                    if pd.isna(row.get("value")) or not str(row.get("line_item", "")).strip():
                        continue
                    item = row.to_dict()
                    item["value"] = float(row["value"])
                    item["review_status"] = "مراجع يدويًا"
                    if str(item.get("period_type", "")).startswith("غير محدد") or not str(item.get("period_start") or "").strip():
                        continue
                    if item.get("statement_scope", "").startswith("غير محدد"):
                        continue
                    ready.append(item)
                final = pd.DataFrame(ready)
                if final.empty:
                    st.error("مفيش قيم مكتملة صالحة للحفظ، أو نوع القائمة غير محدد.")
                else:
                    issues = validate_observations(final)
                    if not issues.empty:
                        st.error(f"فيه {len(issues)} مشكلة لازم تتصلح قبل الحفظ.")
                        st.dataframe(issues, use_container_width=True, hide_index=True)
                    else:
                        added, total = save_observations(final)
                        st.success(f"تم حفظ {added} سجل جديد. إجمالي قاعدة البيانات: {total}.")

        st.divider()
        st.subheader("4) تغطية قاعدة البيانات حسب البنك")
        records = load_observations()
        if records.empty:
            st.info("لسه مفيش بيانات محفوظة لكل القطاع. ابدأ بفحص البنوك وتنزيل القوائم.")
        else:
            cov = records.groupby(["ticker", "period_type", "statement_scope"], dropna=False).agg(عدد_البنود=("line_item", "count"), عدد_الفترات=("period_end", "nunique")).reset_index()
            st.dataframe(cov, use_container_width=True, hide_index=True)
            st.download_button("تنزيل قاعدة البيانات CSV", records.to_csv(index=False).encode("utf-8-sig"), "egx_banks_financial_data.csv", "text/csv")
        st.subheader("5) فحوص الجودة")
        st.dataframe(quality_checks(records), use_container_width=True, hide_index=True)


        st.divider()
        st.subheader("6) التحليل المالي الذكي لقطاع البنوك")
        analysis_scope = st.radio("نطاق التحليل", ["مجمعة", "مستقلة"], horizontal=True, key="sector_analysis_scope")
        sector_analysis = analyze_sector(records, BANKS, analysis_scope)
        st.dataframe(sector_analysis, use_container_width=True, hide_index=True)
        selected_analysis_bank = st.selectbox("تفاصيل التحليل لبنك", BANKS, format_func=lambda b: f"{b.ticker} — {b.name_ar}", key="analysis_bank")
        analysis = analyze_bank(records, selected_analysis_bank.ticker, analysis_scope)
        if analysis["missing"]:
            st.warning("نواقص تمنع التحليل الكامل: " + "؛ ".join(analysis["missing"]))
        if analysis["metrics"]:
            st.json({"آخر فترة": analysis["period_end"], "المؤشرات": analysis["metrics"], "النمو السنوي": analysis.get("trends", {}), "تحذيرات": analysis["warnings"]}, expanded=False)
        if analysis.get("interpretation"):
            st.info(analysis["interpretation"])
        st.caption("التحليل يستخدم السجلات المراجعة يدويًا أو المعتمدة فقط. النسب التي لا تتوفر لها بنود متطابقة تظهر فارغة ولا يتم تقديرها تخمينًا.")

    with _tabs[2]:

        st.title("💹 محرك القيمة العادلة لقطاع البنوك")
        st.warning("التقييم لا يعمل إلا من بيانات مالية مراجعة يدويًا أو معتمدة، مع سعر سوق موثق. أي مدخل ناقص يمنع إصدار القيمة العادلة.")

        bank_labels = {f"{b.ticker} — {b.name_ar}": b.ticker for b in BANKS}
        selected_label = st.selectbox("اختار البنك", list(bank_labels))
        ticker = bank_labels[selected_label]
        scope = st.radio("نوع القوائم", ["مجمعة", "مستقلة"], horizontal=True)

        if "valuation_candles" not in st.session_state:
            st.session_state.valuation_candles = {}
        if "valuation_price_errors" not in st.session_state:
            st.session_state.valuation_price_errors = {}

        price_col, status_col = st.columns([1, 3])
        with price_col:
            if st.button("جلب آخر إغلاق من Investing.com", type="primary", use_container_width=True):
                try:
                    candle = latest_completed_daily_candle(ticker)
                    st.session_state.valuation_candles[ticker] = candle
                    st.session_state.valuation_price_errors.pop(ticker, None)
                except Exception as exc:
                    st.session_state.valuation_price_errors[ticker] = str(exc)

        candle = st.session_state.valuation_candles.get(ticker)
        with status_col:
            if candle:
                st.success(f"آخر إغلاق: {candle.close:,.2f} جنيه — تاريخ الشمعة: {candle.date} — المصدر: {candle.source}")
            elif ticker in st.session_state.valuation_price_errors:
                st.error(f"تعذر جلب السعر: {st.session_state.valuation_price_errors[ticker]}")
            else:
                st.info("لا يوجد سعر محمل لهذا البنك. اضغط زر جلب آخر إغلاق أولًا.")

        records = load_observations()
        price = float(candle.close) if candle else None
        price_date = candle.date if candle else None

        st.divider()
        st.subheader(f"موقف جاهزية التقييم — كل البنوك ({scope})")
        sector_status = []
        for bank in BANKS:
            check = build_valuation_snapshot(records, bank.ticker, scope, None, None)
            missing = check.get("missing", [])
            sector_status.append({
                "الرمز": bank.ticker,
                "البنك": bank.name_ar,
                "جاهزية البيانات المالية": "جاهز ماليًا" if check.get("financial_ready") else "بيانات ناقصة",
                "الثقة": check.get("confidence", 0),
                "النواقص الأساسية": "؛ ".join(missing[:3]) if missing else "لا توجد نواقص مالية ظاهرة",
            })
        st.dataframe(pd.DataFrame(sector_status), use_container_width=True, hide_index=True)
        st.caption("الجدول يفحص الجاهزية المالية من قاعدة البيانات دون تنزيل أسعار. لا يعني أن البنك جاهز لإصدار قيمة عادلة قبل جلب سعره ومراجعة الافتراضات.")

        snapshot = build_valuation_snapshot(records, ticker, scope, price, price_date)

        st.divider()
        st.subheader("جاهزية البيانات قبل التقييم")
        if not snapshot["ready"]:
            st.error("غير قابل للتقييم حاليًا — لن نستخدم قيمًا افتراضية أو بيانات غير مراجعة.")
            for item in snapshot["missing"]:
                st.write(f"• {item}")
            if not records.empty:
                bank_rows = records[(records.ticker.astype(str).str.upper() == ticker) &
                                    (records.statement_scope.astype(str) == scope)]
                if not bank_rows.empty:
                    st.caption("السجلات المتاحة للبنك والنطاق، وحالة مراجعتها:")
                    cols = [c for c in ["period_end", "period_type", "statement_name", "line_item", "value", "unit", "review_status", "source_document", "source_page"] if c in bank_rows]
                    st.dataframe(bank_rows[cols].sort_values("period_end", ascending=False), use_container_width=True, hide_index=True)
                else:
                    st.info("لا توجد سجلات محفوظة لهذا البنك ونوع القوائم.")
            st.stop()

        m = snapshot["metrics"]
        metric_cols = st.columns(4)
        metric_cols[0].metric("القيمة الدفترية للسهم", f"{m['book_value_per_share']:.2f} جنيه")
        metric_cols[1].metric("ROE محسوب", f"{m['roe']*100:.2f}%")
        metric_cols[2].metric("عدد الأسهم", f"{m['shares_outstanding_m']:,.2f} مليون")
        metric_cols[3].metric("ثقة البيانات", f"{snapshot['confidence']}/100")
        for warning in snapshot["warnings"]:
            st.warning(warning)

        st.subheader("افتراضات التقييم — قابلة للتعديل")
        with st.form("bank_valuation_assumptions"):
            c1, c2, c3, c4 = st.columns(4)
            coe = c1.number_input("تكلفة حقوق الملكية %", 5.0, 60.0, 22.0, 0.5) / 100
            terminal = c2.number_input("النمو النهائي %", 0.0, 15.0, 6.0, 0.5) / 100
            growth = c3.number_input("النمو السنوي الأقصى %", 0.0, 50.0, 12.0, 0.5) / 100
            payout = c4.number_input("نسبة التوزيعات المفترضة %", 0.0, 90.0, 30.0, 1.0) / 100
            margin = st.slider("هامش الأمان لحساب سعر الشراء", 0, 50, 20, 1)
            calculate = st.form_submit_button("احسب القيمة العادلة والسيناريوهات", type="primary")

        if calculate:
            try:
                params = ValuationInputs(
                    book_value_per_share=float(m["book_value_per_share"]),
                    current_price=price,
                    shares_outstanding_m=float(m["shares_outstanding_m"]),
                    roe=float(m["roe"]), cost_of_equity=coe,
                    near_term_growth=growth, terminal_growth=terminal,
                    payout_ratio=payout,
                )
                scenarios = run_three_scenarios(params)
                st.subheader(f"القيمة العادلة الحالية — {ticker}")
                cards = st.columns(3)
                for col, scenario in zip(cards, ["متحفظ", "أساسي", "متفائل"]):
                    val = scenarios[scenario]["current_fair_value"]
                    upside = scenarios[scenario]["current_upside_pct"]
                    col.metric(scenario, f"{val:,.2f} جنيه", f"{upside:+.1f}% مقابل سعر السوق")
                base_fv = scenarios["أساسي"]["current_fair_value"]
                buy_price = base_fv * (1 - margin / 100)
                st.write(f"**سعر الشراء النظري بهامش أمان {margin}%:** {buy_price:,.2f} جنيه")
                st.caption("سعر الشراء النظري ناتج عن خصم هامش الأمان من القيمة العادلة الأساسية، وليس أمر شراء أو توصية تنفيذية.")

                forecast_rows = []
                for scenario, data in scenarios.items():
                    for row in data["forecasts"]:
                        forecast_rows.append({
                            "السيناريو": scenario, "الفترة": f"بعد {row['year']} سنة",
                            "القيمة العادلة المتوقعة": round(row["steady_state_fair_value"], 2),
                            "العائد المحتمل من سعر اليوم %": round(row["price_return_pct"], 2),
                            "القيمة الدفترية المتوقعة": round(row["book_value_per_share"], 2),
                            "ROE المفترض %": round(row["forecast_roe"] * 100, 2),
                        })
                st.subheader("التوقعات بعد سنة وسنتين و3 سنوات")
                st.dataframe(pd.DataFrame(forecast_rows), use_container_width=True, hide_index=True)
                st.caption("النموذج: Multi-stage Residual Income. السيناريوهات تغيّر ROE وتكلفة حقوق الملكية والنمو. لا يشمل العائد توزيعات نقدية مستقبلية.")
                st.session_state[f"valuation_sources_{ticker}_{scope}"] = snapshot["sources"]
            except Exception as exc:
                st.error(f"تعذر حساب القيمة العادلة: {exc}")

        with st.expander("مصادر ومدخلات التقييم التي تم استخدامها"):
            st.dataframe(pd.DataFrame(snapshot["sources"]), use_container_width=True, hide_index=True)
            st.caption("كل قيمة مالية مرتبطة بمستندها ورقم الصفحة ووحدتها. لا تدخل السجلات غير المراجعة في الحساب.")

    with _tabs[3]:

        ROOT=Path(__file__).resolve().parents[1]
        st.title("🏦 جامع ومراجع القوائم المالية")
        st.caption("قاعدة بيانات موحدة لقطاع البنوك. بيانات CIB المرجعية منفصلة، ويمكن رفع ومراجعة مستندات أي بنك من البنوك المدرجة.")

        publication_date=st.text_input("تاريخ النشر/اعتماد القوائم (YYYY-MM-DD) — اتركه فارغًا لو غير معروف",key="cib_publication_date")
        st.subheader("1) قاعدة بداية موثقة من قوائم CIB المنشورة")
        seed = verified_comi_seed()
        st.caption(f"تحتوي النسخة على {len(seed)} قيمة مرجعية مستخرجة من ملفات CIB الرسمية للسنوي 2025 والربع الثالث 2026، مع فصل المجمع والمستقل وفصل ربع 3 شهور عن تراكمي 9 شهور. جميع القيم تحتاج مراجعة واعتماد داخل التطبيق قبل التقييم.")
        if st.button("إضافة البيانات المرجعية الموثقة إلى قاعدة البيانات", type="primary"):
            try:
                issues = validate_observations(seed)
                if not issues.empty:
                    st.error("توقفت الإضافة بسبب فحوص البيانات.")
                    st.dataframe(issues, use_container_width=True, hide_index=True)
                else:
                    added, total = save_observations(seed)
                    st.success(f"تمت إضافة {added} قيمة جديدة. إجمالي قاعدة البيانات: {total}.")
            except Exception as e:
                st.error(f"تعذر إدخال البيانات المرجعية: {e}")
        with st.expander("عرض سجل المصادر المرجعية"):
            st.dataframe(seed[["period_end","period_type","statement_scope","statement_name","line_item","value","unit","source_page","source_document","source_url"]], use_container_width=True, hide_index=True)

        st.divider()
        st.subheader("2) مستندات CIB الرسمية — مسار تجريبي")
        if st.button("اكتشاف أحدث القوائم من موقع CIB",type="primary"):
            try:
                docs=discover_cib_statements()
                st.session_state.cib_docs=[d.__dict__ for d in docs]
                st.success(f"تم العثور على {len(docs)} مستندًا مطابقًا لشروط البحث.")
            except Exception as e: st.error(f"تعذر الاتصال بمكتبة CIB: {e}")
        docs=st.session_state.get("cib_docs",[])
        if docs:
            docdf=pd.DataFrame(docs)
            st.dataframe(docdf[["period_label","period_end","scope","period_type","label","url"]],use_container_width=True,hide_index=True)
            choices={f"{d['period_label']} — {d['scope']} — {d['label']}":d for d in docs}
            chosen=st.selectbox("اختار المستند المراد تنزيله",list(choices))
            if st.button("تنزيل واستخراج الجداول من PDF"):
                d=choices[chosen]
                try:
                    data=download_pdf(d["url"])
                    (ROOT/"data"/"raw").mkdir(parents=True,exist_ok=True)
                    safe=f"COMI_{d['period_label']}_{'CONSOLIDATED' if d['scope']=='مجمعة' else 'STANDALONE'}.pdf"
                    (ROOT/"data"/"raw"/safe).write_bytes(data)
                    meta={"ticker":"COMI","period_end":d["period_end"],"period_type":d["period_type"],"statement_scope":d["scope"],"statement_name":"قوائم مالية","source_name":"CIB Investor Relations","source_url":d["url"],"publication_date":publication_date or None,"assurance_level":"مدققة" if d["period_type"]=="سنوي" else "مراجعة محدودة","value_status":"منشور"}
                    candidates=extract_pdf_candidates(data,safe,meta)
                    st.session_state.extracted_candidates=candidates
                    st.success(f"تم تنزيل المستند واستخراج {len(candidates)} صفًا مرشحًا. لم يتم اعتماد القيم تلقائيًا.")
                except Exception as e: st.error(f"فشل التنزيل أو الاستخراج: {e}")

        st.divider(); st.subheader("3) رفع قوائم أو ملفات بيانات لأي بنك")
        upload=st.file_uploader("ارفع PDF أو CSV أو Excel",type=["pdf","csv","xlsx","xls"],accept_multiple_files=False)
        upload_bank=st.selectbox("البنك صاحب المستند", BANKS, format_func=lambda b: f"{b.ticker} — {b.name_ar}")
        with st.expander("بيانات تعريف المستند المرفوع",expanded=True):
            x1,x2,x3=st.columns(3)
            scope=x1.selectbox("نوع القائمة",["مجمعة","مستقلة"])
            ptype=x2.selectbox("الفترة",["سنوي","ربع سنوي"])
            pend=x3.date_input("نهاية الفترة",value=date(2026,9,30))
            source_url=st.text_input("رابط المصدر الأصلي")
            assurance=st.selectbox("حالة المراجعة",["مدققة","مراجعة محدودة","غير مدققة","غير محدد"])
        if upload and st.button("قراءة الملف المرفوع"):
            meta={"ticker":upload_bank.ticker,"period_end":pend.isoformat(),"period_type":ptype,"statement_scope":scope,"statement_name":"قوائم مالية","source_name":f"{upload_bank.name_en} — ملف مرفوع","source_url":source_url,"publication_date":publication_date or None,"assurance_level":assurance,"value_status":"منشور"}
            try:
                if upload.name.lower().endswith(".pdf"):
                    cand=extract_pdf_candidates(upload.getvalue(),upload.name,meta)
                    st.session_state.extracted_candidates=cand
                else:
                    raw=pd.read_excel(upload) if upload.name.lower().endswith((".xlsx",".xls")) else pd.read_csv(upload)
                    st.session_state.uploaded_table=normalize_uploaded_table(raw,meta)
                st.success("تمت قراءة الملف. راجع البيانات قبل الحفظ.")
            except Exception as e: st.error(f"تعذر قراءة الملف: {e}")

        if "extracted_candidates" in st.session_state and not st.session_state.extracted_candidates.empty:
            st.subheader("4) صفوف مستخرجة — قائمة مراجعة وليست بيانات معتمدة")
            st.caption("حدد اسم البند والقيمة من الصف المستخرج بنفسك. تم إظهار رؤوس الجدول والقيم الخام بجوار بعضها للمساعدة في اختيار العمود الصحيح؛ لا تعتمد قيمة لمجرد ظهورها في الصف.")
            cand=st.session_state.extracted_candidates.copy()
            suggestions=cand["raw_label"].apply(suggest_line_item)
            cand["suggested_code"]=[x[0] if x else "غير معروف — راجع يدويًا" for x in suggestions]
            cand["line_item"]=[x[1] if x else raw for x,raw in zip(suggestions,cand["raw_label"])]
            cand["value"]=None
            edited=st.data_editor(cand,use_container_width=True,num_rows="dynamic",column_config={"value":st.column_config.NumberColumn("القيمة المعتمدة بعد مراجعة العمود"),"line_item":st.column_config.TextColumn("اسم البند الموحد")},disabled=[c for c in cand.columns if c not in ("line_item","value","unit","currency","note_ref","publication_date","assurance_level","statement_name")],key="candidate_editor")
            if st.button("تحقق من الصفوف واحفظ المراجَع منها"):
                ready=[]
                for _,r in edited.iterrows():
                    if pd.isna(r.get("value")) or not str(r.get("line_item","")).strip(): continue
                    row={**r.to_dict(),"value":float(r["value"]),"unit":r.get("unit"),"currency":r.get("currency"),"review_status":"مراجع يدويًا"}
                    ready.append(row)
                final=pd.DataFrame(ready)
                if final.empty: st.error("مفيش صفوف فيها بند وقيمة صالحين للحفظ.")
                else:
                    issues=validate_observations(final)
                    if not issues.empty: st.error(f"فيه {len(issues)} مشكلة لازم تتصلح."); st.dataframe(issues)
                    else:
                        added,total=save_observations(final); st.success(f"تم حفظ {added} سجل جديد. إجمالي السجلات: {total}.")

        if "uploaded_table" in st.session_state:
            st.subheader("مراجعة ملف CSV/Excel")
            table=st.data_editor(st.session_state.uploaded_table,use_container_width=True,num_rows="dynamic",key="upload_table_editor")
            if st.button("تحقق واحفظ ملف البيانات"):
                issues=validate_observations(table)
                if not issues.empty: st.error(f"يوجد {len(issues)} تنبيه/نقص."); st.dataframe(issues)
                else:
                    added,total=save_observations(table); st.success(f"تم حفظ {added} سجل جديد. الإجمالي {total}.")

        st.divider(); st.subheader("4) اشتقاق الربع المستقل من القيم التراكمية")
        records_for_derivation=load_observations()
        if not records_for_derivation.empty:
            flows=records_for_derivation[records_for_derivation.statement_name.astype(str).str.contains("دخل|تدفق|income|cash",case=False,na=False)]
            if not flows.empty:
                d1,d2,d3,d4=st.columns(4)
                d_ticker=d1.selectbox("السهم",sorted(flows.ticker.dropna().unique()),key="derive_ticker")
                d_scope=d2.selectbox("نوع القائمة",sorted(flows[flows.ticker==d_ticker].statement_scope.dropna().unique()),key="derive_scope")
                items=sorted(flows[(flows.ticker==d_ticker)&(flows.statement_scope==d_scope)].line_item.dropna().unique())
                d_item=d3.selectbox("البند",items,key="derive_item")
                d_year=d4.number_input("السنة",min_value=2000,max_value=2100,value=2026,key="derive_year")
                d_quarter=st.selectbox("الربع المراد اشتقاقه",[2,3,4],format_func=lambda q:f"الربع {q}",key="derive_quarter")
                d_statement=st.selectbox("القائمة المالية",sorted(flows[(flows.ticker==d_ticker)&(flows.statement_scope==d_scope)&(flows.line_item==d_item)].statement_name.dropna().unique()),key="derive_statement")
                cumulative_confirm=st.checkbox("أؤكد أن قيمة الفترة الحالية والسابقـة تراكمية منذ بداية السنة المالية، وليست قيمة الربع وحده.",key="cumulative_confirm")
                if st.button("اشتقاق الربع مع الاحتفاظ بمراجع المصدر",disabled=not cumulative_confirm):
                    try:
                        derived=derive_quarter_from_ytd(records_for_derivation,d_ticker,d_scope,d_item,int(d_year),int(d_quarter),d_statement)
                        base=flows[(flows.ticker==d_ticker)&(flows.statement_scope==d_scope)&(flows.line_item==d_item)&(flows.statement_name==d_statement)].iloc[-1].to_dict()
                        base.update(derived)
                        base.update({"period_type":"ربع سنوي","value_status":"مشتق","review_status":"مشتق — يحتاج مراجعة","extraction_method":"YTD/FY subtraction"})
                        st.session_state.derived_observation=base
                    except Exception as e: st.error(f"تعذر الاشتقاق: {e}")
                if st.session_state.get("derived_observation"):
                    derived_df=pd.DataFrame([st.session_state.derived_observation])
                    st.dataframe(derived_df[["ticker","statement_scope","statement_name","line_item","period_start","period_end","value","unit","value_status","derivation_note"]],use_container_width=True,hide_index=True)
                    if st.button("حفظ الربع المشتق",key="save_derived"):
                        issues=validate_observations(derived_df)
                        if not issues.empty: st.error("لا يمكن الحفظ قبل استكمال البيانات."); st.dataframe(issues)
                        else:
                            added,total=save_observations(derived_df); st.success(f"تم حفظ {added} سجل مشتق. راجعه قبل استخدامه في التحليل.")
                            st.session_state.derived_observation=None
            else: st.info("لا توجد حتى الآن بنود قائمة دخل/تدفقات نقدية مؤهلة للاشتقاق.")
        else: st.info("حمّل القوائم واحفظ السجلات أولًا لتفعيل اشتقاق الأرباع.")

        st.divider(); st.subheader("6) فحوص جودة قاعدة البيانات")
        records=load_observations()
        st.dataframe(quality_checks(records),use_container_width=True,hide_index=True)

        st.divider(); st.subheader("7) قاعدة البيانات المالية")
        records=load_observations()
        if records.empty: st.info("قاعدة البيانات لسه فاضية. ابدأ بتنزيل القوائم أو رفعها ومراجعة الصفوف.")
        else:
            st.metric("عدد السجلات المحفوظة",len(records))
            f1,f2=st.columns(2)
            with f1: st.dataframe(records,use_container_width=True,hide_index=True)
            with f2: st.download_button("تنزيل السجلات CSV",records.to_csv(index=False).encode("utf-8-sig"),"egx_banks_financial_observations.csv","text/csv")
            st.caption("المخزن SQLite محلي داخل التطبيق. على Streamlit Cloud قد لا يستمر التخزين بعد إعادة إنشاء البيئة؛ يلزم لاحقًا ربط تخزين دائم.")

with _tabs[1]:

    RAW.mkdir(parents=True, exist_ok=True)
    st.title("🏦 جامع القوائم المالية — قطاع البنوك")
    st.caption("اكتشاف ملفات القوائم الرسمية لكل بنك، تنزيلها، واستخراج الصفوف للمراجعة. لا يتم اعتماد الأرقام تلقائيًا.")

    bank_rows = [{"الرمز": b.ticker, "البنك": b.name_ar, "المصدر المسجل": " | ".join(b.investor_relations_urls), "ملاحظة": b.status_note} for b in BANKS]
    records = load_observations()
    coverage = records.groupby("ticker").size().to_dict() if not records.empty else {}
    c1,c2,c3 = st.columns(3)
    c1.metric("البنوك في سجل التغطية", len(BANKS))
    c2.metric("بنوك لها بيانات محفوظة", sum(1 for b in BANKS if coverage.get(b.ticker, 0) > 0))
    c3.metric("إجمالي السجلات المالية", f"{len(records):,}")
    with st.expander("قائمة البنوك وأكواد التداول المعتمدة داخل المشروع", expanded=False):
        st.dataframe(pd.DataFrame(bank_rows), use_container_width=True, hide_index=True)
        st.info("FAITA فئة تداول بالدولار لنفس بنك فيصل FAIT، وليست بنكًا إضافيًا. NBKE مضاف للمراقبة لأن بعض قوائم القطاع المنشورة تختلف في إدراجه؛ راجع حالة القيد/التصنيف من EGX عند تحديث السجل.")

    st.subheader("1) اكتشاف مستندات القطاع")
    if st.button("فحص جميع البنوك", type="primary"):
        with st.spinner("بيتم فحص صفحات علاقات المستثمرين المسجلة بنكًا بنكًا..."):
            docs, failures = discover_sector_documents()
        st.session_state.sector_docs = docs
        st.session_state.sector_failures = failures
        st.success(f"تم العثور على {len(docs)} مستندًا مرشحًا من {len(BANKS)} بنك.")

    docs = st.session_state.get("sector_docs", [])
    failures = st.session_state.get("sector_failures", [])
    if docs:
        df = pd.DataFrame(docs)
        st.caption("كل صف مستند مرشح من صفحة البنك الرسمية؛ وجود الملف لا يعني اكتمال كل الفترات أو صحة تصنيف مجمع/مستقل.")
        st.dataframe(df[["ticker", "period_label", "period_end", "period_type", "statement_scope", "scope_confidence", "label", "url"]], use_container_width=True, hide_index=True)
        if st.button("تنزيل أرشيف كل ملفات PDF المكتشفة"):
            progress = st.progress(0.0)
            downloaded, download_errors = [], []
            for i, doc in enumerate(docs):
                try:
                    payload = download_bank_pdf(doc["ticker"], doc["url"])
                    scope_tag = "CONSOLIDATED" if doc["statement_scope"] == "مجمعة" else "STANDALONE" if doc["statement_scope"] == "مستقلة" else "UNCLASSIFIED"
                    period_tag = re.sub(r"[^A-Za-z0-9_-]", "_", str(doc.get("period_label") or doc.get("period_end") or "period"))
                    filename = f"{doc['ticker']}_{period_tag}_{scope_tag}.pdf"
                    (RAW / filename).write_bytes(payload)
                    sidecar_meta = dict(doc)
                    if sidecar_meta.get("period_type") != "سنوي":
                        sidecar_meta["period_type"] = "غير محدد — راجع أساس الفترة"
                    (RAW / f"{filename}.json").write_text(json.dumps(sidecar_meta, ensure_ascii=False, indent=2), encoding="utf-8")
                    downloaded.append({"ticker": doc["ticker"], "period": doc.get("period_label"), "scope": doc["statement_scope"], "file": filename})
                except Exception as exc:
                    download_errors.append({"ticker": doc["ticker"], "url": doc["url"], "error": str(exc)})
                progress.progress((i + 1) / max(1, len(docs)))
            st.session_state.bulk_downloaded = downloaded
            st.session_state.bulk_download_errors = download_errors
            st.success(f"تم تنزيل {len(downloaded)} ملف PDF من أصل {len(docs)} مستند مرشح.")
    if st.session_state.get("bulk_downloaded"):
        with st.expander("نتيجة تنزيل الأرشيف", expanded=False):
            st.dataframe(pd.DataFrame(st.session_state.bulk_downloaded), use_container_width=True, hide_index=True)
            if st.session_state.get("bulk_download_errors"):
                st.warning("بعض الروابط لم تسمح بالتنزيل أو لم تكن PDF مباشرًا.")
                st.dataframe(pd.DataFrame(st.session_state.bulk_download_errors), use_container_width=True, hide_index=True)
    if failures:
        st.warning(f"تعذر فحص {len(failures)} بنك/مصدر أو لم يظهر ملف مطابق.")
        st.dataframe(pd.DataFrame(failures), use_container_width=True, hide_index=True)

    st.divider()
    st.subheader("2) تنزيل مستند بنك واستخراج صفوفه")
    selected_bank = st.selectbox("اختار البنك", BANKS, format_func=lambda b: f"{b.ticker} — {b.name_ar}")
    ticker = selected_bank.ticker
    if st.button("اكتشاف مستندات البنك المختار"):
        try:
            found = [d.to_dict() for d in discover_bank_documents(ticker)]
            st.session_state[f"docs_{ticker}"] = found
            st.success(f"تم العثور على {len(found)} مستندًا.")
        except Exception as exc:
            st.error(f"فشل الاكتشاف: {exc}")

    bank_docs = st.session_state.get(f"docs_{ticker}", [])
    if bank_docs:
        labels = {f"{d['period_label']} | {d['statement_scope']} | {d['label']}": d for d in bank_docs}
        chosen_label = st.selectbox("المستند المراد تنزيله", list(labels))
        chosen = labels[chosen_label]
        st.write(f"المصدر: {chosen['source_page']}")
        scope_choice = st.selectbox("تأكيد نوع القائمة قبل الاستخراج", ["مجمعة", "مستقلة", "غير محدد — لا تحفظ قبل المراجعة"], index=0 if chosen["statement_scope"] == "مجمعة" else 1 if chosen["statement_scope"] == "مستقلة" else 2)
        if st.button("تنزيل PDF واستخراج الصفوف المرشحة"):
            try:
                content = download_bank_pdf(ticker, chosen["url"])
                safe_period = re.sub(r"[^A-Za-z0-9_-]", "_", str(chosen.get("period_label") or chosen["period_end"]))
                safe_scope = "CONSOLIDATED" if scope_choice == "مجمعة" else "STANDALONE" if scope_choice == "مستقلة" else "UNCLASSIFIED"
                filename = f"{ticker}_{safe_period}_{safe_scope}.pdf"
                (RAW / filename).write_bytes(content)
                meta = {"ticker": ticker, "period_end": chosen["period_end"], "period_start": None,
                        "period_type": "سنوي" if chosen["period_type"] == "سنوي" else "غير محدد — راجع أساس الفترة",
                        "statement_scope": scope_choice, "statement_name": "قوائم مالية", "source_name": f"{selected_bank.name_en} Investor Relations",
                        "source_url": chosen["url"], "publication_date": None, "assurance_level": "غير محدد", "value_status": "منشور"}
                (RAW / f"{filename}.json").write_text(json.dumps(meta, ensure_ascii=False, indent=2), encoding="utf-8")
                candidates = extract_pdf_candidates(content, filename, meta)
                st.session_state["sector_candidates"] = candidates
                st.session_state["sector_candidates_filename"] = filename
                st.success(f"تم تنزيل الملف واستخراج {len(candidates)} صفًا مرشحًا. راجع البنود والأعمدة قبل اعتماد أي قيمة.")
            except Exception as exc:
                st.error(f"تعذر التنزيل أو الاستخراج: {exc}")

    st.divider()
    st.subheader("استخراج دفعة واحدة من أرشيف البنك")
    local_pdfs = sorted(RAW.glob("*.pdf"))
    st.caption(f"ملفات PDF الموجودة محليًا: {len(local_pdfs)} — لازم يكون لكل ملف ملف JSON جانبي اتولد أثناء التنزيل عشان نحتفظ بالمصدر والنطاق والفترة.")
    if st.button("استخراج كل ملفات PDF المحفوظة", disabled=not local_pdfs):
        batch_frames, batch_errors = [], []
        progress = st.progress(0.0)
        for i, pdf_path in enumerate(local_pdfs):
            sidecar = pdf_path.with_name(pdf_path.name + ".json")
            try:
                if not sidecar.exists():
                    raise ValueError("ملف بيانات المصدر JSON غير موجود؛ أعد تنزيل المستند من التطبيق")
                meta = json.loads(sidecar.read_text(encoding="utf-8"))
                candidates = extract_pdf_candidates(pdf_path.read_bytes(), pdf_path.name, meta)
                if not candidates.empty:
                    batch_frames.append(candidates)
            except Exception as exc:
                batch_errors.append({"الملف": pdf_path.name, "الخطأ": str(exc)})
            progress.progress((i + 1) / max(1, len(local_pdfs)))
        if batch_frames:
            st.session_state.sector_candidates = pd.concat(batch_frames, ignore_index=True)
            st.session_state.sector_candidates_filename = "BATCH_EXTRACTION"
            st.success(f"استخراج {sum(len(x) for x in batch_frames):,} خلية رقمية مرشحة من {len(batch_frames)} ملف.")
        else:
            st.warning("لم يتم استخراج مرشحين. راجع الملفات والأخطاء.")
        if batch_errors:
            st.dataframe(pd.DataFrame(batch_errors), use_container_width=True, hide_index=True)

    if "sector_candidates" in st.session_state and not st.session_state.sector_candidates.empty:
        st.subheader("3) مراجعة القيم المستخرجة")
        cand = st.session_state.sector_candidates.copy()
        suggestions = cand["raw_label"].apply(suggest_line_item)
        cand["suggested_code"] = [x[0] if x else "غير معروف — راجع يدويًا" for x in suggestions]
        cand["line_item"] = [x[1] if x else raw for x, raw in zip(suggestions, cand["raw_label"])]
        if "value" not in cand.columns:
            cand["value"] = None
        cand["قرار المراجعة"] = cand.apply(lambda r: "قيمة وحيدة — راجعها" if pd.notna(r.get("value")) else "اختار العمود الصحيح من المرشحين", axis=1)
        edited = st.data_editor(cand, use_container_width=True, num_rows="dynamic",
            column_config={"value": st.column_config.NumberColumn("القيمة بعد مراجعة عمودها"), "line_item": st.column_config.TextColumn("البند الموحد"), "period_type": st.column_config.SelectboxColumn("أساس الفترة", options=["سنوي", "ربع سنوي", "تراكمي 6 شهور", "تراكمي 9 شهور", "غير محدد — راجع أساس الفترة"]), "period_start": st.column_config.TextColumn("بداية الفترة (YYYY-MM-DD)")},
            disabled=[c for c in cand.columns if c not in ("line_item", "value", "unit", "currency", "note_ref", "publication_date", "assurance_level", "statement_name", "period_start", "period_type")],
            key="sector_candidate_editor")
        st.caption("لا تحفظ قيمة قبل التأكد من العمود والفترة والوحدة. لو المستند يعرض أكثر من عمود (ربع/تراكمي/مقارن)، حدد القيمة الصحيحة يدويًا.")
        if st.button("فحص وحفظ القيم التي راجعتها"):
            ready=[]
            for _, row in edited.iterrows():
                if pd.isna(row.get("value")) or not str(row.get("line_item", "")).strip():
                    continue
                item = row.to_dict()
                item["value"] = float(row["value"])
                item["review_status"] = "مراجع يدويًا"
                if str(item.get("period_type", "")).startswith("غير محدد") or not str(item.get("period_start") or "").strip():
                    continue
                if item.get("statement_scope", "").startswith("غير محدد"):
                    continue
                ready.append(item)
            final = pd.DataFrame(ready)
            if final.empty:
                st.error("مفيش قيم مكتملة صالحة للحفظ، أو نوع القائمة غير محدد.")
            else:
                issues = validate_observations(final)
                if not issues.empty:
                    st.error(f"فيه {len(issues)} مشكلة لازم تتصلح قبل الحفظ.")
                    st.dataframe(issues, use_container_width=True, hide_index=True)
                else:
                    added, total = save_observations(final)
                    st.success(f"تم حفظ {added} سجل جديد. إجمالي قاعدة البيانات: {total}.")

    st.divider()
    st.subheader("4) تغطية قاعدة البيانات حسب البنك")
    records = load_observations()
    if records.empty:
        st.info("لسه مفيش بيانات محفوظة لكل القطاع. ابدأ بفحص البنوك وتنزيل القوائم.")
    else:
        cov = records.groupby(["ticker", "period_type", "statement_scope"], dropna=False).agg(عدد_البنود=("line_item", "count"), عدد_الفترات=("period_end", "nunique")).reset_index()
        st.dataframe(cov, use_container_width=True, hide_index=True)
        st.download_button("تنزيل قاعدة البيانات CSV", records.to_csv(index=False).encode("utf-8-sig"), "egx_banks_financial_data.csv", "text/csv")
    st.subheader("5) فحوص الجودة")
    st.dataframe(quality_checks(records), use_container_width=True, hide_index=True)


    st.divider()
    st.subheader("6) التحليل المالي الذكي لقطاع البنوك")
    analysis_scope = st.radio("نطاق التحليل", ["مجمعة", "مستقلة"], horizontal=True, key="sector_analysis_scope")
    sector_analysis = analyze_sector(records, BANKS, analysis_scope)
    st.dataframe(sector_analysis, use_container_width=True, hide_index=True)
    selected_analysis_bank = st.selectbox("تفاصيل التحليل لبنك", BANKS, format_func=lambda b: f"{b.ticker} — {b.name_ar}", key="analysis_bank")
    analysis = analyze_bank(records, selected_analysis_bank.ticker, analysis_scope)
    if analysis["missing"]:
        st.warning("نواقص تمنع التحليل الكامل: " + "؛ ".join(analysis["missing"]))
    if analysis["metrics"]:
        st.json({"آخر فترة": analysis["period_end"], "المؤشرات": analysis["metrics"], "النمو السنوي": analysis.get("trends", {}), "تحذيرات": analysis["warnings"]}, expanded=False)
    if analysis.get("interpretation"):
        st.info(analysis["interpretation"])
    st.caption("التحليل يستخدم السجلات المراجعة يدويًا أو المعتمدة فقط. النسب التي لا تتوفر لها بنود متطابقة تظهر فارغة ولا يتم تقديرها تخمينًا.")

with _tabs[2]:

    st.title("💹 محرك القيمة العادلة لقطاع البنوك")
    st.warning("التقييم لا يعمل إلا من بيانات مالية مراجعة يدويًا أو معتمدة، مع سعر سوق موثق. أي مدخل ناقص يمنع إصدار القيمة العادلة.")

    bank_labels = {f"{b.ticker} — {b.name_ar}": b.ticker for b in BANKS}
    selected_label = st.selectbox("اختار البنك", list(bank_labels))
    ticker = bank_labels[selected_label]
    scope = st.radio("نوع القوائم", ["مجمعة", "مستقلة"], horizontal=True)

    if "valuation_candles" not in st.session_state:
        st.session_state.valuation_candles = {}
    if "valuation_price_errors" not in st.session_state:
        st.session_state.valuation_price_errors = {}

    price_col, status_col = st.columns([1, 3])
    with price_col:
        if st.button("جلب آخر إغلاق من Investing.com", type="primary", use_container_width=True):
            try:
                candle = latest_completed_daily_candle(ticker)
                st.session_state.valuation_candles[ticker] = candle
                st.session_state.valuation_price_errors.pop(ticker, None)
            except Exception as exc:
                st.session_state.valuation_price_errors[ticker] = str(exc)

    candle = st.session_state.valuation_candles.get(ticker)
    with status_col:
        if candle:
            st.success(f"آخر إغلاق: {candle.close:,.2f} جنيه — تاريخ الشمعة: {candle.date} — المصدر: {candle.source}")
        elif ticker in st.session_state.valuation_price_errors:
            st.error(f"تعذر جلب السعر: {st.session_state.valuation_price_errors[ticker]}")
        else:
            st.info("لا يوجد سعر محمل لهذا البنك. اضغط زر جلب آخر إغلاق أولًا.")

    records = load_observations()
    price = float(candle.close) if candle else None
    price_date = candle.date if candle else None

    st.divider()
    st.subheader(f"موقف جاهزية التقييم — كل البنوك ({scope})")
    sector_status = []
    for bank in BANKS:
        check = build_valuation_snapshot(records, bank.ticker, scope, None, None)
        missing = check.get("missing", [])
        sector_status.append({
            "الرمز": bank.ticker,
            "البنك": bank.name_ar,
            "جاهزية البيانات المالية": "جاهز ماليًا" if check.get("financial_ready") else "بيانات ناقصة",
            "الثقة": check.get("confidence", 0),
            "النواقص الأساسية": "؛ ".join(missing[:3]) if missing else "لا توجد نواقص مالية ظاهرة",
        })
    st.dataframe(pd.DataFrame(sector_status), use_container_width=True, hide_index=True)
    st.caption("الجدول يفحص الجاهزية المالية من قاعدة البيانات دون تنزيل أسعار. لا يعني أن البنك جاهز لإصدار قيمة عادلة قبل جلب سعره ومراجعة الافتراضات.")

    snapshot = build_valuation_snapshot(records, ticker, scope, price, price_date)

    st.divider()
    st.subheader("جاهزية البيانات قبل التقييم")
    if not snapshot["ready"]:
        st.error("غير قابل للتقييم حاليًا — لن نستخدم قيمًا افتراضية أو بيانات غير مراجعة.")
        for item in snapshot["missing"]:
            st.write(f"• {item}")
        if not records.empty:
            bank_rows = records[(records.ticker.astype(str).str.upper() == ticker) &
                                (records.statement_scope.astype(str) == scope)]
            if not bank_rows.empty:
                st.caption("السجلات المتاحة للبنك والنطاق، وحالة مراجعتها:")
                cols = [c for c in ["period_end", "period_type", "statement_name", "line_item", "value", "unit", "review_status", "source_document", "source_page"] if c in bank_rows]
                st.dataframe(bank_rows[cols].sort_values("period_end", ascending=False), use_container_width=True, hide_index=True)
            else:
                st.info("لا توجد سجلات محفوظة لهذا البنك ونوع القوائم.")
        st.stop()

    m = snapshot["metrics"]
    metric_cols = st.columns(4)
    metric_cols[0].metric("القيمة الدفترية للسهم", f"{m['book_value_per_share']:.2f} جنيه")
    metric_cols[1].metric("ROE محسوب", f"{m['roe']*100:.2f}%")
    metric_cols[2].metric("عدد الأسهم", f"{m['shares_outstanding_m']:,.2f} مليون")
    metric_cols[3].metric("ثقة البيانات", f"{snapshot['confidence']}/100")
    for warning in snapshot["warnings"]:
        st.warning(warning)

    st.subheader("افتراضات التقييم — قابلة للتعديل")
    with st.form("bank_valuation_assumptions"):
        c1, c2, c3, c4 = st.columns(4)
        coe = c1.number_input("تكلفة حقوق الملكية %", 5.0, 60.0, 22.0, 0.5) / 100
        terminal = c2.number_input("النمو النهائي %", 0.0, 15.0, 6.0, 0.5) / 100
        growth = c3.number_input("النمو السنوي الأقصى %", 0.0, 50.0, 12.0, 0.5) / 100
        payout = c4.number_input("نسبة التوزيعات المفترضة %", 0.0, 90.0, 30.0, 1.0) / 100
        margin = st.slider("هامش الأمان لحساب سعر الشراء", 0, 50, 20, 1)
        calculate = st.form_submit_button("احسب القيمة العادلة والسيناريوهات", type="primary")

    if calculate:
        try:
            params = ValuationInputs(
                book_value_per_share=float(m["book_value_per_share"]),
                current_price=price,
                shares_outstanding_m=float(m["shares_outstanding_m"]),
                roe=float(m["roe"]), cost_of_equity=coe,
                near_term_growth=growth, terminal_growth=terminal,
                payout_ratio=payout,
            )
            scenarios = run_three_scenarios(params)
            st.subheader(f"القيمة العادلة الحالية — {ticker}")
            cards = st.columns(3)
            for col, scenario in zip(cards, ["متحفظ", "أساسي", "متفائل"]):
                val = scenarios[scenario]["current_fair_value"]
                upside = scenarios[scenario]["current_upside_pct"]
                col.metric(scenario, f"{val:,.2f} جنيه", f"{upside:+.1f}% مقابل سعر السوق")
            base_fv = scenarios["أساسي"]["current_fair_value"]
            buy_price = base_fv * (1 - margin / 100)
            st.write(f"**سعر الشراء النظري بهامش أمان {margin}%:** {buy_price:,.2f} جنيه")
            st.caption("سعر الشراء النظري ناتج عن خصم هامش الأمان من القيمة العادلة الأساسية، وليس أمر شراء أو توصية تنفيذية.")

            forecast_rows = []
            for scenario, data in scenarios.items():
                for row in data["forecasts"]:
                    forecast_rows.append({
                        "السيناريو": scenario, "الفترة": f"بعد {row['year']} سنة",
                        "القيمة العادلة المتوقعة": round(row["steady_state_fair_value"], 2),
                        "العائد المحتمل من سعر اليوم %": round(row["price_return_pct"], 2),
                        "القيمة الدفترية المتوقعة": round(row["book_value_per_share"], 2),
                        "ROE المفترض %": round(row["forecast_roe"] * 100, 2),
                    })
            st.subheader("التوقعات بعد سنة وسنتين و3 سنوات")
            st.dataframe(pd.DataFrame(forecast_rows), use_container_width=True, hide_index=True)
            st.caption("النموذج: Multi-stage Residual Income. السيناريوهات تغيّر ROE وتكلفة حقوق الملكية والنمو. لا يشمل العائد توزيعات نقدية مستقبلية.")
            st.session_state[f"valuation_sources_{ticker}_{scope}"] = snapshot["sources"]
        except Exception as exc:
            st.error(f"تعذر حساب القيمة العادلة: {exc}")

    with st.expander("مصادر ومدخلات التقييم التي تم استخدامها"):
        st.dataframe(pd.DataFrame(snapshot["sources"]), use_container_width=True, hide_index=True)
        st.caption("كل قيمة مالية مرتبطة بمستندها ورقم الصفحة ووحدتها. لا تدخل السجلات غير المراجعة في الحساب.")

with _tabs[3]:

    ROOT=Path(__file__).resolve().parents[1]
    st.title("🏦 جامع ومراجع القوائم المالية")
    st.caption("قاعدة بيانات موحدة لقطاع البنوك. بيانات CIB المرجعية منفصلة، ويمكن رفع ومراجعة مستندات أي بنك من البنوك المدرجة.")

    publication_date=st.text_input("تاريخ النشر/اعتماد القوائم (YYYY-MM-DD) — اتركه فارغًا لو غير معروف",key="cib_publication_date")
    st.subheader("1) قاعدة بداية موثقة من قوائم CIB المنشورة")
    seed = verified_comi_seed()
    st.caption(f"تحتوي النسخة على {len(seed)} قيمة مرجعية مستخرجة من ملفات CIB الرسمية للسنوي 2025 والربع الثالث 2026، مع فصل المجمع والمستقل وفصل ربع 3 شهور عن تراكمي 9 شهور. جميع القيم تحتاج مراجعة واعتماد داخل التطبيق قبل التقييم.")
    if st.button("إضافة البيانات المرجعية الموثقة إلى قاعدة البيانات", type="primary"):
        try:
            issues = validate_observations(seed)
            if not issues.empty:
                st.error("توقفت الإضافة بسبب فحوص البيانات.")
                st.dataframe(issues, use_container_width=True, hide_index=True)
            else:
                added, total = save_observations(seed)
                st.success(f"تمت إضافة {added} قيمة جديدة. إجمالي قاعدة البيانات: {total}.")
        except Exception as e:
            st.error(f"تعذر إدخال البيانات المرجعية: {e}")
    with st.expander("عرض سجل المصادر المرجعية"):
        st.dataframe(seed[["period_end","period_type","statement_scope","statement_name","line_item","value","unit","source_page","source_document","source_url"]], use_container_width=True, hide_index=True)

    st.divider()
    st.subheader("2) مستندات CIB الرسمية — مسار تجريبي")
    if st.button("اكتشاف أحدث القوائم من موقع CIB",type="primary"):
        try:
            docs=discover_cib_statements()
            st.session_state.cib_docs=[d.__dict__ for d in docs]
            st.success(f"تم العثور على {len(docs)} مستندًا مطابقًا لشروط البحث.")
        except Exception as e: st.error(f"تعذر الاتصال بمكتبة CIB: {e}")
    docs=st.session_state.get("cib_docs",[])
    if docs:
        docdf=pd.DataFrame(docs)
        st.dataframe(docdf[["period_label","period_end","scope","period_type","label","url"]],use_container_width=True,hide_index=True)
        choices={f"{d['period_label']} — {d['scope']} — {d['label']}":d for d in docs}
        chosen=st.selectbox("اختار المستند المراد تنزيله",list(choices))
        if st.button("تنزيل واستخراج الجداول من PDF"):
            d=choices[chosen]
            try:
                data=download_pdf(d["url"])
                (ROOT/"data"/"raw").mkdir(parents=True,exist_ok=True)
                safe=f"COMI_{d['period_label']}_{'CONSOLIDATED' if d['scope']=='مجمعة' else 'STANDALONE'}.pdf"
                (ROOT/"data"/"raw"/safe).write_bytes(data)
                meta={"ticker":"COMI","period_end":d["period_end"],"period_type":d["period_type"],"statement_scope":d["scope"],"statement_name":"قوائم مالية","source_name":"CIB Investor Relations","source_url":d["url"],"publication_date":publication_date or None,"assurance_level":"مدققة" if d["period_type"]=="سنوي" else "مراجعة محدودة","value_status":"منشور"}
                candidates=extract_pdf_candidates(data,safe,meta)
                st.session_state.extracted_candidates=candidates
                st.success(f"تم تنزيل المستند واستخراج {len(candidates)} صفًا مرشحًا. لم يتم اعتماد القيم تلقائيًا.")
            except Exception as e: st.error(f"فشل التنزيل أو الاستخراج: {e}")

    st.divider(); st.subheader("3) رفع قوائم أو ملفات بيانات لأي بنك")
    upload=st.file_uploader("ارفع PDF أو CSV أو Excel",type=["pdf","csv","xlsx","xls"],accept_multiple_files=False)
    upload_bank=st.selectbox("البنك صاحب المستند", BANKS, format_func=lambda b: f"{b.ticker} — {b.name_ar}")
    with st.expander("بيانات تعريف المستند المرفوع",expanded=True):
        x1,x2,x3=st.columns(3)
        scope=x1.selectbox("نوع القائمة",["مجمعة","مستقلة"])
        ptype=x2.selectbox("الفترة",["سنوي","ربع سنوي"])
        pend=x3.date_input("نهاية الفترة",value=date(2026,9,30))
        source_url=st.text_input("رابط المصدر الأصلي")
        assurance=st.selectbox("حالة المراجعة",["مدققة","مراجعة محدودة","غير مدققة","غير محدد"])
    if upload and st.button("قراءة الملف المرفوع"):
        meta={"ticker":upload_bank.ticker,"period_end":pend.isoformat(),"period_type":ptype,"statement_scope":scope,"statement_name":"قوائم مالية","source_name":f"{upload_bank.name_en} — ملف مرفوع","source_url":source_url,"publication_date":publication_date or None,"assurance_level":assurance,"value_status":"منشور"}
        try:
            if upload.name.lower().endswith(".pdf"):
                cand=extract_pdf_candidates(upload.getvalue(),upload.name,meta)
                st.session_state.extracted_candidates=cand
            else:
                raw=pd.read_excel(upload) if upload.name.lower().endswith((".xlsx",".xls")) else pd.read_csv(upload)
                st.session_state.uploaded_table=normalize_uploaded_table(raw,meta)
            st.success("تمت قراءة الملف. راجع البيانات قبل الحفظ.")
        except Exception as e: st.error(f"تعذر قراءة الملف: {e}")

    if "extracted_candidates" in st.session_state and not st.session_state.extracted_candidates.empty:
        st.subheader("4) صفوف مستخرجة — قائمة مراجعة وليست بيانات معتمدة")
        st.caption("حدد اسم البند والقيمة من الصف المستخرج بنفسك. تم إظهار رؤوس الجدول والقيم الخام بجوار بعضها للمساعدة في اختيار العمود الصحيح؛ لا تعتمد قيمة لمجرد ظهورها في الصف.")
        cand=st.session_state.extracted_candidates.copy()
        suggestions=cand["raw_label"].apply(suggest_line_item)
        cand["suggested_code"]=[x[0] if x else "غير معروف — راجع يدويًا" for x in suggestions]
        cand["line_item"]=[x[1] if x else raw for x,raw in zip(suggestions,cand["raw_label"])]
        cand["value"]=None
        edited=st.data_editor(cand,use_container_width=True,num_rows="dynamic",column_config={"value":st.column_config.NumberColumn("القيمة المعتمدة بعد مراجعة العمود"),"line_item":st.column_config.TextColumn("اسم البند الموحد")},disabled=[c for c in cand.columns if c not in ("line_item","value","unit","currency","note_ref","publication_date","assurance_level","statement_name")],key="candidate_editor")
        if st.button("تحقق من الصفوف واحفظ المراجَع منها"):
            ready=[]
            for _,r in edited.iterrows():
                if pd.isna(r.get("value")) or not str(r.get("line_item","")).strip(): continue
                row={**r.to_dict(),"value":float(r["value"]),"unit":r.get("unit"),"currency":r.get("currency"),"review_status":"مراجع يدويًا"}
                ready.append(row)
            final=pd.DataFrame(ready)
            if final.empty: st.error("مفيش صفوف فيها بند وقيمة صالحين للحفظ.")
            else:
                issues=validate_observations(final)
                if not issues.empty: st.error(f"فيه {len(issues)} مشكلة لازم تتصلح."); st.dataframe(issues)
                else:
                    added,total=save_observations(final); st.success(f"تم حفظ {added} سجل جديد. إجمالي السجلات: {total}.")

    if "uploaded_table" in st.session_state:
        st.subheader("مراجعة ملف CSV/Excel")
        table=st.data_editor(st.session_state.uploaded_table,use_container_width=True,num_rows="dynamic",key="upload_table_editor")
        if st.button("تحقق واحفظ ملف البيانات"):
            issues=validate_observations(table)
            if not issues.empty: st.error(f"يوجد {len(issues)} تنبيه/نقص."); st.dataframe(issues)
            else:
                added,total=save_observations(table); st.success(f"تم حفظ {added} سجل جديد. الإجمالي {total}.")

    st.divider(); st.subheader("4) اشتقاق الربع المستقل من القيم التراكمية")
    records_for_derivation=load_observations()
    if not records_for_derivation.empty:
        flows=records_for_derivation[records_for_derivation.statement_name.astype(str).str.contains("دخل|تدفق|income|cash",case=False,na=False)]
        if not flows.empty:
            d1,d2,d3,d4=st.columns(4)
            d_ticker=d1.selectbox("السهم",sorted(flows.ticker.dropna().unique()),key="derive_ticker")
            d_scope=d2.selectbox("نوع القائمة",sorted(flows[flows.ticker==d_ticker].statement_scope.dropna().unique()),key="derive_scope")
            items=sorted(flows[(flows.ticker==d_ticker)&(flows.statement_scope==d_scope)].line_item.dropna().unique())
            d_item=d3.selectbox("البند",items,key="derive_item")
            d_year=d4.number_input("السنة",min_value=2000,max_value=2100,value=2026,key="derive_year")
            d_quarter=st.selectbox("الربع المراد اشتقاقه",[2,3,4],format_func=lambda q:f"الربع {q}",key="derive_quarter")
            d_statement=st.selectbox("القائمة المالية",sorted(flows[(flows.ticker==d_ticker)&(flows.statement_scope==d_scope)&(flows.line_item==d_item)].statement_name.dropna().unique()),key="derive_statement")
            cumulative_confirm=st.checkbox("أؤكد أن قيمة الفترة الحالية والسابقـة تراكمية منذ بداية السنة المالية، وليست قيمة الربع وحده.",key="cumulative_confirm")
            if st.button("اشتقاق الربع مع الاحتفاظ بمراجع المصدر",disabled=not cumulative_confirm):
                try:
                    derived=derive_quarter_from_ytd(records_for_derivation,d_ticker,d_scope,d_item,int(d_year),int(d_quarter),d_statement)
                    base=flows[(flows.ticker==d_ticker)&(flows.statement_scope==d_scope)&(flows.line_item==d_item)&(flows.statement_name==d_statement)].iloc[-1].to_dict()
                    base.update(derived)
                    base.update({"period_type":"ربع سنوي","value_status":"مشتق","review_status":"مشتق — يحتاج مراجعة","extraction_method":"YTD/FY subtraction"})
                    st.session_state.derived_observation=base
                except Exception as e: st.error(f"تعذر الاشتقاق: {e}")
            if st.session_state.get("derived_observation"):
                derived_df=pd.DataFrame([st.session_state.derived_observation])
                st.dataframe(derived_df[["ticker","statement_scope","statement_name","line_item","period_start","period_end","value","unit","value_status","derivation_note"]],use_container_width=True,hide_index=True)
                if st.button("حفظ الربع المشتق",key="save_derived"):
                    issues=validate_observations(derived_df)
                    if not issues.empty: st.error("لا يمكن الحفظ قبل استكمال البيانات."); st.dataframe(issues)
                    else:
                        added,total=save_observations(derived_df); st.success(f"تم حفظ {added} سجل مشتق. راجعه قبل استخدامه في التحليل.")
                        st.session_state.derived_observation=None
        else: st.info("لا توجد حتى الآن بنود قائمة دخل/تدفقات نقدية مؤهلة للاشتقاق.")
    else: st.info("حمّل القوائم واحفظ السجلات أولًا لتفعيل اشتقاق الأرباع.")

    st.divider(); st.subheader("6) فحوص جودة قاعدة البيانات")
    records=load_observations()
    st.dataframe(quality_checks(records),use_container_width=True,hide_index=True)

    st.divider(); st.subheader("7) قاعدة البيانات المالية")
    records=load_observations()
    if records.empty: st.info("قاعدة البيانات لسه فاضية. ابدأ بتنزيل القوائم أو رفعها ومراجعة الصفوف.")
    else:
        st.metric("عدد السجلات المحفوظة",len(records))
        f1,f2=st.columns(2)
        with f1: st.dataframe(records,use_container_width=True,hide_index=True)
        with f2: st.download_button("تنزيل السجلات CSV",records.to_csv(index=False).encode("utf-8-sig"),"egx_banks_financial_observations.csv","text/csv")
        st.caption("المخزن SQLite محلي داخل التطبيق. على Streamlit Cloud قد لا يستمر التخزين بعد إعادة إنشاء البيئة؛ يلزم لاحقًا ربط تخزين دائم.")
