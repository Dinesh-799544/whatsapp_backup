"""
SRJBTK - Pure Python WhatsApp Pilgrim Registration Parser (UAT)

Reads raw WhatsApp messages from `darshanmanagement.warequests`, parses them
in pure Python (no LLMs/agents), resolves master IDs from PostgreSQL:
  - Service ('Darshan' | 'Aarti') & Service Type ID (Aarti=1, Darshan=2)
  - Slot ID & Slot Name (Darshan slots / Aarti slots)
  - Service Date (DATE)
  - Pilgrim details (name, age, gender, is_primary, idprooftypeid, idprooftypeno, mobile)
  - State ID (statemaster) & District ID (districtmaster)
  - Created By (resolved from darshanmanagement.wareferralcontacts)
  - Remarks (full raw WhatsApp message in warequestsparsed; 'parsed' or error in warequests)
and inserts the parsed pilgrim rows into `darshanmanagement.warequestsparsed`.
"""
import logging
import os
import re
import uuid
from datetime import date, datetime, time
from difflib import SequenceMatcher
from typing import Any, Dict, List, Optional, Tuple
from urllib.parse import quote_plus

try:
    from dotenv import load_dotenv
    load_dotenv()
except ImportError:
    pass

from sqlalchemy import MetaData, String, Table, cast, create_engine, exists, select, text

log = logging.getLogger("srjbtk.registration")
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")

# --------------------------------------------------------------------------
# Database Configuration (UAT - OLS_UAT)
# --------------------------------------------------------------------------
DB_USER = os.getenv("DB_USER", "python_ai_user")
DB_PASSWORD = os.getenv("DB_PASSWORD", "Srjbtk@pyth0n#")
DB_HOST = os.getenv(
    "DB_HOST",
    "srjbtk-online-uat-ols-admin-db-instance.cpxxvzmvl3lc.ap-south-1.rds.amazonaws.com",
)
DB_PORT = os.getenv("DB_PORT", "5432")
DB_NAME = os.getenv("DB_NAME", "OLS_UAT")
WA_DB_NAME = os.getenv("WA_DB_NAME", "countermanagement_UAT")
DB_SCHEMA = os.getenv("DB_SCHEMA", "darshanmanagement")

def _pg_url(db_name: str) -> str:
    return (
        f"postgresql+psycopg2://{quote_plus(DB_USER)}:{quote_plus(DB_PASSWORD)}"
        f"@{DB_HOST}:{DB_PORT}/{db_name}"
    )


DATABASE_URL = os.getenv("DATABASE_URL", _pg_url(DB_NAME))
WA_DATABASE_URL = os.getenv("WA_DATABASE_URL", _pg_url(WA_DB_NAME))

engine = create_engine(DATABASE_URL, future=True, pool_pre_ping=True)
wa_engine = create_engine(WA_DATABASE_URL, future=True, pool_pre_ping=True)


# --------------------------------------------------------------------------
# Normalizers & Extractors
# --------------------------------------------------------------------------
def _clean(v: Any) -> Optional[str]:
    if v is None:
        return None
    s = re.sub(r"\s+", " ", str(v)).strip()
    return s or None


def _norm_key(s: str) -> str:
    return re.sub(r"[^a-z0-9]", "", s.lower())


def norm_name(v: Any) -> Tuple[Optional[str], Optional[str]]:
    v = _clean(v)
    if not v:
        return None, "name is missing"
    v = re.sub(r"^\d+\s*[.)]\s*", "", v)
    if len(v) < 2 or re.search(r"\d", v):
        return None, "name is invalid"
    return v, None


def norm_age(v: Any) -> Tuple[Optional[int], Optional[str]]:
    v = _clean(v)
    if not v:
        return None, "age is missing"
    m = re.search(r"\d{1,3}", v)
    if not m or not (0 <= int(m.group()) <= 120):
        return None, "age is invalid"
    return int(m.group()), None


def norm_gender(v: Any) -> Tuple[Optional[str], Optional[str]]:
    v = _clean(v)
    if not v:
        return None, "gender is missing"
    k = v.lower().strip(". ")
    if k in ("m", "male", "man", "boy"):
        return "Male", None
    if k in ("f", "female", "woman", "girl"):
        return "Female", None
    if k in ("o", "other", "others", "t", "transgender"):
        return "Other", None
    return None, "gender is invalid (use Male/Female/Other)"


def norm_aadhaar(v: Any, required: bool = False) -> Tuple[Optional[str], Optional[str]]:
    v = _clean(v)
    if not v:
        return (None, "Aadhaar number is missing") if required else (None, None)
    m = re.search(r"(?<!\d)(\d{4}[\s-]?\d{4}[\s-]?\d{4})(?!\d)", v)
    d = re.sub(r"[\s-]", "", m.group(1) if m else v)
    if not re.fullmatch(r"\d{12}", d):
        return None, "Aadhaar must be exactly 12 digits"
    return d, None


_ID_PROOF_TYPE_MAP = {
    "aadhaar": 1,
    "driving_license": 4,
    "passport": 7,
    "voter_id": 9,
}

_ID_PROOF_KEYWORDS = (
    (1, re.compile(r"\b(aadhaar|aadhar|adhaar|uid)\b(?:\s*(?:card|no|number))?", re.I)),
    (4, re.compile(r"\b(driving\s*licen[cs]e|dl)\b(?:\s*(?:no|number))?", re.I)),
    (7, re.compile(r"\b(passport)\b(?:\s*(?:no|number))?", re.I)),
    (9, re.compile(r"\b(voter\s*id|epic|voter\s*card)\b(?:\s*(?:card|no|number))?", re.I)),
)


def _detect_id_proof_type(text_val: Optional[str]) -> Optional[int]:
    if not text_val:
        return None
    s = str(text_val).strip()
    if s in _ID_PROOF_TYPE_MAP:
        return _ID_PROOF_TYPE_MAP[s]
    if s.isdigit() and int(s) in (1, 4, 7, 9):
        return int(s)
    for type_id, pattern in _ID_PROOF_KEYWORDS:
        if pattern.search(s):
            return type_id
    return None


def norm_id_proof(
    id_type_hint: Any,
    id_value: Any,
    required: bool = False,
) -> Tuple[Optional[int], Optional[str], Optional[str]]:
    """
    Normalize ID proof type ID and ID proof number.
    Mapping:
      1 = Aadhaar Card
      4 = Driving License
      7 = Passport
      9 = Voter ID Card
    Returns (id_proof_type_id, id_proof_no, error_message).
    """
    raw_val = _clean(id_value)
    type_id = _detect_id_proof_type(id_type_hint)

    if not raw_val:
        if required:
            return None, None, "ID proof number is missing"
        return type_id, None, None

    if type_id is None:
        type_id = _detect_id_proof_type(raw_val)

    # Strip any embedded type label prefix from the value (e.g. "Passport - A1234567")
    cleaned_val = raw_val
    for _, pattern in _ID_PROOF_KEYWORDS:
        cleaned_val = pattern.sub("", cleaned_val)
    cleaned_val = re.sub(r"^[\s:\-–—]+", "", cleaned_val).strip()

    # Infer type from number pattern if still unknown
    if type_id is None:
        digits_only = re.sub(r"[\s-]", "", cleaned_val)
        compact_alnum = re.sub(r"[\s-]", "", cleaned_val).upper()
        if re.fullmatch(r"\d{12}", digits_only):
            type_id = 1
        elif re.fullmatch(r"[A-Z]{3}\d{7}", compact_alnum):
            type_id = 9
        elif re.fullmatch(r"[A-Z]\d{7}", compact_alnum):
            type_id = 7
        elif re.fullmatch(r"[A-Z]{2}\d{2}[A-Z0-9]{4,}", compact_alnum):
            type_id = 4

    if type_id == 1:
        num, err = norm_aadhaar(cleaned_val, required=True)
        return (1, num, None) if not err else (1, None, err)

    compact = re.sub(r"[\s-]", "", cleaned_val).upper()
    if type_id == 4:
        if not re.fullmatch(r"[A-Z0-9]{8,20}", compact) or not re.search(r"\d", compact):
            return 4, None, "Driving License number is invalid"
        return 4, compact, None
    if type_id == 7:
        if not re.fullmatch(r"[A-Z0-9]{6,15}", compact) or not re.search(r"\d", compact):
            return 7, None, "Passport number is invalid"
        return 7, compact, None
    if type_id == 9:
        if not re.fullmatch(r"[A-Z0-9]{6,15}", compact) or not re.search(r"\d", compact):
            return 9, None, "Voter ID number is invalid"
        return 9, compact, None

    return None, None, "ID proof type is invalid (use Aadhaar Card, Driving License, Passport, or Voter ID Card)"


def norm_phone(v: Any) -> Tuple[Optional[str], Optional[str]]:
    v = _clean(v)
    if not v:
        return None, None
    # Match a 10-digit Indian mobile even if multiple numbers or labels are on the same line
    compact = re.sub(r"(?<=\d)\s+(?=\d)", "", v)
    m = re.search(r"(?<!\d)(?:\+?91[\s-]?)?0?([6-9]\d{9})(?!\d)", compact)
    if m:
        return m.group(1), None
    d = re.sub(r"\D", "", v)
    if len(d) == 12 and d.startswith("91"):
        d = d[2:]
    if len(d) == 11 and d.startswith("0"):
        d = d[1:]
    if not re.fullmatch(r"[6-9]\d{9}", d):
        return None, "mobile number is invalid"
    return d, None


_DATE_FORMATS = (
    "%d/%m/%Y", "%d-%m-%Y", "%d.%m.%Y",
    "%Y-%m-%d", "%Y/%m/%d", "%Y.%m.%d",
    "%d/%m/%y", "%d-%m-%y", "%d.%m.%y",
    "%m/%d/%Y", "%m-%d-%Y",
    "%d %b %Y", "%d %B %Y", "%d-%b-%Y", "%d-%B-%Y",
    "%b %d %Y", "%B %d %Y", "%b %d, %Y", "%B %d, %Y",
)

_DATE_IN_TEXT_RE = re.compile(
    r"\b(?:\d{4}\s*[-/.]\s*\d{1,2}\s*[-/.]\s*\d{1,2}"
    r"|\d{1,2}\s*[-/.]\s*\d{1,2}\s*[-/.]\s*\d{2,4}"
    r"|\d{1,2}(?:st|nd|rd|th)?[\s,-]+(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*[\s,-]+\d{2,4}"
    r"|(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*\s+\d{1,2}(?:st|nd|rd|th)?[\s,]+\d{2,4})\b",
    re.I,
)


def norm_date(v: Any) -> Tuple[Optional[date], Optional[str]]:
    v = _clean(v)
    if not v:
        return None, None
    # If date is embedded inside a longer string (e.g. "Darshan Ramlala 28/01/2026")
    m = _DATE_IN_TEXT_RE.search(v)
    candidate = m.group(0) if m else v
    candidate = re.sub(r"\s*([/-])\s*", r"\1", candidate)
    candidate = re.sub(r"(\d{1,2})(?:st|nd|rd|th)\b", r"\1", candidate, flags=re.I)
    candidate = re.sub(r"\s+", " ", candidate.replace("Sept", "Sep").replace("sept", "sep")).strip()
    for fmt in _DATE_FORMATS:
        try:
            return datetime.strptime(candidate, fmt).date(), None
        except ValueError:
            continue
    return None, "service date is invalid"


# --------------------------------------------------------------------------
# Time / Slot parsing helpers
# --------------------------------------------------------------------------
_TIME_TOKEN_RE = re.compile(r"(\d{1,2})(?::(\d{2}))?\s*(am|pm)?", re.I)
_SLOT_RANGE_RE = re.compile(
    r"(\d{1,2}(?::\d{2})?\s*(?:am|pm)?)\s*(?:to|-|–|—)\s*(\d{1,2}(?::\d{2})?\s*(?:am|pm)?)",
    re.I,
)
_SINGLE_TIME_LINE_RE = re.compile(
    r"^\s*(\d{1,2})(?::(\d{2}))\s*(am|pm)?\s*$|^\s*(\d{1,2})(?::(\d{2}))?\s*(am|pm)\s*$",
    re.I,
)


def _to_24h(hour: int, minute: int, ampm: Optional[str]) -> Tuple[int, int]:
    if ampm:
        ap = ampm.lower()
        if ap == "am":
            hour = 0 if hour == 12 else hour
        elif ap == "pm":
            hour = hour if hour == 12 else hour + 12
    return hour % 24, minute


def _parse_slot_times(text_val: str) -> Tuple[Optional[Tuple[int, int]], Optional[Tuple[int, int]]]:
    """Extract (start_24h, end_24h) or (single_24h, None) from a slot string."""
    s = _clean(text_val)
    if not s:
        return None, None
    m = _SLOT_RANGE_RE.search(s)
    if m:
        t1 = _TIME_TOKEN_RE.search(m.group(1))
        t2 = _TIME_TOKEN_RE.search(m.group(2))
        if t1 and t2:
            h1, m1, ap1 = int(t1.group(1)), int(t1.group(2) or 0), t1.group(3)
            h2, m2, ap2 = int(t2.group(1)), int(t2.group(2) or 0), t2.group(3)
            # Infer missing AM/PM on start from end (e.g. "11 to 12 Am" or "7 to 8 pm")
            if not ap1 and ap2:
                ap1 = "am" if (ap2.lower() == "pm" and h1 == 11 and h2 == 12) else ap2
            return _to_24h(h1, m1, ap1), _to_24h(h2, m2, ap2)
    m_single = _TIME_TOKEN_RE.search(s)
    if m_single:
        h, mn, ap = int(m_single.group(1)), int(m_single.group(2) or 0), m_single.group(3)
        return _to_24h(h, mn, ap), None
    return None, None


def _time_from_db(val: Any) -> Optional[Tuple[int, int]]:
    if val is None:
        return None
    if isinstance(val, time):
        return (val.hour, val.minute)
    if isinstance(val, datetime):
        return (val.hour, val.minute)
    m = _TIME_TOKEN_RE.search(str(val))
    if not m:
        return None
    return _to_24h(int(m.group(1)), int(m.group(2) or 0), m.group(3))


_STATE_ALIASES = {
    "orissa": "odisha",
    "od": "odisha",
    "or": "odisha",
    "pondicherry": "puducherry",
    "uttaranchal": "uttarakhand",
    "uk": "uttarakhand",
    "up": "uttar pradesh",
    "mp": "madhya pradesh",
    "ap": "andhra pradesh",
    "ts": "telangana",
    "tg": "telangana",
    "tn": "tamil nadu",
    "mh": "maharashtra",
    "wb": "west bengal",
    "dl": "delhi",
    "rj": "rajasthan",
    "gj": "gujarat",
    "ka": "karnataka",
    "kl": "kerala",
    "pb": "punjab",
    "hr": "haryana",
    "br": "bihar",
    "jh": "jharkhand",
    "cg": "chhattisgarh",
    "hp": "himachal pradesh",
    "jk": "jammu and kashmir",
    "ga": "goa",
    "as": "assam",
}

_DISTRICT_ALIASES = {
    "khurda": "khordha",
    "bangalore": "bengaluru",
    "bangaloreurban": "bengaluru urban",
    "bangalorerural": "bengaluru rural",
    "allahabad": "prayagraj",
    "benaras": "varanasi",
    "banaras": "varanasi",
    "faizabad": "ayodhya",
    "trichy": "tiruchirappalli",
    "calcutta": "kolkata",
    "bombay": "mumbai",
    "madras": "chennai",
    "poona": "pune",
    "baroda": "vadodara",
    "trivandrum": "thiruvananthapuram",
    "cochin": "ernakulam",
    "mysore": "mysuru",
    "mangalore": "dakshina kannada",
    "belgaum": "belagavi",
    "gulbarga": "kalaburagi",
    "shimoga": "shivamogga",
    "gurgaon": "gurugram",
    "alleppey": "alappuzha",
    "quilon": "kollam",
    "trichur": "thrissur",
    "palghat": "palakkad",
    "cuddapah": "ysr",
    "vizag": "visakhapatnam",
    "balasore": "baleshwar",
}


def _skeleton(s: str) -> str:
    """Consonant-skeleton for Indian phonetic spelling variations (e.g. Khurda <-> Khordha)."""
    if not s:
        return ""
    head, tail = s[0], re.sub(r"[aeiou]", "", s[1:])
    return re.sub(r"(.)\1+", r"\1", head + tail)


def _best_fuzzy_match(
    query: str,
    rows: List[Dict[str, Any]],
    name_col: str,
    aliases: Optional[Dict[str, str]] = None,
    threshold: float = 0.72,
) -> Optional[Dict[str, Any]]:
    """
    Secure, deterministic Python similarity search using difflib.SequenceMatcher
    combined with phonetic consonant-skeleton similarity and alias normalization.
    """
    raw_low = query.strip().lower()
    norm_raw = _norm_key(raw_low)
    if aliases:
        mapped = aliases.get(raw_low) or aliases.get(norm_raw)
        if mapped:
            norm_raw = _norm_key(mapped)
    if not norm_raw:
        return None

    # 1. Exact normalized match
    for r in rows:
        if _norm_key(r.get(name_col) or "") == norm_raw:
            return r

    # 2. Similarity scoring (SequenceMatcher + consonant skeleton + substring bonus)
    q_skel = _skeleton(norm_raw)
    best_row, best_score = None, 0.0
    for r in rows:
        cand_key = _norm_key(r.get(name_col) or "")
        if not cand_key:
            continue
        seq_ratio = SequenceMatcher(None, norm_raw, cand_key).ratio()
        skel_ratio = SequenceMatcher(None, q_skel, _skeleton(cand_key)).ratio()
        sub_bonus = 0.08 if len(norm_raw) >= 4 and (norm_raw in cand_key or cand_key in norm_raw) else 0.0
        score = min(1.0, 0.65 * seq_ratio + 0.35 * skel_ratio + sub_bonus)
        if score > best_score:
            best_score = score
            best_row = r

    return best_row if best_row and best_score >= threshold else None


# --------------------------------------------------------------------------
# Master Lookup Cache (PostgreSQL)
# --------------------------------------------------------------------------
class MasterLookup:
    """Loads & matches Darshan/Aarti types, slots, states, and districts from DB."""

    def __init__(self, db_engine=None):
        self.engine = db_engine
        self.schema = DB_SCHEMA
        self.darshan_types: List[Dict[str, Any]] = []
        self.darshan_slots: List[Dict[str, Any]] = []
        self.aarti_types: List[Dict[str, Any]] = []
        self.aarti_slots: List[Dict[str, Any]] = []
        self.states: List[Dict[str, Any]] = []
        self.districts_by_state: Dict[int, List[Dict[str, Any]]] = {}
        self._loaded = False

    def _detect_source(self):
        """Find which DB (countermanagement_UAT or OLS_UAT) and schema holds the master tables."""
        candidates = []
        if self.engine is not None:
            candidates.append(self.engine)
        candidates.extend([_get_wa_engine(), engine])

        seen = set()
        for eng in candidates:
            key = str(eng.url)
            if key in seen:
                continue
            seen.add(key)
            try:
                with eng.connect() as conn:
                    found = conn.execute(text("""
                        SELECT table_schema
                        FROM information_schema.tables
                        WHERE lower(table_name) = 'darshantypemaster'
                          AND table_schema NOT IN ('pg_catalog', 'information_schema')
                        ORDER BY CASE WHEN table_schema = 'darshanmanagement' THEN 0
                                      WHEN table_schema = 'srjbtk_uat_ols_db' THEN 1
                                      ELSE 2 END
                        LIMIT 1
                    """)).first()
                if found:
                    self.engine = eng
                    self.schema = found[0]
                    log.info("MasterLookup using %s.%s", eng.url.database, self.schema)
                    return
            except Exception as exc:
                log.warning("Could not probe %s for master tables: %s", eng.url.database, exc)

        raise RuntimeError(
            "Could not find 'darshantypemaster' in either countermanagement_UAT or OLS_UAT."
        )

    def load(self, force: bool = False):
        if self._loaded and not force:
            return
        if self.engine is None or force:
            self._detect_source()
        else:
            # Verify current engine+schema actually has darshantypemaster
            self._detect_source()

        s = self.schema
        with self.engine.connect() as conn:
            self.darshan_types = [
                dict(r._mapping) for r in conn.execute(text(f"""
                    SELECT darshantypeid, darshanname
                    FROM {s}.darshantypemaster
                    WHERE darshantypeid IN (1, 2)
                """))
            ]

            self.darshan_slots = [
                dict(r._mapping) for r in conn.execute(text(f"""
                    SELECT s.darshantypeid, s.slotid, s.slotname
                    FROM {s}.darshanslotsmaster s
                    JOIN {s}.darshanquotamaster q ON q.slotid = s.slotid
                    WHERE s.darshantypeid IN (1, 2)
                      AND s.chmid = 100003
                      AND s.slotid NOT IN (81, 82, 123, 124)
                      AND s.isactive = 1
                      AND q.darshandate = current_date
                    ORDER BY s.darshantypeid, s.displayorder
                """))
            ]
            if not self.darshan_slots:
                # Fallback if quota rows for current_date are not populated
                self.darshan_slots = [
                    dict(r._mapping) for r in conn.execute(text(f"""
                        SELECT s.darshantypeid, s.slotid, s.slotname
                        FROM {s}.darshanslotsmaster s
                        WHERE s.darshantypeid IN (1, 2)
                          AND s.chmid = 100003
                          AND s.slotid NOT IN (81, 82, 123, 124)
                          AND s.isactive = 1
                        ORDER BY s.darshantypeid, s.displayorder
                    """))
                ]

            self.aarti_types = [
                dict(r._mapping) for r in conn.execute(text(f"""
                    SELECT aartitypeid, aartiname
                    FROM {s}.servicemaster_aartitype
                """))
            ]

            self.aarti_slots = [
                dict(r._mapping) for r in conn.execute(text(f"""
                    SELECT t.aartitypeid, t.aartiname, s.slmid, sm.servicename,
                           s.slotname, s.slotstarttime, s.slotendttime
                    FROM {s}.slotmaster s
                    JOIN {s}.servicemaster sm ON s.semid = sm.semid
                    JOIN {s}.servicequotamaster q ON q.semid = sm.semid
                    JOIN {s}.servicemaster_aartitype t ON t.aartitypeid = q.aartitypeid
                    WHERE s.isactive = 1
                      AND sm.isactive = 1
                      AND q.chmid = 100003
                      AND q.servicedate = current_date
                      AND sm.servicetype = 'Special'
                    ORDER BY 1, 3, 4
                """))
            ]

            self.states = [
                dict(r._mapping) for r in conn.execute(text(f"""
                    SELECT smid, statename
                    FROM {s}.statemaster
                    WHERE isactive = 1 AND category = 'ENGLISH'
                """))
            ]
        self._loaded = True

    def get_districts(self, smid: int) -> List[Dict[str, Any]]:
        if smid not in self.districts_by_state:
            with self.engine.connect() as conn:
                self.districts_by_state[smid] = [
                    dict(r._mapping) for r in conn.execute(
                        text(f"""
                            SELECT dmid, smid, districtname
                            FROM {self.schema}.districtmaster
                            WHERE isactive = 1 AND category = 'ENGLISH' AND smid = :p_smid
                        """),
                        {"p_smid": smid},
                    )
                ]
        return self.districts_by_state[smid]

    def resolve_service(self, service_text: Optional[str], slot_text: Optional[str],
                        raw_message: str) -> Tuple[str, int]:
        """
        Determine ('Darshan' | 'Aarti', service_type_id).
        - Darshan: Sugam=1 (default if unspecified), Vishist=2.
        - Aarti: Ramlala=1, Ram Parivar=2 (or matched from servicemaster_aartitype).
        """
        self.load()
        combined = f"{service_text or ''} {slot_text or ''} {raw_message}".lower()

        has_darshan = bool(re.search(r"\b(darshan|dharshan|sugam|vishist|vishisht)\b", combined))
        has_aarti = bool(re.search(r"\b(aarti|aarthi|arti|mangala|shringar|shayan|sandhya|bhog)\b", combined))
        has_ramlala_or_parivar = bool(re.search(r"\b(ram\s*lala|ramlala|ram\s*parivar|ramparivar|ram\s*darbar|ramdarbar)\b", combined))

        # If "Darshan" is explicitly stated without "Aarti", it's Darshan
        # If "Aarti" is stated, or Ramlala/Ram Parivar is stated without "Darshan", it's Aarti
        is_aarti = has_aarti or (has_ramlala_or_parivar and not has_darshan)

        if is_aarti:
            # Match against aarti_types (Ramlala=1, Ram Parivar=2, etc.)
            for row in self.aarti_types:
                aname = (row.get("aartiname") or "").lower()
                tokens = [t for t in re.findall(r"[a-z]+", aname) if len(t) > 2]
                if tokens and all(t in combined for t in tokens):
                    return "Aarti", int(row["aartitypeid"])
            if re.search(r"\b(ram\s*parivar|ramparivar|ram\s*darbar|ramdarbar)\b", combined):
                for row in self.aarti_types:
                    if "parivar" in (row.get("aartiname") or "").lower() or "darbar" in (row.get("aartiname") or "").lower():
                        return "Aarti", int(row["aartitypeid"])
                return "Aarti", 2
            # Default Aarti type -> 1 (Ramlala)
            return "Aarti", 1

        # Darshan: Vishist = 2, Sugam = 1 (default)
        if re.search(r"\b(vishist|vishisht|special|vip)\b", combined):
            return "Darshan", 2
        return "Darshan", 1

    def resolve_slot(self, service: str, service_type_id: int,
                     slot_text: Optional[str], raw_message: str) -> Tuple[Optional[int], Optional[str]]:
        self.load()
        target_text = slot_text or raw_message
        start_t, end_t = _parse_slot_times(target_text)
        if not start_t and slot_text:
            start_t, end_t = _parse_slot_times(raw_message)

        if service == "Aarti":
            candidates = [r for r in self.aarti_slots if int(r["aartitypeid"]) == service_type_id]
            if not candidates:
                candidates = self.aarti_slots
            # 1. Exact start time match (24h or 12h fallback)
            if start_t:
                for r in candidates:
                    st = _time_from_db(r.get("slotstarttime")) or _time_from_db(r.get("slotname"))
                    if st == start_t:
                        return int(r["slmid"]), _clean(r.get("servicename")) or _clean(r.get("slotname"))
                for r in candidates:
                    st = _time_from_db(r.get("slotstarttime")) or _time_from_db(r.get("slotname"))
                    if st and (st[0] % 12, st[1]) == (start_t[0] % 12, start_t[1]):
                        return int(r["slmid"]), _clean(r.get("servicename")) or _clean(r.get("slotname"))
            # 2. Text match against slotname / servicename
            norm_target = _norm_key(target_text)
            for r in candidates:
                if _norm_key(r.get("slotname") or "") in norm_target or _norm_key(r.get("servicename") or "") in norm_target:
                    return int(r["slmid"]), _clean(r.get("servicename")) or _clean(r.get("slotname"))
            return None, None

        # Darshan slot matching
        candidates = [r for r in self.darshan_slots if int(r["darshantypeid"]) == service_type_id]
        if not candidates:
            candidates = self.darshan_slots
        if start_t:
            for r in candidates:
                db_s, db_e = _parse_slot_times(r.get("slotname") or "")
                if db_s and db_s == start_t and (not end_t or not db_e or db_e == end_t):
                    return int(r["slotid"]), _clean(r.get("slotname"))
            # Match by hour even if AM/PM was ambiguous (e.g. "11 to 12 Am" vs "11:00 AM - 12:00 PM")
            for r in candidates:
                db_s, db_e = _parse_slot_times(r.get("slotname") or "")
                if db_s and (db_s[0] % 12, db_s[1]) == (start_t[0] % 12, start_t[1]):
                    return int(r["slotid"]), _clean(r.get("slotname"))
        norm_target = _norm_key(target_text)
        for r in candidates:
            if _norm_key(r.get("slotname") or "") == norm_target:
                return int(r["slotid"]), _clean(r.get("slotname"))
        return None, None

    def resolve_slot_id(self, service: str, service_type_id: int,
                        slot_text: Optional[str], raw_message: str) -> Optional[int]:
        slot_id, _ = self.resolve_slot(service, service_type_id, slot_text, raw_message)
        return slot_id

    def resolve_state_id(self, state_name: Optional[str]) -> Optional[int]:
        if not state_name:
            return None
        self.load()
        match = _best_fuzzy_match(
            state_name, self.states, "statename",
            aliases=_STATE_ALIASES, threshold=0.72,
        )
        return int(match["smid"]) if match else None

    def resolve_district_id(self, smid: Optional[int], district_name: Optional[str]) -> Optional[int]:
        if not smid or not district_name:
            return None
        districts = self.get_districts(smid)
        match = _best_fuzzy_match(
            district_name, districts, "districtname",
            aliases=_DISTRICT_ALIASES, threshold=0.70,
        )
        return int(match["dmid"]) if match else None


# --------------------------------------------------------------------------
# Pure Python Message Parser (both shorthand & labeled templates)
# --------------------------------------------------------------------------
_ALIASES = {
    "name": ["name", "full name", "devotee name", "pilgrim name"],
    "age": ["age"],
    "gender": ["gender", "sex"],
    "service_type": ["darshan type", "darshan", "dharshan", "service type", "service", "aarti", "aarthi"],
    "service_date": ["darshan date", "date", "service date"],
    "service_slot": ["darshan time", "time", "service slot", "slot", "darshan slot", "time slot"],
    "aadhaar": ["aadhaar card", "aadhar card", "aadhaar number", "aadhar number", "aadhaar no", "aadhar no",
                "aadhaar", "aadhar", "adhaar", "uid", "uid no", "uid number"],
    "driving_license": ["driving license", "driving licence", "driving license no", "driving licence no",
                        "driving license number", "driving licence number", "dl no", "dl number", "dl"],
    "passport": ["passport number", "passport no", "passport"],
    "voter_id": ["voter id card", "voter id number", "voter id no", "voter id",
                 "epic no", "epic number", "epic", "voter card"],
    "id_proof_type": ["id proof type", "id type", "proof type", "document type", "doc type"],
    "id_proof_no": ["id proof number", "id proof no", "id proof", "id number", "id no", "id card", "id"],
    "phone": ["phone number", "phone no", "phone", "mobile number", "mobile no",
              "mobile", "mob", "contact number", "contact no"],
    "email": ["email", "e mail", "email id"],
    "address": ["address"],
    "district": ["district", "dist"],
    "state": ["state"],
}
_LABEL_TO_FIELD = {a: f for f, al in _ALIASES.items() for a in al}
# Longest labels first for space-separated matching (e.g. "mobile no" before "mobile")
_SORTED_LABELS = sorted(_LABEL_TO_FIELD.keys(), key=len, reverse=True)

_LINE_DELIM_RE = re.compile(r"^\s*(?P<label>[^:：=\n]{1,35}?)\s*(?:[:：=]|\s-\s)\s*(?P<value>.*?)\s*$")
_HEADER_RE = re.compile(r"^\s*(?:devotee\s+registration|devotee\s+details)\s*:?\s*$", re.I)
_DEVOTEE_HEADER_RE = re.compile(r"^\s*(?:devotee|member|person|pilgrim)\s*#?\s*\d+\s*:?\s*$", re.I)

# Inline "2.Rasmita Kar 41/F" or "3. Ritesh Mohapatra M/18"
_INLINE_MEMBER_RE = re.compile(
    r"^\s*\d+\s*[.)]\s*(?P<name>[A-Za-z][A-Za-z\s.'-]{1,}?)\s+"
    r"(?:(?P<g1>male|female|other|m|f|o)\s*[/\s,-]\s*(?P<a1>\d{1,3})"
    r"|(?P<a2>\d{1,3})\s*[/\s,-]\s*(?P<g2>male|female|other|m|f|o))\s*$",
    re.I,
)
# Standalone "M/55" or "55/M"
_GENDER_AGE_LINE_RE = re.compile(
    r"^\s*(?:(?P<g1>male|female|other|m|f|o)\s*[/\s,-]\s*(?P<a1>\d{1,3})"
    r"|(?P<a2>\d{1,3})\s*[/\s,-]\s*(?P<g2>male|female|other|m|f|o))\s*$",
    re.I,
)


def _norm_label(s: str) -> str:
    cleaned = re.sub(r"\s+", " ", re.sub(r"[^a-z0-9 ]", " ", s.lower())).strip()
    return re.sub(r"^\d+\s+", "", cleaned)


def _match_space_label(line: str) -> Optional[Tuple[str, str]]:
    """Match labels separated by whitespace without ':' (e.g. 'Name Pradip Kumar Sahu', 'Mob 7008587682')."""
    s = re.sub(r"^\s*(?:\d+\s*[.)]|[*•-])\s*", "", line).strip()
    low = s.lower()
    for lbl in _SORTED_LABELS:
        if low == lbl:
            return _LABEL_TO_FIELD[lbl], ""
        if low.startswith(lbl + " "):
            return _LABEL_TO_FIELD[lbl], s[len(lbl):].strip()
    return None


def parse_pilgrims(message: str) -> Tuple[Dict[str, Any], List[Dict[str, Any]]]:
    """
    Pure-Python parser for both shorthand WhatsApp messages and labeled templates.
    Returns (shared_meta, pilgrims_list).
    """
    if "\\n" in message and "\n" not in message:
        message = message.replace("\\r\\n", "\n").replace("\\n", "\n")

    shared: Dict[str, Any] = {
        "service_type": None,
        "service_date": None,
        "service_slot": None,
        "phone": None,
        "email": None,
        "address": None,
        "district": None,
        "state": None,
    }
    pilgrims: List[Dict[str, Any]] = []
    current: Optional[Dict[str, Any]] = None
    last_field: Optional[str] = None

    def ensure_current() -> Dict[str, Any]:
        nonlocal current
        if current is None:
            current = {}
            pilgrims.append(current)
        return current

    for raw_line in message.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if _HEADER_RE.match(line):
            last_field = None
            continue
        if _DEVOTEE_HEADER_RE.match(line):
            if current is not None and any(k in current for k in ("name", "age", "gender", "aadhaar", "id_proof_no")):
                current = None
            last_field = None
            continue

        # 1. Inline numbered member: "2.Rasmita Kar 41/F"
        m_mem = _INLINE_MEMBER_RE.match(line)
        if m_mem:
            current = {
                "name": m_mem.group("name").strip(),
                "gender": (m_mem.group("g1") or m_mem.group("g2")).strip(),
                "age": (m_mem.group("a1") or m_mem.group("a2")).strip(),
            }
            pilgrims.append(current)
            last_field = None
            continue

        # 2. Standalone "M/55" or "55/M"
        m_ga = _GENDER_AGE_LINE_RE.match(line)
        if m_ga:
            rec = ensure_current()
            rec["gender"] = (m_ga.group("g1") or m_ga.group("g2")).strip()
            rec["age"] = (m_ga.group("a1") or m_ga.group("a2")).strip()
            last_field = None
            continue

        # 3. Delimited label ("Name: Raju", "2. Name: Sita Devi") or space-delimited ("Name Pradip Kumar Sahu")
        field, value = None, ""
        m_del = _LINE_DELIM_RE.match(line)
        if m_del:
            f = _LABEL_TO_FIELD.get(_norm_label(m_del.group("label")))
            if f:
                field, value = f, m_del.group("value")
        if not field:
            sp = _match_space_label(line)
            if sp:
                field, value = sp

        if field:
            if field in shared:
                if field == "service_type":
                    shared["service_type"] = f"{shared['service_type']} {value}".strip() if shared["service_type"] else value
                    # Also extract embedded date if present (e.g. "Darshan Ramlala & Ram Darbar 28/01/2026")
                    if not shared["service_date"] and _DATE_IN_TEXT_RE.search(value):
                        shared["service_date"] = _DATE_IN_TEXT_RE.search(value).group(0)
                elif not shared[field]:
                    shared[field] = value
                last_field = field
                continue

            if current is None or (field == "name" and "name" in current):
                current = {}
                pilgrims.append(current)
            if field in ("aadhaar", "driving_license", "passport", "voter_id"):
                current["id_proof_type"] = field
                current["id_proof_no"] = value
            else:
                current[field] = value
            last_field = field
            continue

        # 4. Standalone slot time line (e.g. "11 to 12 Am", "4:30 am")
        if _SLOT_RANGE_RE.search(line) or _SINGLE_TIME_LINE_RE.match(line):
            if not shared["service_slot"]:
                shared["service_slot"] = line
            last_field = None
            continue

        # 5. Multi-line address continuation
        if last_field == "address" and shared["address"] is not None:
            shared["address"] = f"{shared['address']} {line}".strip()

    # Fallback: scan entire message for a date if not found yet
    if not shared["service_date"]:
        m_dt = _DATE_IN_TEXT_RE.search(message)
        if m_dt:
            shared["service_date"] = m_dt.group(0)

    return shared, pilgrims


def parse_whatsapp_message(
    message: str,
    lookup: Optional[MasterLookup] = None,
    use_db: bool = True,
) -> Dict[str, Any]:
    """
    Parse a WhatsApp message into normalized pilgrim rows + resolved DB IDs.
    Set `use_db=False` for offline unit testing of the parser without DB lookups.
    """
    shared, raw_pilgrims = parse_pilgrims(message)
    problems: List[str] = []

    service_date, date_err = norm_date(shared.get("service_date"))
    if date_err:
        problems.append(date_err)

    phone, phone_err = norm_phone(shared.get("phone"))
    if phone_err:
        problems.append(phone_err)

    if use_db:
        lkp = lookup or MasterLookup()
        service, sub_type_id = lkp.resolve_service(
            shared.get("service_type"), shared.get("service_slot"), message
        )
        service_type_id = 1 if service == "Aarti" else 2
        slot_id, slot_name = lkp.resolve_slot(
            service, sub_type_id, shared.get("service_slot"), message
        )
        state_id = lkp.resolve_state_id(shared.get("state"))
        district_id = lkp.resolve_district_id(state_id, shared.get("district"))
    else:
        service = "Aarti" if re.search(r"\b(aarti|aarthi)\b", message, re.I) else "Darshan"
        service_type_id = 1 if service == "Aarti" else 2
        slot_id, slot_name, state_id, district_id = None, None, None, None

    records: List[Dict[str, Any]] = []
    for idx, p in enumerate(raw_pilgrims):
        is_primary = idx == 0
        label = f"Pilgrim {idx + 1}"
        name, e1 = norm_name(p.get("name"))
        age, e2 = norm_age(p.get("age"))
        gender, e3 = norm_gender(p.get("gender"))
        id_type_id, id_proof_no, e4 = norm_id_proof(
            p.get("id_proof_type"),
            p.get("id_proof_no") or p.get("aadhaar"),
            required=False,
        )
        for err in (e1, e2, e3, e4):
            if err:
                problems.append(f"{label}: {err}")

        keep_id = bool(id_proof_no) and (is_primary or bool(id_proof_no))
        records.append({
            "service": service,
            "service_type_id": service_type_id,
            "slot_id": slot_id,
            "slot_name": slot_name,
            "service_date": service_date,
            "name": name,
            "age": age,
            "gender": gender,
            "is_primary": is_primary,
            "id_proof_type_id": id_type_id if keep_id else None,
            "id_proof_no": id_proof_no if keep_id else None,
            "mobile_no": phone if is_primary else None,
            "state_name": _clean(shared.get("state")),
            "state_id": state_id,
            "district_name": _clean(shared.get("district")),
            "district_id": district_id,
            "address": _clean(shared.get("address")),
            "remarks": message,
        })

    if not records:
        problems.append("No pilgrim details found")

    return {
        "records": records,
        "problems": problems,
        "shared": shared,
    }


# --------------------------------------------------------------------------
# DB Table Sync: darshanmanagement.warequests -> darshanmanagement.warequestsparsed
# --------------------------------------------------------------------------
# Canonical field -> candidate column names in darshanmanagement.warequestsparsed
_PARSED_COL_ALIASES = {
    "requestid": ["requestid", "warequestid", "wa_request_id", "req_id"],
    "service": ["service", "servicename", "service_name", "servicetype", "service_type"],
    "service_type_id": ["servicetypeid", "service_type_id", "darshantypeid", "aartitypeid"],
    "slot_id": ["slotid", "slot_id", "slmid"],
    "slot_name": ["slotname", "slot_name"],
    "service_date": ["servicedate", "service_date", "darshandate", "darshan_date"],
    "name": ["name", "pilgrimname", "pilgrim_name", "devoteename", "devotee_name"],
    "age": ["age"],
    "gender": ["gender", "sex"],
    "is_primary": ["isprimary", "is_primary", "primaryflag", "is_main"],
    "id_proof_type_id": ["idprooftypeid", "idprooftype_id", "id_proof_type_id"],
    "id_proof_no": ["idprooftypeno", "idprooftype_no", "id_proof_type_no", "idproofno", "id_proof_no",
                    "aadhaar", "aadhar", "aadhaarno", "aadharno", "aadhaar_no", "uid"],
    "mobile_no": ["mobileno", "mobile_no", "mobile", "phone", "phoneno"],
    "state_id": ["stateid", "state_id", "smid"],
    "district_id": ["districtid", "distictid", "district_id", "dmid"],
    "address": ["address"],
    "remarks": ["remarks", "remark", "rawmessage", "raw_message", "message", "content"],
    "createdby": ["createdby", "created_by"],
}


def _find_col(table: Table, candidates: List[str]) -> Optional[str]:
    by_lower = {c.name.lower(): c.name for c in table.columns}
    for cand in candidates:
        if cand.lower() in by_lower:
            return by_lower[cand.lower()]
    return None


def _get_wa_engine():
    """Return a working engine for WA_DB_NAME, falling back to lowercase DB name if needed."""
    global wa_engine
    try:
        with wa_engine.connect():
            return wa_engine
    except Exception as exc:
        if "does not exist" in str(exc).lower() and WA_DB_NAME != WA_DB_NAME.lower() and not os.getenv("WA_DATABASE_URL"):
            log.info("Database '%s' not found; trying lowercase '%s'", WA_DB_NAME, WA_DB_NAME.lower())
            wa_engine = create_engine(_pg_url(WA_DB_NAME.lower()), future=True, pool_pre_ping=True)
            return wa_engine
        raise


def _resolve_table(names: List[str], target_engine=None) -> Table:
    """Reflect first matching table in `names` from DB_SCHEMA, or auto-locate its schema."""
    from sqlalchemy.exc import NoSuchTableError

    eng = target_engine or _get_wa_engine()
    for name in names:
        try:
            return Table(name, MetaData(schema=DB_SCHEMA), autoload_with=eng)
        except NoSuchTableError:
            continue

    with eng.connect() as conn:
        for name in names:
            found = conn.execute(
                text("""
                    SELECT table_schema, table_name
                    FROM information_schema.tables
                    WHERE lower(table_name) = lower(:tname)
                      AND table_schema NOT IN ('pg_catalog', 'information_schema')
                    ORDER BY CASE WHEN table_schema = 'darshanmanagement' THEN 0
                                  WHEN table_schema = 'srjbtk_uat_ols_db' THEN 1
                                  ELSE 2 END
                    LIMIT 1
                """),
                {"tname": name},
            ).first()
            if found:
                schema_name, actual_name = found[0], found[1]
                log.info("Found table %s.%s (using instead of %s.%s)", schema_name, actual_name, DB_SCHEMA, name)
                return Table(actual_name, MetaData(schema=schema_name), autoload_with=eng)

    raise RuntimeError(
        f"Table '{DB_SCHEMA}.{names[0]}' does not exist in database '{eng.url.database}' "
        f"(or user '{DB_USER}' lacks privileges on it)."
    )


_LOGGED_SCHEMAS = False


def _col_type_name(col) -> str:
    return str(col.type).lower()


def _coerce_for_col(col, val: Any) -> Any:
    if val is None:
        return None
    t = _col_type_name(col)
    if "uuid" in t:
        return val if isinstance(val, uuid.UUID) else uuid.UUID(str(val))
    if "bool" in t:
        if isinstance(val, bool):
            return val
        if isinstance(val, (int, float)):
            return bool(val)
        return str(val).strip().lower() in ("1", "true", "yes", "y")
    if any(k in t for k in ("int", "numeric", "decimal", "bigint", "smallint")):
        if isinstance(val, bool):
            return 1 if val else 0
        if isinstance(val, int):
            return val
        s = str(val).strip()
        return int(s) if s.lstrip("-").isdigit() else None
    if "char" in t or "text" in t:
        if isinstance(val, date) and not isinstance(val, datetime):
            return val.isoformat()
        return str(val)
    return val


def _load_tables():
    global _LOGGED_SCHEMAS
    eng = _get_wa_engine()
    req_tbl = _resolve_table(["warequest", "warequests"], target_engine=eng)
    parsed_tbl = _resolve_table(["warequestsparsed", "warequestparsed"], target_engine=eng)
    if not _LOGGED_SCHEMAS:
        log.info(
            "Loaded %s columns: %s",
            req_tbl.fullname,
            [(c.name, str(c.type)) for c in req_tbl.columns],
        )
        log.info(
            "Loaded %s columns: %s",
            parsed_tbl.fullname,
            [(c.name, str(c.type)) for c in parsed_tbl.columns],
        )
        _LOGGED_SCHEMAS = True
    req_id_col = _find_col(req_tbl, ["requestid", "warequestid", "id"])
    req_content_col = _find_col(req_tbl, ["content", "message", "requesttext", "text", "body", "rawmessage"])
    if not req_id_col or not req_content_col:
        raise RuntimeError(f"Could not detect requestid/content columns in {req_tbl.fullname}")
    parsed_req_id_col = _find_col(parsed_tbl, _PARSED_COL_ALIASES["requestid"])
    if not parsed_req_id_col:
        raise RuntimeError(f"Could not detect requestid FK column in {parsed_tbl.fullname}")
    return eng, req_tbl, parsed_tbl, req_id_col, req_content_col, parsed_req_id_col


_SENDER_COL_CANDIDATES = [
    "sender", "submitted_by", "mobileno", "mobile_no", "mobile",
    "phone", "phoneno", "phone_no", "from", "whatsappno", "whatsapp_no",
    "contactno", "contact_no",
]


def _resolve_referral_contact_id(conn, sender_val: Any, eng=None) -> Optional[int]:
    """Look up sender phone number or ID in darshanmanagement.wareferralcontacts and return its ID."""
    if sender_val is None or str(sender_val).strip() == "":
        return None
    try:
        ref_tbl = _resolve_table(["wareferralcontacts", "wareferralcontact"], target_engine=eng or conn.engine)
    except Exception as exc:
        log.warning("Could not load wareferralcontacts table: %s", exc)
        return None

    id_col = _find_col(
        ref_tbl,
        ["id", "referralid", "referralcontactid", "wareferralcontactid", "contactid", "userid"],
    )
    if not id_col and ref_tbl.primary_key.columns:
        id_col = list(ref_tbl.primary_key.columns)[0].name
    if not id_col:
        return None

    phone_col = _find_col(
        ref_tbl,
        ["mobileno", "mobile_no", "mobile", "phoneno", "phone_no", "phone",
         "contactno", "contact_no", "whatsappno", "whatsapp_no", "number", "sender"],
    )
    isactive_col = _find_col(ref_tbl, ["isactive", "is_active", "active"])

    stmt = select(ref_tbl)
    if isactive_col:
        if "bool" in _col_type_name(ref_tbl.c[isactive_col]):
            stmt = stmt.where(ref_tbl.c[isactive_col] == True)
        else:
            stmt = stmt.where(ref_tbl.c[isactive_col] == 1)

    sender_str = str(sender_val).strip()
    sender_digits = re.sub(r"\D", "", sender_str)
    sender_last10 = sender_digits[-10:] if len(sender_digits) >= 10 else None

    rows = conn.execute(stmt).fetchall()
    if phone_col:
        for row in rows:
            rmap = row._mapping
            raw_phone = rmap.get(phone_col)
            if raw_phone is None:
                continue
            p_str = str(raw_phone).strip()
            if p_str == sender_str:
                return int(rmap[id_col])
            p_digits = re.sub(r"\D", "", p_str)
            if sender_last10 and len(p_digits) >= 10 and p_digits[-10:] == sender_last10:
                return int(rmap[id_col])

    if sender_str.isdigit():
        target_id = int(sender_str)
        for row in rows:
            rmap = row._mapping
            if rmap.get(id_col) is not None and int(rmap[id_col]) == target_id:
                return int(rmap[id_col])

    return None


def _resolve_request_createdby(conn, eng, req_tbl: Table, rmap: Any) -> Optional[int]:
    """Resolve createdby ID from warequests row (existing createdby or sender -> wareferralcontacts)."""
    createdby_col = _find_col(req_tbl, ["createdby", "created_by"])
    if createdby_col:
        existing = rmap.get(createdby_col)
        if existing is not None and str(existing).strip() not in ("", "0"):
            s_existing = str(existing).strip()
            if s_existing.isdigit():
                val_int = int(s_existing)
                if len(s_existing) >= 10:
                    resolved = _resolve_referral_contact_id(conn, existing, eng=eng)
                    return resolved if resolved is not None else val_int
                return val_int
            resolved = _resolve_referral_contact_id(conn, existing, eng=eng)
            if resolved is not None:
                return resolved

    sender_col = _find_col(req_tbl, _SENDER_COL_CANDIDATES)
    if sender_col and rmap.get(sender_col):
        return _resolve_referral_contact_id(conn, rmap.get(sender_col), eng=eng)
    return None


def _insert_parsed_rows(
    conn,
    parsed_tbl: Table,
    req_id: Any,
    records: List[Dict[str, Any]],
    createdby: Optional[int] = None,
) -> int:
    inserted = 0
    createdby_val = createdby if createdby is not None else 0
    for rec in records:
        payload: Dict[str, Any] = {}
        rec_with_id = {"requestid": str(req_id), "createdby": createdby_val, **rec}
        for canonical, cands in _PARSED_COL_ALIASES.items():
            col_name = _find_col(parsed_tbl, cands)
            if col_name and canonical in rec_with_id:
                col = parsed_tbl.c[col_name]
                payload[col_name] = _coerce_for_col(col, rec_with_id[canonical])

        # Populate standard audit defaults if columns exist and have no server_default
        for audit_name, audit_val in (
            ("isactive", 1),
            ("createdon", datetime.now()),
            ("createdby", createdby_val),
        ):
            col_name = _find_col(parsed_tbl, [audit_name])
            if col_name and col_name not in payload:
                col = parsed_tbl.c[col_name]
                if col.server_default is None:
                    payload[col_name] = _coerce_for_col(col, audit_val)

        conn.execute(parsed_tbl.insert().values(**payload))
        inserted += 1
    return inserted


def _mark_warequest_parsed(
    conn,
    req_tbl: Table,
    req_id_col: str,
    req_id: Any,
    ok: bool,
    note: Optional[str] = None,
    createdby: Optional[int] = None,
    noofdevotees: Optional[int] = None,
    noofmales: Optional[int] = None,
    nooffemales: Optional[int] = None,
):
    updates: Dict[str, Any] = {}
    isparsed_col = _find_col(req_tbl, ["isparsed", "is_parsed"])
    if isparsed_col:
        # 1 = parsed, -1 = skipped/error (for integer columns)
        val = ok if "bool" in _col_type_name(req_tbl.c[isparsed_col]) else (1 if ok else -1)
        updates[isparsed_col] = _coerce_for_col(req_tbl.c[isparsed_col], val)
    updatedon_col = _find_col(req_tbl, ["updatedon", "updated_at"])
    if updatedon_col:
        updates[updatedon_col] = datetime.now()
    updatedby_col = _find_col(req_tbl, ["updatedby", "updated_by"])
    if updatedby_col:
        val = 0 if any(k in _col_type_name(req_tbl.c[updatedby_col]) for k in ("int", "numeric")) else "python_parser"
        updates[updatedby_col] = _coerce_for_col(req_tbl.c[updatedby_col], val)

    remark_val = note if note is not None else ("parsed" if ok else None)
    if remark_val:
        remarks_col = _find_col(req_tbl, ["remarks", "remark"])
        if remarks_col:
            updates[remarks_col] = _coerce_for_col(req_tbl.c[remarks_col], remark_val)

    if createdby is not None:
        createdby_col = _find_col(req_tbl, ["createdby", "created_by"])
        if createdby_col:
            updates[createdby_col] = _coerce_for_col(req_tbl.c[createdby_col], createdby)

    for col_cands, count_val in (
        (["noofdevotees", "no_of_devotees"], noofdevotees),
        (["noofmales", "no_of_males"], noofmales),
        (["nooffemales", "no_of_females"], nooffemales),
    ):
        if count_val is not None:
            col_name = _find_col(req_tbl, col_cands)
            if col_name:
                updates[col_name] = _coerce_for_col(req_tbl.c[col_name], count_val)

    if updates:
        conn.execute(
            req_tbl.update()
            .where(cast(req_tbl.c[req_id_col], String) == str(req_id))
            .values(**updates)
        )


def insert_warequest(content: str, sender: Optional[str] = None) -> str:
    """Insert a new WhatsApp message into darshanmanagement.warequests and return its requestid."""
    eng, req_tbl, _, req_id_col, req_content_col, _ = _load_tables()
    payload: Dict[str, Any] = {req_content_col: content}

    req_col_obj = req_tbl.c[req_id_col]
    if req_col_obj.server_default is None and ("uuid" in _col_type_name(req_col_obj) or "char" in _col_type_name(req_col_obj)):
        payload[req_id_col] = _coerce_for_col(req_col_obj, uuid.uuid4())

    sender_col = _find_col(req_tbl, _SENDER_COL_CANDIDATES)
    if sender_col and sender:
        payload[sender_col] = sender

    with eng.begin() as conn:
        resolved_createdby = _resolve_referral_contact_id(conn, sender, eng=eng) if sender else None
        for col_name, default_val in (
            ("isparsed", 0),
            ("isactive", 1),
            ("createdon", datetime.now()),
            ("createdby", resolved_createdby if resolved_createdby is not None else 0),
        ):
            found = _find_col(req_tbl, [col_name])
            if found and found not in payload:
                col = req_tbl.c[found]
                if col.server_default is None or col_name == "createdby":
                    payload[found] = _coerce_for_col(col, default_val)

        res = conn.execute(
            req_tbl.insert().values(**payload).returning(req_tbl.c[req_id_col])
        )
        return str(res.scalar_one())


def process_single_request(request_id: str) -> Dict[str, Any]:
    """
    Parse a specific requestid from darshanmanagement.warequests into
    darshanmanagement.warequestsparsed if it is not already present there.
    """
    eng, req_tbl, parsed_tbl, req_id_col, req_content_col, parsed_req_id_col = _load_tables()
    lookup = MasterLookup()
    lookup.load()

    req_id_str = str(request_id)
    with eng.begin() as conn:
        already = conn.execute(
            select(parsed_tbl.c[parsed_req_id_col])
            .where(cast(parsed_tbl.c[parsed_req_id_col], String) == req_id_str)
            .limit(1)
        ).first()
        if already:
            return {"status": "already_parsed", "requestid": req_id_str, "inserted_pilgrims": 0}

        row = conn.execute(
            select(req_tbl).where(cast(req_tbl.c[req_id_col], String) == req_id_str)
        ).first()
        if not row:
            return {"status": "not_found", "requestid": req_id_str, "inserted_pilgrims": 0}

        rmap = row._mapping
        msg = rmap[req_content_col] or ""
        resolved_createdby = _resolve_request_createdby(conn, eng, req_tbl, rmap)
        res = parse_whatsapp_message(msg, lookup=lookup, use_db=True)
        if res["problems"] or not res["records"]:
            err_msg = "; ".join(res["problems"]) if res["problems"] else "No pilgrim details found"
            log.warning("requestid=%s skipped due to problems: %s | shared=%s", req_id_str, res["problems"], res["shared"])
            _mark_warequest_parsed(
                conn, req_tbl, req_id_col, req_id_str, ok=False, note=err_msg, createdby=resolved_createdby
            )
            return {"status": "skipped", "requestid": req_id_str, "problems": res["problems"], "inserted_pilgrims": 0}

        records = res["records"]
        total_devotees = len(records)
        total_males = sum(1 for r in records if r.get("gender") == "Male")
        total_females = sum(1 for r in records if r.get("gender") == "Female")

        count = _insert_parsed_rows(conn, parsed_tbl, req_id_str, records, createdby=resolved_createdby)
        _mark_warequest_parsed(
            conn,
            req_tbl,
            req_id_col,
            req_id_str,
            ok=True,
            note="parsed",
            createdby=resolved_createdby,
            noofdevotees=total_devotees,
            noofmales=total_males,
            nooffemales=total_females,
        )
        return {"status": "parsed", "requestid": req_id_str, "inserted_pilgrims": count}


def process_warequests(limit: int = 100) -> Dict[str, int]:
    """
    Check darshanmanagement.warequests for any requestid not yet present in
    darshanmanagement.warequestsparsed, parse them in Python, and insert them.
    """
    eng, req_tbl, parsed_tbl, req_id_col, req_content_col, parsed_req_id_col = _load_tables()
    lookup = MasterLookup()
    lookup.load()

    order_col = _find_col(req_tbl, ["id", "createdon", req_id_col]) or req_id_col
    isparsed_col = _find_col(req_tbl, ["isparsed", "is_parsed"])
    not_in_parsed = ~exists().where(
        cast(parsed_tbl.c[parsed_req_id_col], String) == cast(req_tbl.c[req_id_col], String)
    )
    filters = [req_tbl.c[req_id_col].is_not(None), not_in_parsed]
    if isparsed_col:
        if "bool" in _col_type_name(req_tbl.c[isparsed_col]):
            filters.append((req_tbl.c[isparsed_col].is_(None)) | (req_tbl.c[isparsed_col] == False))
        else:
            filters.append((req_tbl.c[isparsed_col].is_(None)) | (req_tbl.c[isparsed_col] == 0))

    processed, inserted, failed = 0, 0, 0
    with eng.begin() as conn:
        stmt = (
            select(req_tbl)
            .where(*filters)
            .order_by(req_tbl.c[order_col])
            .limit(limit)
        )
        rows = conn.execute(stmt).fetchall()
        for row in rows:
            rmap = row._mapping
            req_id = str(rmap[req_id_col])
            msg = rmap[req_content_col] or ""
            processed += 1
            resolved_createdby = _resolve_request_createdby(conn, eng, req_tbl, rmap)

            res = parse_whatsapp_message(msg, lookup=lookup, use_db=True)
            if res["problems"] or not res["records"]:
                failed += 1
                err_msg = "; ".join(res["problems"]) if res["problems"] else "No pilgrim details found"
                log.warning("requestid=%s skipped due to problems: %s | shared=%s", req_id, res["problems"], res["shared"])
                _mark_warequest_parsed(
                    conn, req_tbl, req_id_col, req_id, ok=False, note=err_msg, createdby=resolved_createdby
                )
                continue

            records = res["records"]
            total_devotees = len(records)
            total_males = sum(1 for r in records if r.get("gender") == "Male")
            total_females = sum(1 for r in records if r.get("gender") == "Female")

            inserted += _insert_parsed_rows(conn, parsed_tbl, req_id, records, createdby=resolved_createdby)
            _mark_warequest_parsed(
                conn,
                req_tbl,
                req_id_col,
                req_id,
                ok=True,
                note="parsed",
                createdby=resolved_createdby,
                noofdevotees=total_devotees,
                noofmales=total_males,
                nooffemales=total_females,
            )

    return {"processed_requests": processed, "inserted_pilgrims": inserted, "skipped": failed}


if __name__ == "__main__":
    summary = process_warequests()
    print("Sync complete:", summary)
