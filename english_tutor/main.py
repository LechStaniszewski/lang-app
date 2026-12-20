import asyncio
import csv
import hashlib
import hmac
import io
import json
import os
import re
import secrets
import sqlite3
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional
from urllib import error as urlerror
from urllib import request as urlrequest

from dotenv import load_dotenv
from fastapi import Cookie, Depends, FastAPI, HTTPException, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, JSONResponse, PlainTextResponse
from pydantic import BaseModel, Field
import websockets

load_dotenv(override=False)
app = FastAPI()

GEMINI_API_KEY = (os.getenv("GEMINI_API_KEY") or "").strip()
GEMINI_LIVE_MODEL = (os.getenv("GEMINI_LIVE_MODEL") or "models/gemini-live-1").strip()
GEMINI_CHECK_MODEL = (os.getenv("GEMINI_CHECK_MODEL") or "gemini-2.5-flash").strip()
GEMINI_LIVE_URL = (
    "wss://generativelanguage.googleapis.com/ws/"
    "google.ai.generativelanguage.v1beta.GenerativeService.BidiGenerateContent"
    f"?key={GEMINI_API_KEY}"
)
DB_PATH = Path(os.getenv("TUTOR_DB_PATH", "tutor.db"))
TRUST_INGRESS_USER = os.getenv("TRUST_INGRESS_USER", "false").strip().lower() in ("1", "true", "yes", "on")
INGRESS_TRUSTED_IPS = {
    ip.strip()
    for ip in os.getenv("INGRESS_TRUSTED_IPS", "172.30.32.2").split(",")
    if ip.strip()
}
SESSION_COOKIE = "tutor_session"
SESSION_TTL_DAYS = 30

LEVEL_LABELS = {
    1: "A1 · Absolute Beginner",
    2: "A1+ · Elementary",
    3: "A2 · Pre-Intermediate",
    4: "A2+ · Lower Intermediate",
    5: "B1 · Intermediate",
    6: "B1+ · Upper-Intermediate",
    7: "B2 · Strong B2",
    8: "B2+/C1 · Advanced",
    9: "C1 · Fluent / Academic",
    10: "C2 · Near-Native",
}

PRONUNCIATION_DRILL_BANK = {
    "foundation": [
        {
            "sentence": "Thirty-three thick books sit on the third shelf.",
            "ipa": "/ˈθɜː.ti θriː θɪk bʊks sɪt ɒn ðə θɜːd ʃelf/",
            "focus": "Voiceless /θ/ vs voiced /ð/ and short /ɪ/ vs /iː/.",
        },
        {
            "sentence": "Please leave the receipt on the table before three.",
            "ipa": "/pliːz liːv ðə rɪˈsiːt ɒn ðə ˈteɪ.bəl bɪˈfɔː θriː/",
            "focus": "Long /iː/ vowels and silent letters in 'receipt'.",
        },
        {
            "sentence": "We took a shortcut through the park this morning.",
            "ipa": "/wiː tʊk ə ˈʃɔːt.kʌt θruː ðə pɑːk ðɪs ˈmɔː.nɪŋ/",
            "focus": "Clean word boundaries and /θ/ in 'through' and 'this'.",
        },
    ],
    "intermediate": [
        {
            "sentence": "The itinerary had a three-hour layover after the detour.",
            "ipa": "/ði aɪˈtɪn.ər.ər.i hæd ə θriː aʊər ˈleɪ.oʊ.vər ˈɑːf.tər ðə ˈdiː.tʊər/",
            "focus": "Word stress on 'itinerary' and 'layover' plus /θ/.",
        },
        {
            "sentence": "That intermittent draft caused a bottleneck in the system.",
            "ipa": "/ðæt ˌɪn.təˈmɪt.ənt drɑːft kɔːzd ə ˈbɒt.əl.nek ɪn ðə ˈsɪs.təm/",
            "focus": "Consonant clusters and crisp final stops.",
        },
        {
            "sentence": "Could you send a quick update before five o'clock?",
            "ipa": "/kʊd juː send ə kwɪk ʌpˈdeɪt bɪˈfɔː faɪv əˈklɒk/",
            "focus": "Connected speech and unstressed function words.",
        },
    ],
    "advanced": [
        {
            "sentence": "In hindsight, that pragmatic workaround carried a subtle caveat.",
            "ipa": "/ɪn ˈhaɪnd.saɪt ðæt præɡˈmæt.ɪk ˈwɜːk.ə.raʊnd ˈkær.id ə ˈsʌt.əl ˈkæv.i.æt/",
            "focus": "Silent /b/ in 'subtle', linking, and primary stress.",
        },
        {
            "sentence": "The telemetry logs corroborate our hypothesis without ambiguity.",
            "ipa": "/ðə təˈlem.ə.tri lɒɡz kəˈrɒb.ə.reɪt ˈaʊər haɪˈpɒθ.ə.sɪs wɪˈðaʊt ˌæm.bɪˈɡjuː.ə.ti/",
            "focus": "Multi-syllable stress shifts and voiced /ð/ in 'without'.",
        },
        {
            "sentence": "As a rule of thumb, idempotent retries prevent duplicate side effects.",
            "ipa": "/æz ə ruːl əv θʌm ˌaɪ.demˈpoʊ.tənt ˈriː.traɪz prɪˈvent ˈdjuː.plɪ.kət saɪd ɪˈfekts/",
            "focus": "Reduction of 'of' and crisp /θ/ in 'thumb'.",
        },
    ],
}

VOCAB_BANKS_BY_BAND = {
    "foundation": {
        "band_label": "Levels 1–3 (A1–A2)",
        "modules": {
            "daily_routines": {
                "title": "Daily Routines & Time",
                "description": "Everyday schedules, habits, and simple time expressions.",
                "words": [
                    {"id": "dr_1", "term": "schedule", "ipa": "/ˈʃed.juːl/", "definition": "A plan of events or tasks and when they happen.", "example": "My morning schedule is busy on Mondays."},
                    {"id": "dr_2", "term": "rarely", "ipa": "/ˈreə.li/", "definition": "Not often; only a few times.", "example": "I rarely drink coffee after 6 p.m."},
                    {"id": "dr_3", "term": "errand", "ipa": "/ˈer.ənd/", "definition": "A short trip to do a specific task.", "example": "I need to run a quick errand downtown."},
                    {"id": "dr_4", "term": "delay", "ipa": "/dɪˈleɪ/", "definition": "A period of waiting when something is late.", "example": "There was a ten-minute delay on the bus."},
                ],
            },
            "travel_basics": {
                "title": "Travel & Directions",
                "description": "Tickets, routes, asking for help, and basic transit.",
                "words": [
                    {"id": "tb_1", "term": "platform", "ipa": "/ˈplæt.fɔːm/", "definition": "The raised area at a station where trains stop.", "example": "The train leaves from platform three."},
                    {"id": "tb_2", "term": "receipt", "ipa": "/rɪˈsiːt/", "definition": "A paper or digital proof that you paid.", "example": "Can I get a receipt for the taxi?"},
                    {"id": "tb_3", "term": "shortcut", "ipa": "/ˈʃɔːt.kʌt/", "definition": "A faster route than the usual way.", "example": "We took a shortcut through the park."},
                    {"id": "tb_4", "term": "fare", "ipa": "/feər/", "definition": "The money you pay to ride a bus, train, or taxi.", "example": "The ticket fare went up this year."},
                ],
            },
        },
    },
    "intermediate": {
        "band_label": "Levels 4–7 (B1–B2)",
        "modules": {
            "travel": {
                "title": "Travel & Transit",
                "description": "Bookings, delays, navigation, tolls, and polite requests.",
                "words": [
                    {"id": "tr_1", "term": "layover", "ipa": "/ˈleɪ.oʊ.vər/", "definition": "A short stay between flights at another airport.", "example": "We have a two-hour layover in Vienna."},
                    {"id": "tr_2", "term": "itinerary", "ipa": "/aɪˈtɪn.ər.ər.i/", "definition": "A planned route or schedule for a trip.", "example": "Can you share the final itinerary for the ski trip?"},
                    {"id": "tr_3", "term": "detour", "ipa": "/ˈdiː.tʊər/", "definition": "A longer route taken to avoid roadwork or tolls.", "example": "We took a detour to avoid the highway toll."},
                    {"id": "tr_4", "term": "refund", "ipa": "/ˈriː.fʌnd/", "definition": "Money returned after canceling or returning something.", "example": "They issued a full refund for the delayed train."},
                ],
            },
            "work_tech": {
                "title": "Work & Tech Systems",
                "description": "Incident triage, trade-offs, diagnostics, and status updates.",
                "words": [
                    {"id": "wt_1", "term": "bottleneck", "ipa": "/ˈbɒt.əl.nek/", "definition": "A point of congestion that slows down a system.", "example": "Disk I/O became the main bottleneck during peak load."},
                    {"id": "wt_2", "term": "workaround", "ipa": "/ˈwɜːk.ə.raʊnd/", "definition": "A temporary method to bypass a bug or limitation.", "example": "We deployed a workaround until the patch arrives."},
                    {"id": "wt_3", "term": "trade-off", "ipa": "/ˈtreɪd.ɒf/", "definition": "A compromise between two competing qualities.", "example": "Lower latency was a trade-off against higher cost."},
                    {"id": "wt_4", "term": "fallback", "ipa": "/ˈfɔːl.bæk/", "definition": "A backup plan or secondary mechanism.", "example": "If the live stream drops, use the REST fallback."},
                ],
            },
            "health_home": {
                "title": "Home & Maintenance",
                "description": "Repairs, heating, tools, warranties, and troubleshooting.",
                "words": [
                    {"id": "hh_1", "term": "draft", "ipa": "/drɑːft/", "definition": "An unwanted current of cool air in a room.", "example": "You can feel a draft near the old window frame."},
                    {"id": "hh_2", "term": "sealant", "ipa": "/ˈsiː.lənt/", "definition": "Substance used to close gaps and prevent leaks.", "example": "Apply weatherproof sealant around the flashing."},
                    {"id": "hh_3", "term": "intermittent", "ipa": "/ˌɪn.təˈmɪt.ənt/", "definition": "Stopping and starting at irregular intervals.", "example": "The tailgate has an intermittent stop issue."},
                    {"id": "hh_4", "term": "warranty", "ipa": "/ˈwɒr.ən.ti/", "definition": "Written guarantee of repair or replacement.", "example": "Is the inverter still covered by warranty?"},
                ],
            },
        },
    },
    "advanced": {
        "band_label": "Levels 8–10 (C1–C2)",
        "modules": {
            "nuance_argument": {
                "title": "Nuance & Argumentation",
                "description": "Hedging, caveats, precision, and executive phrasing.",
                "words": [
                    {"id": "na_1", "term": "caveat", "ipa": "/ˈkæv.i.æt/", "definition": "A warning or condition attached to a statement.", "example": "That latency figure comes with a hardware caveat."},
                    {"id": "na_2", "term": "corroborate", "ipa": "/kəˈrɒb.ə.reɪt/", "definition": "Confirm or support a claim with evidence.", "example": "The sensor logs corroborate your diagnosis."},
                    {"id": "na_3", "term": "pragmatic", "ipa": "/præɡˈmæt.ɪk/", "definition": "Focused on practical results rather than theory.", "example": "A PWA is a pragmatic choice without Xcode."},
                    {"id": "na_4", "term": "ambiguity", "ipa": "/ˌæm.bɪˈɡjuː.ə.ti/", "definition": "Uncertainty from having more than one possible meaning.", "example": "Strict schemas remove ambiguity in tool calls."},
                ],
            },
            "idioms_precision": {
                "title": "Idioms & Precision",
                "description": "High-register collocations and concise operational idioms.",
                "words": [
                    {"id": "ip_1", "term": "rule of thumb", "ipa": "/ruːl əv θʌm/", "definition": "A practical, approximate guideline.", "example": "As a rule of thumb, test one variable at a time."},
                    {"id": "ip_2", "term": "in hindsight", "ipa": "/ɪn ˈhaɪnd.saɪt/", "definition": "Understanding a past event only after it happens.", "example": "In hindsight, we should have logged raw events."},
                    {"id": "ip_3", "term": "stopgap", "ipa": "/ˈstɒp.ɡæp/", "definition": "A temporary measure until a permanent fix is ready.", "example": "Manual restarts were only a stopgap."},
                    {"id": "ip_4", "term": "idempotent", "ipa": "/ˌaɪ.demˈpoʊ.tənt/", "definition": "Producing the same result if repeated multiple times.", "example": "Retry handlers should be idempotent."},
                ],
            },
        },
    },
}


def get_band_key(level: int) -> str:
    if level <= 3:
        return "foundation"
    if level <= 7:
        return "intermediate"
    return "advanced"


def get_modules_for_level(level: int) -> dict:
    band = VOCAB_BANKS_BY_BAND[get_band_key(clamp_level(level, 5))]
    return band["modules"]


def find_vocab_word(module_key: str, word_id: str) -> Optional[dict]:
    for band in VOCAB_BANKS_BY_BAND.values():
        mod = band["modules"].get(module_key)
        if mod:
            for w in mod["words"]:
                if w["id"] == word_id:
                    return w
    return None


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def iso_now() -> str:
    return now_utc().isoformat()


def clamp_level(value: object, default: int = 5) -> int:
    try:
        num = int(value)
    except (TypeError, ValueError):
        return default
    return max(1, min(10, num))


def get_db() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_db() -> None:
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with get_db() as conn:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                username TEXT NOT NULL UNIQUE,
                password_hash TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS sessions (
                token TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                expires_at TEXT NOT NULL,
                created_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS error_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                original TEXT NOT NULL,
                correction TEXT NOT NULL,
                explanation TEXT NOT NULL,
                category TEXT NOT NULL DEFAULT 'grammar',
                ipa_hint TEXT NOT NULL DEFAULT '',
                level INTEGER NOT NULL DEFAULT 5,
                grammar_focus INTEGER NOT NULL DEFAULT 6,
                pronunciation_focus INTEGER NOT NULL DEFAULT 6,
                review_count INTEGER NOT NULL DEFAULT 0,
                streak INTEGER NOT NULL DEFAULT 0,
                mastered INTEGER NOT NULL DEFAULT 0,
                next_review_at TEXT,
                created_at TEXT NOT NULL,
                last_reviewed_at TEXT
            );

            CREATE TABLE IF NOT EXISTS vocab_progress (
                user_id INTEGER NOT NULL REFERENCES users(id) ON DELETE CASCADE,
                module_key TEXT NOT NULL,
                word_id TEXT NOT NULL,
                mastery_score INTEGER NOT NULL DEFAULT 0,
                verified_checks INTEGER NOT NULL DEFAULT 0,
                last_feedback TEXT NOT NULL DEFAULT '',
                updated_at TEXT NOT NULL,
                PRIMARY KEY (user_id, word_id)
            );
            """
        )
        cols = {r["name"] for r in conn.execute("PRAGMA table_info(vocab_progress)").fetchall()}
        if "verified_checks" not in cols:
            conn.execute("ALTER TABLE vocab_progress ADD COLUMN verified_checks INTEGER NOT NULL DEFAULT 0")
        if "last_feedback" not in cols:
            conn.execute("ALTER TABLE vocab_progress ADD COLUMN last_feedback TEXT NOT NULL DEFAULT ''")


@app.on_event("startup")
def on_startup() -> None:
    init_db()


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000)
    return f"{salt}${digest.hex()}"


def verify_password(password: str, stored: str) -> bool:
    try:
        salt, expected_hex = stored.split("$", 1)
    except ValueError:
        return False
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000)
    return hmac.compare_digest(digest.hex(), expected_hex)


def get_user_by_token(token: Optional[str]) -> Optional[dict]:
    if not token:
        return None
    with get_db() as conn:
        row = conn.execute(
            """
            SELECT u.id, u.username, s.expires_at
            FROM sessions s
            JOIN users u ON u.id = s.user_id
            WHERE s.token = ?
            """,
            (token,),
        ).fetchone()
        if not row:
            return None
        if datetime.fromisoformat(row["expires_at"]) <= now_utc():
            conn.execute("DELETE FROM sessions WHERE token = ?", (token,))
            return None
        return {"id": row["id"], "username": row["username"]}


def is_secure_request(request: Request) -> bool:
    forwarded_proto = request.headers.get("x-forwarded-proto", "")
    if forwarded_proto:
        first_proto = forwarded_proto.split(",")[0].strip().lower()
        return first_proto == "https"
    return request.url.scheme == "https"


def get_or_create_ingress_user(username: str) -> dict:
    clean_name = re.sub(r"[^a-z0-9._-]", "_", username.strip().lower()).strip("_")[:40]
    if len(clean_name) < 2:
        clean_name = "ha_user"
    with get_db() as conn:
        row = conn.execute("SELECT id, username FROM users WHERE username = ?", (clean_name,)).fetchone()
        if row:
            return {"id": row["id"], "username": row["username"], "ingress_user": True}
        random_pw_hash = hash_password(secrets.token_urlsafe(32))
        cur = conn.execute(
            "INSERT INTO users (username, password_hash, created_at) VALUES (?, ?, ?)",
            (clean_name, random_pw_hash, iso_now()),
        )
        return {"id": int(cur.lastrowid), "username": clean_name, "ingress_user": True}


def get_trusted_ingress_user(headers, client_host: Optional[str]) -> Optional[dict]:
    if not TRUST_INGRESS_USER or not client_host or client_host not in INGRESS_TRUSTED_IPS:
        return None
    remote_user = (headers.get("x-remote-user-name") or headers.get("x-remote-user") or "").strip()
    if not remote_user:
        return None
    return get_or_create_ingress_user(remote_user)


def require_user(
    request: Request,
    session_token: Optional[str] = Cookie(default=None, alias=SESSION_COOKIE),
) -> dict:
    client_host = request.client.host if request.client else None
    ingress_user = get_trusted_ingress_user(request.headers, client_host)
    if ingress_user:
        return ingress_user
    user = get_user_by_token(session_token)
    if not user:
        raise HTTPException(status_code=401, detail="Not authenticated")
    return user


class AuthPayload(BaseModel):
    username: str = Field(min_length=2, max_length=40)
    password: str = Field(min_length=4, max_length=128)


class ErrorReviewPayload(BaseModel):
    outcome: str = Field(pattern="^(again|good|mastered)$")


class VocabCheckPayload(BaseModel):
    module_key: str
    word_id: str
    attempt: str = Field(min_length=2, max_length=500)


class PronunciationCheckPayload(BaseModel):
    target_sentence: str = Field(min_length=2, max_length=500)
    attempt: str = Field(min_length=1, max_length=500)
    pass_threshold: int = Field(default=90, ge=70, le=100)


def set_session_cookie(response: Response, user_id: int, secure: bool = False) -> None:
    token = secrets.token_urlsafe(32)
    expires = now_utc() + timedelta(days=SESSION_TTL_DAYS)
    with get_db() as conn:
        conn.execute(
            "INSERT INTO sessions (token, user_id, expires_at, created_at) VALUES (?, ?, ?, ?)",
            (token, user_id, expires.isoformat(), iso_now()),
        )
    response.set_cookie(
        key=SESSION_COOKIE,
        value=token,
        httponly=True,
        samesite="lax",
        secure=secure,
        max_age=SESSION_TTL_DAYS * 86400,
        path="/",
    )


@app.post("/api/auth/register")
def register(payload: AuthPayload, request: Request, response: Response) -> dict:
    username = payload.username.strip().lower()
    if len(username) < 2:
        raise HTTPException(status_code=400, detail="Username must be at least 2 characters.")
    with get_db() as conn:
        existing = conn.execute("SELECT id FROM users WHERE username = ?", (username,)).fetchone()
        if existing:
            raise HTTPException(status_code=409, detail="That username is already taken. Try logging in.")
        cur = conn.execute(
            "INSERT INTO users (username, password_hash, created_at) VALUES (?, ?, ?)",
            (username, hash_password(payload.password), iso_now()),
        )
        user_id = cur.lastrowid
    set_session_cookie(response, user_id, secure=is_secure_request(request))
    return {"id": user_id, "username": username}


@app.post("/api/auth/login")
def login(payload: AuthPayload, request: Request, response: Response) -> dict:
    username = payload.username.strip().lower()
    with get_db() as conn:
        row = conn.execute(
            "SELECT id, username, password_hash FROM users WHERE username = ?",
            (username,),
        ).fetchone()
        if not row or not verify_password(payload.password, row["password_hash"]):
            raise HTTPException(status_code=401, detail="Invalid username or password.")
    set_session_cookie(response, row["id"], secure=is_secure_request(request))
    return {"id": row["id"], "username": row["username"]}


@app.post("/api/auth/logout")
def logout(
    request: Request,
    response: Response,
    session_token: Optional[str] = Cookie(default=None, alias=SESSION_COOKIE),
) -> dict:
    if session_token:
        with get_db() as conn:
            conn.execute("DELETE FROM sessions WHERE token = ?", (session_token,))
    response.delete_cookie(SESSION_COOKIE, path="/", secure=is_secure_request(request))
    return {"ok": True}


@app.get("/api/auth/me")
def me(user: dict = Depends(require_user)) -> dict:
    return user


@app.get("/api/health")
def health() -> dict:
    return {"status": "ok"}


def save_error_to_db(user_id: int, error_data: dict, meta: dict) -> int:
    original = str(error_data.get("original") or "").strip()
    correction = str(error_data.get("correction") or "").strip()
    explanation = str(error_data.get("explanation") or error_data.get("explanation_pl") or "").strip()
    category = str(error_data.get("category") or "grammar").strip()
    ipa_hint = str(error_data.get("ipa_hint") or "").strip()
    ts = iso_now()
    with get_db() as conn:
        cur = conn.execute(
            """
            INSERT INTO error_logs (
                user_id, original, correction, explanation, category, ipa_hint,
                level, grammar_focus, pronunciation_focus, next_review_at, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                user_id,
                original,
                correction,
                explanation,
                category,
                ipa_hint,
                clamp_level(meta.get("level"), 5),
                clamp_level(meta.get("grammar_focus"), 6),
                clamp_level(meta.get("pronunciation_focus"), 6),
                ts,
                ts,
            ),
        )
        return int(cur.lastrowid)


@app.get("/api/errors")
def list_errors(
    limit: int = 100,
    only_unmastered: bool = False,
    user: dict = Depends(require_user),
) -> dict:
    safe_limit = max(1, min(limit, 500))
    where = "WHERE user_id = ?"
    params: list = [user["id"]]
    if only_unmastered:
        where += " AND mastered = 0"
    with get_db() as conn:
        rows = conn.execute(
            f"""
            SELECT id, original, correction, explanation, category, ipa_hint,
                   level, grammar_focus, pronunciation_focus, review_count,
                   streak, mastered, next_review_at, created_at, last_reviewed_at
            FROM error_logs
            {where}
            ORDER BY mastered ASC, id DESC
            LIMIT ?
            """,
            (*params, safe_limit),
        ).fetchall()
    items = [dict(r) for r in rows]
    unmastered_count = sum(1 for x in items if not x["mastered"])
    return {"count": len(items), "unmastered_count": unmastered_count, "items": items}


@app.get("/api/errors/export.csv")
def export_errors_csv(user: dict = Depends(require_user)) -> PlainTextResponse:
    with get_db() as conn:
        rows = conn.execute(
            """
            SELECT id, category, original, correction, ipa_hint, explanation,
                   level, review_count, streak, mastered, created_at
            FROM error_logs
            WHERE user_id = ?
            ORDER BY id DESC
            """,
            (user["id"],),
        ).fetchall()
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["id", "category", "original", "correction", "ipa_hint", "explanation", "level", "reviews", "streak", "mastered", "created_at"])
    for r in rows:
        writer.writerow([r[k] for k in r.keys()])
    return PlainTextResponse(
        content=buf.getvalue(),
        media_type="text/csv; charset=utf-8",
        headers={"Content-Disposition": 'attachment; filename="tutor_errors.csv"'},
    )


@app.delete("/api/errors")
def clear_errors(user: dict = Depends(require_user)) -> dict:
    with get_db() as conn:
        cur = conn.execute("DELETE FROM error_logs WHERE user_id = ?", (user["id"],))
    return {"deleted": cur.rowcount}


@app.post("/api/errors/{error_id}/review")
def review_error(
    error_id: int,
    payload: ErrorReviewPayload,
    user: dict = Depends(require_user),
) -> dict:
    with get_db() as conn:
        row = conn.execute(
            "SELECT id, review_count, streak, mastered FROM error_logs WHERE id = ? AND user_id = ?",
            (error_id, user["id"]),
        ).fetchone()
        if not row:
            raise HTTPException(status_code=404, detail="Error entry not found")

        review_count = row["review_count"] + 1
        if payload.outcome == "again":
            streak = 0
            mastered = 0
            next_review = now_utc() + timedelta(hours=2)
        elif payload.outcome == "good":
            streak = row["streak"] + 1
            mastered = 1 if streak >= 2 else 0
            next_review = now_utc() + timedelta(days=2 if mastered else 1)
        else:
            streak = max(row["streak"] + 1, 3)
            mastered = 1
            next_review = now_utc() + timedelta(days=7)

        ts = iso_now()
        conn.execute(
            """
            UPDATE error_logs
            SET review_count = ?, streak = ?, mastered = ?, next_review_at = ?, last_reviewed_at = ?
            WHERE id = ? AND user_id = ?
            """,
            (review_count, streak, mastered, next_review.isoformat(), ts, error_id, user["id"]),
        )
    return {
        "id": error_id,
        "review_count": review_count,
        "streak": streak,
        "mastered": mastered,
        "next_review_at": next_review.isoformat(),
    }


def mastery_rating_label(pct: float, checked_words: int, total_words: int) -> str:
    if checked_words == 0:
        return "Unchecked"
    if pct >= 85 and checked_words == total_words:
        return "Verified Mastered"
    if pct >= 65:
        return "Proficient"
    if pct >= 35:
        return "Developing"
    return "Needs Practice"


@app.get("/api/vocab/modules")
def get_vocab_modules(level: int = 5, user: dict = Depends(require_user)) -> dict:
    lvl = clamp_level(level, 5)
    band_key = get_band_key(lvl)
    band = VOCAB_BANKS_BY_BAND[band_key]
    modules_cfg = band["modules"]

    with get_db() as conn:
        rows = conn.execute(
            "SELECT word_id, mastery_score, verified_checks, last_feedback, updated_at FROM vocab_progress WHERE user_id = ?",
            (user["id"],),
        ).fetchall()
    progress_map = {r["word_id"]: dict(r) for r in rows}

    modules_out = []
    for key, mod in modules_cfg.items():
        words_out = []
        scores = []
        checked_words = 0
        for w in mod["words"]:
            prog = progress_map.get(
                w["id"],
                {"mastery_score": 0, "verified_checks": 0, "last_feedback": "", "updated_at": None},
            )
            scores.append(prog["mastery_score"])
            if prog["verified_checks"] > 0:
                checked_words += 1
            words_out.append({**w, **prog})
        pct = round(sum(scores) / max(1, len(scores)), 1)
        modules_out.append(
            {
                "key": key,
                "title": mod["title"],
                "description": mod["description"],
                "mastery_pct": pct,
                "checked_words": checked_words,
                "total_words": len(mod["words"]),
                "rating": mastery_rating_label(pct, checked_words, len(mod["words"])),
                "words": words_out,
            }
        )
    return {"level": lvl, "band_label": band["band_label"], "modules": modules_out}


def grade_vocab_attempt_fallback(word: dict, attempt: str) -> tuple[int, bool, str]:
    term_tokens = {t for t in re.findall(r"[a-z]+", word["term"].lower()) if len(t) > 2}
    attempt_tokens = set(re.findall(r"[a-z]+", attempt.lower()))
    def_tokens = {t for t in re.findall(r"[a-z]+", word["definition"].lower()) if len(t) > 3}

    has_term = bool(term_tokens.intersection(attempt_tokens))
    overlap = len(def_tokens.intersection(attempt_tokens))
    long_enough = len(attempt.split()) >= 4

    score = 15
    if has_term:
        score += 45
    if overlap >= 1:
        score += 20
    if long_enough:
        score += 15
    score = min(100, score)
    passed = score >= 65
    if passed:
        feedback = f"Verified usage of '{word['term']}' in context (offline check)."
    else:
        feedback = f"Include '{word['term']}' clearly in a full sentence matching: {word['definition']}"
    return score, passed, feedback


def grade_vocab_attempt(word: dict, attempt: str) -> tuple[int, bool, str]:
    if not GEMINI_API_KEY:
        return grade_vocab_attempt_fallback(word, attempt)

    prompt = (
        "Grade this English vocabulary recall check strictly as JSON with keys "
        '{"score": 0-100, "passed": true/false, "feedback": "short actionable note"}. '
        f"Target word: {word['term']} ({word['ipa']})\n"
        f"Definition: {word['definition']}\n"
        f"Reference example: {word['example']}\n"
        f"Learner attempt: {attempt}"
    )
    body = json.dumps(
        {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json"},
        }
    ).encode("utf-8")
    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{GEMINI_CHECK_MODEL}:generateContent?key={GEMINI_API_KEY}"
    )
    req = urlrequest.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlrequest.urlopen(req, timeout=10) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        text = payload["candidates"][0]["content"]["parts"][0]["text"]
        parsed = json.loads(text)
        score = max(0, min(100, int(parsed.get("score", 0))))
        passed = bool(parsed.get("passed", score >= 65))
        feedback = str(parsed.get("feedback") or "").strip() or "Checked."
        return score, passed, feedback
    except (urlerror.URLError, TimeoutError, KeyError, ValueError, TypeError, json.JSONDecodeError):
        return grade_vocab_attempt_fallback(word, attempt)


@app.post("/api/vocab/check")
def check_vocab(payload: VocabCheckPayload, user: dict = Depends(require_user)) -> dict:
    word = find_vocab_word(payload.module_key, payload.word_id)
    if not word:
        raise HTTPException(status_code=404, detail="Vocabulary item not found")

    attempt = payload.attempt.strip()
    check_score, passed, feedback = grade_vocab_attempt(word, attempt)

    with get_db() as conn:
        row = conn.execute(
            "SELECT mastery_score, verified_checks FROM vocab_progress WHERE user_id = ? AND word_id = ?",
            (user["id"], payload.word_id),
        ).fetchone()
        prev_score = row["mastery_score"] if row else 0
        prev_checks = row["verified_checks"] if row else 0

        if prev_checks == 0:
            new_score = check_score
        else:
            new_score = round(prev_score * 0.45 + check_score * 0.55)
        new_score = max(0, min(100, int(new_score)))
        new_checks = prev_checks + 1
        ts = iso_now()

        conn.execute(
            """
            INSERT INTO vocab_progress (user_id, module_key, word_id, mastery_score, verified_checks, last_feedback, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(user_id, word_id) DO UPDATE SET
                mastery_score = excluded.mastery_score,
                verified_checks = excluded.verified_checks,
                last_feedback = excluded.last_feedback,
                updated_at = excluded.updated_at
            """,
            (user["id"], payload.module_key, payload.word_id, new_score, new_checks, feedback, ts),
        )
    return {
        "word_id": payload.word_id,
        "check_score": check_score,
        "passed": passed,
        "feedback": feedback,
        "mastery_score": new_score,
        "verified_checks": new_checks,
    }


def pick_pronunciation_drill(level: int, index: int = 0) -> dict:
    band_key = get_band_key(clamp_level(level, 5))
    items = PRONUNCIATION_DRILL_BANK[band_key]
    item = items[index % len(items)]
    return {"band": band_key, "index": index % len(items), **item}


def grade_pronunciation_fallback(target: str, attempt: str, threshold: int) -> tuple[int, bool, str]:
    target_tokens = re.findall(r"[a-z']+", target.lower())
    attempt_tokens = re.findall(r"[a-z']+", attempt.lower())
    if not target_tokens:
        return 0, False, "No target words found."

    target_set = set(target_tokens)
    attempt_set = set(attempt_tokens)
    overlap = len(target_set.intersection(attempt_set)) / len(target_set)
    order_matches = sum(1 for i, tok in enumerate(target_tokens) if i < len(attempt_tokens) and attempt_tokens[i] == tok)
    order_ratio = order_matches / len(target_tokens)
    score = round((overlap * 0.55 + order_ratio * 0.45) * 100)
    score = max(0, min(100, score))
    passed = score >= threshold
    missing = [t for t in target_tokens if t not in attempt_set]
    if passed:
        note = "Near-perfect match. Ready for the next sentence."
    elif missing:
        note = f"Repeat again focusing on missing/unclear words: {', '.join(missing[:4])}."
    else:
        note = "Repeat again with cleaner word order and stronger stress."
    return score, passed, note


def grade_pronunciation_attempt(target: str, attempt: str, threshold: int) -> tuple[int, bool, str, str]:
    drill_meta = next((d for b in PRONUNCIATION_DRILL_BANK.values() for d in b if d["sentence"] == target), None)
    default_ipa = drill_meta["ipa"] if drill_meta else ""

    if not GEMINI_API_KEY:
        score, passed, note = grade_pronunciation_fallback(target, attempt, threshold)
        return score, passed, note, default_ipa

    prompt = (
        f"Score how accurately this learner repetition matches the target English sentence (pass threshold: {threshold}/100). "
        "Return strict JSON: "
        '{"score": 0-100, "passed": true/false, "ipa": "/.../", "feedback": "concise coaching note"}. '
        f"Target: {target}\nAttempt: {attempt}"
    )
    body = json.dumps(
        {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json"},
        }
    ).encode("utf-8")
    url = (
        f"https://generativelanguage.googleapis.com/v1beta/models/"
        f"{GEMINI_CHECK_MODEL}:generateContent?key={GEMINI_API_KEY}"
    )
    req = urlrequest.Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlrequest.urlopen(req, timeout=10) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        text = payload["candidates"][0]["content"]["parts"][0]["text"]
        parsed = json.loads(text)
        score = max(0, min(100, int(parsed.get("score", 0))))
        passed = bool(parsed.get("passed", score >= threshold))
        ipa = str(parsed.get("ipa") or default_ipa).strip()
        feedback = str(parsed.get("feedback") or "").strip() or "Repeat until it is crisp."
        return score, passed, feedback, ipa
    except (urlerror.URLError, TimeoutError, KeyError, ValueError, TypeError, json.JSONDecodeError):
        score, passed, note = grade_pronunciation_fallback(target, attempt, threshold)
        return score, passed, note, default_ipa


@app.get("/api/pronunciation/next")
def next_pronunciation_drill(level: int = 5, index: int = 0, user: dict = Depends(require_user)) -> dict:
    return pick_pronunciation_drill(clamp_level(level, 5), max(0, index))


@app.post("/api/pronunciation/check")
def check_pronunciation(payload: PronunciationCheckPayload, user: dict = Depends(require_user)) -> dict:
    target = payload.target_sentence.strip()
    attempt = payload.attempt.strip()
    score, passed, feedback, ipa = grade_pronunciation_attempt(target, attempt, payload.pass_threshold)
    if not passed:
        save_error_to_db(
            user["id"],
            {
                "original": attempt,
                "correction": target,
                "explanation": f"Pronunciation drill ({score}/{payload.pass_threshold}): {feedback}",
                "category": "pronunciation",
                "ipa_hint": ipa,
            },
            {"level": 5, "grammar_focus": 5, "pronunciation_focus": 10},
        )
    return {
        "score": score,
        "passed": passed,
        "ipa": ipa,
        "feedback": feedback,
        "next_action": "next_sentence" if passed else "repeat_until_perfect",
    }


def build_grammar_drill_prompt(level: int, grammar_focus: int, pronunciation_focus: int) -> str:
    level_desc = LEVEL_LABELS.get(level, f"Level {level}/10")
    return (
        f"Start a short grammar drill for a student at level {level}/10 ({level_desc}) "
        f"with grammar_focus={grammar_focus}/10 and pronunciation_focus={pronunciation_focus}/10. "
        "Give ONE concise grammar rule suitable for this level, 2 brief examples, "
        "and 1 quick fill-in-the-blank or spoken check question. "
        "Keep it under 30 seconds of speech, then invite the student into a short conversation using that structure."
    )


def build_pronunciation_drill_prompt(level: int, index: int = 0) -> str:
    drill = pick_pronunciation_drill(level, index)
    return (
        "Start a strict REPEAT-UNTIL-PERFECT pronunciation drill. "
        f"Target sentence: \"{drill['sentence']}\" (IPA: {drill['ipa']}). "
        f"Focus: {drill['focus']} "
        "Read the sentence clearly once, then ask the student to repeat it. "
        "Do NOT move to a new sentence until the student repeats it accurately with crisp stress and articulation; "
        "if not yet perfect, log the issue via `log_language_error` (category='pronunciation') and ask them to try again."
    )


def build_error_drill_prompt(user_id: int, level: int) -> str:
    with get_db() as conn:
        rows = conn.execute(
            """
            SELECT original, correction, category
            FROM error_logs
            WHERE user_id = ? AND mastered = 0
            ORDER BY review_count ASC, id DESC
            LIMIT 5
            """,
            (user_id,),
        ).fetchall()
    if not rows:
        return build_grammar_drill_prompt(level, 7, 7)
    lines = "\n".join(f"- [{r['category']}] '{r['original']}' -> '{r['correction']}'" for r in rows)
    return (
        f"Run a focused error-elimination drill for a student at level {level}/10. "
        "Have the student practice fixing these past mistakes one by one in short spoken turns, "
        "giving brief IPA/grammar feedback after each attempt:\n"
        f"{lines}"
    )


def build_vocab_drill_prompt(module_key: str, level: int) -> str:
    mod = get_modules_for_level(level).get(module_key)
    if not mod:
        for band in VOCAB_BANKS_BY_BAND.values():
            if module_key in band["modules"]:
                mod = band["modules"][module_key]
                break
    if not mod:
        return build_grammar_drill_prompt(level, 6, 6)
    terms = ", ".join(w["term"] for w in mod["words"])
    return (
        f"Run a vocabulary coaching session for topic '{mod['title']}' at level {level}/10. "
        f"Target words: {terms}. "
        "Introduce 2 target words with IPA and example sentences, then ask the student to use them in a natural sentence."
    )


def build_setup_message(level: int, grammar_focus: int, pronunciation_focus: int) -> dict:
    level_desc = LEVEL_LABELS.get(level, f"Level {level}/10")
    instructions = (
        f"You are an encouraging, structured English teacher tutoring a student at level {level}/10 ({level_desc}). "
        f"Calibration sliders (1-10): teaching_level={level}, grammar_focus={grammar_focus}, pronunciation_focus={pronunciation_focus}. "
        "Structure sessions with a concise grammar/vocabulary focus followed by natural conversation. "
        f"- Grammar (strictness {grammar_focus}/10): catch glaring grammar errors and recast naturally. "
        f"- Pronunciation (strictness {pronunciation_focus}/10): catch glaring pronunciation errors with IPA cues. "
        "Whenever you spot a glaring grammar, pronunciation, vocabulary, or phrasing mistake, "
        "silently call `log_language_error` in parallel with your spoken response."
    )
    return {
        "setup": {
            "model": GEMINI_LIVE_MODEL,
            "generationConfig": {"responseModalities": ["AUDIO"]},
            "systemInstruction": {"parts": [{"text": instructions}]},
            "tools": [
                {
                    "functionDeclarations": [
                        {
                            "name": "log_language_error",
                            "description": "Log a glaring grammar, pronunciation, vocabulary, or phrasing mistake.",
                            "parameters": {
                                "type": "OBJECT",
                                "properties": {
                                    "original": {"type": "STRING"},
                                    "correction": {"type": "STRING"},
                                    "explanation": {"type": "STRING"},
                                    "category": {
                                        "type": "STRING",
                                        "enum": ["grammar", "pronunciation", "vocabulary", "phrasing"],
                                    },
                                    "ipa_hint": {"type": "STRING"},
                                },
                                "required": ["original", "correction", "explanation", "category"],
                            },
                        }
                    ]
                }
            ],
        }
    }


ICON_SVG = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">
  <rect width="512" height="512" rx="112" fill="#0f172a"/>
  <circle cx="256" cy="216" r="84" fill="#38bdf8"/>
  <path d="M148 232a108 108 0 0 0 216 0" fill="none" stroke="#e2e8f0" stroke-width="28" stroke-linecap="round"/>
  <line x1="256" y1="340" x2="256" y2="416" stroke="#e2e8f0" stroke-width="28" stroke-linecap="round"/>
  <line x1="196" y1="416" x2="316" y2="416" stroke="#e2e8f0" stroke-width="28" stroke-linecap="round"/>
</svg>"""

MANIFEST_JSON = {
    "name": "English Tutor",
    "short_name": "Tutor",
    "start_url": "./",
    "scope": "./",
    "display": "standalone",
    "background_color": "#0f172a",
    "theme_color": "#0f172a",
    "icons": [{"src": "./icon.svg", "sizes": "any", "type": "image/svg+xml", "purpose": "any maskable"}],
}

SW_JS = """const CACHE_NAME = "tutor-pwa-v8";
const ASSETS = ["./", "./manifest.json", "./icon.svg"];
self.addEventListener("install", (e) => { e.waitUntil(caches.open(CACHE_NAME).then((c) => c.addAll(ASSETS))); self.skipWaiting(); });
self.addEventListener("activate", (e) => { e.waitUntil(caches.keys().then((ks) => Promise.all(ks.filter((k) => k !== CACHE_NAME).map((k) => caches.delete(k))))); self.clients.claim(); });
self.addEventListener("fetch", (e) => {
  const u = new URL(e.request.url);
  if (u.pathname.includes("/ws/") || u.pathname.includes("/api/")) return;
  e.respondWith(fetch(e.request).catch(() => caches.match(e.request)));
});"""

PWA_HTML = """<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover" />
  <meta name="theme-color" content="#0f172a" />
  <meta name="apple-mobile-web-app-capable" content="yes" />
  <link rel="manifest" href="manifest.json" />
  <link rel="icon" type="image/svg+xml" href="icon.svg" />
  <title>English Tutor</title>
  <style>
    :root { color-scheme: dark; }
    * { box-sizing: border-box; }
    body { margin:0; font-family:-apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,sans-serif; background:#0f172a; color:#f8fafc; padding:16px; max-width:920px; margin-inline:auto; }
    .row { display:flex; gap:8px; flex-wrap:wrap; align-items:center; margin-bottom:12px; }
    .between { justify-content:space-between; }
    button, input, select { border-radius:10px; border:1px solid #334155; padding:10px 12px; font-size:14px; background:#1e293b; color:#f8fafc; }
    button { border:0; background:#38bdf8; color:#0f172a; font-weight:600; cursor:pointer; }
    button:disabled { opacity:.5; cursor:not-allowed; }
    button.secondary { background:#334155; color:#f8fafc; }
    button.stop { background:#ef4444; color:#fff; }
    button.good { background:#22c55e; color:#052e16; }
    .tabs button { background:#1e293b; color:#cbd5e1; border:1px solid #334155; }
    .tabs button.active { background:#38bdf8; color:#0f172a; border-color:#38bdf8; }
    .panel, .card { background:#1e293b; border:1px solid #334155; border-radius:12px; padding:14px; margin-bottom:12px; }
    .pill { display:inline-flex; align-items:center; gap:6px; padding:5px 10px; border-radius:999px; font-size:12px; background:#0f172a; color:#cbd5e1; border:1px solid #334155; }
    .pill.live { color:#4ade80; border-color:#166534; }
    .err-banner { background:#450a0a; border:1px solid #991b1b; color:#fecaca; padding:10px 12px; border-radius:10px; font-size:13px; }
    .orig { text-decoration:line-through; color:#94a3b8; }
    .fix { color:#4ade80; font-weight:600; margin-top:2px; }
    .ipa { color:#fbbf24; font-size:13px; margin-top:3px; }
    .exp { color:#cbd5e1; font-size:13px; margin-top:4px; }
    .muted { color:#94a3b8; font-size:13px; }
    .bar-bg { height:8px; background:#0f172a; border-radius:999px; overflow:hidden; margin:8px 0; }
    .bar-fill { height:100%; background:#38bdf8; transition:width .25s ease; }
    .word-grid { display:grid; grid-template-columns:repeat(auto-fit,minmax(260px,1fr)); gap:10px; }
    .slider-grid { display:grid; gap:10px; }
    .slider-top { display:flex; justify-content:space-between; font-size:14px; margin-bottom:4px; }
    pre { background:#020617; border:1px solid #1e293b; border-radius:12px; padding:12px; font-size:12px; max-height:220px; overflow:auto; white-space:pre-wrap; }
    .hidden { display:none; }
  </style>
</head>
<body>
  <div id="authBox" class="panel" style="max-width:480px;margin:32px auto;">
    <h2 style="margin:0 0 6px;">English Tutor</h2>
    <p class="muted" style="margin:0 0 12px;">Sign in or create a local profile to save your error history, drills, and verified topic mastery.</p>
    <form id="authForm" class="slider-grid">
      <input id="authUser" placeholder="Username (2+ chars)" autocomplete="username" required />
      <input id="authPass" type="password" placeholder="Password (4+ chars)" autocomplete="current-password" required />
      <div class="row" style="margin:0;">
        <button id="loginBtn" type="submit">Login</button>
        <button id="regBtn" class="secondary" type="button">Create Account</button>
      </div>
    </form>
    <div id="authMsg" class="err-banner hidden" style="margin-top:10px;"></div>
    <p id="httpsHint" class="muted hidden" style="margin:10px 0 0;">Tip: browsers require HTTPS (or localhost) for microphone access. For voice sessions, open via Home Assistant Ingress over HTTPS or your reverse proxy.</p>
  </div>

  <div id="appBox" class="hidden">
    <div class="row between panel" style="padding:10px 14px;">
      <div class="row" style="margin:0;">
        <strong id="whoAmI"></strong>
        <span id="statusPill" class="pill">Ready</span>
        <span id="duePill" class="pill">0 due errors</span>
      </div>
      <button id="logoutBtn" class="secondary" type="button">Logout</button>
    </div>

    <div class="row tabs">
      <button data-tab="tutor" class="active" type="button">Tutor</button>
      <button data-tab="errors" type="button">Errors & Drills</button>
      <button data-tab="vocab" type="button">Vocabulary</button>
    </div>

    <section id="tab-tutor">
      <div class="panel">
        <div class="row" style="margin-bottom:14px;">
          <button id="toggleBtn" type="button">Start Session</button>
          <button id="drillBtn" class="secondary" type="button">Grammar Drill</button>
          <button id="pronDrillBtn" class="secondary" type="button">Perfect Pronunciation</button>
          <button id="errDrillBtn" class="secondary" type="button">Eliminate Errors Drill</button>
          <button id="clearLiveBtn" class="secondary" type="button">Clear Live Fixes</button>
        </div>
        <div class="slider-grid">
          <div>
            <div class="slider-top"><strong>Teaching Level</strong><span id="lvlLbl">5 · B1 · Intermediate</span></div>
            <input id="lvl" type="range" min="1" max="10" value="5" style="width:100%" />
          </div>
          <div>
            <div class="slider-top"><strong>Grammar Focus</strong><span id="grLbl">6 / 10</span></div>
            <input id="gr" type="range" min="1" max="10" value="6" style="width:100%" />
          </div>
          <div>
            <div class="slider-top"><strong>Pronunciation Focus</strong><span id="prLbl">6 / 10</span></div>
            <input id="pr" type="range" min="1" max="10" value="6" style="width:100%" />
          </div>
        </div>
      </div>

      <div id="pronBox" class="panel hidden">
        <div class="row between" style="margin-bottom:6px;">
          <strong>Perfect Pronunciation Loop (Repeat Until Perfect)</strong>
          <span id="pronStatePill" class="pill">Attempt 0 · Target 90%</span>
        </div>
        <div id="pronSentence" style="font-size:17px;font-weight:600;color:#f8fafc;"></div>
        <div id="pronIpa" class="ipa"></div>
        <div id="pronFocus" class="muted" style="margin-top:4px;"></div>
        <div class="row" style="margin-top:10px;margin-bottom:6px;">
          <input id="pronAttempt" placeholder="Type or paste what you said to verify..." style="flex:1;min-width:200px;" />
          <button id="pronCheckBtn" type="button">Verify Attempt</button>
          <button id="pronNextBtn" class="secondary" type="button">Next Sentence</button>
        </div>
        <div id="pronFeedback" class="muted">Repeat the sentence aloud (and/or verify) until it reaches 90%+.</div>
      </div>

      <div id="sessionAlert" class="err-banner hidden" style="margin-bottom:12px;"></div>

      <h3>Live Corrections</h3>
      <div id="liveFixes"><p class="muted">Corrections from your current session will appear here without interrupting speech.</p></div>

      <h3>Transcript / Log</h3>
      <pre id="log"></pre>
    </section>

    <section id="tab-errors" class="hidden">
      <div class="row between panel" style="padding:10px 14px;">
        <div class="row" style="margin:0;">
          <button id="refreshErrBtn" class="secondary" type="button">Reload</button>
          <label class="muted"><input id="onlyUnmastered" type="checkbox" checked /> Only unmastered</label>
        </div>
        <div class="row" style="margin:0;">
          <a id="exportCsvLink" href="api/errors/export.csv" style="text-decoration:none;"><button class="secondary" type="button">Export CSV</button></a>
          <button id="clearHistoryBtn" class="stop" type="button">Delete History</button>
        </div>
      </div>
      <div id="errorHistory"></div>
    </section>

    <section id="tab-vocab" class="hidden">
      <div class="row between panel" style="padding:10px 14px;">
        <div>
          <strong id="vocabBandLabel">Level Topics</strong>
          <div class="muted">Automatically generated from your Teaching Level. Mastery updates only after a verified recall check.</div>
        </div>
        <button id="regenVocabBtn" class="secondary" type="button">Generate for Level</button>
      </div>
      <div id="vocabModules"></div>
    </section>
  </div>

<script>
const LEVEL_MAP = {
  1:"A1 · Absolute Beginner", 2:"A1+ · Elementary", 3:"A2 · Pre-Intermediate",
  4:"A2+ · Lower Intermediate", 5:"B1 · Intermediate", 6:"B1+ · Upper-Intermediate",
  7:"B2 · Strong B2", 8:"B2+/C1 · Advanced", 9:"C1 · Fluent / Academic", 10:"C2 · Near-Native"
};
const $ = (id) => document.getElementById(id);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));

const BASE_PATH = (() => {
  let p = location.pathname;
  if (p.endsWith("/test")) p = p.slice(0, -4);
  if (!p.endsWith("/")) p += "/";
  return p;
})();
const apiUrl = (path) => `${BASE_PATH}${String(path).replace(/^\\/+/, "")}`;
const wsUrl = (path) => {
  const proto = location.protocol === "https:" ? "wss:" : "ws:";
  return `${proto}//${location.host}${apiUrl(path)}`;
};
if ($("exportCsvLink")) $("exportCsvLink").href = apiUrl("api/errors/export.csv");
if (!window.isSecureContext && $("httpsHint")) $("httpsHint").classList.remove("hidden");

let ws=null, inCtx=null, playCtx=null, stream=null, proc=null, srcNode=null, nextTime=0, running=false, pendingCmd=null, hasLiveFix=false;
let pronIndex=0, pronAttempts=0, currentPronDrill=null;

function log(m){ $("log").textContent += m + "\\n"; $("log").scrollTop = $("log").scrollHeight; }
function setStatus(text, live=false){ $("statusPill").textContent = text; $("statusPill").classList.toggle("live", live); }
function showSessionAlert(msg){ const el=$("sessionAlert"); if(!msg){ el.classList.add("hidden"); el.textContent=""; } else { el.textContent=msg; el.classList.remove("hidden"); } }
function showAuthError(msg){ const el=$("authMsg"); el.textContent=msg; el.classList.remove("hidden"); }

function formatApiError(raw){
  try {
    const parsed = JSON.parse(raw);
    if (typeof parsed.detail === "string") return parsed.detail;
    if (Array.isArray(parsed.detail)) {
      return parsed.detail.map((d) => `${Array.isArray(d.loc)?d.loc[d.loc.length-1]:"field"}: ${d.msg}`).join(" · ");
    }
  } catch {}
  return raw || "Request failed";
}

async function api(path, opts={}){
  const r = await fetch(apiUrl(path), { headers:{"Content-Type":"application/json"}, ...opts });
  const text = await r.text();
  if (!r.ok) throw new Error(formatApiError(text));
  return text ? JSON.parse(text) : {};
}

function showLoggedIn(user){
  $("authMsg").classList.add("hidden");
  $("authBox").classList.add("hidden");
  $("appBox").classList.remove("hidden");
  $("whoAmI").textContent = user.username;
  if (user.ingress_user) $("logoutBtn").classList.add("hidden");
  else $("logoutBtn").classList.remove("hidden");
  loadErrors();
  loadVocab();
}

async function checkMe(){
  const r = await fetch(apiUrl("api/auth/me"));
  if (r.ok) showLoggedIn(await r.json());
}

async function submitAuth(mode){
  const username = $("authUser").value.trim();
  const password = $("authPass").value;
  if (username.length < 2) return showAuthError("Username must be at least 2 characters.");
  if (password.length < 4) return showAuthError("Password must be at least 4 characters.");
  $("authMsg").classList.add("hidden");
  try {
    const data = await api(`/api/auth/${mode}`, { method:"POST", body:JSON.stringify({ username, password }) });
    showLoggedIn(data);
  } catch(e){ showAuthError(e.message); }
}

$("authForm").onsubmit = (e) => { e.preventDefault(); submitAuth("login"); };
$("regBtn").onclick = () => submitAuth("register");
$("logoutBtn").onclick = async () => { await api("/api/auth/logout", { method:"POST" }); location.reload(); };

document.querySelectorAll(".tabs button").forEach((b) => {
  b.onclick = () => {
    document.querySelectorAll(".tabs button").forEach((x) => x.classList.remove("active"));
    b.classList.add("active");
    ["tutor","errors","vocab"].forEach((t) => $("tab-"+t).classList.toggle("hidden", b.dataset.tab !== t));
    if (b.dataset.tab === "errors") loadErrors();
    if (b.dataset.tab === "vocab") loadVocab();
  };
});

function syncSliders(){
  const l = +$("lvl").value;
  $("lvlLbl").textContent = `${l} · ${LEVEL_MAP[l] || ""}`;
  $("grLbl").textContent = `${$("gr").value} / 10`;
  $("prLbl").textContent = `${$("pr").value} / 10`;
}
["lvl","gr","pr"].forEach((k) => { $(k).oninput = syncSliders; });
syncSliders();

$("clearLiveBtn").onclick = () => {
  hasLiveFix = false;
  $("liveFixes").innerHTML = '<p class="muted">Cleared live fixes for this session.</p>';
};

function addLiveFix(d){
  if (!hasLiveFix) { $("liveFixes").innerHTML = ""; hasLiveFix = true; }
  const div = document.createElement("div");
  div.className = "card";
  div.innerHTML = `<span class="pill">${esc(d.category || "correction")}</span>`
    + `<div class="orig" style="margin-top:6px;">${esc(d.original)}</div><div class="fix">${esc(d.correction)}</div>`
    + (d.ipa_hint ? `<div class="ipa">IPA: ${esc(d.ipa_hint)}</div>` : "")
    + `<div class="exp">${esc(d.explanation)}</div>`;
  $("liveFixes").prepend(div);
}

function sendCmd(obj){
  if (!ws || ws.readyState !== 1) return false;
  ws.send(JSON.stringify(obj));
  return true;
}

function setButtonsBusy(busy){
  $("drillBtn").disabled = busy;
  $("pronDrillBtn").disabled = busy;
  $("errDrillBtn").disabled = busy;
}

async function loadPronunciationDrill(resetAttempts=true){
  const lvl = +$("lvl").value;
  const drill = await api(`/api/pronunciation/next?level=${lvl}&index=${pronIndex}`);
  currentPronDrill = drill;
  if (resetAttempts) pronAttempts = 0;
  $("pronBox").classList.remove("hidden");
  $("pronSentence").textContent = drill.sentence;
  $("pronIpa").textContent = `IPA: ${drill.ipa}`;
  $("pronFocus").textContent = `Focus: ${drill.focus}`;
  $("pronStatePill").textContent = `Attempt ${pronAttempts} · Target 90%`;
  $("pronFeedback").textContent = "Repeat the sentence aloud (and/or verify) until it reaches 90%+, then move on.";
  return drill;
}

async function startSession(cmd=null){
  showSessionAlert("");
  if (!window.isSecureContext || !navigator.mediaDevices || !navigator.mediaDevices.getUserMedia) {
    showSessionAlert("Microphone access requires HTTPS (or localhost). Open this app via Home Assistant Ingress over HTTPS or through your HTTPS reverse proxy.");
    return;
  }
  pendingCmd = cmd;
  setButtonsBusy(true);
  const q = new URLSearchParams({ level:$("lvl").value, grammar_focus:$("gr").value, pronunciation_focus:$("pr").value });
  ws = new WebSocket(wsUrl(`ws/tutor?${q}`));
  playCtx = new AudioContext({ sampleRate: 24000 });
  nextTime = playCtx.currentTime;

  ws.onopen = () => {
    setStatus("Connected · Listening", true);
    setButtonsBusy(false);
    if (pendingCmd) { const c = pendingCmd; pendingCmd = null; setTimeout(() => sendCmd(c), 250); }
  };
  ws.onclose = (ev) => {
    if (ev.code !== 1000 && !running) showSessionAlert(`Connection closed (${ev.code}). Check your Gemini API quota/billing.`);
    stopSession();
  };
  ws.onmessage = (e) => {
    const msg = JSON.parse(e.data);
    if (msg.type === "error") { showSessionAlert(msg.message); log("ERR: " + msg.message); }
    if (msg.type === "error_correction") { addLiveFix(msg.data||{}); loadErrors(); }
    if (msg.type === "transcript") log("AI: " + msg.text);
    if (msg.type === "audio") {
      const raw = Uint8Array.from(atob(msg.payload), (c) => c.charCodeAt(0));
      const pcm = new Int16Array(raw.buffer);
      const buf = playCtx.createBuffer(1, pcm.length, 24000);
      const ch = buf.getChannelData(0);
      for (let i=0;i<pcm.length;i++) ch[i] = pcm[i]/32768;
      const src = playCtx.createBufferSource();
      src.buffer = buf; src.connect(playCtx.destination);
      nextTime = Math.max(nextTime, playCtx.currentTime); src.start(nextTime); nextTime += buf.duration;
    }
  };

  try {
    stream = await navigator.mediaDevices.getUserMedia({ audio: true });
    inCtx = new AudioContext({ sampleRate: 16000 });
    srcNode = inCtx.createMediaStreamSource(stream);
    proc = inCtx.createScriptProcessor(2048, 1, 1);
    proc.onaudioprocess = (ev) => {
      if (!running || !ws || ws.readyState !== 1) return;
      const f32 = ev.inputBuffer.getChannelData(0);
      const i16 = new Int16Array(f32.length);
      for (let i=0;i<f32.length;i++) i16[i] = Math.max(-32768, Math.min(32767, f32[i]*32768));
      const bytes = new Uint8Array(i16.buffer);
      let bin = ""; for (let i=0;i<bytes.length;i++) bin += String.fromCharCode(bytes[i]);
      ws.send(JSON.stringify({ type:"audio", payload:btoa(bin) }));
    };
    srcNode.connect(proc); proc.connect(inCtx.destination);
    running = true;
    $("toggleBtn").textContent = "Stop Session";
    $("toggleBtn").classList.add("stop");
  } catch (e) {
    showSessionAlert("Microphone access failed: " + e.message);
    stopSession();
  }
}

function stopSession(){
  running = false; pendingCmd = null; setButtonsBusy(false);
  $("toggleBtn").textContent = "Start Session"; $("toggleBtn").classList.remove("stop"); setStatus("Stopped", false);
  try{proc?.disconnect();}catch{} try{srcNode?.disconnect();}catch{} try{stream?.getTracks().forEach(t=>t.stop());}catch{}
  try{inCtx?.close();}catch{} try{playCtx?.close();}catch{} try{ws?.close(1000);}catch{}
}

$("toggleBtn").onclick = () => running ? stopSession() : startSession(null);
$("drillBtn").onclick = () => {
  const cmd = {type:"grammar_drill", level:+$("lvl").value, grammar_focus:+$("gr").value, pronunciation_focus:+$("pr").value};
  if (!sendCmd(cmd)) startSession(cmd);
};
$("pronDrillBtn").onclick = async () => {
  const drill = await loadPronunciationDrill(true);
  const cmd = {type:"pronunciation_drill", level:+$("lvl").value, index:pronIndex, sentence:drill.sentence};
  if (!sendCmd(cmd)) startSession(cmd);
};
$("pronCheckBtn").onclick = async () => {
  if (!currentPronDrill) await loadPronunciationDrill(true);
  const attempt = ($("pronAttempt").value || "").trim();
  if (!attempt) return;
  pronAttempts += 1;
  const res = await api("/api/pronunciation/check", {
    method: "POST",
    body: JSON.stringify({ target_sentence: currentPronDrill.sentence, attempt, pass_threshold: 90 }),
  });
  $("pronStatePill").textContent = `Attempt ${pronAttempts} · Score ${res.score}%`;
  $("pronFeedback").textContent = `${res.passed ? "PERFECT — " : "REPEAT — "}${res.feedback}`;
  if (res.passed) {
    pronIndex += 1;
    loadErrors();
  } else {
    sendCmd({type:"pronunciation_drill", level:+$("lvl").value, index:pronIndex, sentence:currentPronDrill.sentence});
    loadErrors();
  }
};
$("pronNextBtn").onclick = async () => {
  pronIndex += 1;
  const drill = await loadPronunciationDrill(true);
  sendCmd({type:"pronunciation_drill", level:+$("lvl").value, index:pronIndex, sentence:drill.sentence});
};
$("errDrillBtn").onclick = () => {
  const cmd = {type:"error_drill", level:+$("lvl").value};
  if (!sendCmd(cmd)) startSession(cmd);
};

async function loadErrors(){
  const only = $("onlyUnmastered").checked ? "1" : "0";
  const data = await api(`/api/errors?only_unmastered=${only}`);
  $("duePill").textContent = `${data.unmastered_count} due errors`;
  $("errorHistory").innerHTML = data.items.map((it) => `
    <div class="card">
      <div class="row between" style="margin-bottom:6px;">
        <span class="pill">${esc(it.category)} · streak ${it.streak}</span>
        <span class="muted">${it.mastered ? "Mastered" : "Needs review"}</span>
      </div>
      <div class="orig">${esc(it.original)}</div>
      <div class="fix">${esc(it.correction)}</div>
      ${it.ipa_hint ? `<div class="ipa">IPA: ${esc(it.ipa_hint)}</div>` : ""}
      <div class="exp">${esc(it.explanation)}</div>
      <div class="row" style="margin-top:10px;margin-bottom:0;">
        <button class="secondary" onclick="reviewErr(${it.id},'again')">Again</button>
        <button onclick="reviewErr(${it.id},'good')">Good</button>
        <button class="good" onclick="reviewErr(${it.id},'mastered')">Mastered</button>
      </div>
    </div>
  `).join("") || '<div class="panel muted">No error records match this filter.</div>';
}

window.reviewErr = async (id, outcome) => { await api(`/api/errors/${id}/review`, {method:"POST", body:JSON.stringify({outcome})}); loadErrors(); };
$("refreshErrBtn").onclick = loadErrors;
$("onlyUnmastered").onchange = loadErrors;
$("clearHistoryBtn").onclick = async () => {
  if (!confirm("Delete all saved error history for your account?")) return;
  await api("/api/errors", { method:"DELETE" });
  loadErrors();
};

async function loadVocab(){
  const lvl = +$("lvl").value;
  const data = await api(`/api/vocab/modules?level=${lvl}`);
  $("vocabBandLabel").textContent = `Topics for ${data.band_label}`;
  $("vocabModules").innerHTML = data.modules.map((m) => `
    <div class="panel">
      <div class="row between">
        <div>
          <strong>${esc(m.title)}</strong> <span class="pill">${esc(m.rating)} · ${m.mastery_pct}% (${m.checked_words}/${m.total_words} checked)</span>
          <div class="muted" style="margin-top:4px;">${esc(m.description)}</div>
        </div>
        <button class="secondary" onclick="drillVocab('${esc(m.key)}')">Practice in Tutor</button>
      </div>
      <div class="bar-bg"><div class="bar-fill" style="width:${m.mastery_pct}%"></div></div>
      <div class="word-grid">
        ${m.words.map((w) => `
          <div class="card" style="margin:0;">
            <div><strong>${esc(w.term)}</strong> <span class="ipa">${esc(w.ipa)}</span></div>
            <div class="exp">${esc(w.definition)}</div>
            <div class="muted" style="margin-top:6px;">Verified mastery: ${w.mastery_score}% (${w.verified_checks} checks)</div>
            <div class="row" style="margin-top:8px;margin-bottom:4px;">
              <input id="chk_${w.id}" placeholder="Write a sentence using '${esc(w.term)}'..." style="flex:1;min-width:160px;" />
              <button onclick="checkVocab('${m.key}','${w.id}')">Check</button>
            </div>
            <div id="fb_${w.id}" class="muted">${w.last_feedback ? esc(w.last_feedback) : "No check yet."}</div>
          </div>
        `).join("")}
      </div>
    </div>
  `).join("");
}

$("regenVocabBtn").onclick = loadVocab;

window.checkVocab = async (module_key, word_id) => {
  const input = $(`chk_${word_id}`);
  const attempt = (input?.value || "").trim();
  if (attempt.length < 2) return;
  const res = await api("/api/vocab/check", {
    method: "POST",
    body: JSON.stringify({ module_key, word_id, attempt }),
  });
  await loadVocab();
  const fb = $(`fb_${word_id}`);
  if (fb) fb.textContent = `${res.passed ? "Passed" : "Retry"} (${res.check_score}/100): ${res.feedback}`;
};

window.drillVocab = (module_key) => {
  document.querySelector('[data-tab="tutor"]').click();
  const cmd = {type:"vocab_drill", module_key, level:+$("lvl").value};
  if (!sendCmd(cmd)) startSession(cmd);
};

if ("serviceWorker" in navigator && !BASE_PATH.includes("/api/hassio_ingress/")) {
  navigator.serviceWorker.register(apiUrl("sw.js"), { scope: BASE_PATH }).catch(() => {});
}
checkMe();
</script>
</body>
</html>"""


@app.get("/manifest.json")
async def get_manifest() -> JSONResponse:
    return JSONResponse(MANIFEST_JSON, media_type="application/manifest+json")


@app.get("/icon.svg")
async def get_icon() -> Response:
    return Response(content=ICON_SVG, media_type="image/svg+xml")


@app.get("/sw.js")
async def get_sw() -> Response:
    return Response(content=SW_JS, media_type="application/javascript")


@app.get("/", response_class=HTMLResponse)
@app.get("/test", response_class=HTMLResponse)
async def get_test_page() -> HTMLResponse:
    return HTMLResponse(PWA_HTML)


@app.websocket("/ws/tutor")
async def websocket_tutor(client_ws: WebSocket) -> None:
    await client_ws.accept()
    client_host = client_ws.client.host if client_ws.client else None
    user = get_trusted_ingress_user(client_ws.headers, client_host) or get_user_by_token(
        client_ws.cookies.get(SESSION_COOKIE)
    )
    if not user:
        await client_ws.send_json({"type": "error", "message": "Please sign in first"})
        await client_ws.close(code=4401)
        return

    if not GEMINI_API_KEY:
        await client_ws.send_json(
            {
                "type": "error",
                "message": "Missing GEMINI_API_KEY. Set it in the Home Assistant app Configuration tab (or .env for local runs).",
            }
        )
        await client_ws.close(code=1008)
        return

    level = clamp_level(client_ws.query_params.get("level"), 5)
    grammar_focus = clamp_level(client_ws.query_params.get("grammar_focus"), 6)
    pronunciation_focus = clamp_level(client_ws.query_params.get("pronunciation_focus"), 6)
    session_meta = {"level": level, "grammar_focus": grammar_focus, "pronunciation_focus": pronunciation_focus}
    setup_message = build_setup_message(level, grammar_focus, pronunciation_focus)

    try:
        async with websockets.connect(GEMINI_LIVE_URL) as gemini_ws:
            await gemini_ws.send(json.dumps(setup_message))

            async def browser_to_gemini() -> None:
                try:
                    while True:
                        msg = await client_ws.receive_text()
                        data = json.loads(msg)
                        t = data.get("type")
                        if t == "audio":
                            await gemini_ws.send(
                                json.dumps(
                                    {
                                        "realtimeInput": {
                                            "mediaChunks": [
                                                {"mimeType": "audio/pcm;rate=16000", "data": data["payload"]}
                                            ]
                                        }
                                    }
                                )
                            )
                        elif t in ("grammar_drill", "pronunciation_drill", "error_drill", "vocab_drill"):
                            lvl = clamp_level(data.get("level"), level)
                            if t == "grammar_drill":
                                prompt = build_grammar_drill_prompt(
                                    lvl,
                                    clamp_level(data.get("grammar_focus"), grammar_focus),
                                    clamp_level(data.get("pronunciation_focus"), pronunciation_focus),
                                )
                            elif t == "pronunciation_drill":
                                idx = int(data.get("index") or 0)
                                prompt = build_pronunciation_drill_prompt(lvl, idx)
                            elif t == "error_drill":
                                prompt = build_error_drill_prompt(user["id"], lvl)
                            else:
                                prompt = build_vocab_drill_prompt(str(data.get("module_key") or ""), lvl)
                            await gemini_ws.send(
                                json.dumps(
                                    {
                                        "clientContent": {
                                            "turns": [{"role": "user", "parts": [{"text": prompt}]}],
                                            "turnComplete": True,
                                        }
                                    }
                                )
                            )
                except WebSocketDisconnect:
                    pass

            async def gemini_to_browser() -> None:
                async for raw_message in gemini_ws:
                    event = json.loads(raw_message)
                    server_content = event.get("serverContent")
                    if server_content:
                        for part in server_content.get("modelTurn", {}).get("parts", []):
                            inline_data = part.get("inlineData")
                            if inline_data and inline_data.get("mimeType", "").startswith("audio/pcm"):
                                await client_ws.send_json({"type": "audio", "payload": inline_data["data"]})
                            if "text" in part:
                                await client_ws.send_json({"type": "transcript", "role": "assistant", "text": part["text"]})

                    tool_call = event.get("toolCall")
                    if tool_call:
                        responses = []
                        for call in tool_call.get("functionCalls", []):
                            if call.get("name") == "log_language_error":
                                args = call.get("args", {})
                                err_id = save_error_to_db(user["id"], args, session_meta)
                                await client_ws.send_json({"type": "error_correction", "data": {"id": err_id, **args}})
                                responses.append({"id": call.get("id"), "name": call.get("name"), "response": {"status": "logged"}})
                        if responses:
                            await gemini_ws.send(json.dumps({"toolResponse": {"functionResponses": responses}}))

            tasks = [asyncio.create_task(browser_to_gemini()), asyncio.create_task(gemini_to_browser())]
            done, pending = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for t in pending:
                t.cancel()
            for t in done:
                if t.exception():
                    print(f"Task error: {t.exception()}")
    except Exception as exc:
        print(f"WebSocket session error: {exc}")
        try:
            await client_ws.send_json({"type": "error", "message": str(exc)})
        except Exception:
            pass
    finally:
        try:
            await client_ws.close()
        except Exception:
            pass

