#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
GDZgo — Full-Stack Single-File Render Server (Python 3.13.2)
Includes:
  1. iOS-styled Telegram Mini App (GET /) with full GDZgo feature parity:
     - Auth / Telegram auto-link / Maintenance & Ban gates
     - GDZ Catalog (filters, details, lazy media, math formatting, 3-min timer, 3-coin bubble burst)
     - AI Tutor (OpenRouter Vision + Detailed/Brief modes + multi-chat history)
     - Messenger (DMs, Groups, Voice M4A/OGG, Photos, Edit/Delete, Reactions, Paid unlocks, Moderation)
     - Profile, Settings ("Изменить" menu, Nickname gradient in Quick Edit, Backgrounds, Privacy, Referrals, Support)
     - Store & Native Telegram Stars (createInvoiceLink + openInvoice + anti-double-pay cancel guard)
     - Admin Hub (Users, Custom Perms, Materials, Shop, Support, Special Actions & Liquid Glass toggles)
  2. Web Portal (/ & /admin) for Super-Admin & Moderators:
     - Dashboard metrics (Stars revenue Today / 7d / 30d / All-time, completed deals)
     - Full Users + Stars purchase history + Bot chat transcript viewer per user
     - Direct Bot DM & Photo Broadcast
     - Moderator custom permissions + Liquid Glass kill switches (Android App & Render Mini App)
  3. Telegram Bot engine (Webhook or Polling, /start, /pay, /link, pre_checkout_query & invoice cancel guard)
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import html as html_lib
import json
import logging
import os
import secrets
import signal
import sys
import time
import urllib.parse
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Callable, Optional

import aiohttp
from aiohttp import web
import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("gdzgo")

# ==============================================================================
# 1. CONFIGURATION & CONSTANTS
# ==============================================================================
PORT = int(os.environ.get("PORT", "10000"))
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
BOT_TOKEN = os.environ.get("BOT_TOKEN", "").strip()
BOT_USERNAME = os.environ.get("BOT_USERNAME", "").strip().lstrip("@")
OPENROUTER_API_KEY = os.environ.get("OPENROUTER_API_KEY", "").strip()
OPENROUTER_MODEL = os.environ.get("OPENROUTER_MODEL", "nvidia/nemotron-3.5-super-vl:free").strip()
PUBLIC_URL = os.environ.get("RENDER_EXTERNAL_URL", os.environ.get("PUBLIC_URL", "")).strip().rstrip("/")
ENABLE_BOT_POLLING = os.environ.get("ENABLE_BOT_POLLING", "true").strip().lower() in ("1", "true", "yes", "on")
USE_WEBHOOK = os.environ.get("USE_WEBHOOK", "false").strip().lower() in ("1", "true", "yes", "on")
WEBHOOK_SECRET = os.environ.get("WEBHOOK_SECRET", "").strip() or hashlib.sha256((BOT_TOKEN or "gdzgo").encode()).hexdigest()[:24]
ADMIN_SESSION_TTL_SEC = 7 * 24 * 3600
MINIAPP_SESSION_TTL_SEC = 14 * 24 * 3600
INIT_DATA_MAX_AGE_SEC = 24 * 3600
DB_POOL_MIN = int(os.environ.get("DB_POOL_MIN", "1"))
DB_POOL_MAX = int(os.environ.get("DB_POOL_MAX", "5"))

DEFAULT_30D_RUB = 199.0
DEFAULT_10D_RUB = 89.0
DEFAULT_GRAM_RUB_RATE = 350.0
DEFAULT_COINS_PER_RUB = 1.5
DEFAULT_ADMIN_WALLET = "UQAHJCUpqxg3b34QAGBuVLWA2UR9sc7FmJxkr_ueGuP7Hqzi"
DEFAULT_10D_STARS = 50
DEFAULT_30D_STARS = 100
DEFAULT_COINS_PER_STAR = 5.0
REQUIRED_DAILY_ACTIVE_SEC = 180
PREM_DAILY_COINS = 3
COIN_PRICE_10D = 100
COIN_PRICE_30D = 190
ALL_WEB_PERMS = ["view_dashboard", "view_users", "view_chats", "send_dm", "broadcast"]

DB_POOL: Optional[ConnectionPool] = None
HTTP_SESSION: Optional[aiohttp.ClientSession] = None
BOT_POLL_TASK: Optional[asyncio.Task] = None
BOT_ME_USERNAME: str = BOT_USERNAME


def normalize_db_url(raw: str) -> str:
    if not raw:
        return ""
    if "sslmode=" not in raw:
        sep = "&" if "?" in raw else "?"
        raw = f"{raw}{sep}sslmode=require"
    return raw


def init_pool() -> ConnectionPool:
    global DB_POOL
    if DB_POOL is not None:
        return DB_POOL
    dsn = normalize_db_url(DATABASE_URL)
    if not dsn:
        raise RuntimeError("DATABASE_URL is not configured in Render Environment Variables")
    DB_POOL = ConnectionPool(
        conninfo=dsn,
        min_size=max(1, DB_POOL_MIN),
        max_size=max(2, DB_POOL_MAX),
        timeout=15.0,
        max_lifetime=600.0,
        max_idle=120.0,
        kwargs={
            "row_factory": dict_row,
            "keepalives": 1,
            "keepalives_idle": 30,
            "keepalives_interval": 10,
            "keepalives_count": 3,
            "connect_timeout": 12,
        },
        open=True,
    )
    return DB_POOL


@contextmanager
def db_conn():
    pool = init_pool()
    with pool.connection() as conn:
        yield conn


def with_db(fn: Callable[[psycopg.Connection], Any], retries: int = 2) -> Any:
    last_err: Optional[Exception] = None
    for attempt in range(retries + 1):
        try:
            with db_conn() as conn:
                res = fn(conn)
                conn.commit()
                return res
        except (psycopg.OperationalError, psycopg.InterfaceError) as e:
            last_err = e
            log.warning("DB operational error (attempt %s): %s", attempt + 1, e)
            time.sleep(0.25 * (attempt + 1))
        except Exception:
            raise
    if last_err:
        raise last_err


async def run_db(fn: Callable[[psycopg.Connection], Any]) -> Any:
    return await asyncio.to_thread(with_db, fn)


# ==============================================================================
# 2. DATABASE SCHEMA & MIGRATIONS (100% COMPATIBLE WITH ANDROID BANKA_* TABLES)
# ==============================================================================
def init_bot_tables() -> None:
    def _run(conn: psycopg.Connection) -> None:
        with conn.cursor() as cur:
            cur.execute(f"""
                CREATE TABLE IF NOT EXISTS banka_profiles_vault (
                    rec_uid SERIAL PRIMARY KEY,
                    entry_tag VARCHAR(100) UNIQUE NOT NULL,
                    cipher_key VARCHAR(255) NOT NULL,
                    title_first VARCHAR(100) NOT NULL,
                    title_last VARCHAR(100) NOT NULL,
                    cohort_code VARCHAR(50) NOT NULL,
                    rank_badge VARCHAR(30) NOT NULL DEFAULT 'STUDENT',
                    vip_flag BOOLEAN DEFAULT FALSE,
                    premium_until_ms BIGINT DEFAULT NULL,
                    vault_tokens INT DEFAULT 0,
                    last_bonus_day VARCHAR(30) DEFAULT '',
                    joined_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    profile_bio TEXT DEFAULT '',
                    avatar_accent VARCHAR(30) DEFAULT 'cyan',
                    nick_color_1 VARCHAR(20) DEFAULT '',
                    nick_color_2 VARCHAR(20) DEFAULT '',
                    guard_code VARCHAR(10) DEFAULT '',
                    ban_flag BOOLEAN DEFAULT FALSE,
                    ban_reason TEXT DEFAULT '',
                    ban_until_ms BIGINT DEFAULT NULL,
                    perms_json TEXT DEFAULT '',
                    last_seen_at TIMESTAMP NULL,
                    online_flag BOOLEAN DEFAULT FALSE,
                    chat_username VARCHAR(80) DEFAULT '',
                    avatar_b64 TEXT DEFAULT '',
                    hide_role_prefix BOOLEAN DEFAULT FALSE,
                    streak_days INT DEFAULT 0,
                    last_streak_date VARCHAR(20) DEFAULT '',
                    today_active_sec INT DEFAULT 0,
                    today_active_date VARCHAR(20) DEFAULT '',
                    streak_milestones_json TEXT DEFAULT '',
                    last_streak_coin_date VARCHAR(20) DEFAULT '',
                    referral_code VARCHAR(16) DEFAULT '',
                    referred_by_uid INT DEFAULT NULL,
                    referred_at TIMESTAMP NULL,
                    referral_4d_prem_paid BOOLEAN DEFAULT FALSE,
                    referral_earned_coins INT DEFAULT 0,
                    ref_pct_remainder INT DEFAULT 0,
                    privacy_messages VARCHAR(32) DEFAULT 'EVERYONE',
                    privacy_online VARCHAR(24) DEFAULT 'EVERYONE',
                    active_bg_id INT DEFAULT 0,
                    bg_crops_json TEXT DEFAULT '',
                    tg_user_id BIGINT NULL
                );
                ALTER TABLE banka_profiles_vault ADD COLUMN IF NOT EXISTS tg_user_id BIGINT NULL;
                CREATE INDEX IF NOT EXISTS idx_banka_profiles_tg ON banka_profiles_vault (tg_user_id) WHERE tg_user_id IS NOT NULL;

                CREATE TABLE IF NOT EXISTS banka_system_config (
                    cfg_uid INT PRIMARY KEY,
                    maint_flag BOOLEAN DEFAULT FALSE,
                    maint_mod_flag BOOLEAN DEFAULT TRUE,
                    maint_fc_flag BOOLEAN DEFAULT TRUE,
                    ai_off_flag BOOLEAN DEFAULT FALSE,
                    ai_det_off_flag BOOLEAN DEFAULT FALSE,
                    ai_brf_off_flag BOOLEAN DEFAULT FALSE,
                    snow_flag BOOLEAN DEFAULT FALSE,
                    halloween_flag BOOLEAN DEFAULT FALSE,
                    summer_flag BOOLEAN DEFAULT FALSE,
                    spring_flag BOOLEAN DEFAULT FALSE,
                    autumn_flag BOOLEAN DEFAULT FALSE,
                    prem_30d_rub DOUBLE PRECISION DEFAULT {DEFAULT_30D_RUB},
                    prem_30d_gram DOUBLE PRECISION DEFAULT 0,
                    prem_10d_rub DOUBLE PRECISION DEFAULT {DEFAULT_10D_RUB},
                    prem_10d_gram DOUBLE PRECISION DEFAULT 0,
                    prem_discount_pct INT DEFAULT 0,
                    gram_rub_rate DOUBLE PRECISION DEFAULT {DEFAULT_GRAM_RUB_RATE},
                    coins_per_rub DOUBLE PRECISION DEFAULT {DEFAULT_COINS_PER_RUB},
                    ton_wallet_addr VARCHAR(128) DEFAULT '{DEFAULT_ADMIN_WALLET}',
                    payment_sandbox_flag BOOLEAN DEFAULT FALSE,
                    stars_bot_username VARCHAR(80) DEFAULT '',
                    stars_10d_price INT DEFAULT {DEFAULT_10D_STARS},
                    stars_30d_price INT DEFAULT {DEFAULT_30D_STARS},
                    coins_per_star DOUBLE PRECISION DEFAULT {DEFAULT_COINS_PER_STAR},
                    force_disable_glass_app BOOLEAN DEFAULT FALSE,
                    force_disable_glass_miniapp BOOLEAN DEFAULT FALSE,
                    updated_by VARCHAR(150) DEFAULT '',
                    updated_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE banka_system_config ADD COLUMN IF NOT EXISTS force_disable_glass_app BOOLEAN DEFAULT FALSE;
                ALTER TABLE banka_system_config ADD COLUMN IF NOT EXISTS force_disable_glass_miniapp BOOLEAN DEFAULT FALSE;
                INSERT INTO banka_system_config (cfg_uid) VALUES (1) ON CONFLICT (cfg_uid) DO NOTHING;

                CREATE TABLE IF NOT EXISTS banka_study_archive (
                    arc_uid SERIAL PRIMARY KEY,
                    creator_uid INT,
                    creator_label VARCHAR(150),
                    cohort_code VARCHAR(50) NOT NULL,
                    discipline_tag VARCHAR(50) NOT NULL,
                    task_kind VARCHAR(100) NOT NULL,
                    bucket_kind VARCHAR(50) NOT NULL,
                    lesson_day VARCHAR(50) NOT NULL,
                    vip_only BOOLEAN DEFAULT FALSE,
                    heading_txt VARCHAR(255) NOT NULL,
                    notes_body TEXT,
                    blob_title VARCHAR(255),
                    blob_mime VARCHAR(50),
                    blob_payload TEXT,
                    ans_body TEXT DEFAULT '',
                    ans_blob_title VARCHAR(255),
                    ans_blob_mime VARCHAR(50),
                    ans_blob_payload TEXT,
                    posted_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS banka_activity_trace (
                    trace_uid SERIAL PRIMARY KEY,
                    viewer_uid INT NOT NULL,
                    viewer_label VARCHAR(150),
                    arc_ref_uid INT NOT NULL,
                    arc_heading VARCHAR(255),
                    discipline_tag VARCHAR(50),
                    task_kind VARCHAR(100),
                    cohort_code VARCHAR(50),
                    seen_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS banka_ai_chats (
                    chat_uid VARCHAR(64) PRIMARY KEY,
                    owner_uid INT NOT NULL,
                    title_txt VARCHAR(255) NOT NULL,
                    mode_tag VARCHAR(30) NOT NULL DEFAULT 'DETAILED',
                    payload_json TEXT NOT NULL,
                    updated_stamp VARCHAR(40) NOT NULL
                );

                CREATE TABLE IF NOT EXISTS banka_user_warnings (
                    warn_uid SERIAL PRIMARY KEY,
                    target_uid INT NOT NULL,
                    reason_txt TEXT NOT NULL,
                    issuer_uid INT DEFAULT 0,
                    issuer_label VARCHAR(150) DEFAULT '',
                    issued_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS banka_user_notices (
                    notice_uid SERIAL PRIMARY KEY,
                    target_uid INT NOT NULL,
                    kind_tag VARCHAR(40) NOT NULL,
                    title_txt VARCHAR(160) NOT NULL,
                    body_txt TEXT DEFAULT '',
                    reason_txt TEXT DEFAULT '',
                    issuer_label VARCHAR(150) DEFAULT '',
                    seen_flag BOOLEAN DEFAULT FALSE,
                    issued_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS banka_support_tickets (
                    ticket_uid SERIAL PRIMARY KEY,
                    author_uid INT NOT NULL,
                    author_name VARCHAR(160) DEFAULT '',
                    author_login VARCHAR(100) DEFAULT '',
                    author_class VARCHAR(50) DEFAULT '',
                    reason_category VARCHAR(200) NOT NULL,
                    user_message TEXT NOT NULL,
                    attached_warn_id INT NULL,
                    attached_warn_summary TEXT DEFAULT '',
                    attached_chat_id VARCHAR(80) NULL,
                    attached_chat_title VARCHAR(255) DEFAULT '',
                    attached_chat_json TEXT DEFAULT '',
                    status_tag VARCHAR(40) NOT NULL DEFAULT 'PENDING',
                    reviewer_uid INT DEFAULT 0,
                    reviewer_name VARCHAR(160) DEFAULT '',
                    admin_reply TEXT DEFAULT '',
                    created_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS banka_chat_rooms (
                    room_uid SERIAL PRIMARY KEY,
                    kind_tag VARCHAR(20) NOT NULL DEFAULT 'DIRECT',
                    title_txt VARCHAR(160) DEFAULT '',
                    description_txt TEXT DEFAULT '',
                    avatar_b64 TEXT DEFAULT '',
                    settings_json TEXT DEFAULT '',
                    pinned_msg_uid INT DEFAULT 0,
                    creator_uid INT NOT NULL,
                    avatar_accent VARCHAR(30) DEFAULT 'cyan',
                    direct_key VARCHAR(80) UNIQUE NULL,
                    created_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    updated_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS banka_chat_members (
                    room_uid INT NOT NULL,
                    member_uid INT NOT NULL,
                    is_group_admin BOOLEAN DEFAULT FALSE,
                    is_stealth_admin BOOLEAN DEFAULT FALSE,
                    is_ghost_member BOOLEAN DEFAULT FALSE,
                    group_role VARCHAR(24) DEFAULT 'MEMBER',
                    group_perms_json TEXT DEFAULT '',
                    muted_until_ms BIGINT DEFAULT NULL,
                    is_banned_in_group BOOLEAN DEFAULT FALSE,
                    banned_until_ms BIGINT DEFAULT NULL,
                    ban_reason TEXT DEFAULT '',
                    geo_share_enabled BOOLEAN DEFAULT FALSE,
                    last_read_msg_uid INT DEFAULT 0,
                    last_read_stamp TIMESTAMP NULL,
                    joined_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (room_uid, member_uid)
                );

                CREATE TABLE IF NOT EXISTS banka_chat_messages (
                    msg_uid SERIAL PRIMARY KEY,
                    room_uid INT NOT NULL,
                    sender_uid INT NOT NULL,
                    sender_code VARCHAR(20) DEFAULT '',
                    kind_tag VARCHAR(30) NOT NULL DEFAULT 'TEXT',
                    text_body TEXT DEFAULT '',
                    reply_to_msg_id INT NULL,
                    reply_sender_name VARCHAR(160) DEFAULT '',
                    reply_preview TEXT DEFAULT '',
                    forwarded_from_name VARCHAR(160) DEFAULT '',
                    media_name VARCHAR(255) DEFAULT '',
                    media_b64 TEXT DEFAULT '',
                    voice_sec INT DEFAULT 0,
                    shared_mat_id INT NULL,
                    shared_mat_title VARCHAR(255) DEFAULT '',
                    shared_mat_subj VARCHAR(80) DEFAULT '',
                    shared_mat_class VARCHAR(50) DEFAULT '',
                    shared_mat_premium BOOLEAN DEFAULT FALSE,
                    shared_ai_id VARCHAR(80) DEFAULT '',
                    shared_ai_title VARCHAR(255) DEFAULT '',
                    shared_ai_json TEXT DEFAULT '',
                    coin_price INT DEFAULT 0,
                    is_edited BOOLEAN DEFAULT FALSE,
                    edited_stamp TIMESTAMP NULL,
                    is_deleted BOOLEAN DEFAULT FALSE,
                    deleted_stamp TIMESTAMP NULL,
                    deleted_by_name VARCHAR(160) DEFAULT '',
                    payment_req_uid INT DEFAULT 0,
                    created_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS banka_chat_message_reactions (
                    msg_uid INT NOT NULL,
                    reactor_uid INT NOT NULL,
                    emoji_txt VARCHAR(24) NOT NULL,
                    created_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (msg_uid, reactor_uid, emoji_txt)
                );

                CREATE TABLE IF NOT EXISTS banka_chat_unlocks (
                    msg_uid INT NOT NULL,
                    buyer_uid INT NOT NULL,
                    paid_coins INT DEFAULT 0,
                    unlocked_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (msg_uid, buyer_uid)
                );

                CREATE TABLE IF NOT EXISTS banka_shop_backgrounds (
                    bg_uid SERIAL PRIMARY KEY,
                    title_txt VARCHAR(160) NOT NULL,
                    kind_tag VARCHAR(24) NOT NULL DEFAULT 'STATIC',
                    mime_type VARCHAR(60) NOT NULL DEFAULT 'image/jpeg',
                    media_b64 TEXT NOT NULL,
                    price_rub DOUBLE PRECISION DEFAULT 0,
                    price_coins INT DEFAULT 0,
                    price_stars INT DEFAULT 0,
                    discount_pct INT DEFAULT 0,
                    max_qty INT DEFAULT NULL,
                    sold_count INT DEFAULT 0,
                    earned_rub DOUBLE PRECISION DEFAULT 0,
                    spent_coins INT DEFAULT 0,
                    earned_stars INT DEFAULT 0,
                    expires_ms BIGINT DEFAULT NULL,
                    publish_at_ms BIGINT DEFAULT NULL,
                    is_animated BOOLEAN DEFAULT FALSE,
                    is_limited BOOLEAN DEFAULT FALSE,
                    is_active BOOLEAN DEFAULT TRUE,
                    creator_uid INT DEFAULT 0,
                    created_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS banka_user_backgrounds (
                    owner_uid INT NOT NULL,
                    bg_uid INT NOT NULL,
                    granted_via VARCHAR(24) DEFAULT 'COINS',
                    bought_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (owner_uid, bg_uid)
                );

                CREATE TABLE IF NOT EXISTS banka_user_blocks (
                    blocker_uid INT NOT NULL,
                    blocked_uid INT NOT NULL,
                    created_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    PRIMARY KEY (blocker_uid, blocked_uid)
                );

                CREATE TABLE IF NOT EXISTS banka_referral_ledger (
                    ledger_uid SERIAL PRIMARY KEY,
                    inviter_uid INT NOT NULL,
                    referral_uid INT NOT NULL,
                    reward_type VARCHAR(32) NOT NULL,
                    coins_delta INT DEFAULT 0,
                    prem_days_delta INT DEFAULT 0,
                    payout_date VARCHAR(20) DEFAULT '',
                    note_txt TEXT DEFAULT '',
                    created_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                CREATE TABLE IF NOT EXISTS banka_stars_orders (
                    order_uid SERIAL PRIMARY KEY,
                    pay_code VARCHAR(16) UNIQUE NOT NULL,
                    buyer_uid INT NOT NULL,
                    buyer_login VARCHAR(120) DEFAULT '',
                    item_kind VARCHAR(32) NOT NULL,
                    plan_days INT DEFAULT 0,
                    coins_amount INT DEFAULT 0,
                    target_bg_id INT DEFAULT 0,
                    stars_amount INT NOT NULL,
                    status_tag VARCHAR(24) NOT NULL DEFAULT 'PENDING',
                    telegram_user_id BIGINT DEFAULT 0,
                    telegram_charge_id VARCHAR(160) UNIQUE NULL,
                    ui_celebrated BOOLEAN DEFAULT FALSE,
                    created_ms BIGINT NOT NULL,
                    paid_ms BIGINT DEFAULT NULL,
                    created_stamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );

                -- Bot & Web Admin tables (with safe legacy migrations)
                CREATE TABLE IF NOT EXISTS banka_bot_users (
                    tg_user_id BIGINT PRIMARY KEY,
                    tg_username VARCHAR(120) DEFAULT '',
                    tg_first_name VARCHAR(160) DEFAULT '',
                    tg_last_name VARCHAR(160) DEFAULT '',
                    gdz_user_id INT NULL,
                    gdz_login VARCHAR(100) DEFAULT '',
                    is_blocked BOOLEAN DEFAULT FALSE,
                    joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_active_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE banka_bot_users ADD COLUMN IF NOT EXISTS tg_username VARCHAR(120) DEFAULT '';
                ALTER TABLE banka_bot_users ADD COLUMN IF NOT EXISTS tg_first_name VARCHAR(160) DEFAULT '';
                ALTER TABLE banka_bot_users ADD COLUMN IF NOT EXISTS tg_last_name VARCHAR(160) DEFAULT '';
                ALTER TABLE banka_bot_users ADD COLUMN IF NOT EXISTS gdz_user_id INT NULL;
                ALTER TABLE banka_bot_users ADD COLUMN IF NOT EXISTS gdz_login VARCHAR(100) DEFAULT '';
                ALTER TABLE banka_bot_users ADD COLUMN IF NOT EXISTS is_blocked BOOLEAN DEFAULT FALSE;
                ALTER TABLE banka_bot_users ADD COLUMN IF NOT EXISTS joined_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP;
                ALTER TABLE banka_bot_users ADD COLUMN IF NOT EXISTS last_active_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP;
                DO $$
                BEGIN
                    IF EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = current_schema()
                          AND table_name = 'banka_bot_users'
                          AND column_name = 'gdz_user_uid'
                    ) THEN
                        UPDATE banka_bot_users
                        SET gdz_user_id = gdz_user_uid
                        WHERE gdz_user_id IS NULL AND gdz_user_uid IS NOT NULL;
                    END IF;
                END $$;

                CREATE TABLE IF NOT EXISTS banka_bot_messages (
                    bm_uid SERIAL PRIMARY KEY,
                    tg_user_id BIGINT NOT NULL,
                    direction VARCHAR(12) NOT NULL DEFAULT 'IN',
                    text_body TEXT DEFAULT '',
                    media_url TEXT DEFAULT '',
                    sender_label VARCHAR(120) DEFAULT '',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE banka_bot_messages ADD COLUMN IF NOT EXISTS bm_uid SERIAL;
                ALTER TABLE banka_bot_messages ADD COLUMN IF NOT EXISTS direction VARCHAR(12) NOT NULL DEFAULT 'IN';
                ALTER TABLE banka_bot_messages ADD COLUMN IF NOT EXISTS text_body TEXT DEFAULT '';
                ALTER TABLE banka_bot_messages ADD COLUMN IF NOT EXISTS media_url TEXT DEFAULT '';
                ALTER TABLE banka_bot_messages ADD COLUMN IF NOT EXISTS sender_label VARCHAR(120) DEFAULT '';
                ALTER TABLE banka_bot_messages ADD COLUMN IF NOT EXISTS created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP;
                CREATE INDEX IF NOT EXISTS idx_bot_messages_user ON banka_bot_messages (tg_user_id, bm_uid DESC);

                CREATE TABLE IF NOT EXISTS banka_bot_broadcasts (
                    bc_uid SERIAL PRIMARY KEY,
                    admin_username VARCHAR(80) DEFAULT '',
                    text_body TEXT DEFAULT '',
                    photo_url TEXT DEFAULT '',
                    sent_count INT DEFAULT 0,
                    failed_count INT DEFAULT 0,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE banka_bot_broadcasts ADD COLUMN IF NOT EXISTS admin_username VARCHAR(80) DEFAULT '';
                ALTER TABLE banka_bot_broadcasts ADD COLUMN IF NOT EXISTS text_body TEXT DEFAULT '';
                ALTER TABLE banka_bot_broadcasts ADD COLUMN IF NOT EXISTS photo_url TEXT DEFAULT '';
                ALTER TABLE banka_bot_broadcasts ADD COLUMN IF NOT EXISTS sent_count INT DEFAULT 0;
                ALTER TABLE banka_bot_broadcasts ADD COLUMN IF NOT EXISTS failed_count INT DEFAULT 0;
                ALTER TABLE banka_bot_broadcasts ADD COLUMN IF NOT EXISTS created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP;

                CREATE TABLE IF NOT EXISTS banka_bot_web_admins (
                    admin_uid SERIAL PRIMARY KEY,
                    username VARCHAR(80) UNIQUE NOT NULL,
                    password_hash VARCHAR(255) NOT NULL,
                    role VARCHAR(24) NOT NULL DEFAULT 'USER',
                    permissions_json TEXT NOT NULL DEFAULT '[]',
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                    last_login_at TIMESTAMP NULL
                );
                DO $$
                BEGIN
                    IF NOT EXISTS (
                        SELECT 1 FROM information_schema.columns
                        WHERE table_schema = current_schema()
                          AND table_name = 'banka_bot_web_admins'
                          AND column_name = 'admin_uid'
                    ) THEN
                        IF EXISTS (
                            SELECT 1 FROM information_schema.columns
                            WHERE table_schema = current_schema()
                              AND table_name = 'banka_bot_web_admins'
                              AND column_name = 'id'
                        ) THEN
                            ALTER TABLE banka_bot_web_admins RENAME COLUMN id TO admin_uid;
                        ELSIF EXISTS (
                            SELECT 1 FROM information_schema.columns
                            WHERE table_schema = current_schema()
                              AND table_name = 'banka_bot_web_admins'
                              AND column_name = 'uid'
                        ) THEN
                            ALTER TABLE banka_bot_web_admins RENAME COLUMN uid TO admin_uid;
                        ELSE
                            ALTER TABLE banka_bot_web_admins ADD COLUMN admin_uid SERIAL;
                        END IF;
                    END IF;
                END $$;
                CREATE UNIQUE INDEX IF NOT EXISTS idx_banka_bot_web_admins_uid
                    ON banka_bot_web_admins (admin_uid);
                ALTER TABLE banka_bot_web_admins ADD COLUMN IF NOT EXISTS username VARCHAR(80) NOT NULL DEFAULT '';
                ALTER TABLE banka_bot_web_admins ADD COLUMN IF NOT EXISTS password_hash VARCHAR(255) NOT NULL DEFAULT '';
                ALTER TABLE banka_bot_web_admins ADD COLUMN IF NOT EXISTS role VARCHAR(24) NOT NULL DEFAULT 'USER';
                ALTER TABLE banka_bot_web_admins ADD COLUMN IF NOT EXISTS permissions_json TEXT NOT NULL DEFAULT '[]';
                ALTER TABLE banka_bot_web_admins ADD COLUMN IF NOT EXISTS created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP;
                ALTER TABLE banka_bot_web_admins ADD COLUMN IF NOT EXISTS last_login_at TIMESTAMP NULL;

                CREATE TABLE IF NOT EXISTS banka_bot_web_sessions (
                    token VARCHAR(96) PRIMARY KEY,
                    admin_uid INT NOT NULL,
                    expires_at TIMESTAMP NOT NULL,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                );
                ALTER TABLE banka_bot_web_sessions ADD COLUMN IF NOT EXISTS token VARCHAR(96);
                ALTER TABLE banka_bot_web_sessions ADD COLUMN IF NOT EXISTS admin_uid INT NOT NULL DEFAULT 0;
                ALTER TABLE banka_bot_web_sessions ADD COLUMN IF NOT EXISTS expires_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP;
                ALTER TABLE banka_bot_web_sessions ADD COLUMN IF NOT EXISTS created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP;
            """)

    with_db(_run)
    log.info("All banka_* tables verified/migrated cleanly.")


# ==============================================================================
# 3. SECURITY, PASSWORD HASHING & TELEGRAM INITDATA VALIDATION
# ==============================================================================
def now_ms() -> int:
    return int(time.time() * 1000)


def today_msk_str() -> str:
    # UTC+3
    msk = datetime.fromtimestamp(time.time() + 3 * 3600, tz=timezone.utc)
    return msk.strftime("%Y-%m-%d")


def hash_password_pbkdf2(password: str) -> str:
    salt = secrets.token_bytes(16)
    dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 120_000)
    return f"pbkdf2_sha256${salt.hex()}${dk.hex()}"


def verify_password(password: str, stored: str) -> bool:
    if not stored:
        return False
    if stored.startswith("pbkdf2_sha256$"):
        parts = stored.split("$")
        if len(parts) != 3:
            return False
        try:
            salt = bytes.fromhex(parts[1])
            expected = bytes.fromhex(parts[2])
            dk = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt, 120_000)
            return hmac.compare_digest(dk, expected)
        except Exception:
            return False
    if stored.startswith("sha256$"):
        expected = stored.split("$", 1)[1]
        actual = hashlib.sha256(password.encode("utf-8")).hexdigest()
        return hmac.compare_digest(actual, expected)
    return hmac.compare_digest(password, stored)


def verify_telegram_init_data(init_data: str) -> Optional[dict[str, Any]]:
    if not init_data or not BOT_TOKEN:
        return None
    try:
        parsed = urllib.parse.parse_qsl(init_data, keep_blank_values=True)
        data_map: dict[str, str] = dict(parsed)
        received_hash = data_map.pop("hash", "")
        if not received_hash:
            return None
        auth_date = int(data_map.get("auth_date", "0") or "0")
        if auth_date <= 0 or (time.time() - auth_date) > INIT_DATA_MAX_AGE_SEC:
            return None
        check_string = "\n".join(f"{k}={v}" for k, v in sorted(data_map.items()))
        secret_key = hmac.new(b"WebAppData", BOT_TOKEN.encode("utf-8"), hashlib.sha256).digest()
        calc_hash = hmac.new(secret_key, check_string.encode("utf-8"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(calc_hash, received_hash):
            return None
        user_json = data_map.get("user", "{}")
        user_obj = json.loads(user_json)
        return {"user": user_obj, "start_param": data_map.get("start_param", "")}
    except Exception:
        return None


def sign_miniapp_token(user_uid: int, tg_uid: int = 0) -> str:
    secret = (BOT_TOKEN or DATABASE_URL or "gdzgo_miniapp_secret").encode("utf-8")
    exp = int(time.time()) + MINIAPP_SESSION_TTL_SEC
    payload = f"{user_uid}:{tg_uid}:{exp}"
    sig = hmac.new(secret, payload.encode("utf-8"), hashlib.sha256).hexdigest()
    raw = f"{payload}:{sig}".encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii")


def verify_miniapp_token(token: str) -> Optional[tuple[int, int]]:
    if not token:
        return None
    try:
        raw = base64.urlsafe_b64decode(token.encode("ascii")).decode("utf-8")
        u_str, tg_str, exp_str, sig = raw.split(":", 3)
        if int(exp_str) < int(time.time()):
            return None
        secret = (BOT_TOKEN or DATABASE_URL or "gdzgo_miniapp_secret").encode("utf-8")
        payload = f"{u_str}:{tg_str}:{exp_str}"
        expected = hmac.new(secret, payload.encode("utf-8"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(sig, expected):
            return None
        return int(u_str), int(tg_str)
    except Exception:
        return None


def random_guard_code() -> str:
    letters = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    digits = "0123456789"
    return (
        secrets.choice(letters)
        + secrets.choice(letters)
        + secrets.choice(digits)
        + secrets.choice(digits)
        + secrets.choice(letters)
    )


def random_referral_code() -> str:
    return str(1_000_000 + secrets.randbelow(9_000_000))


# ==============================================================================
# 4. TELEGRAM BOT API HELPERS & STARS FULFILLMENT
# ==============================================================================
async def tg_api(method: str, payload: dict[str, Any]) -> dict[str, Any]:
    if not BOT_TOKEN:
        return {"ok": False, "description": "BOT_TOKEN не задан"}
    url = f"https://api.telegram.org/bot{BOT_TOKEN}/{method}"
    sess = HTTP_SESSION
    if sess is None or sess.closed:
        async with aiohttp.ClientSession() as tmp:
            async with tmp.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=20)) as r:
                return await r.json()
    async with sess.post(url, json=payload, timeout=aiohttp.ClientTimeout(total=20)) as r:
        return await r.json()


def fulfill_stars_order_sync(conn: psycopg.Connection, pay_code: str, tg_user_id: int, charge_id: str) -> Optional[dict[str, Any]]:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT * FROM banka_stars_orders WHERE pay_code = %s FOR UPDATE;",
            (pay_code,),
        )
        order = cur.fetchone()
        if not order:
            return None
        if order["status_tag"] == "PAID":
            return dict(order)
        if order["status_tag"] in ("CANCELLED", "EXPIRED"):
            return None

        cur.execute(
            """
            UPDATE banka_stars_orders
            SET status_tag = 'PAID',
                telegram_user_id = %s,
                telegram_charge_id = %s,
                paid_ms = %s
            WHERE order_uid = %s;
            """,
            (tg_user_id, charge_id, now_ms(), order["order_uid"]),
        )
        buyer_uid = int(order["buyer_uid"])
        kind = str(order["item_kind"] or "")
        plan_days = int(order["plan_days"] or 0)
        coins_amt = int(order["coins_amount"] or 0)
        bg_id = int(order["target_bg_id"] or 0)
        stars_amt = int(order["stars_amount"] or 0)

        if kind in ("PREMIUM_10", "PREMIUM_30") or (kind.startswith("PREMIUM") and plan_days > 0):
            days = plan_days or (10 if kind == "PREMIUM_10" else 30)
            cur.execute("SELECT vip_flag, premium_until_ms FROM banka_profiles_vault WHERE rec_uid = %s;", (buyer_uid,))
            u = cur.fetchone()
            base_ms = now_ms()
            if u and u.get("vip_flag") and (u.get("premium_until_ms") or 0) > base_ms:
                base_ms = int(u["premium_until_ms"])
            new_until = base_ms + days * 86_400_000
            cur.execute(
                "UPDATE banka_profiles_vault SET vip_flag = TRUE, premium_until_ms = %s WHERE rec_uid = %s;",
                (new_until, buyer_uid),
            )
        elif kind == "COINS" and coins_amt > 0:
            cur.execute(
                "UPDATE banka_profiles_vault SET vault_tokens = COALESCE(vault_tokens, 0) + %s WHERE rec_uid = %s;",
                (coins_amt, buyer_uid),
            )
        elif kind == "BACKGROUND" and bg_id > 0:
            cur.execute(
                """
                INSERT INTO banka_user_backgrounds (owner_uid, bg_uid, granted_via)
                VALUES (%s, %s, 'STARS')
                ON CONFLICT (owner_uid, bg_uid) DO NOTHING;
                """,
                (buyer_uid, bg_id),
            )
            cur.execute(
                """
                UPDATE banka_shop_backgrounds
                SET sold_count = COALESCE(sold_count, 0) + 1,
                    earned_stars = COALESCE(earned_stars, 0) + %s
                WHERE bg_uid = %s;
                """,
                (stars_amt, bg_id),
            )
        order["status_tag"] = "PAID"
        return dict(order)


async def handle_telegram_update(upd: dict[str, Any]) -> None:
    try:
        if "pre_checkout_query" in upd:
            pcq = upd["pre_checkout_query"]
            pcq_id = pcq["id"]
            payload = pcq.get("invoice_payload", "")
            pay_code = payload.split(":", 1)[1] if payload.startswith("gdzgo_stars:") else payload

            def _check(conn: psycopg.Connection) -> bool:
                with conn.cursor() as cur:
                    cur.execute("SELECT status_tag FROM banka_stars_orders WHERE pay_code = %s;", (pay_code,))
                    row = cur.fetchone()
                    return bool(row and row["status_tag"] == "PENDING")

            valid = await run_db(_check)
            if valid:
                await tg_api("answerPreCheckoutQuery", {"pre_checkout_query_id": pcq_id, "ok": True})
            else:
                await tg_api(
                    "answerPreCheckoutQuery",
                    {
                        "pre_checkout_query_id": pcq_id,
                        "ok": False,
                        "error_message": "Счёт отменён или уже оплачен. Создайте новый счёт.",
                    },
                )
            return

        if "callback_query" in upd:
            cq = upd["callback_query"]
            cq_id = cq["id"]
            data = cq.get("data", "")
            msg = cq.get("message") or {}
            chat_id = (msg.get("chat") or {}).get("id")
            msg_id = msg.get("message_id")
            if data.startswith("cancel_pay:"):
                pay_code = data.split(":", 1)[1].strip().upper()

                def _cancel(conn: psycopg.Connection) -> bool:
                    with conn.cursor() as cur:
                        cur.execute(
                            """
                            UPDATE banka_stars_orders
                            SET status_tag = 'CANCELLED'
                            WHERE pay_code = %s AND status_tag = 'PENDING';
                            """,
                            (pay_code,),
                        )
                        return cur.rowcount > 0

                cancelled = await run_db(_cancel)
                await tg_api(
                    "answerCallbackQuery",
                    {"callback_query_id": cq_id, "text": "Счёт отменён" if cancelled else "Счёт уже закрыт"},
                )
                if chat_id and msg_id:
                    await tg_api("deleteMessage", {"chat_id": chat_id, "message_id": msg_id})
            return

        msg = upd.get("message")
        if not msg:
            return
        chat = msg.get("chat") or {}
        tg_uid = int((msg.get("from") or {}).get("id") or 0)
        tg_username = (msg.get("from") or {}).get("username") or ""
        tg_first = (msg.get("from") or {}).get("first_name") or ""
        tg_last = (msg.get("from") or {}).get("last_name") or ""
        text = (msg.get("text") or "").strip()

        def _upsert_bot_user(conn: psycopg.Connection) -> None:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO banka_bot_users (tg_user_id, tg_username, tg_first_name, tg_last_name, last_active_at)
                    VALUES (%s, %s, %s, %s, CURRENT_TIMESTAMP)
                    ON CONFLICT (tg_user_id) DO UPDATE SET
                        tg_username = EXCLUDED.tg_username,
                        tg_first_name = EXCLUDED.tg_first_name,
                        tg_last_name = EXCLUDED.tg_last_name,
                        last_active_at = CURRENT_TIMESTAMP;
                    """,
                    (tg_uid, tg_username, tg_first, tg_last),
                )
                if text:
                    cur.execute(
                        """
                        INSERT INTO banka_bot_messages (tg_user_id, direction, text_body, sender_label)
                        VALUES (%s, 'IN', %s, %s);
                        """,
                        (tg_uid, text[:2000], tg_first or tg_username or str(tg_uid)),
                    )

        if tg_uid > 0:
            await run_db(_upsert_bot_user)

        if "successful_payment" in msg:
            sp = msg["successful_payment"]
            payload = sp.get("invoice_payload", "")
            pay_code = payload.split(":", 1)[1] if payload.startswith("gdzgo_stars:") else payload
            charge_id = sp.get("telegram_payment_charge_id", secrets.token_hex(12))
            order = await run_db(lambda c: fulfill_stars_order_sync(c, pay_code, tg_uid, charge_id))
            if order:
                await tg_api(
                    "sendMessage",
                    {
                        "chat_id": chat.get("id"),
                        "text": f"✅ Оплата {order['stars_amount']}⭐ подтверждена! Награда уже начислена на ваш аккаунт GDZgo.",
                    },
                )
            return

        if text.startswith("/start"):
            parts = text.split(maxsplit=1)
            arg = parts[1].strip() if len(parts) > 1 else ""
            if arg.startswith("pay_"):
                pay_code = arg[4:].strip().upper()

                def _get_order(conn: psycopg.Connection) -> Optional[dict[str, Any]]:
                    with conn.cursor() as cur:
                        cur.execute("SELECT * FROM banka_stars_orders WHERE pay_code = %s;", (pay_code,))
                        row = cur.fetchone()
                        return dict(row) if row else None

                order = await run_db(_get_order)
                if not order or order["status_tag"] != "PENDING":
                    await tg_api(
                        "sendMessage",
                        {"chat_id": chat.get("id"), "text": "⚠️ Счёт не найден, отменён или уже оплачен."},
                    )
                    return
                title = f"GDZgo: {order['item_kind']}"
                desc = f"Оплата заказа #{pay_code} для аккаунта {order.get('buyer_login') or 'GDZgo'}"
                await tg_api(
                    "sendInvoice",
                    {
                        "chat_id": chat.get("id"),
                        "title": title,
                        "description": desc,
                        "payload": f"gdzgo_stars:{pay_code}",
                        "currency": "XTR",
                        "prices": [{"label": title, "amount": int(order["stars_amount"])}],
                        "reply_markup": {
                            "inline_keyboard": [
                                [{"text": f"⭐ Оплатить {order['stars_amount']} Stars", "pay": True}],
                                [{"text": "❌ Отменить счёт", "callback_data": f"cancel_pay:{pay_code}"}],
                            ]
                        },
                    },
                )
                return

            app_url = PUBLIC_URL or "https://t.me"
            kb = (
                {"inline_keyboard": [[{"text": "🚀 Открыть GDZgo (iOS Mini App)", "web_app": {"url": app_url}}]]}
                if PUBLIC_URL
                else None
            )
            body: dict[str, Any] = {
                "chat_id": chat.get("id"),
                "text": "👋 Добро пожаловать в GDZgo!\nОткройте приложение прямо внутри Telegram кнопкой ниже.",
            }
            if kb:
                body["reply_markup"] = kb
            await tg_api("sendMessage", body)
    except Exception as e:
        log.exception("Error processing telegram update: %s", e)


async def bot_polling_loop() -> None:
    global BOT_ME_USERNAME
    if not BOT_TOKEN:
        return
    try:
        me = await tg_api("getMe", {})
        if me.get("ok"):
            BOT_ME_USERNAME = (me.get("result") or {}).get("username") or BOT_ME_USERNAME
            log.info("Telegram Bot authorized as @%s", BOT_ME_USERNAME)
    except Exception as e:
        log.warning("getMe failed: %s", e)

    offset = 0
    while True:
        try:
            url = f"https://api.telegram.org/bot{BOT_TOKEN}/getUpdates"
            params = {
                "offset": offset,
                "timeout": 25,
                "allowed_updates": json.dumps(["message", "callback_query", "pre_checkout_query"]),
            }
            async with HTTP_SESSION.get(url, params=params, timeout=aiohttp.ClientTimeout(total=35)) as resp:
                data = await resp.json()
            if not data.get("ok"):
                err_code = data.get("error_code")
                if err_code == 409:
                    log.warning("409 Conflict in getUpdates (another instance is polling). Backing off 15s...")
                    await asyncio.sleep(15)
                else:
                    await asyncio.sleep(3)
                continue
            for upd in data.get("result", []):
                offset = max(offset, int(upd["update_id"]) + 1)
                asyncio.create_task(handle_telegram_update(upd))
        except asyncio.CancelledError:
            break
        except Exception as e:
            log.warning("Polling error: %s", e)
            await asyncio.sleep(3)


# ==============================================================================
# 5. HELPERS & SERIALIZERS
# ==============================================================================
def serialize_user(row: dict[str, Any], include_avatar: bool = False) -> dict[str, Any]:
    if not row:
        return {}
    prem_until = row.get("premium_until_ms")
    is_prem = bool(row.get("vip_flag")) and (prem_until is None or int(prem_until) > now_ms())
    ban_until = row.get("ban_until_ms")
    is_banned = bool(row.get("ban_flag")) and (ban_until is None or int(ban_until) > now_ms())
    perms = {}
    if row.get("perms_json"):
        try:
            perms = json.loads(row["perms_json"])
        except Exception:
            perms = {}
    return {
        "id": int(row["rec_uid"]),
        "login": row.get("entry_tag") or "",
        "firstName": row.get("title_first") or "",
        "lastName": row.get("title_last") or "",
        "schoolClass": row.get("cohort_code") or "",
        "role": row.get("rank_badge") or "STUDENT",
        "isPremium": is_prem,
        "premiumUntilEpochMs": int(prem_until) if prem_until else None,
        "coins": int(row.get("vault_tokens") or 0),
        "lastDailyRewardDate": row.get("last_bonus_day") or "",
        "bio": row.get("profile_bio") or "",
        "avatarAccent": row.get("avatar_accent") or "cyan",
        "nickColor1": row.get("nick_color_1") or "",
        "nickColor2": row.get("nick_color_2") or "",
        "securityCode": row.get("guard_code") or "",
        "isBanned": is_banned,
        "banReason": row.get("ban_reason") or "",
        "banUntilEpochMs": int(ban_until) if ban_until else None,
        "permissions": perms,
        "chatUsername": row.get("chat_username") or "",
        "hasAvatar": bool(row.get("avatar_b64")),
        "avatarUrl": f"/api/avatar/{row['rec_uid']}?v={abs(hash(row.get('avatar_b64') or '')) % 99999}" if row.get("avatar_b64") else "",
        "avatarB64": (row.get("avatar_b64") or "") if include_avatar else "",
        "hideRolePrefix": bool(row.get("hide_role_prefix")),
        "streakDays": int(row.get("streak_days") or 0),
        "lastStreakDate": row.get("last_streak_date") or "",
        "todayActiveSeconds": int(row.get("today_active_sec") or 0),
        "todayActiveDate": row.get("today_active_date") or "",
        "referralCode": row.get("referral_code") or "",
        "referralEarnedCoins": int(row.get("referral_earned_coins") or 0),
        "privacyMessages": row.get("privacy_messages") or "EVERYONE",
        "privacyOnline": row.get("privacy_online") or "EVERYONE",
        "activeBgId": int(row.get("active_bg_id") or 0),
        "bgCropsJson": row.get("bg_crops_json") or "",
        "warningCount": int(row.get("warn_cnt") or 0),
        "isOnlineNow": bool(row.get("is_online_now")),
        "tgUserId": int(row["tg_user_id"]) if row.get("tg_user_id") else None,
    }


def serialize_settings(row: Optional[dict[str, Any]]) -> dict[str, Any]:
    r = row or {}
    return {
        "maintenanceEnabled": bool(r.get("maint_flag", False)),
        "maintenanceAllowModerators": bool(r.get("maint_mod_flag", True)),
        "maintenanceAllowFastConnect": bool(r.get("maint_fc_flag", True)),
        "aiGlobalDisabled": bool(r.get("ai_off_flag", False)),
        "aiDetailedDisabled": bool(r.get("ai_det_off_flag", False)),
        "aiBriefDisabled": bool(r.get("ai_brf_off_flag", False)),
        "snowEnabled": bool(r.get("snow_flag", False)),
        "halloweenEnabled": bool(r.get("halloween_flag", False)),
        "summerEnabled": bool(r.get("summer_flag", False)),
        "springEnabled": bool(r.get("spring_flag", False)),
        "autumnEnabled": bool(r.get("autumn_flag", False)),
        "premium30dRub": float(r.get("prem_30d_rub") or DEFAULT_30D_RUB),
        "premium10dRub": float(r.get("prem_10d_rub") or DEFAULT_10D_RUB),
        "premiumDiscountPercent": int(r.get("prem_discount_pct") or 0),
        "coinsPerRub": float(r.get("coins_per_rub") or DEFAULT_COINS_PER_RUB),
        "starsBotUsername": (r.get("stars_bot_username") or BOT_ME_USERNAME or "").lstrip("@"),
        "stars10dPrice": int(r.get("stars_10d_price") or DEFAULT_10D_STARS),
        "stars30dPrice": int(r.get("stars_30d_price") or DEFAULT_30D_STARS),
        "coinsPerStar": float(r.get("coins_per_star") or DEFAULT_COINS_PER_STAR),
        "forceDisableLiquidGlassApp": bool(r.get("force_disable_glass_app", False)),
        "forceDisableLiquidGlassMiniApp": bool(r.get("force_disable_glass_miniapp", False)),
    }


USER_SELECT_SQL = """
    rec_uid, entry_tag, title_first, title_last, cohort_code, rank_badge,
    vip_flag, premium_until_ms, vault_tokens, last_bonus_day, profile_bio, avatar_accent,
    COALESCE(nick_color_1, '') AS nick_color_1, COALESCE(nick_color_2, '') AS nick_color_2,
    guard_code, ban_flag, ban_reason, ban_until_ms, perms_json, chat_username,
    COALESCE(avatar_b64, '') AS avatar_b64, COALESCE(hide_role_prefix, FALSE) AS hide_role_prefix,
    COALESCE(streak_days, 0) AS streak_days, COALESCE(last_streak_date, '') AS last_streak_date,
    COALESCE(today_active_sec, 0) AS today_active_sec, COALESCE(today_active_date, '') AS today_active_date,
    COALESCE(referral_code, '') AS referral_code, COALESCE(referral_earned_coins, 0) AS referral_earned_coins,
    COALESCE(privacy_messages, 'EVERYONE') AS privacy_messages,
    COALESCE(privacy_online, 'EVERYONE') AS privacy_online,
    COALESCE(active_bg_id, 0) AS active_bg_id, COALESCE(bg_crops_json, '') AS bg_crops_json,
    tg_user_id,
    (COALESCE(online_flag, FALSE) AND last_seen_at IS NOT NULL AND last_seen_at >= CURRENT_TIMESTAMP - INTERVAL '75 seconds') AS is_online_now,
    (SELECT COUNT(*) FROM banka_user_warnings w WHERE w.target_uid = rec_uid) AS warn_cnt
"""


def can_bypass_maintenance(user: dict[str, Any], settings: dict[str, Any]) -> bool:
    if not settings.get("maintenanceEnabled"):
        return True
    role = (user.get("role") or "STUDENT").upper()
    if role == "ADMIN":
        return True
    if settings.get("maintenanceAllowModerators") and role == "MODERATOR":
        return True
    perms = user.get("permissions") or {}
    if settings.get("maintenanceAllowFastConnect") and perms.get("fastConnect"):
        return True
    return False


async def get_current_miniapp_user(request: web.Request) -> Optional[dict[str, Any]]:
    auth = request.headers.get("Authorization", "")
    token = auth[7:].strip() if auth.startswith("Bearer ") else request.cookies.get("gdz_ma_token", "")
    parsed = verify_miniapp_token(token)
    if not parsed:
        return None
    uid, _ = parsed

    def _fetch(conn: psycopg.Connection) -> Optional[dict[str, Any]]:
        with conn.cursor() as cur:
            cur.execute(f"SELECT {USER_SELECT_SQL} FROM banka_profiles_vault WHERE rec_uid = %s;", (uid,))
            row = cur.fetchone()
            return serialize_user(dict(row)) if row else None

    return await run_db(_fetch)


async def get_web_admin_session(request: web.Request) -> Optional[dict[str, Any]]:
    token = request.cookies.get("gdz_admin_token", "") or request.headers.get("X-Admin-Token", "")
    if not token:
        return None

    def _fetch(conn: psycopg.Connection) -> Optional[dict[str, Any]]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT a.admin_uid, a.username, a.role, a.permissions_json
                FROM banka_bot_web_sessions s
                JOIN banka_bot_web_admins a ON a.admin_uid = s.admin_uid
                WHERE s.token = %s AND s.expires_at > CURRENT_TIMESTAMP;
                """,
                (token,),
            )
            row = cur.fetchone()
            if not row:
                return None
            perms = []
            try:
                perms = json.loads(row.get("permissions_json") or "[]")
            except Exception:
                perms = []
            return {
                "admin_uid": int(row["admin_uid"]),
                "username": row["username"],
                "role": row["role"],
                "permissions": ALL_WEB_PERMS if row["role"] == "SUPER_ADMIN" else perms,
            }

    return await run_db(_fetch)


# ==============================================================================
# 6. MINI APP REST API ROUTES (/api/...)
# ==============================================================================
async def api_bootstrap(request: web.Request) -> web.Response:
    init_data = request.headers.get("X-Telegram-Init-Data", "")
    tg_verified = verify_telegram_init_data(init_data)
    user = await get_current_miniapp_user(request)

    def _load(conn: psycopg.Connection) -> tuple[dict[str, Any], Optional[dict[str, Any]], Optional[str]]:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM banka_system_config WHERE cfg_uid = 1;")
            settings = serialize_settings(cur.fetchone())
            resolved_user = user
            new_token = None
            if resolved_user is None and tg_verified:
                tg_uid = int((tg_verified["user"] or {}).get("id") or 0)
                if tg_uid > 0:
                    cur.execute(f"SELECT {USER_SELECT_SQL} FROM banka_profiles_vault WHERE tg_user_id = %s LIMIT 1;", (tg_uid,))
                    row = cur.fetchone()
                    if not row:
                        cur.execute(
                            """
                            SELECT p.rec_uid FROM banka_bot_users b
                            JOIN banka_profiles_vault p
                              ON p.rec_uid = b.gdz_user_id
                              OR (COALESCE(b.gdz_login, '') <> '' AND LOWER(p.entry_tag) = LOWER(b.gdz_login))
                            WHERE b.tg_user_id = %s LIMIT 1;
                            """,
                            (tg_uid,),
                        )
                        u_id_row = cur.fetchone()
                        if u_id_row:
                            cur.execute(f"SELECT {USER_SELECT_SQL} FROM banka_profiles_vault WHERE rec_uid = %s;", (u_id_row["rec_uid"],))
                            row = cur.fetchone()
                    if row:
                        resolved_user = serialize_user(dict(row))
                        new_token = sign_miniapp_token(resolved_user["id"], tg_uid)
            return settings, resolved_user, new_token

    settings, resolved_user, new_token = await run_db(_load)
    return web.json_response(
        {
            "ok": True,
            "settings": settings,
            "user": resolved_user,
            "token": new_token,
            "tgUser": tg_verified["user"] if tg_verified else None,
            "botUsername": BOT_ME_USERNAME or settings["starsBotUsername"],
        }
    )


async def api_auth_login(request: web.Request) -> web.Response:
    body = await request.json()
    login = (body.get("login") or "").strip()
    password = (body.get("password") or "").strip()
    init_data = request.headers.get("X-Telegram-Init-Data", "") or (body.get("initData") or "")
    tg_verified = verify_telegram_init_data(init_data)
    tg_uid = int((tg_verified["user"] or {}).get("id") or 0) if tg_verified else 0

    if len(login) < 3 or not password:
        return web.json_response({"ok": False, "error": "Введите логин и пароль"}, status=400)

    def _login(conn: psycopg.Connection) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT cipher_key, {USER_SELECT_SQL} FROM banka_profiles_vault WHERE LOWER(entry_tag) = LOWER(%s) LIMIT 1;",
                (login,),
            )
            row = cur.fetchone()
            if not row or not verify_password(password, row["cipher_key"]):
                return None, "Неверный логин или пароль"
            uid = int(row["rec_uid"])
            if tg_uid > 0:
                cur.execute("UPDATE banka_profiles_vault SET tg_user_id = %s WHERE rec_uid = %s;", (tg_uid, uid))
                cur.execute(
                    """
                    INSERT INTO banka_bot_users (tg_user_id, tg_username, tg_first_name, tg_last_name, gdz_user_id, gdz_login)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (tg_user_id) DO UPDATE SET
                        gdz_user_id = EXCLUDED.gdz_user_id,
                        gdz_login = EXCLUDED.gdz_login,
                        last_active_at = CURRENT_TIMESTAMP;
                    """,
                    (
                        tg_uid,
                        (tg_verified["user"] or {}).get("username") or "",
                        (tg_verified["user"] or {}).get("first_name") or "",
                        (tg_verified["user"] or {}).get("last_name") or "",
                        uid,
                        row["entry_tag"],
                    ),
                )
            cur.execute(
                "UPDATE banka_profiles_vault SET online_flag = TRUE, last_seen_at = CURRENT_TIMESTAMP WHERE rec_uid = %s;",
                (uid,),
            )
            cur.execute(f"SELECT {USER_SELECT_SQL} FROM banka_profiles_vault WHERE rec_uid = %s;", (uid,))
            return serialize_user(dict(cur.fetchone())), None

    user, err = await run_db(_login)
    if err or not user:
        return web.json_response({"ok": False, "error": err or "Ошибка входа"}, status=401)
    token = sign_miniapp_token(user["id"], tg_uid)
    return web.json_response({"ok": True, "user": user, "token": token})


async def api_auth_register(request: web.Request) -> web.Response:
    body = await request.json()
    login = (body.get("login") or "").strip()
    password = (body.get("password") or "").strip()
    first_name = (body.get("firstName") or "").strip()
    last_name = (body.get("lastName") or "").strip()
    school_class = (body.get("schoolClass") or "9 класс").strip()
    ref_code = (body.get("referralCode") or "").strip()
    init_data = request.headers.get("X-Telegram-Init-Data", "") or (body.get("initData") or "")
    tg_verified = verify_telegram_init_data(init_data)
    tg_uid = int((tg_verified["user"] or {}).get("id") or 0) if tg_verified else 0

    if len(login) < 3 or len(password) < 4 or not first_name:
        return web.json_response({"ok": False, "error": "Заполните логин (от 3 симв.), пароль (от 4) и имя"}, status=400)

    def _reg(conn: psycopg.Connection) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM banka_profiles_vault WHERE LOWER(entry_tag) = LOWER(%s) LIMIT 1;", (login,))
            if cur.fetchone():
                return None, "Этот логин уже занят"
            cur.execute("SELECT COUNT(*) AS cnt FROM banka_profiles_vault;")
            is_first = int(cur.fetchone()["cnt"]) == 0
            role = "ADMIN" if is_first else "STUDENT"
            coins = 100 if is_first else 10
            vip = is_first
            inviter_uid = None
            if ref_code:
                cur.execute("SELECT rec_uid FROM banka_profiles_vault WHERE referral_code = %s LIMIT 1;", (ref_code,))
                inv = cur.fetchone()
                if inv:
                    inviter_uid = int(inv["rec_uid"])
            guard = random_guard_code()
            my_ref = random_referral_code()
            pw_hash = hash_password_pbkdf2(password)
            cur.execute(
                """
                INSERT INTO banka_profiles_vault (
                    entry_tag, cipher_key, title_first, title_last, cohort_code,
                    rank_badge, vip_flag, vault_tokens, guard_code, referral_code,
                    referred_by_uid, referred_at, online_flag, last_seen_at, tg_user_id
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, CURRENT_TIMESTAMP, TRUE, CURRENT_TIMESTAMP, %s)
                RETURNING rec_uid;
                """,
                (login, pw_hash, first_name, last_name, school_class, role, vip, coins, guard, my_ref, inviter_uid, tg_uid or None),
            )
            uid = int(cur.fetchone()["rec_uid"])
            if inviter_uid:
                cur.execute("UPDATE banka_profiles_vault SET vault_tokens = vault_tokens + 15 WHERE rec_uid = %s;", (uid,))
                cur.execute("UPDATE banka_profiles_vault SET vault_tokens = vault_tokens + 15, referral_earned_coins = COALESCE(referral_earned_coins, 0) + 15 WHERE rec_uid = %s;", (inviter_uid,))
            if tg_uid > 0:
                cur.execute(
                    """
                    INSERT INTO banka_bot_users (tg_user_id, tg_username, tg_first_name, tg_last_name, gdz_user_id, gdz_login)
                    VALUES (%s, %s, %s, %s, %s, %s)
                    ON CONFLICT (tg_user_id) DO UPDATE SET gdz_user_id = EXCLUDED.gdz_user_id, gdz_login = EXCLUDED.gdz_login;
                    """,
                    (tg_uid, (tg_verified["user"] or {}).get("username") or "", first_name, last_name, uid, login),
                )
            cur.execute(f"SELECT {USER_SELECT_SQL} FROM banka_profiles_vault WHERE rec_uid = %s;", (uid,))
            return serialize_user(dict(cur.fetchone())), None

    user, err = await run_db(_reg)
    if err or not user:
        return web.json_response({"ok": False, "error": err or "Ошибка регистрации"}, status=400)
    return web.json_response({"ok": True, "user": user, "token": sign_miniapp_token(user["id"], tg_uid)})


async def api_heartbeat(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    body = await request.json() if request.can_read_body else {}
    delta = max(0, min(60, int(body.get("deltaSec", 10) or 10)))
    today = today_msk_str()

    def _beat(conn: psycopg.Connection) -> dict[str, Any]:
        with conn.cursor() as cur:
            cur.execute("SELECT today_active_sec, today_active_date, last_streak_date, streak_days FROM banka_profiles_vault WHERE rec_uid = %s;", (user["id"],))
            row = cur.fetchone()
            cur_sec = int(row["today_active_sec"] or 0) if (row and row["today_active_date"] == today) else 0
            new_sec = cur_sec + delta
            streak_days = int(row["streak_days"] or 0) if row else 0
            last_streak = row["last_streak_date"] if row else ""
            completed_now = False
            if new_sec >= REQUIRED_DAILY_ACTIVE_SEC and last_streak != today:
                streak_days += 1
                last_streak = today
                completed_now = True
            cur.execute(
                """
                UPDATE banka_profiles_vault
                SET online_flag = TRUE,
                    last_seen_at = CURRENT_TIMESTAMP,
                    today_active_sec = %s,
                    today_active_date = %s,
                    streak_days = %s,
                    last_streak_date = %s
                WHERE rec_uid = %s;
                """,
                (new_sec, today, streak_days, last_streak, user["id"]),
            )
            cur.execute("SELECT * FROM banka_system_config WHERE cfg_uid = 1;")
            settings = serialize_settings(cur.fetchone())
            cur.execute(f"SELECT {USER_SELECT_SQL} FROM banka_profiles_vault WHERE rec_uid = %s;", (user["id"],))
            fresh = serialize_user(dict(cur.fetchone()))
            return {"user": fresh, "settings": settings, "streakCompletedNow": completed_now}

    res = await run_db(_beat)
    return web.json_response({"ok": True, **res})


async def api_claim_daily_coins(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    if not user["isPremium"]:
        return web.json_response({"ok": False, "error": "Ежедневные 3 монеты доступны только с Premium"}, status=403)
    today = today_msk_str()

    def _claim(conn: psycopg.Connection) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        with conn.cursor() as cur:
            cur.execute("SELECT last_bonus_day FROM banka_profiles_vault WHERE rec_uid = %s FOR UPDATE;", (user["id"],))
            row = cur.fetchone()
            if row and row["last_bonus_day"] == today:
                return None, "Сегодняшние 3 монеты уже получены"
            cur.execute(
                """
                UPDATE banka_profiles_vault
                SET vault_tokens = COALESCE(vault_tokens, 0) + %s,
                    last_bonus_day = %s
                WHERE rec_uid = %s;
                """,
                (PREM_DAILY_COINS, today, user["id"]),
            )
            cur.execute(f"SELECT {USER_SELECT_SQL} FROM banka_profiles_vault WHERE rec_uid = %s;", (user["id"],))
            return serialize_user(dict(cur.fetchone())), None

    fresh, err = await run_db(_claim)
    if err:
        return web.json_response({"ok": False, "error": err}, status=400)
    return web.json_response({"ok": True, "user": fresh, "awarded": PREM_DAILY_COINS})


async def api_materials_list(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    subject = request.query.get("subject", "Все")
    work_type = request.query.get("workType", "Все")
    school_class = request.query.get("schoolClass", "")

    def _list(conn: psycopg.Connection) -> list[dict[str, Any]]:
        clauses = ["1=1"]
        params: list[Any] = []
        if subject and subject != "Все":
            clauses.append("discipline_tag = %s")
            params.append(subject)
        if work_type and work_type != "Все":
            clauses.append("task_kind = %s")
            params.append(work_type)
        if school_class and school_class != "Все":
            clauses.append("cohort_code = %s")
            params.append(school_class)
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT arc_uid, creator_uid, creator_label, cohort_code, discipline_tag,
                       task_kind, bucket_kind, lesson_day, vip_only, heading_txt,
                       notes_body, blob_title, blob_mime, (blob_payload IS NOT NULL AND blob_payload <> '') AS has_blob,
                       ans_body, ans_blob_title, ans_blob_mime, (ans_blob_payload IS NOT NULL AND ans_blob_payload <> '') AS has_ans_blob,
                       posted_stamp::TEXT AS posted_stamp
                FROM banka_study_archive
                WHERE {' AND '.join(clauses)}
                ORDER BY arc_uid DESC
                LIMIT 120;
                """,
                tuple(params),
            )
            items = []
            for r in cur.fetchall():
                locked = bool(r["vip_only"]) and not user["isPremium"] and user["role"] not in ("ADMIN", "MODERATOR")
                items.append({
                    "id": int(r["arc_uid"]),
                    "authorId": int(r["creator_uid"] or 0),
                    "authorName": r["creator_label"] or "",
                    "schoolClass": r["cohort_code"],
                    "subject": r["discipline_tag"],
                    "workType": r["task_kind"],
                    "category": r["bucket_kind"],
                    "dateFor": r["lesson_day"],
                    "isPremium": bool(r["vip_only"]),
                    "locked": locked,
                    "title": r["heading_txt"],
                    "description": "" if locked else (r["notes_body"] or ""),
                    "fileName": r["blob_title"],
                    "fileType": r["blob_mime"],
                    "hasBlob": bool(r["has_blob"]) and not locked,
                    "answerDescription": "" if locked else (r["ans_body"] or ""),
                    "answerFileName": r["ans_blob_title"],
                    "answerFileType": r["ans_blob_mime"],
                    "hasAnswerBlob": bool(r["has_ans_blob"]) and not locked,
                    "createdAt": r["posted_stamp"] or "",
                })
            return items

    items = await run_db(_list)
    return web.json_response({"ok": True, "items": items})


async def api_material_blob(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.Response(status=401)
    arc_uid = int(request.match_info["id"])
    part = request.match_info["part"]

    def _get(conn: psycopg.Connection) -> Optional[tuple[str, str]]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT vip_only, blob_mime, blob_payload, ans_blob_mime, ans_blob_payload,
                       heading_txt, discipline_tag, task_kind, cohort_code
                FROM banka_study_archive WHERE arc_uid = %s;
                """,
                (arc_uid,),
            )
            r = cur.fetchone()
            if not r:
                return None
            if r["vip_only"] and not user["isPremium"] and user["role"] not in ("ADMIN", "MODERATOR"):
                return None
            cur.execute(
                """
                INSERT INTO banka_activity_trace (viewer_uid, viewer_label, arc_ref_uid, arc_heading, discipline_tag, task_kind, cohort_code)
                VALUES (%s, %s, %s, %s, %s, %s, %s);
                """,
                (user["id"], user["login"], arc_uid, r["heading_txt"], r["discipline_tag"], r["task_kind"], r["cohort_code"]),
            )
            if part == "answer":
                return (r["ans_blob_mime"] or "image/jpeg", r["ans_blob_payload"] or "")
            return (r["blob_mime"] or "image/jpeg", r["blob_payload"] or "")

    res = await run_db(_get)
    if not res or not res[1]:
        return web.Response(status=404)
    mime, b64 = res
    if mime == "image":
        mime = "image/jpeg"
    elif mime == "pdf":
        mime = "application/pdf"
    try:
        raw = base64.b64decode(b64)
    except Exception:
        return web.Response(status=404)
    return web.Response(body=raw, content_type=mime, headers={"Cache-Control": "private, max-age=3600"})


async def api_material_publish(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    perms = user.get("permissions") or {}
    if user["role"] != "ADMIN" and not (user["role"] == "MODERATOR" and (perms.get("publishMaterials") or perms.get("publishPremiumMaterials"))):
        return web.json_response({"ok": False, "error": "Нет прав на публикацию материалов"}, status=403)
    b = await request.json()
    title = (b.get("title") or "").strip()
    if len(title) < 2:
        return web.json_response({"ok": False, "error": "Введите заголовок"}, status=400)

    def _ins(conn: psycopg.Connection) -> int:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO banka_study_archive (
                    creator_uid, creator_label, cohort_code, discipline_tag, task_kind, bucket_kind,
                    lesson_day, vip_only, heading_txt, notes_body, blob_title, blob_mime, blob_payload,
                    ans_body, ans_blob_title, ans_blob_mime, ans_blob_payload
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING arc_uid;
                """,
                (
                    user["id"],
                    f"{user['firstName']} {user['lastName']}".strip() or user["login"],
                    b.get("schoolClass") or user["schoolClass"] or "9 класс",
                    b.get("subject") or "Алгебра",
                    b.get("workType") or "Домашнее задание",
                    b.get("category") or "Материал и ответы",
                    b.get("dateFor") or today_msk_str(),
                    bool(b.get("isPremium", False)),
                    title[:250],
                    b.get("description") or "",
                    b.get("fileName") or "",
                    b.get("fileType") or "",
                    b.get("fileB64") or "",
                    b.get("answerDescription") or "",
                    b.get("answerFileName") or "",
                    b.get("answerFileType") or "",
                    b.get("answerFileB64") or "",
                ),
            )
            return int(cur.fetchone()["arc_uid"])

    new_id = await run_db(_ins)
    return web.json_response({"ok": True, "id": new_id})


async def api_avatar_blob(request: web.Request) -> web.Response:
    uid = int(request.match_info["uid"])

    def _get(conn: psycopg.Connection) -> str:
        with conn.cursor() as cur:
            cur.execute("SELECT avatar_b64 FROM banka_profiles_vault WHERE rec_uid = %s;", (uid,))
            r = cur.fetchone()
            return (r or {}).get("avatar_b64") or ""

    b64 = await run_db(_get)
    if not b64:
        return web.Response(status=404)
    if "," in b64 and b64.startswith("data:"):
        b64 = b64.split(",", 1)[1]
    return web.Response(body=base64.b64decode(b64), content_type="image/jpeg", headers={"Cache-Control": "public, max-age=1800"})


async def api_shop_bg_blob(request: web.Request) -> web.Response:
    bg_uid = int(request.match_info["id"])

    def _get(conn: psycopg.Connection) -> tuple[str, str]:
        with conn.cursor() as cur:
            cur.execute("SELECT mime_type, media_b64 FROM banka_shop_backgrounds WHERE bg_uid = %s;", (bg_uid,))
            r = cur.fetchone()
            if not r:
                return ("image/jpeg", "")
            return (r.get("mime_type") or "image/jpeg", r.get("media_b64") or "")

    mime, b64 = await run_db(_get)
    if not b64:
        return web.Response(status=404)
    if "," in b64 and b64.startswith("data:"):
        b64 = b64.split(",", 1)[1]
    return web.Response(body=base64.b64decode(b64), content_type=mime, headers={"Cache-Control": "public, max-age=3600"})


# --- AI Tutor ---
async def api_ai_chats(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)

    def _list(conn: psycopg.Connection) -> list[dict[str, Any]]:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT chat_uid, title_txt, mode_tag, payload_json, updated_stamp FROM banka_ai_chats WHERE owner_uid = %s ORDER BY updated_stamp DESC LIMIT 40;",
                (user["id"],),
            )
            out = []
            for r in cur.fetchall():
                msgs = []
                try:
                    msgs = json.loads(r["payload_json"] or "[]")
                except Exception:
                    msgs = []
                out.append({"id": r["chat_uid"], "title": r["title_txt"], "mode": r["mode_tag"], "messages": msgs, "updatedAt": r["updated_stamp"]})
            return out

    chats = await run_db(_list)
    return web.json_response({"ok": True, "chats": chats})


async def api_ai_ask(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    b = await request.json()
    chat_id = b.get("chatId") or secrets.token_hex(8)
    prompt = (b.get("prompt") or "").strip()
    image_b64 = (b.get("imageB64") or "").strip()
    mode = (b.get("mode") or "DETAILED").upper()

    def _check_cfg(conn: psycopg.Connection) -> tuple[dict[str, Any], list[dict[str, Any]]]:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM banka_system_config WHERE cfg_uid = 1;")
            cfg = serialize_settings(cur.fetchone())
            cur.execute("SELECT payload_json FROM banka_ai_chats WHERE chat_uid = %s AND owner_uid = %s;", (chat_id, user["id"]))
            r = cur.fetchone()
            hist = json.loads(r["payload_json"]) if r and r.get("payload_json") else []
            return cfg, hist

    cfg, history = await run_db(_check_cfg)
    if user["role"] != "ADMIN":
        if cfg["aiGlobalDisabled"]:
            return web.json_response({"ok": False, "error": "Нейросеть временно отключена на технические работы"}, status=403)
        if mode == "DETAILED" and cfg["aiDetailedDisabled"]:
            mode = "BRIEF"
        if mode == "BRIEF" and cfg["aiBriefDisabled"]:
            mode = "DETAILED"

    if not OPENROUTER_API_KEY:
        return web.json_response({"ok": False, "error": "OPENROUTER_API_KEY не настроен на сервере Render"}, status=500)

    sys_prompt = (
        "Ты умный репетитор GDZgo по школьным предметам. Отвечай строго на русском языке, чётко, с формулами и проверкой ответа."
        if mode == "DETAILED"
        else "Ты репетитор GDZgo. Дай максимально краткий, точный ответ на русском языке с итоговым решением."
    )
    api_msgs: list[dict[str, Any]] = [{"role": "system", "content": sys_prompt}]
    for h in history[-8:]:
        api_msgs.append({"role": h.get("role", "user"), "content": h.get("content", "")})

    if image_b64:
        clean_b64 = image_b64.split(",", 1)[1] if "," in image_b64 else image_b64
        api_msgs.append(
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": prompt or "Реши задание с изображения подробно и точно."},
                    {"type": "image_url", "image_url": {"url": f"data:image/jpeg;base64,{clean_b64}"}},
                ],
            }
        )
    else:
        api_msgs.append({"role": "user", "content": prompt})

    headers = {"Authorization": f"Bearer {OPENROUTER_API_KEY}", "Content-Type": "application/json"}
    payload = {"model": OPENROUTER_MODEL, "messages": api_msgs, "max_tokens": 1800 if mode == "DETAILED" else 650}
    async with HTTP_SESSION.post("https://openrouter.ai/api/v1/chat/completions", headers=headers, json=payload, timeout=aiohttp.ClientTimeout(total=90)) as resp:
        data = await resp.json()
        if resp.status >= 400 or "error" in data:
            return web.json_response({"ok": False, "error": str((data.get("error") or {}).get("message") or data)}, status=502)
        reply = (((data.get("choices") or [{}])[0]).get("message") or {}).get("content") or "Не удалось получить ответ."

    history.append({"role": "user", "content": prompt or "[Фото задания]", "hasImage": bool(image_b64)})
    history.append({"role": "assistant", "content": reply})
    title = (prompt or "Решение по фото")[:60]
    stamp = datetime.now(timezone.utc).isoformat()

    def _save(conn: psycopg.Connection) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO banka_ai_chats (chat_uid, owner_uid, title_txt, mode_tag, payload_json, updated_stamp)
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (chat_uid) DO UPDATE SET
                    title_txt = EXCLUDED.title_txt,
                    mode_tag = EXCLUDED.mode_tag,
                    payload_json = EXCLUDED.payload_json,
                    updated_stamp = EXCLUDED.updated_stamp;
                """,
                (chat_id, user["id"], title, mode, json.dumps(history, ensure_ascii=False), stamp),
            )

    await run_db(_save)
    return web.json_response({"ok": True, "chatId": chat_id, "reply": reply, "messages": history})


# --- Messenger / Chats ---
async def api_chats_list(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)

    def _list(conn: psycopg.Connection) -> list[dict[str, Any]]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT r.room_uid, r.kind_tag, r.title_txt, r.description_txt, r.pinned_msg_uid,
                       r.avatar_accent, r.updated_stamp::TEXT AS updated_stamp,
                       m.last_read_msg_uid, m.group_role, m.is_group_admin,
                       (SELECT text_body FROM banka_chat_messages msg WHERE msg.room_uid = r.room_uid AND NOT msg.is_deleted ORDER BY msg.msg_uid DESC LIMIT 1) AS last_text,
                       (SELECT kind_tag FROM banka_chat_messages msg WHERE msg.room_uid = r.room_uid AND NOT msg.is_deleted ORDER BY msg.msg_uid DESC LIMIT 1) AS last_kind,
                       (SELECT COUNT(*) FROM banka_chat_messages msg WHERE msg.room_uid = r.room_uid AND NOT msg.is_deleted AND msg.msg_uid > COALESCE(m.last_read_msg_uid, 0) AND msg.sender_uid <> %s) AS unread_cnt
                FROM banka_chat_members m
                JOIN banka_chat_rooms r ON r.room_uid = m.room_uid
                WHERE m.member_uid = %s AND NOT COALESCE(m.is_banned_in_group, FALSE)
                ORDER BY r.updated_stamp DESC;
                """,
                (user["id"], user["id"]),
            )
            rooms = []
            for r in cur.fetchall():
                title = r["title_txt"] or "Чат"
                peer_uid = 0
                peer_online = False
                if r["kind_tag"] == "DIRECT":
                    cur.execute(
                        """
                        SELECT p.rec_uid, p.title_first, p.title_last, p.entry_tag, p.privacy_online,
                               (COALESCE(p.online_flag, FALSE) AND p.last_seen_at >= CURRENT_TIMESTAMP - INTERVAL '75 seconds') AS is_on
                        FROM banka_chat_members m2
                        JOIN banka_profiles_vault p ON p.rec_uid = m2.member_uid
                        WHERE m2.room_uid = %s AND m2.member_uid <> %s LIMIT 1;
                        """,
                        (r["room_uid"], user["id"]),
                    )
                    peer = cur.fetchone()
                    if peer:
                        peer_uid = int(peer["rec_uid"])
                        title = f"{peer['title_first']} {peer['title_last']}".strip() or peer["entry_tag"]
                        peer_online = bool(peer["is_on"]) and (peer.get("privacy_online") != "NOBODY")
                rooms.append({
                    "id": int(r["room_uid"]),
                    "kind": r["kind_tag"],
                    "title": title,
                    "description": r["description_txt"] or "",
                    "peerUid": peer_uid,
                    "peerOnline": peer_online,
                    "accent": r["avatar_accent"] or "cyan",
                    "pinnedMsgId": int(r["pinned_msg_uid"] or 0),
                    "unreadCount": int(r["unread_cnt"] or 0),
                    "lastText": r["last_text"] or ("🎤 Голосовое сообщение" if r["last_kind"] == "VOICE" else ("🖼 Медиа" if r["last_kind"] == "IMAGE" else "")),
                    "updatedAt": r["updated_stamp"] or "",
                    "myRole": r["group_role"] or ("ADMIN" if r["is_group_admin"] else "MEMBER"),
                })
            return rooms

    return web.json_response({"ok": True, "rooms": await run_db(_list)})


async def api_chats_search_users(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    q = request.query.get("q", "").strip().lstrip("@")

    def _search(conn: psycopg.Connection) -> list[dict[str, Any]]:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT {USER_SELECT_SQL}
                FROM banka_profiles_vault
                WHERE rec_uid <> %s AND (
                    LOWER(entry_tag) LIKE LOWER(%s) OR
                    LOWER(chat_username) LIKE LOWER(%s) OR
                    LOWER(title_first || ' ' || title_last) LIKE LOWER(%s)
                )
                ORDER BY rec_uid DESC LIMIT 25;
                """,
                (user["id"], f"%{q}%", f"%{q}%", f"%{q}%"),
            )
            return [serialize_user(dict(r)) for r in cur.fetchall()]

    return web.json_response({"ok": True, "users": await run_db(_search)})


async def api_chats_open_direct(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    b = await request.json()
    target_uid = int(b.get("targetUid") or 0)
    if target_uid <= 0 or target_uid == user["id"]:
        return web.json_response({"ok": False, "error": "Некорректный собеседник"}, status=400)
    a, c = min(user["id"], target_uid), max(user["id"], target_uid)
    dkey = f"dm_{a}_{c}"

    def _open(conn: psycopg.Connection) -> int:
        with conn.cursor() as cur:
            cur.execute("SELECT room_uid FROM banka_chat_rooms WHERE direct_key = %s;", (dkey,))
            row = cur.fetchone()
            if row:
                return int(row["room_uid"])
            cur.execute(
                "INSERT INTO banka_chat_rooms (kind_tag, creator_uid, direct_key) VALUES ('DIRECT', %s, %s) RETURNING room_uid;",
                (user["id"], dkey),
            )
            rid = int(cur.fetchone()["room_uid"])
            cur.execute("INSERT INTO banka_chat_members (room_uid, member_uid) VALUES (%s, %s), (%s, %s) ON CONFLICT DO NOTHING;", (rid, a, rid, c))
            return rid

    return web.json_response({"ok": True, "roomId": await run_db(_open)})


async def api_chats_create_group(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    b = await request.json()
    title = (b.get("title") or "").strip()
    members = [int(x) for x in (b.get("memberIds") or []) if int(x) > 0]
    if len(title) < 2:
        return web.json_response({"ok": False, "error": "Введите название группы"}, status=400)

    def _create(conn: psycopg.Connection) -> int:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO banka_chat_rooms (kind_tag, title_txt, description_txt, creator_uid) VALUES ('GROUP', %s, %s, %s) RETURNING room_uid;",
                (title[:120], (b.get("description") or "")[:300], user["id"]),
            )
            rid = int(cur.fetchone()["room_uid"])
            cur.execute(
                "INSERT INTO banka_chat_members (room_uid, member_uid, is_group_admin, group_role) VALUES (%s, %s, TRUE, 'CREATOR') ON CONFLICT DO NOTHING;",
                (rid, user["id"]),
            )
            for mid in set(members):
                if mid != user["id"]:
                    cur.execute("INSERT INTO banka_chat_members (room_uid, member_uid) VALUES (%s, %s) ON CONFLICT DO NOTHING;", (rid, mid))
            return rid

    return web.json_response({"ok": True, "roomId": await run_db(_create)})


async def api_chat_messages(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    room_id = int(request.match_info["room_id"])

    def _load(conn: psycopg.Connection) -> list[dict[str, Any]]:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM banka_chat_members WHERE room_uid = %s AND member_uid = %s;", (room_id, user["id"]))
            if not cur.fetchone() and user["role"] != "ADMIN":
                return []
            cur.execute(
                """
                SELECT msg.msg_uid, msg.sender_uid, msg.kind_tag, msg.text_body, msg.reply_to_msg_id,
                       msg.reply_sender_name, msg.reply_preview, msg.forwarded_from_name,
                       msg.media_name, (msg.media_b64 IS NOT NULL AND msg.media_b64 <> '') AS has_media,
                       msg.voice_sec, msg.coin_price, msg.is_edited, msg.is_deleted, msg.deleted_by_name,
                       msg.created_stamp::TEXT AS created_stamp,
                       p.title_first, p.title_last, p.entry_tag, p.rank_badge, p.hide_role_prefix,
                       p.nick_color_1, p.nick_color_2,
                       EXISTS (SELECT 1 FROM banka_chat_unlocks u WHERE u.msg_uid = msg.msg_uid AND u.buyer_uid = %s) AS is_unlocked
                FROM banka_chat_messages msg
                LEFT JOIN banka_profiles_vault p ON p.rec_uid = msg.sender_uid
                WHERE msg.room_uid = %s
                ORDER BY msg.msg_uid DESC LIMIT 80;
                """,
                (user["id"], room_id),
            )
            rows = cur.fetchall()
            if rows:
                max_id = int(rows[0]["msg_uid"])
                cur.execute(
                    "UPDATE banka_chat_members SET last_read_msg_uid = GREATEST(COALESCE(last_read_msg_uid, 0), %s), last_read_stamp = CURRENT_TIMESTAMP WHERE room_uid = %s AND member_uid = %s;",
                    (max_id, room_id, user["id"]),
                )
            msg_ids = [int(r["msg_uid"]) for r in rows]
            reacts_map: dict[int, list[dict[str, Any]]] = {}
            if msg_ids:
                cur.execute(
                    "SELECT msg_uid, emoji_txt, COUNT(*) AS cnt, BOOL_OR(reactor_uid = %s) AS mine FROM banka_chat_message_reactions WHERE msg_uid = ANY(%s) GROUP BY msg_uid, emoji_txt;",
                    (user["id"], msg_ids),
                )
                for rr in cur.fetchall():
                    reacts_map.setdefault(int(rr["msg_uid"]), []).append({"emoji": rr["emoji_txt"], "count": int(rr["cnt"]), "mine": bool(rr["mine"])})
            out = []
            for r in reversed(rows):
                mid = int(r["msg_uid"])
                locked = int(r["coin_price"] or 0) > 0 and r["sender_uid"] != user["id"] and not bool(r["is_unlocked"])
                out.append({
                    "id": mid,
                    "senderId": int(r["sender_uid"]),
                    "senderName": f"{r.get('title_first') or ''} {r.get('title_last') or ''}".strip() or (r.get("entry_tag") or "Участник"),
                    "senderRole": "" if (r.get("hide_role_prefix") and user["role"] != "ADMIN") else (r.get("rank_badge") or "STUDENT"),
                    "nickColor1": r.get("nick_color_1") or "",
                    "nickColor2": r.get("nick_color_2") or "",
                    "kind": r["kind_tag"],
                    "text": "🔒 Платный контент" if locked else (f"🗑 Удалено ({r['deleted_by_name']})" if r["is_deleted"] else (r["text_body"] or "")),
                    "hasMedia": bool(r["has_media"]) and not locked and not r["is_deleted"],
                    "mediaName": r["media_name"] or "",
                    "mediaUrl": f"/api/chats/media/{mid}" if (r["has_media"] and not locked and not r["is_deleted"]) else "",
                    "voiceSec": int(r["voice_sec"] or 0),
                    "coinPrice": int(r["coin_price"] or 0),
                    "locked": locked,
                    "isEdited": bool(r["is_edited"]),
                    "isDeleted": bool(r["is_deleted"]),
                    "replyToId": r["reply_to_msg_id"],
                    "replyPreview": r["reply_preview"] or "",
                    "replySender": r["reply_sender_name"] or "",
                    "reactions": reacts_map.get(mid, []),
                    "createdAt": r["created_stamp"] or "",
                })
            return out

    return web.json_response({"ok": True, "messages": await run_db(_load)})


async def api_chat_send(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    room_id = int(request.match_info["room_id"])
    b = await request.json()
    text = (b.get("text") or "").strip()
    kind = (b.get("kind") or "TEXT").upper()
    media_b64 = (b.get("mediaB64") or "").strip()
    if "," in media_b64 and media_b64.startswith("data:"):
        media_b64 = media_b64.split(",", 1)[1]
    media_name = (b.get("mediaName") or "").strip()
    voice_sec = int(b.get("voiceSec") or 0)
    coin_price = max(0, int(b.get("coinPrice") or 0))
    reply_id = b.get("replyToId")

    if not text and not media_b64:
        return web.json_response({"ok": False, "error": "Пустое сообщение"}, status=400)

    def _send(conn: psycopg.Connection) -> int:
        with conn.cursor() as cur:
            reply_sender = ""
            reply_prev = ""
            if reply_id:
                cur.execute("SELECT text_body, sender_uid FROM banka_chat_messages WHERE msg_uid = %s;", (int(reply_id),))
                rm = cur.fetchone()
                if rm:
                    reply_prev = (rm["text_body"] or "")[:80]
                    cur.execute("SELECT title_first FROM banka_profiles_vault WHERE rec_uid = %s;", (rm["sender_uid"],))
                    sp = cur.fetchone()
                    reply_sender = (sp or {}).get("title_first") or ""
            cur.execute(
                """
                INSERT INTO banka_chat_messages (
                    room_uid, sender_uid, kind_tag, text_body,
                    reply_to_msg_id, reply_sender_name, reply_preview,
                    media_name, media_b64, voice_sec, coin_price
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING msg_uid;
                """,
                (room_id, user["id"], kind, text, reply_id, reply_sender, reply_prev, media_name, media_b64, voice_sec, coin_price),
            )
            mid = int(cur.fetchone()["msg_uid"])
            cur.execute("UPDATE banka_chat_rooms SET updated_stamp = CURRENT_TIMESTAMP WHERE room_uid = %s;", (room_id,))
            return mid

    mid = await run_db(_send)
    return web.json_response({"ok": True, "msgId": mid})


async def api_chat_media_blob(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.Response(status=401)
    msg_id = int(request.match_info["msg_id"])

    def _get(conn: psycopg.Connection) -> Optional[tuple[str, str, str]]:
        with conn.cursor() as cur:
            cur.execute("SELECT kind_tag, media_name, media_b64, coin_price, sender_uid FROM banka_chat_messages WHERE msg_uid = %s;", (msg_id,))
            r = cur.fetchone()
            if not r or not r.get("media_b64"):
                return None
            if int(r["coin_price"] or 0) > 0 and r["sender_uid"] != user["id"]:
                cur.execute("SELECT 1 FROM banka_chat_unlocks WHERE msg_uid = %s AND buyer_uid = %s;", (msg_id, user["id"]))
                if not cur.fetchone():
                    return None
            return (r["kind_tag"], r["media_name"] or "", r["media_b64"])

    res = await run_db(_get)
    if not res:
        return web.Response(status=404)
    kind, name, b64 = res
    mime = "image/jpeg"
    if kind == "VOICE":
        mime = "audio/mp4" if name.lower().endswith((".m4a", ".mp4")) else ("audio/webm" if name.lower().endswith(".webm") else "audio/ogg")
    return web.Response(body=base64.b64decode(b64), content_type=mime, headers={"Cache-Control": "private, max-age=3600"})


async def api_chat_react(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    msg_id = int(request.match_info["msg_id"])
    b = await request.json()
    emoji = (b.get("emoji") or "👍")[:16]

    def _toggle(conn: psycopg.Connection) -> None:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM banka_chat_message_reactions WHERE msg_uid = %s AND reactor_uid = %s AND emoji_txt = %s;", (msg_id, user["id"], emoji))
            if cur.rowcount == 0:
                cur.execute("INSERT INTO banka_chat_message_reactions (msg_uid, reactor_uid, emoji_txt) VALUES (%s, %s, %s);", (msg_id, user["id"], emoji))

    await run_db(_toggle)
    return web.json_response({"ok": True})


async def api_chat_unlock(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    msg_id = int(request.match_info["msg_id"])

    def _unlock(conn: psycopg.Connection) -> Optional[str]:
        with conn.cursor() as cur:
            cur.execute("SELECT coin_price, sender_uid FROM banka_chat_messages WHERE msg_uid = %s;", (msg_id,))
            m = cur.fetchone()
            if not m or int(m["coin_price"] or 0) <= 0:
                return None
            price = int(m["coin_price"])
            cur.execute("SELECT vault_tokens FROM banka_profiles_vault WHERE rec_uid = %s FOR UPDATE;", (user["id"],))
            u = cur.fetchone()
            if int(u["vault_tokens"] or 0) < price:
                return "Недостаточно монет"
            cur.execute("UPDATE banka_profiles_vault SET vault_tokens = vault_tokens - %s WHERE rec_uid = %s;", (price, user["id"]))
            cur.execute("UPDATE banka_profiles_vault SET vault_tokens = vault_tokens + %s WHERE rec_uid = %s;", (price, m["sender_uid"]))
            cur.execute("INSERT INTO banka_chat_unlocks (msg_uid, buyer_uid, paid_coins) VALUES (%s, %s, %s) ON CONFLICT DO NOTHING;", (msg_id, user["id"], price))
            return None

    err = await run_db(_unlock)
    if err:
        return web.json_response({"ok": False, "error": err}, status=400)
    return web.json_response({"ok": True})


# --- Profile, Shop & Native Telegram Stars Payments ---
async def api_profile_update(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    b = await request.json()

    def _upd(conn: psycopg.Connection) -> dict[str, Any]:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE banka_profiles_vault
                SET title_first = COALESCE(%s, title_first),
                    title_last = COALESCE(%s, title_last),
                    nick_color_1 = COALESCE(%s, nick_color_1),
                    nick_color_2 = COALESCE(%s, nick_color_2),
                    cohort_code = COALESCE(%s, cohort_code),
                    profile_bio = COALESCE(%s, profile_bio),
                    avatar_accent = COALESCE(%s, avatar_accent),
                    hide_role_prefix = COALESCE(%s, hide_role_prefix),
                    privacy_messages = COALESCE(%s, privacy_messages),
                    privacy_online = COALESCE(%s, privacy_online),
                    active_bg_id = COALESCE(%s, active_bg_id),
                    avatar_b64 = COALESCE(%s, avatar_b64)
                WHERE rec_uid = %s;
                """,
                (
                    b.get("firstName"),
                    b.get("lastName"),
                    b.get("nickColor1"),
                    b.get("nickColor2"),
                    b.get("schoolClass"),
                    b.get("bio"),
                    b.get("avatarAccent"),
                    b.get("hideRolePrefix"),
                    b.get("privacyMessages"),
                    b.get("privacyOnline"),
                    b.get("activeBgId"),
                    (b["avatarB64"].split(",", 1)[1] if "," in b["avatarB64"] else b["avatarB64"]) if b.get("avatarB64") is not None else None,
                    user["id"],
                ),
            )
            cur.execute(f"SELECT {USER_SELECT_SQL} FROM banka_profiles_vault WHERE rec_uid = %s;", (user["id"],))
            return serialize_user(dict(cur.fetchone()))

    return web.json_response({"ok": True, "user": await run_db(_upd)})


async def api_shop_list(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)

    def _load(conn: psycopg.Connection) -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT b.bg_uid, b.title_txt, b.kind_tag, b.mime_type, b.price_coins, b.price_stars,
                       b.discount_pct, b.max_qty, b.sold_count, b.is_animated, b.is_limited, b.is_active,
                       EXISTS (SELECT 1 FROM banka_user_backgrounds ub WHERE ub.bg_uid = b.bg_uid AND ub.owner_uid = %s) AS is_owned
                FROM banka_shop_backgrounds b
                WHERE b.is_active = TRUE OR EXISTS (SELECT 1 FROM banka_user_backgrounds ub WHERE ub.bg_uid = b.bg_uid AND ub.owner_uid = %s)
                ORDER BY b.bg_uid DESC;
                """,
                (user["id"], user["id"]),
            )
            bgs = [{
                "id": int(r["bg_uid"]),
                "title": r["title_txt"],
                "kind": r["kind_tag"],
                "mimeType": r["mime_type"],
                "priceCoins": int(r["price_coins"] or 0),
                "priceStars": int(r["price_stars"] or 0),
                "discountPct": int(r["discount_pct"] or 0),
                "maxQty": r["max_qty"],
                "soldCount": int(r["sold_count"] or 0),
                "isAnimated": bool(r["is_animated"]),
                "isLimited": bool(r["is_limited"]),
                "isActive": bool(r["is_active"]),
                "isOwned": bool(r["is_owned"]),
                "imageUrl": f"/api/shop/bg/{r['bg_uid']}",
            } for r in cur.fetchall()]
            cur.execute("SELECT warn_uid, reason_txt, issuer_label, issued_stamp::TEXT AS issued_stamp FROM banka_user_warnings WHERE target_uid = %s ORDER BY warn_uid DESC;", (user["id"],))
            warns = [dict(x) for x in cur.fetchall()]
            cur.execute("SELECT * FROM banka_support_tickets WHERE author_uid = %s ORDER BY ticket_uid DESC LIMIT 20;", (user["id"],))
            tickets = [{
                "id": int(t["ticket_uid"]),
                "reason": t["reason_category"],
                "message": t["user_message"],
                "status": t["status_tag"],
                "reply": t["admin_reply"] or "",
                "createdAt": str(t["created_stamp"]),
            } for t in cur.fetchall()]
            return bgs, warns, tickets

    bgs, warns, tickets = await run_db(_load)
    return web.json_response({"ok": True, "backgrounds": bgs, "warnings": warns, "tickets": tickets})


async def api_shop_buy_coins(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    b = await request.json()
    kind = (b.get("kind") or "").upper()
    bg_id = int(b.get("bgId") or 0)

    def _buy(conn: psycopg.Connection) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        with conn.cursor() as cur:
            cur.execute("SELECT vault_tokens, vip_flag, premium_until_ms FROM banka_profiles_vault WHERE rec_uid = %s FOR UPDATE;", (user["id"],))
            u = cur.fetchone()
            coins = int(u["vault_tokens"] or 0)
            if kind in ("PREMIUM_10", "PREMIUM_30"):
                days = 10 if kind == "PREMIUM_10" else 30
                cost = COIN_PRICE_10D if days == 10 else COIN_PRICE_30D
                if coins < cost:
                    return None, f"Нужно {cost} монет"
                base = now_ms()
                if u["vip_flag"] and (u["premium_until_ms"] or 0) > base:
                    base = int(u["premium_until_ms"])
                cur.execute("UPDATE banka_profiles_vault SET vault_tokens = vault_tokens - %s, vip_flag = TRUE, premium_until_ms = %s WHERE rec_uid = %s;", (cost, base + days * 86_400_000, user["id"]))
            elif kind == "BACKGROUND" and bg_id > 0:
                cur.execute("SELECT price_coins, max_qty, sold_count FROM banka_shop_backgrounds WHERE bg_uid = %s AND is_active = TRUE FOR UPDATE;", (bg_id,))
                bg = cur.fetchone()
                if not bg or int(bg["price_coins"] or 0) <= 0:
                    return None, "Фон недоступен за монеты"
                if bg["max_qty"] and int(bg["sold_count"] or 0) >= int(bg["max_qty"]):
                    return None, "Лимитированный фон распродан"
                cost = int(bg["price_coins"])
                if coins < cost:
                    return None, f"Нужно {cost} монет"
                cur.execute("UPDATE banka_profiles_vault SET vault_tokens = vault_tokens - %s WHERE rec_uid = %s;", (cost, user["id"]))
                cur.execute("INSERT INTO banka_user_backgrounds (owner_uid, bg_uid, granted_via) VALUES (%s, %s, 'COINS') ON CONFLICT DO NOTHING;", (user["id"], bg_id))
                cur.execute("UPDATE banka_shop_backgrounds SET sold_count = COALESCE(sold_count, 0) + 1, spent_coins = COALESCE(spent_coins, 0) + %s WHERE bg_uid = %s;", (cost, bg_id))
            else:
                return None, "Неизвестная покупка"
            cur.execute(f"SELECT {USER_SELECT_SQL} FROM banka_profiles_vault WHERE rec_uid = %s;", (user["id"],))
            return serialize_user(dict(cur.fetchone())), None

    fresh, err = await run_db(_buy)
    if err:
        return web.json_response({"ok": False, "error": err}, status=400)
    return web.json_response({"ok": True, "user": fresh})


async def api_stars_create_invoice(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    b = await request.json()
    kind = (b.get("kind") or "PREMIUM_30").upper()
    stars_custom = int(b.get("starsAmount") or 0)
    bg_id = int(b.get("bgId") or 0)

    def _create_order(conn: psycopg.Connection) -> tuple[Optional[dict[str, Any]], Optional[str]]:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM banka_system_config WHERE cfg_uid = 1;")
            cfg = serialize_settings(cur.fetchone())
            disc = cfg["premiumDiscountPercent"]
            plan_days, coins_amt, stars_amt = 0, 0, 0
            title = "GDZgo"
            if kind == "PREMIUM_10":
                plan_days = 10
                stars_amt = max(1, round(cfg["stars10dPrice"] * (100 - disc) / 100))
                title = "GDZgo Premium — 10 дней"
            elif kind == "PREMIUM_30":
                plan_days = 30
                stars_amt = max(1, round(cfg["stars30dPrice"] * (100 - disc) / 100))
                title = "GDZgo Premium — 30 дней"
            elif kind == "COINS":
                stars_amt = max(1, stars_custom)
                coins_amt = max(1, round(stars_amt * cfg["coinsPerStar"]))
                title = f"{coins_amt} монет GDZgo"
            elif kind == "BACKGROUND" and bg_id > 0:
                cur.execute("SELECT title_txt, price_stars FROM banka_shop_backgrounds WHERE bg_uid = %s;", (bg_id,))
                bg = cur.fetchone()
                if not bg or int(bg["price_stars"] or 0) <= 0:
                    return None, "Фон не продаётся за Stars"
                stars_amt = int(bg["price_stars"])
                title = f"Фон «{bg['title_txt']}»"
            else:
                return None, "Неизвестный товар"

            pay_code = secrets.token_hex(4).upper()
            cur.execute(
                """
                INSERT INTO banka_stars_orders (
                    pay_code, buyer_uid, buyer_login, item_kind, plan_days,
                    coins_amount, target_bg_id, stars_amount, status_tag, created_ms
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'PENDING', %s)
                RETURNING order_uid;
                """,
                (pay_code, user["id"], user["login"], kind, plan_days, coins_amt, bg_id, stars_amt, now_ms()),
            )
            return {"payCode": pay_code, "title": title, "starsAmount": stars_amt}, None

    order_meta, err = await run_db(_create_order)
    if err or not order_meta:
        return web.json_response({"ok": False, "error": err}, status=400)

    res = await tg_api(
        "createInvoiceLink",
        {
            "title": order_meta["title"],
            "description": f"Заказ #{order_meta['payCode']} для {user['login']}",
            "payload": f"gdzgo_stars:{order_meta['payCode']}",
            "currency": "XTR",
            "prices": [{"label": order_meta["title"], "amount": order_meta["starsAmount"]}],
        },
    )
    if not res.get("ok"):
        return web.json_response({"ok": False, "error": res.get("description") or "Ошибка Telegram createInvoiceLink"}, status=502)
    return web.json_response({"ok": True, "payCode": order_meta["payCode"], "invoiceUrl": res["result"], "starsAmount": order_meta["starsAmount"]})


async def api_stars_cancel(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    b = await request.json()
    pay_code = (b.get("payCode") or "").strip().upper()

    def _cancel(conn: psycopg.Connection) -> None:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE banka_stars_orders SET status_tag = 'CANCELLED' WHERE pay_code = %s AND buyer_uid = %s AND status_tag = 'PENDING';",
                (pay_code, user["id"]),
            )

    await run_db(_cancel)
    return web.json_response({"ok": True})


async def api_support_create(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user:
        return web.json_response({"ok": False}, status=401)
    b = await request.json()
    reason = (b.get("reason") or "Другое").strip()
    msg = (b.get("message") or "").strip()
    if len(msg) < 5:
        return web.json_response({"ok": False, "error": "Опишите вопрос (минимум 5 символов)"}, status=400)

    def _ins(conn: psycopg.Connection) -> None:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO banka_support_tickets (author_uid, author_name, author_login, author_class, reason_category, user_message)
                VALUES (%s, %s, %s, %s, %s, %s);
                """,
                (user["id"], f"{user['firstName']} {user['lastName']}".strip(), user["login"], user["schoolClass"], reason[:180], msg[:3000]),
            )

    await run_db(_ins)
    return web.json_response({"ok": True})


# --- Mini App In-App Admin Hub APIs ---
async def api_mini_admin_overview(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user or user["role"] not in ("ADMIN", "MODERATOR"):
        return web.json_response({"ok": False, "error": "Нет прав"}, status=403)

    def _load(conn: psycopg.Connection) -> dict[str, Any]:
        with conn.cursor() as cur:
            cur.execute(f"SELECT {USER_SELECT_SQL} FROM banka_profiles_vault ORDER BY rec_uid DESC LIMIT 150;")
            users = [serialize_user(dict(r)) for r in cur.fetchall()]
            cur.execute("SELECT * FROM banka_support_tickets ORDER BY ticket_uid DESC LIMIT 60;")
            tickets = [{
                "id": int(t["ticket_uid"]),
                "authorName": t["author_name"] or t["author_login"],
                "reason": t["reason_category"],
                "message": t["user_message"],
                "status": t["status_tag"],
                "reply": t["admin_reply"] or "",
            } for t in cur.fetchall()]
            cur.execute("SELECT * FROM banka_system_config WHERE cfg_uid = 1;")
            settings = serialize_settings(cur.fetchone())
            return {"users": users, "tickets": tickets, "settings": settings}

    return web.json_response({"ok": True, **(await run_db(_load))})


async def api_mini_admin_user_action(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user or user["role"] not in ("ADMIN", "MODERATOR"):
        return web.json_response({"ok": False}, status=403)
    b = await request.json()
    target_uid = int(b.get("targetUid") or 0)
    action = (b.get("action") or "").strip()

    def _act(conn: psycopg.Connection) -> Optional[str]:
        with conn.cursor() as cur:
            if action == "grant_premium":
                days = int(b.get("days") or 30)
                cur.execute("UPDATE banka_profiles_vault SET vip_flag = TRUE, premium_until_ms = %s WHERE rec_uid = %s;", (now_ms() + days * 86_400_000, target_uid))
            elif action == "revoke_premium":
                cur.execute("UPDATE banka_profiles_vault SET vip_flag = FALSE, premium_until_ms = NULL WHERE rec_uid = %s;", (target_uid,))
            elif action == "add_coins":
                cur.execute("UPDATE banka_profiles_vault SET vault_tokens = GREATEST(0, COALESCE(vault_tokens, 0) + %s) WHERE rec_uid = %s;", (int(b.get("amount") or 0), target_uid))
            elif action == "warn":
                cur.execute("INSERT INTO banka_user_warnings (target_uid, reason_txt, issuer_uid, issuer_label) VALUES (%s, %s, %s, %s);", (target_uid, b.get("reason") or "Нарушение правил", user["id"], user["login"]))
            elif action == "ban":
                cur.execute("UPDATE banka_profiles_vault SET ban_flag = TRUE, ban_reason = %s WHERE rec_uid = %s;", (b.get("reason") or "Нарушение правил", target_uid))
            elif action == "unban":
                cur.execute("UPDATE banka_profiles_vault SET ban_flag = FALSE, ban_reason = '', ban_until_ms = NULL WHERE rec_uid = %s;", (target_uid,))
            elif action == "set_role" and user["role"] == "ADMIN":
                cur.execute("UPDATE banka_profiles_vault SET rank_badge = %s WHERE rec_uid = %s;", (b.get("role") or "STUDENT", target_uid))
            elif action == "reply_ticket":
                tid = int(b.get("ticketId") or 0)
                reply = ((b.get("reply") or "").strip() + " | с уважением администрация GDZgo").strip()
                cur.execute("UPDATE banka_support_tickets SET status_tag = %s, admin_reply = %s, reviewer_uid = %s, reviewer_name = %s, updated_stamp = CURRENT_TIMESTAMP WHERE ticket_uid = %s;", (b.get("status") or "APPROVED", reply, user["id"], user["login"], tid))
            else:
                return "Недостаточно прав или неизвестное действие"
            return None

    err = await run_db(_act)
    if err:
        return web.json_response({"ok": False, "error": err}, status=400)
    return web.json_response({"ok": True})


async def api_mini_admin_settings(request: web.Request) -> web.Response:
    user = await get_current_miniapp_user(request)
    if not user or user["role"] != "ADMIN":
        return web.json_response({"ok": False, "error": "Только для ADMIN"}, status=403)
    b = await request.json()

    def _save(conn: psycopg.Connection) -> dict[str, Any]:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE banka_system_config
                SET maint_flag = COALESCE(%s, maint_flag),
                    ai_off_flag = COALESCE(%s, ai_off_flag),
                    snow_flag = COALESCE(%s, snow_flag),
                    halloween_flag = COALESCE(%s, halloween_flag),
                    summer_flag = COALESCE(%s, summer_flag),
                    spring_flag = COALESCE(%s, spring_flag),
                    autumn_flag = COALESCE(%s, autumn_flag),
                    force_disable_glass_app = COALESCE(%s, force_disable_glass_app),
                    force_disable_glass_miniapp = COALESCE(%s, force_disable_glass_miniapp),
                    updated_by = %s,
                    updated_stamp = CURRENT_TIMESTAMP
                WHERE cfg_uid = 1
                RETURNING *;
                """,
                (
                    b.get("maintenanceEnabled"),
                    b.get("aiGlobalDisabled"),
                    b.get("snowEnabled"),
                    b.get("halloweenEnabled"),
                    b.get("summerEnabled"),
                    b.get("springEnabled"),
                    b.get("autumnEnabled"),
                    b.get("forceDisableLiquidGlassApp"),
                    b.get("forceDisableLiquidGlassMiniApp"),
                    user["login"],
                ),
            )
            return serialize_settings(cur.fetchone())

    return web.json_response({"ok": True, "settings": await run_db(_save)})


# ==============================================================================
# 7. WEB ADMIN PORTAL (/ & /admin APIs + HTML)
# ==============================================================================
async def api_admin_auth_register(request: web.Request) -> web.Response:
    b = await request.json()
    username = (b.get("username") or "").strip()
    password = b.get("password") or ""
    if len(username) < 3 or len(password) < 4:
        return web.json_response({"ok": False, "error": "Логин от 3 симв., пароль от 4 симв."}, status=400)

    def _reg(conn: psycopg.Connection) -> tuple[Optional[str], Optional[str]]:
        with conn.cursor() as cur:
            cur.execute("SELECT 1 FROM banka_bot_web_admins WHERE LOWER(username) = LOWER(%s);", (username,))
            if cur.fetchone():
                return None, "Логин уже занят"
            cur.execute("SELECT COUNT(*) AS cnt FROM banka_bot_web_admins;")
            is_first = int(cur.fetchone()["cnt"]) == 0
            role = "SUPER_ADMIN" if is_first else "USER"
            perms = json.dumps(ALL_WEB_PERMS if is_first else [])
            cur.execute(
                "INSERT INTO banka_bot_web_admins (username, password_hash, role, permissions_json) VALUES (%s, %s, %s, %s) RETURNING admin_uid;",
                (username, hash_password_pbkdf2(password), role, perms),
            )
            auid = int(cur.fetchone()["admin_uid"])
            tok = secrets.token_hex(32)
            cur.execute(
                "INSERT INTO banka_bot_web_sessions (token, admin_uid, expires_at) VALUES (%s, %s, CURRENT_TIMESTAMP + INTERVAL '7 days');",
                (tok, auid),
            )
            return tok, None

    tok, err = await run_db(_reg)
    if err:
        return web.json_response({"ok": False, "error": err}, status=400)
    resp = web.json_response({"ok": True})
    resp.set_cookie("gdz_admin_token", tok, max_age=ADMIN_SESSION_TTL_SEC, httponly=True, samesite="Lax")
    return resp


async def api_admin_auth_login(request: web.Request) -> web.Response:
    b = await request.json()
    username = (b.get("username") or "").strip()
    password = b.get("password") or ""

    def _login(conn: psycopg.Connection) -> Optional[str]:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT admin_uid, username, password_hash, role, permissions_json FROM banka_bot_web_admins WHERE LOWER(username) = LOWER(%s) LIMIT 1;",
                (username,),
            )
            r = cur.fetchone()
            if not r or not verify_password(password, r["password_hash"]):
                return None
            tok = secrets.token_hex(32)
            cur.execute(
                "INSERT INTO banka_bot_web_sessions (token, admin_uid, expires_at) VALUES (%s, %s, CURRENT_TIMESTAMP + INTERVAL '7 days');",
                (tok, int(r["admin_uid"])),
            )
            cur.execute("UPDATE banka_bot_web_admins SET last_login_at = CURRENT_TIMESTAMP WHERE admin_uid = %s;", (int(r["admin_uid"]),))
            return tok

    tok = await run_db(_login)
    if not tok:
        return web.json_response({"ok": False, "error": "Неверный логин или пароль"}, status=401)
    resp = web.json_response({"ok": True})
    resp.set_cookie("gdz_admin_token", tok, max_age=ADMIN_SESSION_TTL_SEC, httponly=True, samesite="Lax")
    return resp


async def api_admin_overview(request: web.Request) -> web.Response:
    admin = await get_web_admin_session(request)
    if not admin:
        return web.json_response({"ok": False, "error": "Не авторизован"}, status=401)
    if admin["role"] not in ("SUPER_ADMIN", "MODERATOR"):
        return web.json_response({"ok": True, "pendingApproval": True, "me": admin})

    def _load(conn: psycopg.Connection) -> dict[str, Any]:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COALESCE(SUM(stars_amount) FILTER (WHERE status_tag = 'PAID' AND paid_ms >= (EXTRACT(EPOCH FROM DATE_TRUNC('day', NOW())) * 1000)), 0) AS rev_day,
                    COALESCE(SUM(stars_amount) FILTER (WHERE status_tag = 'PAID' AND paid_ms >= (EXTRACT(EPOCH FROM NOW() - INTERVAL '7 days') * 1000)), 0) AS rev_week,
                    COALESCE(SUM(stars_amount) FILTER (WHERE status_tag = 'PAID' AND paid_ms >= (EXTRACT(EPOCH FROM NOW() - INTERVAL '30 days') * 1000)), 0) AS rev_month,
                    COALESCE(SUM(stars_amount) FILTER (WHERE status_tag = 'PAID'), 0) AS rev_all,
                    COUNT(*) FILTER (WHERE status_tag = 'PAID') AS deals_paid
                FROM banka_stars_orders;
                """
            )
            stats = dict(cur.fetchone() or {})
            cur.execute(
                """
                SELECT b.tg_user_id, b.tg_username, b.tg_first_name, b.tg_last_name,
                       COALESCE(NULLIF(b.gdz_login, ''), p.entry_tag, '') AS gdz_login,
                       COALESCE(b.gdz_user_id, p.rec_uid) AS gdz_uid,
                       COALESCE((SELECT SUM(o.stars_amount) FROM banka_stars_orders o WHERE o.status_tag = 'PAID' AND (o.telegram_user_id = b.tg_user_id OR (b.gdz_user_id IS NOT NULL AND o.buyer_uid = b.gdz_user_id))), 0) AS spent_stars
                FROM banka_bot_users b
                LEFT JOIN banka_profiles_vault p ON p.rec_uid = b.gdz_user_id OR p.tg_user_id = b.tg_user_id
                ORDER BY b.last_active_at DESC LIMIT 200;
                """
            )
            bot_users = [dict(r) for r in cur.fetchall()]
            cur.execute("SELECT * FROM banka_system_config WHERE cfg_uid = 1;")
            settings = serialize_settings(cur.fetchone())
            mods = []
            if admin["role"] == "SUPER_ADMIN":
                cur.execute("SELECT admin_uid, username, role, permissions_json FROM banka_bot_web_admins ORDER BY admin_uid ASC;")
                mods = [dict(m) for m in cur.fetchall()]
            return {"me": admin, "stats": stats, "botUsers": bot_users, "settings": settings, "admins": mods}

    return web.json_response({"ok": True, **(await run_db(_load))})


async def api_admin_user_details(request: web.Request) -> web.Response:
    admin = await get_web_admin_session(request)
    if not admin or admin["role"] not in ("SUPER_ADMIN", "MODERATOR"):
        return web.json_response({"ok": False}, status=403)
    tg_uid = int(request.match_info["tg_uid"])

    def _load(conn: psycopg.Connection) -> dict[str, Any]:
        with conn.cursor() as cur:
            cur.execute("SELECT direction, text_body, media_url, sender_label, created_at::TEXT AS created_at FROM banka_bot_messages WHERE tg_user_id = %s ORDER BY created_at ASC, bm_uid ASC LIMIT 120;", (tg_uid,))
            msgs = [dict(m) for m in cur.fetchall()]
            cur.execute(
                """
                SELECT pay_code, item_kind, stars_amount, status_tag, TO_CHAR(TO_TIMESTAMP(created_ms / 1000.0), 'DD.MM.YYYY HH24:MI') AS created_fmt
                FROM banka_stars_orders
                WHERE telegram_user_id = %s OR buyer_uid IN (SELECT gdz_user_id FROM banka_bot_users WHERE tg_user_id = %s)
                ORDER BY order_uid DESC LIMIT 50;
                """,
                (tg_uid, tg_uid),
            )
            orders = [dict(o) for o in cur.fetchall()]
            return {"messages": msgs, "orders": orders}

    return web.json_response({"ok": True, **(await run_db(_load))})


async def api_admin_send_dm(request: web.Request) -> web.Response:
    admin = await get_web_admin_session(request)
    if not admin or "send_dm" not in (admin.get("permissions") or []):
        return web.json_response({"ok": False, "error": "Нет прав"}, status=403)
    b = await request.json()
    tg_uid = int(b.get("tgUserId") or 0)
    text = (b.get("text") or "").strip()
    if tg_uid <= 0 or not text:
        return web.json_response({"ok": False, "error": "Укажите получателя и текст"}, status=400)
    res = await tg_api("sendMessage", {"chat_id": tg_uid, "text": text})
    if not res.get("ok"):
        return web.json_response({"ok": False, "error": res.get("description")}, status=502)

    def _log(conn: psycopg.Connection) -> None:
        with conn.cursor() as cur:
            cur.execute("INSERT INTO banka_bot_messages (tg_user_id, direction, text_body, sender_label) VALUES (%s, 'OUT', %s, %s);", (tg_uid, text, admin["username"]))

    await run_db(_log)
    return web.json_response({"ok": True})


async def api_admin_broadcast(request: web.Request) -> web.Response:
    admin = await get_web_admin_session(request)
    if not admin or "broadcast" not in (admin.get("permissions") or []):
        return web.json_response({"ok": False, "error": "Нет прав"}, status=403)
    b = await request.json()
    text = (b.get("text") or "").strip()
    photo_url = (b.get("photoUrl") or "").strip()
    if not text and not photo_url:
        return web.json_response({"ok": False, "error": "Введите текст или фото для рассылки"}, status=400)

    def _get_ids(conn: psycopg.Connection) -> list[int]:
        with conn.cursor() as cur:
            cur.execute("SELECT tg_user_id FROM banka_bot_users WHERE NOT COALESCE(is_blocked, FALSE);")
            return [int(r["tg_user_id"]) for r in cur.fetchall()]

    uids = await run_db(_get_ids)
    sent, failed = 0, 0
    for uid in uids:
        if photo_url:
            r = await tg_api("sendPhoto", {"chat_id": uid, "photo": photo_url, "caption": text[:1000]})
        else:
            r = await tg_api("sendMessage", {"chat_id": uid, "text": text[:4000]})
        if r.get("ok"):
            sent += 1
        else:
            failed += 1
        await asyncio.sleep(0.04)

    def _log(conn: psycopg.Connection) -> None:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO banka_bot_broadcasts (admin_username, text_body, photo_url, sent_count, failed_count) VALUES (%s, %s, %s, %s, %s);",
                (admin["username"], text, photo_url, sent, failed),
            )

    await run_db(_log)
    return web.json_response({"ok": True, "sent": sent, "failed": failed})


async def api_admin_set_glass(request: web.Request) -> web.Response:
    admin = await get_web_admin_session(request)
    if not admin or admin["role"] != "SUPER_ADMIN":
        return web.json_response({"ok": False, "error": "Только для супер-админа"}, status=403)
    b = await request.json()

    def _save(conn: psycopg.Connection) -> dict[str, Any]:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE banka_system_config
                SET force_disable_glass_app = COALESCE(%s, force_disable_glass_app),
                    force_disable_glass_miniapp = COALESCE(%s, force_disable_glass_miniapp),
                    updated_by = %s,
                    updated_stamp = CURRENT_TIMESTAMP
                WHERE cfg_uid = 1 RETURNING *;
                """,
                (b.get("forceDisableLiquidGlassApp"), b.get("forceDisableLiquidGlassMiniApp"), admin["username"]),
            )
            return serialize_settings(cur.fetchone())

    return web.json_response({"ok": True, "settings": await run_db(_save)})


async def api_admin_set_mod(request: web.Request) -> web.Response:
    admin = await get_web_admin_session(request)
    if not admin or admin["role"] != "SUPER_ADMIN":
        return web.json_response({"ok": False}, status=403)
    b = await request.json()
    target_uid = int(b.get("adminUid") or 0)
    role = (b.get("role") or "USER").upper()
    perms = b.get("permissions") or []

    def _upd(conn: psycopg.Connection) -> None:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE banka_bot_web_admins SET role = %s, permissions_json = %s WHERE admin_uid = %s AND role <> 'SUPER_ADMIN';",
                (role, json.dumps(perms), target_uid),
            )

    await run_db(_upd)
    return web.json_response({"ok": True})


# ==============================================================================
# 8. EMBEDDED iOS TELEGRAM MINI APP HTML/CSS/JS (NO LIQUID GLASS BY DEFAULT,
#    SMOOTH APPLE BUBBLES, ROLLING TRANSITIONS & ALL SYSTEMS PORTED)
# ==============================================================================
MINI_APP_HTML = r"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,maximum-scale=1,user-scalable=no,viewport-fit=cover">
<title>GDZgo iOS Mini App</title>
<script src="https://telegram.org/js/telegram-web-app.js"></script>
<style>
:root{
  --bg:#05070E; --surface:#0C1222; --card:#111A30; --card2:#16223D;
  --border:rgba(255,255,255,0.10); --highlight:rgba(255,255,255,0.16);
  --cyan:#38BDF8; --indigo:#818CF8; --gold:#FBBF24; --emerald:#10B981;
  --pink:#EC4899; --violet:#A855F7; --danger:#F87171;
  --text:#F8FAFC; --muted:#94A3B8;
  --safe-top:env(safe-area-inset-top,0px); --safe-bot:env(safe-area-inset-bottom,0px);
  --spring:cubic-bezier(0.22,1,0.36,1);
}
*{box-sizing:border-box;-webkit-tap-highlight-color:transparent;}
html,body{margin:0;padding:0;background:var(--bg);color:var(--text);font-family:-apple-system,BlinkMacSystemFont,"SF Pro Display","Segoe UI",Roboto,sans-serif;height:var(--tg-viewport-stable-height,100vh);overflow:hidden;}
body.glass-on .header,body.glass-on .tabbar,body.glass-on .sheet{
  background:rgba(12,18,34,0.72)!important;
  -webkit-backdrop-filter:blur(14px) saturate(165%);
  backdrop-filter:blur(14px) saturate(165%);
}
.app{display:flex;flex-direction:column;height:100%;position:relative;background:radial-gradient(circle at 20% 10%,rgba(56,189,248,0.14),transparent 45%),radial-gradient(circle at 85% 65%,rgba(129,140,248,0.13),transparent 50%),var(--bg);}
.header{padding:calc(10px + var(--safe-top)) 16px 10px;display:flex;align-items:center;justify-content:space-between;background:rgba(11,16,32,0.96);border-bottom:1px solid var(--border);z-index:20;transition:background .25s ease;}
.brand{font-size:19px;font-weight:800;letter-spacing:-.4px;display:flex;align-items:center;gap:8px;}
.pill{display:inline-flex;align-items:center;gap:5px;padding:5px 10px;border-radius:999px;font-size:12px;font-weight:700;background:rgba(255,255,255,0.07);border:1px solid var(--border);transition:transform .2s var(--spring);}
.pill:active{transform:scale(0.94);}
.pill-gold{color:var(--gold);background:rgba(251,191,36,0.12);border-color:rgba(251,191,36,0.35);}
.pill-cyan{color:var(--cyan);background:rgba(56,189,248,0.12);border-color:rgba(56,189,248,0.35);}
.pill-em{color:var(--emerald);background:rgba(16,185,129,0.14);border-color:rgba(16,185,129,0.4);}
.main{flex:1;overflow-y:auto;-webkit-overflow-scrolling:touch;padding:14px 14px calc(90px + var(--safe-bot));position:relative;}
.card{background:linear-gradient(160deg,rgba(24,35,64,0.96),rgba(13,20,38,0.98));border:1px solid var(--border);box-shadow:inset 0 1px 0 var(--highlight),0 8px 24px rgba(0,0,0,0.35);border-radius:20px;padding:14px;margin-bottom:12px;transition:transform .22s var(--spring),border-color .2s;}
.card.tap:active{transform:scale(0.975);}
.card-gold{border-color:rgba(251,191,36,0.45);background:linear-gradient(155deg,rgba(46,35,16,0.92),rgba(17,22,38,0.98));}
.btn{width:100%;border:0;border-radius:14px;padding:12px 16px;font-size:14px;font-weight:700;cursor:pointer;display:inline-flex;align-items:center;justify-content:center;gap:8px;transition:transform .18s var(--spring),opacity .18s;}
.btn:active{transform:scale(0.96);}
.btn-cyan{background:linear-gradient(135deg,#38BDF8,#0EA5E9);color:#04101D;}
.btn-gold{background:linear-gradient(135deg,#FBBF24,#F59E0B);color:#1B1200;}
.btn-indigo{background:linear-gradient(135deg,#818CF8,#6366F1);color:#fff;}
.btn-ghost{background:rgba(255,255,255,0.07);color:var(--text);border:1px solid var(--border);}
.btn-danger{background:rgba(248,113,113,0.16);color:#FCA5A5;border:1px solid rgba(248,113,113,0.35);}
.inp,select,textarea{width:100%;background:rgba(6,10,20,0.85);color:var(--text);border:1px solid var(--border);border-radius:13px;padding:11px 13px;font-size:14px;outline:none;font-family:inherit;}
.inp:focus,textarea:focus{border-color:var(--cyan);}
.row{display:flex;align-items:center;gap:10px;}
.between{display:flex;align-items:center;justify-content:space-between;gap:10px;}
.chips{display:flex;gap:8px;overflow-x:auto;padding-bottom:4px;scrollbar-width:none;}
.chips::-webkit-scrollbar{display:none;}
.chip{white-space:nowrap;padding:7px 13px;border-radius:999px;font-size:12px;font-weight:600;background:rgba(255,255,255,0.06);border:1px solid var(--border);color:var(--muted);cursor:pointer;transition:all .2s var(--spring);}
.chip.active{background:rgba(56,189,248,0.18);color:var(--cyan);border-color:var(--cyan);transform:scale(1.03);}
.tabbar{position:fixed;left:12px;right:12px;bottom:calc(8px + var(--safe-bot));background:rgba(13,20,38,0.96);border:1px solid var(--highlight);border-radius:26px;padding:6px;display:flex;justify-content:space-around;box-shadow:0 12px 34px rgba(0,0,0,0.65);z-index:30;}
.tab-btn{flex:1;border:0;background:transparent;color:var(--muted);padding:7px 4px;border-radius:20px;display:flex;flex-direction:column;align-items:center;gap:3px;font-size:10px;font-weight:700;cursor:pointer;transition:all .25s var(--spring);position:relative;}
.tab-btn.active{color:var(--cyan);background:rgba(56,189,248,0.15);transform:translateY(-1px);}
.sheet-back{position:fixed;inset:0;background:rgba(2,4,10,0.72);z-index:60;display:flex;align-items:flex-end;justify-content:center;animation:fadeIn .2s ease;}
.sheet{width:100%;max-width:560px;max-height:88vh;overflow-y:auto;background:var(--surface);border-top:1px solid var(--highlight);border-radius:26px 26px 0 0;padding:18px 16px calc(22px + var(--safe-bot));animation:slideUp .28s var(--spring);}
@keyframes slideUp{from{transform:translateY(40px);opacity:0;}to{transform:translateY(0);opacity:1;}}
@keyframes fadeIn{from{opacity:0;}to{opacity:1;}}
/* Apple iOS bubble burst + smooth streak exit */
.bubble-burst-exit{animation:bubblePop .52s var(--spring) forwards;pointer-events:none;}
@keyframes bubblePop{0%{transform:scale(1);opacity:1;}45%{transform:scale(1.09);opacity:.9;}100%{transform:scale(0.35);opacity:0;filter:brightness(1.7);}}
.particle{position:fixed;width:9px;height:9px;border-radius:50%;pointer-events:none;z-index:99;animation:fly .65s var(--spring) forwards;}
@keyframes fly{to{transform:translate(var(--dx),var(--dy)) scale(0);opacity:0;}}
.streak-fade-out{transition:opacity .65s ease,transform .65s var(--spring),max-height .5s ease;opacity:0!important;transform:scale(0.85)!important;max-height:0!important;padding:0!important;margin:0!important;overflow:hidden!important;}
.chat-bubble{max-width:82%;padding:10px 13px;border-radius:18px;margin-bottom:8px;font-size:14px;line-height:1.4;word-break:break-word;animation:slideUp .18s var(--spring);}
.chat-me{margin-left:auto;background:linear-gradient(135deg,#0284C7,#2563EB);color:#fff;border-bottom-right-radius:5px;}
.chat-other{margin-right:auto;background:var(--card2);border:1px solid var(--border);border-bottom-left-radius:5px;}
.avatar{width:44px;height:44px;border-radius:50%;display:flex;align-items:center;justify-content:center;font-weight:800;font-size:16px;flex-shrink:0;overflow:hidden;border:2px solid var(--cyan);background:rgba(56,189,248,0.16);}
.avatar img{width:100%;height:100%;object-fit:cover;}
.toast{position:fixed;top:calc(16px + var(--safe-top));left:50%;transform:translateX(-50%);background:#0F172A;border:1px solid var(--cyan);color:#fff;padding:10px 16px;border-radius:999px;font-size:13px;font-weight:600;z-index:120;box-shadow:0 8px 24px rgba(0,0,0,.5);animation:slideUp .2s var(--spring);}
.profile-banner{position:relative;border-radius:24px;overflow:hidden;border:1px solid var(--highlight);padding:16px;min-height:175px;display:flex;flex-direction:column;justify-content:space-between;background:linear-gradient(145deg,#132145,#0A1022);margin-bottom:12px;}
.profile-banner img.bg-img{position:absolute;inset:0;width:100%;height:100%;object-fit:cover;opacity:.55;z-index:0;}
.profile-banner>*:not(img.bg-img){position:relative;z-index:1;}
.snow-flake{position:fixed;top:-12px;color:#fff;opacity:.55;pointer-events:none;z-index:15;animation:fall linear infinite;}
@keyframes fall{to{transform:translateY(105vh);}}
</style>
</head>
<body>
<div class="app" id="appRoot">
  <div id="seasonalLayer"></div>
  <div class="header">
    <div class="brand">
      <span style="color:var(--cyan)">GDZ</span><span>go</span>
      <span id="roleBadgeHead" class="pill" style="display:none;font-size:10px;padding:3px 7px"></span>
    </div>
    <div class="row" style="gap:6px">
      <span id="headStreak" class="pill pill-cyan" style="display:none">🔥 0д</span>
      <span id="headCoins" class="pill pill-gold" style="display:none">🪙 0</span>
    </div>
  </div>
  <div class="main" id="mainView">
    <div class="card" style="text-align:center;padding:32px">Загрузка GDZgo...</div>
  </div>
  <nav class="tabbar" id="tabBar" style="display:none"></nav>
</div>
<div id="modalRoot"></div>
<div id="toastRoot"></div>

<script>
const tg = window.Telegram && window.Telegram.WebApp;
if (tg) {
  try { tg.ready(); tg.expand(); if (tg.disableVerticalSwipes) tg.disableVerticalSwipes(); } catch(e){}
}
const S = {
  token: localStorage.getItem('gdz_ma_token') || '',
  user: null, settings: {}, tab: 'catalog',
  subj: 'Все', workType: 'Все', allClasses: false,
  materials: [], aiChats: [], activeAiChat: null,
  rooms: [], activeRoom: null, msgs: [],
  bgs: [], warnings: [], tickets: [],
  profileTab: 'bgs', dailyClaiming: false,
  rec: null, recChunks: [], recTimer: null, recSec: 0,
  adminData: null
};

function toast(msg){
  const el = document.createElement('div');
  el.className = 'toast';
  el.textContent = msg;
  document.getElementById('toastRoot').appendChild(el);
  setTimeout(()=>el.remove(), 2800);
}
function esc(s){return String(s||'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));}
async function api(path, opts={}){
  const headers = {'Content-Type':'application/json', ...(opts.headers||{})};
  if (S.token) headers['Authorization'] = 'Bearer ' + S.token;
  if (tg && tg.initData) headers['X-Telegram-Init-Data'] = tg.initData;
  const r = await fetch(path, {...opts, headers});
  const text = await r.text();
  let j = {};
  try{ j = JSON.parse(text); }catch(e){ j = {ok:false, error:text || ('HTTP '+r.status)}; }
  if (!r.ok || j.ok === false) throw new Error(j.error || ('Ошибка '+r.status));
  return j;
}

function applyGlassAndSeasonal(){
  const dis = !!S.settings.forceDisableLiquidGlassMiniApp;
  const localOff = localStorage.getItem('gdz_ma_glass') === '0';
  document.body.classList.toggle('glass-on', !dis && !localOff);
  const layer = document.getElementById('seasonalLayer');
  layer.innerHTML = '';
  const sym = S.settings.snowEnabled ? '❄' : (S.settings.halloweenEnabled ? '🎃' : (S.settings.autumnEnabled ? '🍂' : (S.settings.springEnabled ? '🌸' : (S.settings.summerEnabled ? '✨' : ''))));
  if (sym){
    for(let i=0;i<14;i++){
      const f = document.createElement('div');
      f.className='snow-flake';
      f.textContent=sym;
      f.style.left = (Math.random()*96)+'vw';
      f.style.fontSize = (11+Math.random()*10)+'px';
      f.style.animationDuration = (5+Math.random()*6)+'s';
      f.style.animationDelay = (Math.random()*4)+'s';
      layer.appendChild(f);
    }
  }
}

function nickHtml(u){
  const name = esc(((u.firstName||'')+' '+(u.lastName||'')).trim() || u.login || 'Участник');
  if (u.nickColor1 && u.nickColor2){
    return `<span style="background:linear-gradient(90deg,${esc(u.nickColor1)},${esc(u.nickColor2)});-webkit-background-clip:text;-webkit-text-fill-color:transparent;font-weight:800">${name}</span>`;
  }
  if (u.nickColor1) return `<span style="color:${esc(u.nickColor1)};font-weight:800">${name}</span>`;
  return `<span>${name}</span>`;
}

function burstParticles(el, color='#FBBF24'){
  if(!el) return;
  const r = el.getBoundingClientRect();
  const cx = r.left + r.width/2, cy = r.top + r.height/2;
  for(let i=0;i<14;i++){
    const p = document.createElement('div');
    p.className='particle';
    p.style.left = cx+'px'; p.style.top = cy+'px';
    p.style.background = i%2===0 ? color : '#38BDF8';
    const ang = (Math.PI*2*i)/14, dist = 42+Math.random()*45;
    p.style.setProperty('--dx', (Math.cos(ang)*dist)+'px');
    p.style.setProperty('--dy', (Math.sin(ang)*dist)+'px');
    document.body.appendChild(p);
    setTimeout(()=>p.remove(), 680);
  }
}

function renderHeaderAndTabs(){
  const u = S.user;
  document.getElementById('headStreak').style.display = u ? 'inline-flex' : 'none';
  document.getElementById('headCoins').style.display = u ? 'inline-flex' : 'none';
  if(u){
    document.getElementById('headStreak').textContent = `🔥 ${u.streakDays||0}д`;
    document.getElementById('headCoins').textContent = `🪙 ${u.coins||0}`;
    const rb = document.getElementById('roleBadgeHead');
    if (u.role === 'ADMIN' || u.role === 'MODERATOR'){
      rb.style.display='inline-flex';
      rb.textContent = u.role;
      rb.style.color = u.role==='ADMIN' ? 'var(--gold)' : 'var(--cyan)';
    } else rb.style.display='none';
  }
  const tb = document.getElementById('tabBar');
  if(!u || u.isBanned){ tb.style.display='none'; return; }
  const tabs = [
    ['catalog','📚','ГДЗ'],
    ['ai','✨','ИИ'],
    ['chats','💬','Чаты'],
    ['profile','👤','Профиль'],
  ];
  if(u.role==='ADMIN'||u.role==='MODERATOR') tabs.push(['admin','🛡','Админ']);
  tb.style.display='flex';
  tb.innerHTML = tabs.map(([id,ic,lb])=>`<button class="tab-btn ${S.tab===id?'active':''}" onclick="switchTab('${id}')"><span style="font-size:18px">${ic}</span><span>${lb}</span></button>`).join('');
}

function switchTab(t){ S.tab = t; S.activeRoom = null; render(); }
function closeModal(){ document.getElementById('modalRoot').innerHTML=''; }
function openModal(html){
  document.getElementById('modalRoot').innerHTML = `<div class="sheet-back" onclick="if(event.target===this)closeModal()"><div class="sheet">${html}</div></div>`;
}

async function bootstrap(){
  try{
    const j = await api('/api/bootstrap');
    S.settings = j.settings || {};
    if(j.token){ S.token = j.token; localStorage.setItem('gdz_ma_token', j.token); }
    S.user = j.user;
    applyGlassAndSeasonal();
    render();
    if(S.user){
      loadCatalog(); loadShop();
      setInterval(async ()=>{
        if(!S.user) return;
        try{
          const h = await api('/api/heartbeat',{method:'POST',body:JSON.stringify({deltaSec:10})});
          S.user = h.user; S.settings = h.settings;
          applyGlassAndSeasonal(); renderHeaderAndTabs();
          if(h.streakCompletedNow){
            toast('🔥 Ежедневная серия засчитана!');
            const pill = document.getElementById('streakTimerPill');
            if(pill){ pill.textContent = 'Серия: 3 мин пройдено ✓'; setTimeout(()=>pill.classList.add('streak-fade-out'), 800); }
          } else {
            const pill = document.getElementById('streakTimerPill');
            if(pill && S.user){
              const rem = Math.max(0, 180 - (S.user.todayActiveSeconds||0));
              if(rem===0) pill.classList.add('streak-fade-out');
              else pill.textContent = `⏱ До серии: ${String(Math.floor(rem/60)).padStart(2,'0')}:${String(rem%60).padStart(2,'0')}`;
            }
          }
        }catch(e){}
      }, 10000);
    }
  }catch(e){
    document.getElementById('mainView').innerHTML = `<div class="card">Ошибка подключения: ${esc(e.message)}</div>`;
  }
}

function render(){
  renderHeaderAndTabs();
  const main = document.getElementById('mainView');
  if(!S.user){ renderAuth(main); return; }
  if(S.user.isBanned){
    main.innerHTML = `<div class="card" style="border-color:var(--danger);text-align:center;padding:28px"><div style="font-size:40px">⛔</div><h3>Аккаунт заблокирован</h3><p style="color:var(--muted)">${esc(S.user.banReason||'Нарушение правил')}</p><button class="btn btn-ghost" onclick="logout()">Выйти</button></div>`;
    return;
  }
  if(S.settings.maintenanceEnabled && S.user.role!=='ADMIN' && !(S.settings.maintenanceAllowModerators && S.user.role==='MODERATOR')){
    main.innerHTML = `<div class="card card-gold" style="text-align:center;padding:28px"><div style="font-size:40px">🛠</div><h3>Технические работы</h3><p style="color:var(--muted)">Сервер временно обновляется. Попробуйте зайти чуть позже.</p><button class="btn btn-ghost" onclick="bootstrap()">Проверить снова</button></div>`;
    return;
  }
  if(S.tab==='catalog') renderCatalog(main);
  else if(S.tab==='ai') renderAi(main);
  else if(S.tab==='chats') renderChats(main);
  else if(S.tab==='profile') renderProfile(main);
  else if(S.tab==='admin') renderAdmin(main);
}

function renderAuth(main){
  main.innerHTML = `
  <div class="card" style="margin-top:14px">
    <div style="text-align:center;margin-bottom:14px">
      <div style="font-size:34px">🎓</div>
      <h2 style="margin:6px 0 4px">Вход в GDZgo</h2>
      <div style="font-size:12px;color:var(--muted)">После входа ваш Telegram привяжется автоматически — больше пароль вводить не придётся</div>
    </div>
    <div class="chips" style="margin-bottom:12px">
      <span class="chip active" id="authTabL" onclick="toggleAuthMode('login')">Войти</span>
      <span class="chip" id="authTabR" onclick="toggleAuthMode('reg')">Регистрация</span>
    </div>
    <div id="authForm">
      <input class="inp" id="aLogin" placeholder="Логин GDZgo" style="margin-bottom:10px">
      <input class="inp" id="aPass" type="password" placeholder="Пароль" style="margin-bottom:12px">
      <div id="regFields" style="display:none">
        <input class="inp" id="aFirst" placeholder="Имя" style="margin-bottom:10px">
        <input class="inp" id="aLast" placeholder="Фамилия" style="margin-bottom:10px">
        <select class="inp" id="aClass" style="margin-bottom:10px">
          ${[1,2,3,4,5,6,7,8,9,10,11].map(c=>`<option value="${c} класс" ${c===9?'selected':''}>${c} класс</option>`).join('')}
        </select>
        <input class="inp" id="aRef" placeholder="Реферальный код (если есть)" style="margin-bottom:12px">
      </div>
      <button class="btn btn-cyan" id="authBtn" onclick="submitAuth('login')">Войти в аккаунт</button>
    </div>
  </div>`;
}
function toggleAuthMode(m){
  const isR = m==='reg';
  document.getElementById('authTabL').classList.toggle('active', !isR);
  document.getElementById('authTabR').classList.toggle('active', isR);
  document.getElementById('regFields').style.display = isR?'block':'none';
  const btn = document.getElementById('authBtn');
  btn.textContent = isR ? 'Создать аккаунт GDZgo' : 'Войти в аккаунт';
  btn.onclick = ()=>submitAuth(m);
}
async function submitAuth(m){
  try{
    const login = document.getElementById('aLogin').value.trim();
    const password = document.getElementById('aPass').value;
    let res;
    if(m==='login'){
      res = await api('/api/auth/login',{method:'POST',body:JSON.stringify({login,password})});
    }else{
      res = await api('/api/auth/register',{method:'POST',body:JSON.stringify({
        login,password,
        firstName:document.getElementById('aFirst').value,
        lastName:document.getElementById('aLast').value,
        schoolClass:document.getElementById('aClass').value,
        referralCode:document.getElementById('aRef').value
      })});
    }
    S.token = res.token; localStorage.setItem('gdz_ma_token', S.token);
    S.user = res.user;
    toast('Добро пожаловать!');
    bootstrap();
  }catch(e){ toast(e.message); }
}
function logout(){ S.token=''; S.user=null; localStorage.removeItem('gdz_ma_token'); render(); }

// --- Catalog ---
async function loadCatalog(){
  try{
    const cls = S.allClasses ? 'Все' : (S.user?.schoolClass || 'Все');
    const j = await api(`/api/materials?subject=${encodeURIComponent(S.subj)}&workType=${encodeURIComponent(S.workType)}&schoolClass=${encodeURIComponent(cls)}`);
    S.materials = j.items || [];
    if(S.tab==='catalog') render();
  }catch(e){}
}
function renderCatalog(main){
  const u = S.user;
  const today = new Date(Date.now()+3*3600*1000).toISOString().slice(0,10);
  const canClaim = u.isPremium && u.lastDailyRewardDate !== today;
  const rem = Math.max(0, 180 - (u.todayActiveDate===today ? (u.todayActiveSeconds||0) : 0));
  const subjs = ['Все','Физика','Алгебра','Геометрия','Статистика'];
  const wts = ['Все','Домашнее задание','Классная работа','Самостоятельная работа','Контрольная работа'];

  let html = '';
  if(canClaim){
    html += `<div class="card card-gold between" id="dailyPremBubbleCard">
      <div><div style="font-weight:800;color:var(--gold)">👑 Ежедневный бонус Premium</div><div style="font-size:12px;color:var(--muted)">Заберите +3 монеты за сегодня</div></div>
      <button class="btn btn-gold" style="width:auto;padding:9px 14px" onclick="claimPremCoins(this)">Забрать +3 🪙</button>
    </div>`;
  }
  if(rem > 0){
    html += `<div class="pill pill-cyan" id="streakTimerPill" style="margin-bottom:10px">⏱ До серии: ${String(Math.floor(rem/60)).padStart(2,'0')}:${String(rem%60).padStart(2,'0')}</div>`;
  }
  html += `<div class="between" style="margin-bottom:8px">
    <div style="font-size:20px;font-weight:800">Материалы (${esc(S.allClasses?'Все классы':u.schoolClass)})</div>
    <button class="chip ${S.allClasses?'active':''}" onclick="S.allClasses=!S.allClasses;loadCatalog()">${S.allClasses?'Мой класс':'Все классы'}</button>
  </div>
  <div class="chips" style="margin-bottom:8px">${subjs.map(s=>`<span class="chip ${S.subj===s?'active':''}" onclick="S.subj='${s}';loadCatalog()">${s}</span>`).join('')}</div>
  <div class="chips" style="margin-bottom:12px">${wts.map(w=>`<span class="chip ${S.workType===w?'active':''}" onclick="S.workType='${w}';loadCatalog()">${w}</span>`).join('')}</div>`;

  if(!S.materials.length){
    html += `<div class="card" style="text-align:center;color:var(--muted)">Материалов по фильтру пока нет</div>`;
  } else {
    html += S.materials.map(m=>`
      <div class="card tap ${m.isPremium?'card-gold':''}" onclick="openMaterial(${m.id})">
        <div class="between" style="margin-bottom:6px">
          <span class="chip active" style="padding:3px 9px;font-size:11px">${esc(m.subject)}</span>
          <span style="font-size:11px;color:${m.isPremium?'var(--gold)':'var(--muted)'};font-weight:700">${m.isPremium?'👑 Premium':'Бесплатно'} • ${esc(m.schoolClass)}</span>
        </div>
        <div style="font-weight:800;font-size:16px;margin-bottom:4px">${esc(m.title)}</div>
        <div style="font-size:12px;color:var(--muted)">${esc(m.workType)} • ${esc(m.dateFor)}</div>
      </div>`).join('');
  }
  if(u.role==='ADMIN'||u.role==='MODERATOR'){
    html += `<button class="btn btn-cyan" style="margin-top:8px" onclick="openPublishModal()">+ Опубликовать материал</button>`;
  }
  main.innerHTML = html;
}
async function claimPremCoins(btn){
  if(S.dailyClaiming) return; S.dailyClaiming = true;
  try{
    const card = document.getElementById('dailyPremBubbleCard');
    burstParticles(btn, '#FBBF24');
    if(card) card.classList.add('bubble-burst-exit');
    const j = await api('/api/coins/claim-daily',{method:'POST'});
    S.user = j.user;
    setTimeout(()=>{ S.dailyClaiming=false; render(); }, 520);
    toast('✨ +3 монеты зачислены!');
  }catch(e){ S.dailyClaiming=false; toast(e.message); }
}
function openMaterial(id){
  const m = S.materials.find(x=>x.id===id); if(!m) return;
  if(m.locked){
    openModal(`<h3 style="margin-top:0">👑 Доступно с Premium</h3><p style="color:var(--muted)">Этот материал и ответы к нему открываются сразу после подключения Premium.</p><button class="btn btn-gold" onclick="closeModal();switchTab('profile');S.profileTab='shop';render()">Перейти в магазин</button>`);
    return;
  }
  openModal(`
    <div class="between"><span class="chip active">${esc(m.subject)}</span><button class="chip" onclick="closeModal()">Закрыть</button></div>
    <h3 style="margin:10px 0 4px">${esc(m.title)}</h3>
    <div style="font-size:12px;color:var(--muted);margin-bottom:12px">${esc(m.workType)} • ${esc(m.schoolClass)} • Автор: ${esc(m.authorName)}</div>
    ${m.description?`<div class="card"><b>Условие / материал:</b><div style="margin-top:6px;white-space:pre-wrap">${esc(m.description)}</div></div>`:''}
    ${m.hasBlob?`<img src="/api/materials/${m.id}/blob/lesson" style="width:100%;border-radius:14px;margin-bottom:10px">`:''}
    ${m.answerDescription?`<div class="card card-gold"><b>Ответы:</b><div style="margin-top:6px;white-space:pre-wrap">${esc(m.answerDescription)}</div></div>`:''}
    ${m.hasAnswerBlob?`<img src="/api/materials/${m.id}/blob/answer" style="width:100%;border-radius:14px">`:''}
  `);
}
function openPublishModal(){
  openModal(`
    <h3 style="margin-top:0">Опубликовать ГДЗ</h3>
    <input class="inp" id="pmTitle" placeholder="Название" style="margin-bottom:8px">
    <select class="inp" id="pmSubj" style="margin-bottom:8px"><option>Алгебра</option><option>Геометрия</option><option>Физика</option><option>Статистика</option></select>
    <select class="inp" id="pmType" style="margin-bottom:8px"><option>Домашнее задание</option><option>Классная работа</option><option>Самостоятельная работа</option><option>Контрольная работа</option></select>
    <textarea class="inp" id="pmDesc" rows="3" placeholder="Текст задания" style="margin-bottom:8px"></textarea>
    <textarea class="inp" id="pmAns" rows="3" placeholder="Текст ответов" style="margin-bottom:8px"></textarea>
    <label class="row" style="margin-bottom:12px"><input type="checkbox" id="pmPrem"> Только для Premium 👑</label>
    <button class="btn btn-cyan" onclick="submitPublish()">Опубликовать</button>
  `);
}
async function submitPublish(){
  try{
    await api('/api/materials',{method:'POST',body:JSON.stringify({
      title:document.getElementById('pmTitle').value,
      subject:document.getElementById('pmSubj').value,
      workType:document.getElementById('pmType').value,
      description:document.getElementById('pmDesc').value,
      answerDescription:document.getElementById('pmAns').value,
      isPremium:document.getElementById('pmPrem').checked
    })});
    closeModal(); toast('Материал опубликован'); loadCatalog();
  }catch(e){ toast(e.message); }
}

// --- AI Tutor ---
async function loadAiChats(){
  try{ const j = await api('/api/ai/chats'); S.aiChats = j.chats||[]; if(!S.activeAiChat && S.aiChats.length) S.activeAiChat = S.aiChats[0]; render(); }catch(e){}
}
function renderAi(main){
  if(!S.aiChats.length && !S.activeAiChat) loadAiChats();
  const chat = S.activeAiChat || {id:'', title:'Новый диалог', mode:'DETAILED', messages:[]};
  main.innerHTML = `
  <div class="between" style="margin-bottom:8px">
    <div style="font-size:19px;font-weight:800">✨ ИИ-Репетитор</div>
    <button class="chip active" onclick="S.activeAiChat={id:'',title:'Новый',mode:'DETAILED',messages:[]};render()">+ Новый чат</button>
  </div>
  <div class="chips" style="margin-bottom:10px">${S.aiChats.map(c=>`<span class="chip ${chat.id===c.id?'active':''}" onclick="selectAiChat('${esc(c.id)}')">${esc(c.title)}</span>`).join('')}</div>
  <div class="card" style="min-height:260px;max-height:46vh;overflow-y:auto" id="aiMsgsBox">
    ${chat.messages.length ? chat.messages.map(m=>`<div class="chat-bubble ${m.role==='user'?'chat-me':'chat-other'}">${esc(m.content)}</div>`).join('') : '<div style="color:var(--muted);text-align:center;padding:30px">Задайте любой школьный вопрос или прикрепите фото задания</div>'}
  </div>
  <div class="row" style="margin-bottom:8px">
    <select class="inp" id="aiMode" style="flex:1"><option value="DETAILED">Подробно</option><option value="BRIEF">Кратко</option></select>
    <input type="file" id="aiPhoto" accept="image/*" style="display:none" onchange="toast('Фото прикреплено')">
    <button class="btn btn-ghost" style="width:auto" onclick="document.getElementById('aiPhoto').click()">📷 Фото</button>
  </div>
  <div class="row">
    <input class="inp" id="aiPrompt" placeholder="Введите задачу или вопрос...">
    <button class="btn btn-indigo" style="width:auto;padding:11px 16px" onclick="sendAi()">➤</button>
  </div>`;
}
function selectAiChat(id){ S.activeAiChat = S.aiChats.find(x=>x.id===id); render(); }
function fileToB64(file){return new Promise((res,rej)=>{const r=new FileReader();r.onload=()=>res(r.result);r.onerror=rej;r.readAsDataURL(file);});}
async function sendAi(){
  const inp = document.getElementById('aiPrompt');
  const fileInp = document.getElementById('aiPhoto');
  const prompt = inp.value.trim();
  const f = fileInp.files && fileInp.files[0];
  if(!prompt && !f) return;
  try{
    toast('ИИ думает...');
    const imageB64 = f ? await fileToB64(f) : '';
    const j = await api('/api/ai/ask',{method:'POST',body:JSON.stringify({
      chatId:(S.activeAiChat&&S.activeAiChat.id)||'', prompt, imageB64, mode:document.getElementById('aiMode').value
    })});
    S.activeAiChat = {id:j.chatId, title:prompt||'Фото', messages:j.messages};
    render();
    const box = document.getElementById('aiMsgsBox'); if(box) box.scrollTop = box.scrollHeight;
  }catch(e){ toast(e.message); }
}

// --- Chats & Voice ---
async function loadRooms(){ try{ const j = await api('/api/chats'); S.rooms = j.rooms||[]; render(); }catch(e){} }
async function openRoom(id){
  S.activeRoom = S.rooms.find(r=>r.id===id) || {id, title:'Чат'};
  const j = await api(`/api/chats/${id}/messages`);
  S.msgs = j.messages||[];
  render();
  setTimeout(()=>{const b=document.getElementById('chatMsgs');if(b)b.scrollTop=b.scrollHeight;},30);
}
function renderChats(main){
  if(!S.activeRoom){
    if(!S.rooms.length) loadRooms();
    main.innerHTML = `
    <div class="between" style="margin-bottom:10px">
      <div style="font-size:20px;font-weight:800">💬 Мессенджер</div>
      <div class="row"><button class="chip active" onclick="openNewChatModal()">+ Чат</button><button class="chip" onclick="loadRooms()">↻</button></div>
    </div>
    ${S.rooms.length ? S.rooms.map(r=>`
      <div class="card tap row" onclick="openRoom(${r.id})">
        <div class="avatar">${r.peerUid?`<img src="/api/avatar/${r.peerUid}" onerror="this.remove()">`:''}<span>${esc(r.title[0]||'Ч')}</span></div>
        <div style="flex:1;min-width:0">
          <div class="between"><b>${esc(r.title)}</b>${r.unreadCount?`<span class="pill pill-cyan">${r.unreadCount}</span>`:''}</div>
          <div style="font-size:12px;color:var(--muted);overflow:hidden;text-overflow:ellipsis;white-space:nowrap">${esc(r.lastText||'Нет сообщений')}</div>
        </div>
      </div>`).join('') : '<div class="card" style="text-align:center;color:var(--muted)">У вас пока нет диалогов</div>'}`;
    return;
  }
  main.innerHTML = `
  <div class="between" style="margin-bottom:8px">
    <button class="chip" onclick="S.activeRoom=null;loadRooms()">← Назад</button>
    <b>${esc(S.activeRoom.title)}</b>
    <button class="chip" onclick="openRoom(${S.activeRoom.id})">↻</button>
  </div>
  <div class="card" id="chatMsgs" style="height:54vh;overflow-y:auto;padding:12px">
    ${S.msgs.map(m=>{
      const mine = m.senderId===S.user.id;
      return `<div class="chat-bubble ${mine?'chat-me':'chat-other'}">
        ${!mine?`<div style="font-size:11px;font-weight:700;color:var(--cyan);margin-bottom:3px">${esc(m.senderName)} ${m.senderRole&&m.senderRole!=='STUDENT'?'['+esc(m.senderRole)+']':''}</div>`:''}
        ${m.kind==='IMAGE'&&m.mediaUrl?`<img src="${m.mediaUrl}" style="max-width:100%;border-radius:12px;margin-bottom:4px">`:''}
        ${m.kind==='VOICE'&&m.mediaUrl?`<audio controls src="${m.mediaUrl}" style="max-width:220px;height:34px"></audio>`:''}
        <div>${esc(m.text)}</div>
        ${m.locked?`<button class="btn btn-gold" style="margin-top:6px;padding:6px 10px;font-size:12px" onclick="unlockMsg(${m.id})">Открыть за ${m.coinPrice} 🪙</button>`:''}
        <div style="margin-top:4px;display:flex;gap:6px;flex-wrap:wrap;align-items:center">
          ${(m.reactions||[]).map(r=>`<span class="chip" style="padding:2px 7px;font-size:11px" onclick="reactMsg(${m.id},'${r.emoji}')">${r.emoji} ${r.count}</span>`).join('')}
          <span style="font-size:10px;opacity:.6;cursor:pointer" onclick="reactMsg(${m.id},'❤️')">+❤️</span>
        </div>
      </div>`;
    }).join('')}
  </div>
  <div class="row" style="gap:6px">
    <input type="file" id="chatImg" accept="image/*" style="display:none" onchange="sendChatImage(this)">
    <button class="btn btn-ghost" style="width:auto;padding:10px" onclick="document.getElementById('chatImg').click()">🖼</button>
    <button class="btn btn-ghost" id="voiceBtn" style="width:auto;padding:10px" onclick="toggleVoiceRec()">🎤</button>
    <input class="inp" id="chatInput" placeholder="Сообщение...">
    <button class="btn btn-cyan" style="width:auto;padding:10px 14px" onclick="sendChatText()">➤</button>
  </div>`;
}
async function sendChatText(){
  const inp = document.getElementById('chatInput');
  const txt = inp.value.trim(); if(!txt) return;
  inp.value='';
  await api(`/api/chats/${S.activeRoom.id}/messages`,{method:'POST',body:JSON.stringify({kind:'TEXT',text:txt})});
  openRoom(S.activeRoom.id);
}
async function sendChatImage(inp){
  if(!inp.files||!inp.files[0]) return;
  const b64 = await fileToB64(inp.files[0]);
  await api(`/api/chats/${S.activeRoom.id}/messages`,{method:'POST',body:JSON.stringify({kind:'IMAGE',text:'',mediaB64:b64,mediaName:'photo.jpg'})});
  openRoom(S.activeRoom.id);
}
async function toggleVoiceRec(){
  const btn = document.getElementById('voiceBtn');
  if(S.rec && S.rec.state==='recording'){
    S.rec.stop(); clearInterval(S.recTimer); btn.textContent='🎤'; return;
  }
  try{
    const stream = await navigator.mediaDevices.getUserMedia({audio:true});
    const mime = MediaRecorder.isTypeSupported('audio/mp4') ? 'audio/mp4' : 'audio/webm';
    S.rec = new MediaRecorder(stream, {mimeType: mime});
    S.recChunks = []; S.recSec = 0;
    S.rec.ondataavailable = e => { if(e.data.size>0) S.recChunks.push(e.data); };
    S.rec.onstop = async ()=>{
      stream.getTracks().forEach(t=>t.stop());
      const blob = new Blob(S.recChunks, {type:mime});
      const b64 = await fileToB64(blob);
      const ext = mime.includes('mp4') ? 'voice.m4a' : 'voice.webm';
      await api(`/api/chats/${S.activeRoom.id}/messages`,{method:'POST',body:JSON.stringify({kind:'VOICE',text:'🎤 Голосовое сообщение',mediaB64:b64,mediaName:ext,voiceSec:S.recSec})});
      openRoom(S.activeRoom.id);
    };
    S.rec.start();
    S.recTimer = setInterval(()=>{ S.recSec++; }, 1000);
    btn.textContent='⏹';
    toast('Запись голоса... Нажмите ⏹ для отправки');
  }catch(e){ toast('Нет доступа к микрофону: '+e.message); }
}
async function reactMsg(id, emoji){ await api(`/api/chats/messages/${id}/react`,{method:'POST',body:JSON.stringify({emoji})}); openRoom(S.activeRoom.id); }
async function unlockMsg(id){ try{ await api(`/api/chats/messages/${id}/unlock`,{method:'POST'}); openRoom(S.activeRoom.id); }catch(e){toast(e.message);} }
function openNewChatModal(){
  openModal(`<h3 style="margin-top:0">Новый чат</h3><input class="inp" id="searchUsrInp" placeholder="Поиск по логину, @нику или имени" oninput="searchChatUsers(this.value)"><div id="searchUsrRes" style="margin-top:10px"></div>`);
  searchChatUsers('');
}
async function searchChatUsers(q){
  const j = await api('/api/chats/search-users?q='+encodeURIComponent(q));
  document.getElementById('searchUsrRes').innerHTML = (j.users||[]).map(u=>`
    <div class="card tap between" onclick="startDm(${u.id})"><div>${nickHtml(u)} <span style="font-size:12px;color:var(--muted)">@${esc(u.chatUsername||u.login)}</span></div><span class="chip active">Написать</span></div>
  `).join('');
}
async function startDm(uid){ const j = await api('/api/chats/direct',{method:'POST',body:JSON.stringify({targetUid:uid})}); closeModal(); await loadRooms(); openRoom(j.roomId); }

// --- Profile, Settings ("Изменить"), Shop & Stars ---
async function loadShop(){
  try{ const j = await api('/api/shop'); S.bgs=j.backgrounds||[]; S.warnings=j.warnings||[]; S.tickets=j.tickets||[]; if(S.tab==='profile')render(); }catch(e){}
}
function renderProfile(main){
  const u = S.user;
  const activeBg = S.bgs.find(b=>b.id===u.activeBgId);
  const today = new Date(Date.now()+3*3600*1000).toISOString().slice(0,10);
  const rem = Math.max(0, 180 - (u.todayActiveDate===today ? (u.todayActiveSeconds||0) : 0));

  main.innerHTML = `
  <div class="profile-banner">
    ${activeBg ? `<img class="bg-img" src="${activeBg.imageUrl}">` : ''}
    <div class="row">
      <div class="avatar" style="width:62px;height:62px;font-size:22px">${u.avatarUrl?`<img src="${u.avatarUrl}">`:esc((u.firstName||'Г')[0])}</div>
      <div style="flex:1">
        <div style="font-size:19px;font-weight:800">${nickHtml(u)}</div>
        <div style="font-size:12px;color:var(--muted)">@${esc(u.chatUsername||u.login)} • ${esc(u.schoolClass)}</div>
        <div style="margin-top:4px;font-size:11px;color:${u.isPremium?'var(--gold)':'var(--cyan)'};font-weight:700">${u.isPremium?'👑 Premium активен':'Базовый доступ'}</div>
      </div>
      <button class="pill pill-cyan" onclick="openProfileEditMenu()">Изменить ▾</button>
    </div>
    <div class="row" style="margin-top:12px;flex-wrap:wrap">
      <span class="pill">${esc(u.role)}</span>
      <span class="pill" style="color:var(--danger)" onclick="openWarningsModal()">⚠ Пред: ${S.warnings.length}</span>
      <span class="pill pill-gold">🪙 ${u.coins}</span>
      ${rem>0?`<span class="pill pill-cyan" id="streakTimerPill">⏱ ${String(Math.floor(rem/60)).padStart(2,'0')}:${String(rem%60).padStart(2,'0')}</span>`:''}
    </div>
  </div>
  <div class="row" style="margin-bottom:12px">
    <button class="btn ${S.profileTab==='bgs'?'btn-cyan':'btn-ghost'}" onclick="S.profileTab='bgs';render()">🖼 Фоны</button>
    <button class="btn ${S.profileTab==='shop'?'btn-gold':'btn-ghost'}" onclick="S.profileTab='shop';render()">⭐ Магазин</button>
  </div>
  ${S.profileTab==='bgs' ? renderBackgroundsTab() : renderShopTab()}`;
}
function renderBackgroundsTab(){
  const owned = S.bgs.filter(b=>b.isOwned);
  let h = `<div class="card between"><span>Активный фон профиля</span>${S.user.activeBgId?`<button class="chip" onclick="equipBg(0)">Снять фон</button>`:'<span style="color:var(--muted);font-size:12px">Не выбран</span>'}</div>`;
  if(!owned.length) return h + `<div class="card" style="text-align:center;color:var(--muted)">У вас пока нет купленных фонов. Откройте вкладку «Магазин».</div>`;
  return h + owned.map(b=>`<div class="card between"><div class="row"><img src="${b.imageUrl}" style="width:52px;height:52px;object-fit:cover;border-radius:12px"><b>${esc(b.title)}</b></div><button class="chip ${S.user.activeBgId===b.id?'active':''}" onclick="equipBg(${b.id})">${S.user.activeBgId===b.id?'Выбран ✓':'Надеть'}</button></div>`).join('');
}
function renderShopTab(){
  const st = S.settings;
  const s10 = Math.max(1, Math.round((st.stars10dPrice||50)*(100-(st.premiumDiscountPercent||0))/100));
  const s30 = Math.max(1, Math.round((st.stars30dPrice||100)*(100-(st.premiumDiscountPercent||0))/100));
  const rate = st.coinsPerStar || 5;
  return `
  <div class="card card-gold">
    <div style="font-weight:800;font-size:17px;margin-bottom:8px">👑 GDZgo Premium</div>
    <div class="row" style="margin-bottom:8px">
      <button class="btn btn-gold" onclick="buyStars('PREMIUM_10',${s10})">10 дн — ${s10} ⭐</button>
      <button class="btn btn-gold" onclick="buyStars('PREMIUM_30',${s30})">30 дн — ${s30} ⭐</button>
    </div>
    <div class="row">
      <button class="btn btn-ghost" onclick="buyCoins('PREMIUM_10')">10 дн за 100 🪙</button>
      <button class="btn btn-ghost" onclick="buyCoins('PREMIUM_30')">30 дн за 190 🪙</button>
    </div>
  </div>
  <div class="card">
    <div style="font-weight:800;margin-bottom:8px">🪙 Купить монеты за Telegram Stars</div>
    <div class="row">
      <input class="inp" type="number" id="buyStarsCnt" value="20" min="1" oninput="document.getElementById('coinsCalc').textContent=Math.round((this.value||1)*${rate})">
      <button class="btn btn-cyan" onclick="buyStars('COINS',document.getElementById('buyStarsCnt').value)">Купить (<span id="coinsCalc">${Math.round(20*rate)}</span> 🪙)</button>
    </div>
  </div>
  <div style="font-weight:800;margin:12px 0 8px">🎨 Магазин фонов</div>
  ${S.bgs.map(b=>`<div class="card between"><div class="row"><img src="${b.imageUrl}" style="width:58px;height:58px;object-fit:cover;border-radius:14px"><div><b>${esc(b.title)}</b><div style="font-size:11px;color:var(--muted)">${b.isLimited?`Лимит ${b.soldCount}/${b.maxQty||'∞'}`:'Фон профиля'}</div></div></div>
    ${b.isOwned?'<span class="pill pill-em">Куплен</span>':`<div style="display:flex;flex-direction:column;gap:5px">${b.priceStars?`<button class="chip active" onclick="buyStars('BACKGROUND',${b.priceStars},${b.id})">${b.priceStars} ⭐</button>`:''}${b.priceCoins?`<button class="chip" onclick="buyCoins('BACKGROUND',${b.id})">${b.priceCoins} 🪙</button>`:''}</div>`}
  </div>`).join('')}
  <button class="btn btn-ghost" style="margin-top:8px" onclick="openSupportModal()">🛟 Техподдержка (${S.tickets.length})</button>`;
}

async function buyStars(kind, starsAmount, bgId=0){
  try{
    const j = await api('/api/stars/invoice',{method:'POST',body:JSON.stringify({kind, starsAmount:Number(starsAmount), bgId})});
    if(tg && tg.openInvoice){
      tg.openInvoice(j.invoiceUrl, async (status)=>{
        if(status === 'paid'){
          toast('⭐ Оплата принята! Обновляем профиль...');
          burstParticles(document.getElementById('headCoins'), '#FBBF24');
          setTimeout(bootstrap, 1200);
        } else {
          await api('/api/stars/cancel',{method:'POST',body:JSON.stringify({payCode:j.payCode})});
          toast('Оплата отменена — счёт аннулирован');
        }
      });
    } else {
      window.open(j.invoiceUrl, '_blank');
    }
  }catch(e){ toast(e.message); }
}
async function buyCoins(kind, bgId=0){
  try{
    const j = await api('/api/shop/buy-coins',{method:'POST',body:JSON.stringify({kind,bgId})});
    S.user = j.user; burstParticles(document.getElementById('headCoins'), '#38BDF8');
    await loadShop(); render(); toast('Покупка выполнена!');
  }catch(e){ toast(e.message); }
}
async function equipBg(id){
  const j = await api('/api/profile',{method:'POST',body:JSON.stringify({activeBgId:id})});
  S.user = j.user; render(); toast(id?'Фон установлен':'Фон снят');
}

function openProfileEditMenu(){
  openModal(`
    <h3 style="margin-top:0">Изменить профиль</h3>
    <div style="display:flex;flex-direction:column;gap:8px">
      <button class="btn btn-cyan" onclick="openQuickNameAndGradient()">✏️ Имя, фамилия и градиент ника</button>
      <button class="btn btn-ghost" onclick="openAppearanceModal()">🎨 Оформление</button>
      <button class="btn btn-ghost" onclick="openAccountModal()">👤 Аккаунт и рефералы</button>
      <button class="btn btn-ghost" onclick="openPrivacyModal()">🔒 Конфиденциальность</button>
      <button class="btn btn-danger" onclick="closeModal();logout()">Выйти из аккаунта</button>
    </div>
  `);
}
function openQuickNameAndGradient(){
  const u = S.user;
  const grads = [['','','Обычный'],['#38BDF8','#818CF8','Небо'],['#FBBF24','#F97316','Золото'],['#EC4899','#A855F7','Неон'],['#10B981','#38BDF8','Изумруд']];
  openModal(`
    <h3 style="margin-top:0">Имя и градиент ника</h3>
    <input class="inp" id="qnFirst" value="${esc(u.firstName)}" placeholder="Имя" style="margin-bottom:8px">
    <input class="inp" id="qnLast" value="${esc(u.lastName)}" placeholder="Фамилия" style="margin-bottom:10px">
    <div style="font-size:12px;color:var(--muted);margin-bottom:6px">Градиент ника:</div>
    <div class="chips" style="margin-bottom:14px">${grads.map(([c1,c2,lb])=>`<span class="chip ${u.nickColor1===c1&&u.nickColor2===c2?'active':''}" onclick="S._c1='${c1}';S._c2='${c2}';this.parentNode.querySelectorAll('.chip').forEach(x=>x.classList.remove('active'));this.classList.add('active')">${lb}</span>`).join('')}</div>
    <button class="btn btn-cyan" onclick="saveQuickName()">Сохранить</button>
  `);
  S._c1 = u.nickColor1||''; S._c2 = u.nickColor2||'';
}
async function saveQuickName(){
  const j = await api('/api/profile',{method:'POST',body:JSON.stringify({firstName:document.getElementById('qnFirst').value,lastName:document.getElementById('qnLast').value,nickColor1:S._c1,nickColor2:S._c2})});
  S.user=j.user; closeModal(); render(); toast('Сохранено');
}
function openAppearanceModal(){
  const localOff = localStorage.getItem('gdz_ma_glass')==='0';
  const forcedOff = !!S.settings.forceDisableLiquidGlassMiniApp;
  openModal(`
    <h3 style="margin-top:0">🎨 Оформление</h3>
    <div class="card between">
      <div><b>Жидкое стекло</b><div style="font-size:11px;color:var(--muted)">${forcedOff?'Отключено администратором для Mini App':'Облегчённое размытие шапки и вкладок'}</div></div>
      <input type="checkbox" ${!forcedOff&&!localOff?'checked':''} ${forcedOff?'disabled':''} onchange="localStorage.setItem('gdz_ma_glass',this.checked?'1':'0');applyGlassAndSeasonal()">
    </div>
    ${(S.user.role==='ADMIN'||S.user.role==='MODERATOR')?`<div class="card between"><div><b>Скрыть префикс роли</b></div><input type="checkbox" ${S.user.hideRolePrefix?'checked':''} onchange="toggleHidePrefix(this.checked)"></div>`:''}
  `);
}
async function toggleHidePrefix(v){ const j = await api('/api/profile',{method:'POST',body:JSON.stringify({hideRolePrefix:v})}); S.user=j.user; render(); }
function openAccountModal(){
  const u = S.user;
  openModal(`
    <h3 style="margin-top:0">👤 Аккаунт</h3>
    <div class="card"><b>Логин:</b> ${esc(u.login)}<br><b>Защитный код:</b> ${esc(u.securityCode)}<br><b>Реферальный код:</b> ${esc(u.referralCode)} (заработано ${u.referralEarnedCoins} 🪙)</div>
    <input class="inp" id="acBio" value="${esc(u.bio)}" placeholder="О себе" style="margin-bottom:10px">
    <button class="btn btn-cyan" onclick="saveAccount()">Сохранить</button>
  `);
}
async function saveAccount(){ const j = await api('/api/profile',{method:'POST',body:JSON.stringify({bio:document.getElementById('acBio').value})}); S.user=j.user; closeModal(); render(); toast('Обновлено'); }
function openPrivacyModal(){
  const u = S.user;
  openModal(`
    <h3 style="margin-top:0">🔒 Конфиденциальность</h3>
    <label style="font-size:12px;color:var(--muted)">Кто может писать в чаты:</label>
    <select class="inp" id="prMsg" style="margin:6px 0 12px"><option value="EVERYONE" ${u.privacyMessages==='EVERYONE'?'selected':''}>Все</option><option value="NOBODY" ${u.privacyMessages==='NOBODY'?'selected':''}>Никто</option></select>
    <label style="font-size:12px;color:var(--muted)">Кто видит статус «В сети»:</label>
    <select class="inp" id="prOn" style="margin:6px 0 12px"><option value="EVERYONE" ${u.privacyOnline==='EVERYONE'?'selected':''}>Все</option><option value="NOBODY" ${u.privacyOnline==='NOBODY'?'selected':''}>Никто</option></select>
    <button class="btn btn-cyan" onclick="savePrivacy()">Сохранить</button>
  `);
}
async function savePrivacy(){ const j = await api('/api/profile',{method:'POST',body:JSON.stringify({privacyMessages:document.getElementById('prMsg').value,privacyOnline:document.getElementById('prOn').value})}); S.user=j.user; closeModal(); toast('Сохранено'); }
function openWarningsModal(){ openModal(`<h3 style="margin-top:0">Предупреждения</h3>${S.warnings.length?S.warnings.map(w=>`<div class="card"><b>${esc(w.reason_txt)}</b><div style="font-size:11px;color:var(--muted)">От: ${esc(w.issuer_label)}</div></div>`).join(''):'<div style="color:var(--muted)">Нарушений нет</div>'}`); }
function openSupportModal(){
  openModal(`<h3 style="margin-top:0">🛟 Техподдержка</h3>
    <select class="inp" id="supReason" style="margin-bottom:8px"><option>Вопрос по Premium или монетам</option><option>Ошибка в приложении</option><option>Жалоба</option><option>Другое</option></select>
    <textarea class="inp" id="supMsg" rows="3" placeholder="Опишите проблему..." style="margin-bottom:10px"></textarea>
    <button class="btn btn-cyan" onclick="sendSupport()">Отправить обращение</button>
    <div style="margin-top:12px">${S.tickets.map(t=>`<div class="card"><b>${esc(t.reason)}</b> (${esc(t.status)})<div>${esc(t.message)}</div>${t.reply?`<div style="color:var(--cyan);margin-top:4px">Ответ: ${esc(t.reply)}</div>`:''}</div>`).join('')}</div>`);
}
async function sendSupport(){ try{ await api('/api/support',{method:'POST',body:JSON.stringify({reason:document.getElementById('supReason').value,message:document.getElementById('supMsg').value})}); closeModal(); loadShop(); toast('Обращение отправлено'); }catch(e){toast(e.message);} }

// --- In-App Admin Hub ---
async function loadMiniAdmin(){ const j = await api('/api/mini-admin/overview'); S.adminData = j; render(); }
function renderAdmin(main){
  if(!S.adminData){ loadMiniAdmin(); main.innerHTML='<div class="card">Загрузка админки...</div>'; return; }
  const st = S.adminData.settings || S.settings;
  let h = `<div class="between" style="margin-bottom:10px"><h2 style="margin:0">🛡 Админка</h2><button class="chip" onclick="loadMiniAdmin()">↻</button></div>`;
  if(S.user.role==='ADMIN'){
    h += `<div class="card">
      <div style="font-weight:800;margin-bottom:8px">🌊 Управление жидким стеклом и режимами</div>
      <div class="between" style="margin-bottom:8px"><span>Выключить стекло в Android App</span><input type="checkbox" ${st.forceDisableLiquidGlassApp?'checked':''} onchange="setMiniAdminFlag({forceDisableLiquidGlassApp:this.checked})"></div>
      <div class="between" style="margin-bottom:8px"><span>Выключить стекло в Mini App (Render)</span><input type="checkbox" ${st.forceDisableLiquidGlassMiniApp?'checked':''} onchange="setMiniAdminFlag({forceDisableLiquidGlassMiniApp:this.checked})"></div>
      <div class="between" style="margin-bottom:8px"><span>Технические работы</span><input type="checkbox" ${st.maintenanceEnabled?'checked':''} onchange="setMiniAdminFlag({maintenanceEnabled:this.checked})"></div>
      <div class="between" style="margin-bottom:8px"><span>Отключить нейросеть</span><input type="checkbox" ${st.aiGlobalDisabled?'checked':''} onchange="setMiniAdminFlag({aiGlobalDisabled:this.checked})"></div>
      <div class="between"><span>Новогодний снег</span><input type="checkbox" ${st.snowEnabled?'checked':''} onchange="setMiniAdminFlag({snowEnabled:this.checked})"></div>
    </div>`;
  }
  h += `<div style="font-weight:800;margin:10px 0 6px">👥 Ученики (${(S.adminData.users||[]).length})</div>` +
    (S.adminData.users||[]).slice(0,30).map(u=>`<div class="card between"><div>${nickHtml(u)} <span style="font-size:11px;color:var(--muted)">(${esc(u.role)}, 🪙${u.coins})</span></div><div class="row"><button class="chip" onclick="adminAct(${u.id},'grant_premium')">+👑</button><button class="chip" onclick="adminAct(${u.id},'add_coins',50)">+50🪙</button><button class="chip" onclick="adminAct(${u.id},'warn')">⚠</button></div></div>`).join('');
  h += `<div style="font-weight:800;margin:10px 0 6px">🛟 Тикеты (${(S.adminData.tickets||[]).length})</div>` +
    (S.adminData.tickets||[]).slice(0,20).map(t=>`<div class="card"><b>${esc(t.authorName)}</b> • ${esc(t.status)}<div>${esc(t.message)}</div><button class="chip active" style="margin-top:6px" onclick="replyTicket(${t.id})">Ответить</button></div>`).join('');
  main.innerHTML = h;
}
async function setMiniAdminFlag(patch){
  const j = await api('/api/mini-admin/settings',{method:'POST',body:JSON.stringify(patch)});
  S.settings = j.settings; S.adminData.settings = j.settings; applyGlassAndSeasonal(); toast('Настройка обновлена');
}
async function adminAct(targetUid, action, amount=0){
  await api('/api/mini-admin/user-action',{method:'POST',body:JSON.stringify({targetUid,action,amount})});
  toast('Готово'); loadMiniAdmin();
}
async function replyTicket(ticketId){
  const reply = prompt('Ответ пользователю:'); if(!reply) return;
  await api('/api/mini-admin/user-action',{method:'POST',body:JSON.stringify({ticketId,action:'reply_ticket',reply,status:'APPROVED'})});
  toast('Ответ отправлен'); loadMiniAdmin();
}

bootstrap();
</script>
</body>
</html>"""

ADMIN_PORTAL_HTML = r"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>GDZgo Admin Portal</title>
<style>
body{margin:0;background:#05070E;color:#F8FAFC;font-family:-apple-system,BlinkMacSystemFont,Segoe UI,Roboto,sans-serif;padding:20px}
.wrap{max-width:1100px;margin:0 auto}
.card{background:#0E1526;border:1px solid rgba(255,255,255,.1);border-radius:18px;padding:16px;margin-bottom:14px}
.grid{display:grid;grid-template-columns:repeat(auto-fit,minmax(190px,1fr));gap:12px}
.inp,textarea{width:100%;box-sizing:border-box;background:#060A14;color:#fff;border:1px solid rgba(255,255,255,.14);border-radius:12px;padding:10px 12px;margin-bottom:10px}
.btn{border:0;border-radius:12px;padding:10px 16px;font-weight:700;cursor:pointer;background:#38BDF8;color:#04101D}
.btn2{background:rgba(255,255,255,.08);color:#fff;border:1px solid rgba(255,255,255,.14)}
.row{display:flex;gap:10px;align-items:center;justify-content:space-between}
table{width:100%;border-collapse:collapse;font-size:13px}
td,th{padding:8px;border-bottom:1px solid rgba(255,255,255,.08);text-align:left}
</style>
</head>
<body>
<div class="wrap" id="root">Загрузка...</div>
<script>
async function req(u,o={}){
  const r=await fetch(u,{headers:{'Content-Type':'application/json'},...o});
  const t=await r.text(); let j={}; try{j=JSON.parse(t)}catch(e){throw new Error(t||r.status)}
  if(!r.ok||j.ok===false) throw new Error(j.error||r.status);
  return j;
}
async function load(){
  try{
    const d=await req('/api/admin/overview');
    if(d.pendingApproval){
      document.getElementById('root').innerHTML=`<div class="card"><h2>Ожидание прав</h2><p>Вы вошли как <b>${d.me.username}</b>. Вы не админ и не модератор — попросите супер-админа выдать доступ.</p></div>`;
      return;
    }
    const st=d.stats||{}, cfg=d.settings||{};
    document.getElementById('root').innerHTML=`
      <h2>🛡 GDZgo Bot & Mini App Admin (${d.me.username} • ${d.me.role})</h2>
      <div class="grid">
        <div class="card"><div>За день</div><h3>${st.rev_day||0} ⭐</h3></div>
        <div class="card"><div>За неделю</div><h3>${st.rev_week||0} ⭐</h3></div>
        <div class="card"><div>За месяц</div><h3>${st.rev_month||0} ⭐</h3></div>
        <div class="card"><div>Всего / Сделок</div><h3>${st.rev_all||0} ⭐ (${st.deals_paid||0})</h3></div>
      </div>
      ${d.me.role==='SUPER_ADMIN'?`<div class="card">
        <h3>🌊 Жидкое стекло (принудительное отключение)</h3>
        <label class="row"><span>Выключить в обычном Android-приложении</span><input type="checkbox" ${cfg.forceDisableLiquidGlassApp?'checked':''} onchange="setGlass({forceDisableLiquidGlassApp:this.checked})"></label>
        <label class="row" style="margin-top:8px"><span>Выключить в Render Telegram Mini App</span><input type="checkbox" ${cfg.forceDisableLiquidGlassMiniApp?'checked':''} onchange="setGlass({forceDisableLiquidGlassMiniApp:this.checked})"></label>
      </div>`:''}
      <div class="card">
        <h3>📢 Рассылка всем в боте</h3>
        <textarea id="bcTxt" placeholder="Текст рассылки..."></textarea>
        <input class="inp" id="bcPhoto" placeholder="URL фото (необязательно)">
        <button class="btn" onclick="sendBc()">Отправить рассылку</button>
      </div>
      <div class="card">
        <h3>👥 Пользователи бота (${(d.botUsers||[]).length})</h3>
        <table><tr><th>Telegram</th><th>GDZgo</th><th>Потрачено</th><th>Действия</th></tr>
        ${(d.botUsers||[]).map(u=>`<tr><td>${u.tg_first_name||''} @${u.tg_username||''} (${u.tg_user_id})</td><td>${u.gdz_login||'—'}</td><td>${u.spent_stars||0} ⭐</td><td><button class="btn btn2" onclick="inspectUser(${u.tg_user_id})">Чат и покупки</button></td></tr>`).join('')}
        </table>
      </div>
      <div id="userBox"></div>
      ${d.me.role==='SUPER_ADMIN'?`<div class="card"><h3>🔑 Модераторы сайта</h3>${(d.admins||[]).map(a=>`<div class="row" style="margin-bottom:6px"><span>${a.username} (${a.role})</span>${a.role!=='SUPER_ADMIN'?`<button class="btn btn2" onclick="setMod(${a.admin_uid},'MODERATOR')">Сделать модератором</button>`:''}</div>`).join('')}</div>`:''}
    `;
  }catch(e){
    document.getElementById('root').innerHTML=`<div class="card" style="max-width:420px;margin:40px auto">
      <h2>Вход в админку / Регистрация</h2>
      <input class="inp" id="u" placeholder="Логин">
      <input class="inp" id="p" type="password" placeholder="Пароль">
      <div class="row"><button class="btn" onclick="auth('/api/admin/login')">Войти</button><button class="btn btn2" onclick="auth('/api/admin/register')">Регистрация</button></div>
    </div>`;
  }
}
async function auth(url){ try{ await req(url,{method:'POST',body:JSON.stringify({username:u.value,password:p.value})}); load(); }catch(e){alert(e.message);} }
async function setGlass(patch){ await req('/api/admin/glass',{method:'POST',body:JSON.stringify(patch)}); load(); }
async function sendBc(){ const r=await req('/api/admin/broadcast',{method:'POST',body:JSON.stringify({text:bcTxt.value,photoUrl:bcPhoto.value})}); alert('Отправлено: '+r.sent+', ошибок: '+r.failed); }
async function inspectUser(tgUid){
  const d=await req('/api/admin/users/'+tgUid);
  document.getElementById('userBox').innerHTML=`<div class="card"><h3>Пользователь ${tgUid}</h3>
    <div class="row"><input class="inp" id="dmTxt" placeholder="Личное сообщение в бот..."><button class="btn" onclick="sendDm(${tgUid})">Отправить</button></div>
    <h4>Покупки Stars:</h4>${(d.orders||[]).map(o=>`<div>${o.created_fmt} • ${o.item_kind} • ${o.stars_amount}⭐ • ${o.status_tag}</div>`).join('')||'Нет покупок'}
    <h4>Переписка в боте:</h4>${(d.messages||[]).map(m=>`<div><b>[${m.direction}]</b> ${m.text_body}</div>`).join('')||'Сообщений нет'}
  </div>`;
}
async function sendDm(tgUid){ await req('/api/admin/dm',{method:'POST',body:JSON.stringify({tgUserId:tgUid,text:dmTxt.value})}); inspectUser(tgUid); }
async function setMod(uid,role){ await req('/api/admin/set-mod',{method:'POST',body:JSON.stringify({adminUid:uid,role,permissions:['view_dashboard','view_users','view_chats','send_dm','broadcast']})}); load(); }
load();
</script>
</body>
</html>"""


async def handle_miniapp_index(request: web.Request) -> web.Response:
    return web.Response(text=MINI_APP_HTML, content_type="text/html", charset="utf-8")


async def handle_admin_portal(request: web.Request) -> web.Response:
    return web.Response(text=ADMIN_PORTAL_HTML, content_type="text/html", charset="utf-8")


async def handle_health(request: web.Request) -> web.Response:
    return web.json_response({"ok": True, "status": "healthy"})


async def handle_tg_webhook(request: web.Request) -> web.Response:
    if request.match_info.get("secret") != WEBHOOK_SECRET:
        return web.Response(status=403)
    upd = await request.json()
    asyncio.create_task(handle_telegram_update(upd))
    return web.json_response({"ok": True})


@web.middleware
async def json_error_middleware(request: web.Request, handler):
    try:
        return await handler(request)
    except web.HTTPException as ex:
        if request.path.startswith("/api/"):
            return web.json_response({"ok": False, "error": ex.reason}, status=ex.status)
        raise
    except Exception as ex:
        log.exception("Unhandled error on %s: %s", request.path, ex)
        if request.path.startswith("/api/"):
            return web.json_response({"ok": False, "error": str(ex)}, status=500)
        return web.Response(text=f"Internal Error: {html_lib.escape(str(ex))}", status=500)


async def on_startup(app: web.Application) -> None:
    global HTTP_SESSION, BOT_POLL_TASK
    HTTP_SESSION = aiohttp.ClientSession()
    try:
        init_pool()
        await asyncio.to_thread(init_bot_tables)
    except Exception as e:
        log.error("Startup DB init warning: %s", e)

    if BOT_TOKEN:
        if USE_WEBHOOK and PUBLIC_URL:
            wh_url = f"{PUBLIC_URL}/tg/webhook/{WEBHOOK_SECRET}"
            await tg_api("setWebhook", {"url": wh_url})
            log.info("Telegram Webhook set to %s", wh_url)
        elif ENABLE_BOT_POLLING:
            BOT_POLL_TASK = asyncio.create_task(bot_polling_loop())
        else:
            me = await tg_api("getMe", {})
            if me.get("ok"):
                global BOT_ME_USERNAME
                BOT_ME_USERNAME = (me.get("result") or {}).get("username") or BOT_ME_USERNAME
            log.info("Bot polling disabled (ENABLE_BOT_POLLING=false); running Mini App + /admin + invoice API.")


async def on_cleanup(app: web.Application) -> None:
    if BOT_POLL_TASK and not BOT_POLL_TASK.done():
        BOT_POLL_TASK.cancel()
    if HTTP_SESSION and not HTTP_SESSION.closed:
        await HTTP_SESSION.close()
    if DB_POOL is not None:
        DB_POOL.close()


def create_app() -> web.Application:
    app = web.Application(client_max_size=12 * 1024 * 1024, middlewares=[json_error_middleware])
    app.on_startup.append(on_startup)
    app.on_cleanup.append(on_cleanup)

    app.router.add_get("/", handle_miniapp_index)
    app.router.add_get("/admin", handle_admin_portal)
    app.router.add_get("/health", handle_health)
    app.router.add_post("/tg/webhook/{secret}", handle_tg_webhook)

    # Mini App API
    app.router.add_get("/api/bootstrap", api_bootstrap)
    app.router.add_post("/api/auth/login", api_auth_login)
    app.router.add_post("/api/auth/register", api_auth_register)
    app.router.add_post("/api/heartbeat", api_heartbeat)
    app.router.add_post("/api/coins/claim-daily", api_claim_daily_coins)
    app.router.add_get("/api/materials", api_materials_list)
    app.router.add_post("/api/materials", api_material_publish)
    app.router.add_get("/api/materials/{id}/blob/{part}", api_material_blob)
    app.router.add_get("/api/avatar/{uid}", api_avatar_blob)
    app.router.add_get("/api/shop/bg/{id}", api_shop_bg_blob)
    app.router.add_get("/api/ai/chats", api_ai_chats)
    app.router.add_post("/api/ai/ask", api_ai_ask)
    app.router.add_get("/api/chats", api_chats_list)
    app.router.add_get("/api/chats/search-users", api_chats_search_users)
    app.router.add_post("/api/chats/direct", api_chats_open_direct)
    app.router.add_post("/api/chats/group", api_chats_create_group)
    app.router.add_get("/api/chats/{room_id}/messages", api_chat_messages)
    app.router.add_post("/api/chats/{room_id}/messages", api_chat_send)
    app.router.add_get("/api/chats/media/{msg_id}", api_chat_media_blob)
    app.router.add_post("/api/chats/messages/{msg_id}/react", api_chat_react)
    app.router.add_post("/api/chats/messages/{msg_id}/unlock", api_chat_unlock)
    app.router.add_post("/api/profile", api_profile_update)
    app.router.add_get("/api/shop", api_shop_list)
    app.router.add_post("/api/shop/buy-coins", api_shop_buy_coins)
    app.router.add_post("/api/stars/invoice", api_stars_create_invoice)
    app.router.add_post("/api/stars/cancel", api_stars_cancel)
    app.router.add_post("/api/support", api_support_create)
    app.router.add_get("/api/mini-admin/overview", api_mini_admin_overview)
    app.router.add_post("/api/mini-admin/user-action", api_mini_admin_user_action)
    app.router.add_post("/api/mini-admin/settings", api_mini_admin_settings)

    # Web Admin API
    app.router.add_post("/api/admin/register", api_admin_auth_register)
    app.router.add_post("/api/admin/login", api_admin_auth_login)
    app.router.add_get("/api/admin/overview", api_admin_overview)
    app.router.add_get("/api/admin/users/{tg_uid}", api_admin_user_details)
    app.router.add_post("/api/admin/dm", api_admin_send_dm)
    app.router.add_post("/api/admin/broadcast", api_admin_broadcast)
    app.router.add_post("/api/admin/glass", api_admin_set_glass)
    app.router.add_post("/api/admin/set-mod", api_admin_set_mod)
    return app


if __name__ == "__main__":
    web.run_app(create_app(), host="0.0.0.0", port=PORT)
