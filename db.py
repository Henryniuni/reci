#!/usr/bin/env python3
"""Alify Database Module — SQLite 存储"""

import sqlite3
from datetime import datetime
from pathlib import Path
import threading

DB_PATH = Path(__file__).parent / 'alify.db'
_lock = threading.Lock()

def _migrate(conn):
    """兼容旧数据库：添加新字段"""
    new_cols = [
        ('nickname',        'TEXT'),
        ('create_time',     'INTEGER'),
        ('liked_count',     'INTEGER'),
        ('comment_count',   'INTEGER'),
        ('share_count',     'INTEGER'),
        ('collected_count', 'INTEGER'),
        ('aweme_url',       'TEXT'),
    ]
    existing = {row[1] for row in conn.execute('PRAGMA table_info(videos)')}
    for col, typ in new_cols:
        if col not in existing:
            try:
                conn.execute(f'ALTER TABLE videos ADD COLUMN {col} {typ}')
            except Exception:
                pass

def get_conn():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute('PRAGMA journal_mode=WAL')
    conn.execute('PRAGMA foreign_keys=ON')
    return conn

def init_db():
    with _lock, get_conn() as conn:
        conn.executescript('''
            PRAGMA foreign_keys=ON;''')
        _migrate(conn)
        conn.executescript('''
            CREATE TABLE IF NOT EXISTS runs (
                id                  INTEGER PRIMARY KEY AUTOINCREMENT,
                keyword             TEXT NOT NULL,
                run_at              TEXT NOT NULL,
                pages               INTEGER NOT NULL DEFAULT 1,
                videos_crawled      INTEGER DEFAULT 0,
                videos_transcribed  INTEGER DEFAULT 0,
                kimi_analysis       TEXT,
                status              TEXT DEFAULT 'running'
            );

            CREATE TABLE IF NOT EXISTS videos (
                aweme_id        TEXT PRIMARY KEY,
                title           TEXT,
                music_url       TEXT,
                nickname        TEXT,
                create_time     INTEGER,
                liked_count     INTEGER,
                comment_count   INTEGER,
                share_count     INTEGER,
                collected_count INTEGER,
                aweme_url       TEXT,
                transcript      TEXT,
                transcribed_at  TEXT
            );


            CREATE TABLE IF NOT EXISTS run_videos (
                run_id    INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
                aweme_id  TEXT    NOT NULL REFERENCES videos(aweme_id),
                PRIMARY KEY (run_id, aweme_id)
            );

            CREATE TABLE IF NOT EXISTS word_stats (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id  INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
                word    TEXT NOT NULL,
                count   INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS phrase_stats (
                id      INTEGER PRIMARY KEY AUTOINCREMENT,
                run_id  INTEGER NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
                phrase  TEXT NOT NULL,
                count   INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS idx_runs_keyword ON runs(keyword);
            CREATE INDEX IF NOT EXISTS idx_runs_run_at  ON runs(run_at);
            CREATE INDEX IF NOT EXISTS idx_word_run     ON word_stats(run_id);
            CREATE INDEX IF NOT EXISTS idx_phrase_run   ON phrase_stats(run_id);
        ''')

# ── Videos ────────────────────────────────────────────────────────
def get_cached_transcript(aweme_id: str) -> str | None:
    with get_conn() as conn:
        row = conn.execute(
            'SELECT transcript FROM videos WHERE aweme_id=? AND transcript IS NOT NULL',
            (aweme_id,)
        ).fetchone()
        return row['transcript'] if row else None

def upsert_video(aweme_id: str, title: str, music_url: str,
                 nickname: str = None, create_time: int = None,
                 liked_count: int = None, comment_count: int = None,
                 share_count: int = None, collected_count: int = None,
                 aweme_url: str = None):
    with _lock, get_conn() as conn:
        conn.execute('''
            INSERT INTO videos
                (aweme_id, title, music_url, nickname, create_time,
                 liked_count, comment_count, share_count, collected_count, aweme_url)
            VALUES (?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(aweme_id) DO UPDATE SET
                nickname=excluded.nickname,
                liked_count=excluded.liked_count,
                comment_count=excluded.comment_count,
                share_count=excluded.share_count,
                collected_count=excluded.collected_count
        ''', (aweme_id, title, music_url, nickname, create_time,
              liked_count, comment_count, share_count, collected_count, aweme_url))

def save_transcript(aweme_id: str, transcript: str):
    with _lock, get_conn() as conn:
        conn.execute(
            'UPDATE videos SET transcript=?, transcribed_at=? WHERE aweme_id=?',
            (transcript, datetime.now().isoformat(), aweme_id)
        )

# ── Runs ──────────────────────────────────────────────────────────
def create_run(keyword: str, pages: int) -> int:
    with _lock, get_conn() as conn:
        cur = conn.execute(
            'INSERT INTO runs (keyword, run_at, pages) VALUES (?,?,?)',
            (keyword, datetime.now().isoformat(), pages)
        )
        return cur.lastrowid

def update_run(run_id: int, **kwargs):
    if not kwargs:
        return
    cols = ', '.join(f'{k}=?' for k in kwargs)
    with _lock, get_conn() as conn:
        conn.execute(f'UPDATE runs SET {cols} WHERE id=?', (*kwargs.values(), run_id))

def link_run_video(run_id: int, aweme_id: str):
    with _lock, get_conn() as conn:
        conn.execute(
            'INSERT OR IGNORE INTO run_videos (run_id, aweme_id) VALUES (?,?)',
            (run_id, aweme_id)
        )

def save_word_stats(run_id: int, words: list):
    with _lock, get_conn() as conn:
        conn.execute('DELETE FROM word_stats WHERE run_id=?', (run_id,))
        conn.executemany(
            'INSERT INTO word_stats (run_id, word, count) VALUES (?,?,?)',
            [(run_id, w['word'], w['count']) for w in words]
        )

def save_phrase_stats(run_id: int, phrases: list):
    with _lock, get_conn() as conn:
        conn.execute('DELETE FROM phrase_stats WHERE run_id=?', (run_id,))
        conn.executemany(
            'INSERT INTO phrase_stats (run_id, phrase, count) VALUES (?,?,?)',
            [(run_id, p['phrase'], p['count']) for p in phrases]
        )

# ── Query ─────────────────────────────────────────────────────────
def get_history(limit: int = 60):
    with get_conn() as conn:
        rows = conn.execute('''
            SELECT id, keyword, run_at, pages, videos_crawled, videos_transcribed, status
            FROM runs ORDER BY run_at DESC LIMIT ?
        ''', (limit,)).fetchall()
        return [dict(r) for r in rows]

def get_keywords():
    with get_conn() as conn:
        rows = conn.execute('''
            SELECT keyword, COUNT(*) as run_count, MAX(run_at) as last_run
            FROM runs WHERE status='done'
            GROUP BY keyword ORDER BY last_run DESC
        ''').fetchall()
        return [dict(r) for r in rows]

def get_run_detail(run_id: int) -> dict | None:
    with get_conn() as conn:
        run = conn.execute('SELECT * FROM runs WHERE id=?', (run_id,)).fetchone()
        if not run:
            return None
        words = conn.execute(
            'SELECT word, count FROM word_stats WHERE run_id=? ORDER BY count DESC',
            (run_id,)
        ).fetchall()
        phrases = conn.execute(
            'SELECT phrase, count FROM phrase_stats WHERE run_id=? ORDER BY count DESC',
            (run_id,)
        ).fetchall()
        videos = conn.execute('''
            SELECT v.aweme_id, v.title, v.nickname, v.create_time,
                   v.liked_count, v.comment_count, v.share_count,
                   v.collected_count, v.aweme_url, v.transcript
            FROM run_videos rv JOIN videos v ON rv.aweme_id=v.aweme_id
            WHERE rv.run_id=?
            ORDER BY v.liked_count DESC
        ''', (run_id,)).fetchall()
        return {
            **dict(run),
            'hot_words':   [dict(r) for r in words],
            'hot_phrases': [dict(r) for r in phrases],
            'transcripts': [dict(r) for r in videos],
        }

def get_runs_for_keyword(keyword: str) -> list:
    with get_conn() as conn:
        rows = conn.execute(
            'SELECT id, run_at, videos_transcribed FROM runs WHERE keyword=? AND status="done" ORDER BY run_at DESC',
            (keyword,)
        ).fetchall()
        return [dict(r) for r in rows]

def compare_runs(run_id_a: int, run_id_b: int) -> dict:
    with get_conn() as conn:
        def words_of(rid):
            rows = conn.execute(
                'SELECT word, count FROM word_stats WHERE run_id=? ORDER BY count DESC LIMIT 50',
                (rid,)
            ).fetchall()
            return {r['word']: r['count'] for r in rows}

        wa, wb = words_of(run_id_a), words_of(run_id_b)
        all_words = sorted(set(wa) | set(wb), key=lambda w: -(wa.get(w, 0) + wb.get(w, 0)))
        comparison = [
            {'word': w, 'count_a': wa.get(w, 0), 'count_b': wb.get(w, 0)}
            for w in all_words[:40]
        ]

        run_a = dict(conn.execute('SELECT * FROM runs WHERE id=?', (run_id_a,)).fetchone())
        run_b = dict(conn.execute('SELECT * FROM runs WHERE id=?', (run_id_b,)).fetchone())

        # Phrase comparison
        def phrases_of(rid):
            rows = conn.execute(
                'SELECT phrase, count FROM phrase_stats WHERE run_id=? ORDER BY count DESC LIMIT 20',
                (rid,)
            ).fetchall()
            return [dict(r) for r in rows]

        return {
            'run_a': run_a, 'run_b': run_b,
            'words': comparison,
            'phrases_a': phrases_of(run_id_a),
            'phrases_b': phrases_of(run_id_b),
        }
