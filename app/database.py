import os
import time
import json
import zlib
import base64
from datetime import datetime
from sqlalchemy import (
    create_engine, Column, Integer, BigInteger, Float, String,
    UniqueConstraint, DateTime, Text, LargeBinary, text
)
from sqlalchemy.orm import declarative_base, sessionmaker
from sqlalchemy.exc import OperationalError
from dotenv import load_dotenv

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///./ma_analytics.db")

connect_args = {"check_same_thread": False} if "sqlite" in DATABASE_URL else {}
engine = create_engine(DATABASE_URL, connect_args=connect_args)

SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()

class Event(Base):
    __tablename__ = "events"
    id = Column(Integer, primary_key=True, index=True)
    time = Column(String(50))
    entity_type = Column(String(50))
    entity_id = Column(String(50), index=True)
    lead_id = Column(String(50), index=True, nullable=True)
    title = Column(String(500), default="")
    source_id = Column(String(100), default="")
    entry_channel = Column(String(120), default="")
    lead_tier = Column(String(60), default="")
    status = Column(String(255))
    status_class = Column(String(50))
    client_id = Column(String(255))
    metrika_status = Column(String(255))
    metrika_class = Column(String(50))
    utm_source = Column(String(255), default="")
    utm_medium = Column(String(255), default="")
    utm_campaign = Column(String(255), default="")
    utm_content = Column(String(1000), default="")
    utm_term = Column(String(255), default="")
    yclid = Column(String(255), default="")
    attr_method = Column(String(60), default="")
    amount = Column(BigInteger, default=0)
    __table_args__ = (UniqueConstraint("entity_type", "entity_id", "status", name="uq_event_entity_status"),)

class DirectCampaign(Base):
    __tablename__ = "direct_campaigns"
    id = Column(Integer, primary_key=True, index=True)
    campaign_id = Column(String(50), unique=True, index=True)
    name = Column(String(255))
    campaign_type = Column(String(100), default="")
    daily_budget = Column(Integer, default=0)
    start_date = Column(String(20), default="")
    state = Column(String(50), default="")
    status = Column(String(50), default="")
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

class DirectStat(Base):
    __tablename__ = "direct_stats"
    id = Column(Integer, primary_key=True, index=True)
    date = Column(String(20), index=True)
    campaign_id = Column(String(50), index=True)
    campaign_name = Column(String(255))
    impressions = Column(Integer, default=0)
    clicks = Column(Integer, default=0)
    cost = Column(Integer, default=0)
    conversions = Column(Integer, default=0)
    bounce_rate = Column(Float, default=0.0)

class WebhookQueue(Base):
    __tablename__ = "webhook_queue"
    id = Column(Integer, primary_key=True, index=True)
    event_type = Column(String(100), index=True)
    entity_id = Column(String(50), index=True)
    payload = Column(Text)
    status = Column(String(20), default="pending", index=True)
    attempts = Column(Integer, default=0)
    last_error = Column(Text, nullable=True)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)

class SiteTouch(Base):
    __tablename__ = "site_touches"
    id = Column(Integer, primary_key=True, index=True)
    touch_type = Column(String(40), index=True)
    channel = Column(String(40), default="")
    client_id = Column(String(100), default="", index=True)
    yclid = Column(String(150), default="")
    utm_source = Column(String(255), default="")
    utm_medium = Column(String(255), default="")
    utm_campaign = Column(String(255), default="")
    utm_content = Column(String(1000), default="")
    utm_term = Column(String(255), default="")
    page_url = Column(String(1000), default="")
    referrer = Column(String(500), default="")
    wp_touch_id = Column(Integer, nullable=True, index=True)
    matched_lead_id = Column(String(50), nullable=True, index=True)
    created_at = Column(DateTime, default=datetime.utcnow, index=True)

class CompressedSnapshot(Base):
    """Сжатое zlib хранилище (level=9) для отчётов, запросов, площадок и обученных весов ML без потери и удаления данных."""
    __tablename__ = "compressed_snapshots"
    id = Column(Integer, primary_key=True, index=True)
    kind = Column(String(40), index=True)
    entity_id = Column(String(64), index=True)
    date_key = Column(String(32), index=True)
    raw_bytes = Column(Integer, default=0)
    compressed_bytes = Column(Integer, default=0)
    data_zlib = Column(LargeBinary(length=16777215))
    updated_at = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    __table_args__ = (UniqueConstraint("kind", "entity_id", "date_key", name="uq_snap_kind_ent_date"),)

class AiFeedback(Base):
    """Обратная связь пользователя по советам локального ИИ для самообучения."""
    __tablename__ = "ai_feedback"
    id = Column(Integer, primary_key=True, index=True)
    campaign_id = Column(String(50), index=True)
    rec_tag = Column(String(60), default="")
    rec_key = Column(String(120), index=True)
    vote = Column(Integer, default=1)  # +1 полезно / применено, -1 отклонено
    created_at = Column(DateTime, default=datetime.utcnow)


import threading as _threading
import time as _time
_SNAPSHOT_WRITE_LOCK = _threading.Lock()


def save_compressed_snapshot(db, kind: str, entity_id: str, date_key: str, payload) -> dict:
    raw_bytes_data = payload if isinstance(payload, (bytes, bytearray)) else json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    comp = zlib.compress(raw_bytes_data, level=9)
    with _SNAPSHOT_WRITE_LOCK:
        for attempt in range(3):
            try:
                row = db.query(CompressedSnapshot).filter(
                    CompressedSnapshot.kind == str(kind),
                    CompressedSnapshot.entity_id == str(entity_id),
                    CompressedSnapshot.date_key == str(date_key),
                ).first()
                if row:
                    row.raw_bytes = len(raw_bytes_data)
                    row.compressed_bytes = len(comp)
                    row.data_zlib = comp
                    row.updated_at = datetime.utcnow()
                else:
                    row = CompressedSnapshot(
                        kind=str(kind),
                        entity_id=str(entity_id),
                        date_key=str(date_key),
                        raw_bytes=len(raw_bytes_data),
                        compressed_bytes=len(comp),
                        data_zlib=comp,
                    )
                    db.add(row)
                db.commit()
                return {"raw_bytes": len(raw_bytes_data), "compressed_bytes": len(comp)}
            except Exception as ex:
                try:
                    db.rollback()
                except Exception:
                    pass
                if attempt < 2 and ("1213" in str(ex) or "Deadlock" in str(ex) or "Lock wait" in str(ex)):
                    _time.sleep(0.15 * (attempt + 1))
                    continue
                raise


def load_compressed_snapshot(db, kind: str, entity_id: str, date_key: str, as_json: bool = True):
    row = db.query(CompressedSnapshot).filter(
        CompressedSnapshot.kind == str(kind),
        CompressedSnapshot.entity_id == str(entity_id),
        CompressedSnapshot.date_key == str(date_key),
    ).first()
    if not row or not row.data_zlib:
        return None
    raw = zlib.decompress(row.data_zlib)
    return json.loads(raw.decode("utf-8")) if as_json else raw


def get_db_storage_stats(db) -> dict:
    tables_info = []
    total_mb = 0.0
    total_free_mb = 0.0
    compressed_tables = 0
    if "mysql" in DATABASE_URL:
        try:
            rows = db.execute(text(
                "SELECT table_name AS tname, engine AS eng, row_format AS rfmt, table_rows AS trows, "
                "ROUND((data_length + index_length) / 1048576, 3) AS size_mb, "
                "ROUND(data_free / 1048576, 3) AS free_mb "
                "FROM information_schema.TABLES WHERE table_schema = DATABASE() ORDER BY (data_length + index_length) DESC"
            )).mappings().all()
            for r in rows:
                sz = float(r.get("size_mb") or 0)
                fr = float(r.get("free_mb") or 0)
                rf = str(r.get("rfmt") or r.get("row_format") or "")
                total_mb += sz
                total_free_mb += fr
                if rf.lower() == "compressed":
                    compressed_tables += 1
                tables_info.append({
                    "name": r.get("tname") or r.get("table_name"),
                    "row_format": rf,
                    "rows": int(r.get("trows") or r.get("table_rows") or 0),
                    "size_mb": round(sz, 3),
                })
        except Exception:
            pass

    snaps = db.query(CompressedSnapshot).all()
    raw_sum = sum(int(s.raw_bytes or 0) for s in snaps)
    comp_sum = sum(int(s.compressed_bytes or 0) for s in snaps)
    ratio = round(raw_sum / comp_sum, 1) if comp_sum > 0 else 1.0
    return {
        "total_mb": round(total_mb, 2),
        "free_mb": round(total_free_mb, 2),
        "compressed_tables": compressed_tables,
        "total_tables": len(tables_info),
        "snapshots_count": len(snaps),
        "snapshots_raw_kb": round(raw_sum / 1024, 1),
        "snapshots_comp_kb": round(comp_sum / 1024, 1),
        "zlib_ratio": ratio,
        "tables": tables_info,
    }


def compress_and_optimize_db(db, force_optimize: bool = False) -> dict:
    before = get_db_storage_stats(db)
    packed_queue_rows = 0
    saved_payload_bytes = 0

    # 1. Без удаления строк сжимаем старые JSON payload-ы в завершённой очереди вебхуков
    done_rows = db.query(WebhookQueue).filter(WebhookQueue.status == "done").all()
    for w in done_rows:
        p = w.payload or ""
        if len(p) > 80 and not p.startswith("z:"):
            comp = zlib.compress(p.encode("utf-8"), level=9)
            b64 = "z:" + base64.b64encode(comp).decode("ascii")
            if len(b64) < len(p):
                saved_payload_bytes += len(p) - len(b64)
                w.payload = b64
                packed_queue_rows += 1
    db.commit()

    # 2. Включаем InnoDB ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8 (только если ещё не сжата) и делаем OPTIMIZE TABLE
    if "mysql" in DATABASE_URL:
        tbl_map = {t["name"]: str(t.get("row_format") or "").lower() for t in before.get("tables", []) if t.get("name")}
        tbl_names = list(tbl_map.keys()) or ["events", "direct_campaigns", "direct_stats", "webhook_queue", "site_touches", "compressed_snapshots", "ai_feedback"]
        for tname in tbl_names:
            if tbl_map.get(tname) != "compressed":
                try:
                    with engine.begin() as conn:
                        conn.execute(text("SET SESSION lock_wait_timeout = 5"))
                        conn.execute(text(f"ALTER TABLE `{tname}` ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8"))
                except Exception:
                    pass
            if force_optimize or before.get("free_mb", 0) >= 0.5:
                try:
                    with engine.begin() as conn:
                        conn.execute(text("SET SESSION lock_wait_timeout = 5"))
                        conn.execute(text(f"OPTIMIZE TABLE `{tname}`"))
                except Exception:
                    pass

    after = get_db_storage_stats(db)
    return {
        "before_mb": before["total_mb"],
        "after_mb": after["total_mb"],
        "packed_queue_rows": packed_queue_rows,
        "saved_payload_kb": round(saved_payload_bytes / 1024, 1),
        "storage": after,
    }



class MangoCall(Base):
    """Звонки Mango Office Calltracking (номер 600-2472) со сквозной UTM/YCLID/ClientID атрибуцией."""
    __tablename__ = "mango_calls"
    id = Column(Integer, primary_key=True, index=True)
    call_id = Column(String(120), unique=True, index=True)
    caller_phone = Column(String(40), default="", index=True)
    line_number = Column(String(40), default="89000000000")
    call_time = Column(DateTime, default=datetime.utcnow, index=True)
    talk_sec = Column(Integer, default=0)
    wait_sec = Column(Integer, default=0)
    is_missed = Column(Integer, default=0)
    is_target = Column(Integer, default=0)
    channel = Column(String(40), default="")
    utm_source = Column(String(255), default="")
    utm_medium = Column(String(255), default="")
    utm_campaign = Column(String(255), default="", index=True)
    utm_content = Column(Text, default="")
    utm_term = Column(String(255), default="")
    yclid = Column(String(150), default="", index=True)
    ym_client_id = Column(String(100), default="", index=True)
    landing_url = Column(Text, default="")
    referrer = Column(String(500), default="")
    raw_json = Column(Text, default="")
    created_at = Column(DateTime, default=datetime.utcnow)


def init_db():
    max_retries = 15
    for i in range(max_retries):
        try:
            Base.metadata.create_all(bind=engine)
            migrations = [
                "ALTER TABLE events ADD COLUMN amount BIGINT DEFAULT 0",
                "ALTER TABLE events MODIFY COLUMN amount BIGINT DEFAULT 0",
                "ALTER TABLE events ADD COLUMN title VARCHAR(500) DEFAULT ''",
                "ALTER TABLE events ADD COLUMN source_id VARCHAR(100) DEFAULT ''",
                "ALTER TABLE events ADD COLUMN entry_channel VARCHAR(120) DEFAULT ''",
                "ALTER TABLE events ADD COLUMN lead_tier VARCHAR(60) DEFAULT ''",
                "ALTER TABLE events ADD COLUMN attr_method VARCHAR(60) DEFAULT ''",
                "ALTER TABLE site_touches ADD COLUMN wp_touch_id INTEGER NULL",
                "ALTER TABLE direct_campaigns ADD COLUMN campaign_type VARCHAR(100) DEFAULT ''",
                "ALTER TABLE direct_campaigns ADD COLUMN daily_budget INTEGER DEFAULT 0",
                "ALTER TABLE direct_campaigns ADD COLUMN start_date VARCHAR(20) DEFAULT ''",
                "ALTER TABLE direct_stats ADD COLUMN conversions INTEGER DEFAULT 0",
                "ALTER TABLE direct_stats ADD COLUMN bounce_rate FLOAT DEFAULT 0",
            ]
            existing_cols = {}
            if "mysql" in DATABASE_URL:
                try:
                    with engine.connect() as conn:
                        for tbl, col, dt in conn.execute(text(
                            "SELECT table_name, column_name, data_type FROM information_schema.columns WHERE table_schema = DATABASE()"
                        )).fetchall():
                            existing_cols[(str(tbl).lower(), str(col).lower())] = str(dt).lower()
                except Exception:
                    existing_cols = {}
            for sql in migrations:
                try:
                    if existing_cols:
                        parts = sql.split()
                        t_low = parts[2].lower() if len(parts) > 5 else ""
                        c_low = parts[5].lower() if len(parts) > 5 else ""
                        if " ADD COLUMN " in sql and (t_low, c_low) in existing_cols:
                            continue
                        if sql == "ALTER TABLE events MODIFY COLUMN amount BIGINT DEFAULT 0" and existing_cols.get(("events", "amount")) == "bigint":
                            continue
                    with engine.begin() as conn:
                        if "mysql" in DATABASE_URL:
                            conn.execute(text("SET SESSION lock_wait_timeout = 3"))
                        conn.execute(text(sql))
                except Exception:
                    pass
            # Авто-сжатие InnoDB таблиц при старте (ТОЛЬКО если ещё не сжаты и с lock_wait_timeout=3)
            if "mysql" in DATABASE_URL:
                try:
                    with engine.connect() as conn:
                        rows = conn.execute(text(
                            "SELECT table_name, COALESCE(row_format,'') FROM information_schema.tables WHERE table_schema = DATABASE()"
                        )).fetchall()
                        rf_map = {str(r[0]).lower(): str(r[1]).lower() for r in rows}
                except Exception:
                    rf_map = {}
                for tname in ["events", "direct_campaigns", "direct_stats", "webhook_queue", "site_touches", "compressed_snapshots", "ai_feedback"]:
                    if rf_map.get(tname) == "compressed":
                        continue
                    try:
                        with engine.begin() as conn:
                            conn.execute(text("SET SESSION lock_wait_timeout = 3"))
                            conn.execute(text(f"ALTER TABLE `{tname}` ROW_FORMAT=COMPRESSED KEY_BLOCK_SIZE=8"))
                    except Exception:
                        pass
            print("✅ База данных успешно инициализирована!")
            return
        except OperationalError:
            print(f"⏳ База данных не готова. Ждем 2 секунды... (Попытка {i+1}/{max_retries})")
            time.sleep(2)
    print("❌ Не удалось подключиться к базе данных.")
