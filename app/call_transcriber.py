import hashlib
import logging
import os
import re
import tempfile
import threading
import time
from datetime import datetime, timedelta

import httpx

from app.database import load_compressed_snapshot, save_compressed_snapshot

logger = logging.getLogger("ma_call_transcriber")

_MODEL_LOCK = threading.Lock()
_WHISPER_MODEL = None

VOICEMAIL_RE = re.compile(
    r"(автоответчик|оставьте\s+(сво[её]\s+)?сообщен|абонент\s+(не\s+отвечает|недоступен|временно)|перезвоните\s+позже|голосовая\s+почта|нажмите\s+(кнопк|цифр))",
    re.I,
)

# Удаление случайных слов оценки при подаче в ML (защита от утечки)
TRANSCRIPT_LEAK_RE = re.compile(
    r"\b(нецелев\w*|целев\w*|некачеств\w*|брак\w*|неликвид\w*)\b",
    re.I,
)


def _get_whisper_model():
    global _WHISPER_MODEL
    if _WHISPER_MODEL is not None:
        return _WHISPER_MODEL
    with _MODEL_LOCK:
        if _WHISPER_MODEL is not None:
            return _WHISPER_MODEL
        from faster_whisper import WhisperModel
        model_size = (os.getenv("WHISPER_MODEL_SIZE") or "small").strip()
        threads = min(12, max(2, os.cpu_count() or 4))
        logger.info(f"Loading faster-whisper model={model_size} threads={threads} compute=int8")
        _WHISPER_MODEL = WhisperModel(
            model_size,
            device="cpu",
            compute_type="int8",
            cpu_threads=threads,
            num_workers=1,
        )
        return _WHISPER_MODEL


def download_mango_recording(recording_id: str, timeout: float = 40.0) -> bytes:
    api_key = (os.getenv("MANGO_VPBX_API_KEY") or "").strip()
    api_salt = (os.getenv("MANGO_VPBX_API_SALT") or "").strip()
    rec_id = str(recording_id or "").strip()
    if not api_key or not api_salt or not rec_id:
        return b""
    ts = str(int(time.time()) + 300)
    gsign = hashlib.sha256(f"{api_key}{ts}{rec_id}{api_salt}".encode("utf-8")).hexdigest()
    gurl = f"https://app.mango-office.ru/vpbx/queries/recording/link/{rec_id}/download/{api_key}/{ts}/{gsign}"
    try:
        with httpx.Client(timeout=timeout, follow_redirects=True) as cl:
            resp = cl.get(gurl)
        if resp.status_code == 200 and len(resp.content) > 800:
            ct = (resp.headers.get("content-type") or "").lower()
            if "html" not in ct and "json" not in ct:
                return resp.content
    except Exception as e:
        logger.warning(f"download_mango_recording err: {type(e).__name__}")
    return b""


def transcribe_audio_bytes(audio_bytes: bytes, ext: str = ".mp3") -> dict:
    if not audio_bytes or len(audio_bytes) < 800:
        return {"ok": False, "error": "empty_audio"}
    tmp_path = None
    t0 = time.time()
    try:
        with tempfile.NamedTemporaryFile(suffix=ext, delete=False) as tf:
            tf.write(audio_bytes)
            tmp_path = tf.name
        model = _get_whisper_model()
        segments, info = model.transcribe(
            tmp_path,
            language="ru",
            beam_size=3,
            vad_filter=True,
            vad_parameters={"min_silence_duration_ms": 500},
        )
        parts = []
        for seg in segments:
            t = re.sub(r"\s+", " ", (seg.text or "")).strip()
            if t:
                parts.append(t)
        full_text = re.sub(r"\s+", " ", " ".join(parts)).strip()
        return {
            "ok": True,
            "text": full_text[:6000],
            "audio_sec": round(float(getattr(info, "duration", 0.0) or 0.0), 1),
            "elapsed_sec": round(time.time() - t0, 2),
        }
    except Exception as e:
        logger.warning(f"transcribe_audio_bytes err: {e}")
        return {"ok": False, "error": str(e)[:160]}
    finally:
        if tmp_path and os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except Exception:
                pass


def summarize_call_transcript(text: str, talk_sec: int = 0) -> dict:
    clean = re.sub(r"\s+", " ", str(text or "")).strip()
    is_vm = bool(VOICEMAIL_RE.search(clean)) and (talk_sec < 28 or len(clean) < 220)
    if not clean:
        return {"is_voicemail": False, "summary": f"[{talk_sec}с] Речь не распознана (тишина / шумы)"}
    prefix = f"[{talk_sec}с" + (" · Автоответчик" if is_vm else "") + "] "
    return {
        "is_voicemail": is_vm,
        "summary": (prefix + clean)[:1400],
    }


def sanitize_transcript_for_ml(text: str) -> str:
    if not text:
        return ""
    s = TRANSCRIPT_LEAK_RE.sub(" ", str(text))
    return re.sub(r"\s+", " ", s).strip()[:2500]


def load_transcript_store(db) -> dict:
    if db is None:
        return {}
    data = load_compressed_snapshot(db, "mango_call_transcripts", "global", "latest", as_json=True)
    return data if isinstance(data, dict) else {}


def save_transcript_store(db, store: dict):
    if db is None or not isinstance(store, dict):
        return
    save_compressed_snapshot(db, "mango_call_transcripts", "global", "latest", store)


def match_transcript_for_lead(store: dict, phones: list = None, lead_dt: datetime = None, m_call: dict = None) -> dict:
    if not store:
        return {}
    if m_call and m_call.get("entry_id") and m_call["entry_id"] in store:
        return store[m_call["entry_id"]]
    if not phones:
        return {}
    pset = {str(p) for p in phones if p}
    lead_ts = (lead_dt - timedelta(hours=3)).timestamp() if lead_dt else None
    best = None
    best_diff = 1e12
    for item in store.values():
        if not isinstance(item, dict):
            continue
        if item.get("phone10") not in pset:
            continue
        if lead_ts is None:
            if not best or int(item.get("talk_sec") or 0) > int(best.get("talk_sec") or 0):
                best = item
            continue
        diff = abs(int(item.get("ts") or 0) - lead_ts)
        if diff <= 12 * 3600 and diff < best_diff:
            best_diff = diff
            best = item
    return best or {}


def transcribe_call_for_lead(db, phones: list = None, lead_dt: datetime = None, m_call: dict = None, phone_idx: dict = None) -> dict:
    store = load_transcript_store(db)
    hit = match_transcript_for_lead(store, phones=phones, lead_dt=lead_dt, m_call=m_call)
    if hit and hit.get("text") is not None:
        return hit

    if m_call is None and phones and phone_idx:
        from app.bitrix_crm_sync import match_mango_for_lead
        m_call = match_mango_for_lead(phones, lead_dt, phone_idx)

    if not m_call:
        return {}
    rec_id = str(m_call.get("recording_id") or "").strip()
    eid = str(m_call.get("entry_id") or "").strip()
    talk_sec = int(m_call.get("talk_sec") or 0)
    if not rec_id or not eid or talk_sec < 8:
        return {}

    audio = download_mango_recording(rec_id)
    if not audio:
        return {}
    res = transcribe_audio_bytes(audio)
    if not res.get("ok"):
        return {}

    meta = summarize_call_transcript(res.get("text") or "", talk_sec=talk_sec)
    rec = {
        "entry_id": eid,
        "recording_id": rec_id,
        "phone10": (phones or [""])[0],
        "ts": int(m_call.get("ts") or 0),
        "talk_sec": talk_sec,
        "text": res.get("text") or "",
        "summary": meta["summary"],
        "is_voicemail": meta["is_voicemail"],
        "audio_sec": res.get("audio_sec") or 0,
        "transcribed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
    }
    store[eid] = rec
    save_transcript_store(db, store)
    try:
        from app.local_ai import invalidate_transcript_cache
        invalidate_transcript_cache()
    except Exception:
        pass
    return rec


def transcribe_recent_mango_calls(db, limit: int = 20, min_talk_sec: int = 10, max_days: int = 90) -> dict:
    t0 = time.time()
    phone_idx = load_compressed_snapshot(db, "mango_phone_index", "global", "latest", as_json=True) or {}
    if not isinstance(phone_idx, dict) or not phone_idx:
        return {"ok": False, "error": "empty_mango_phone_index"}

    store = load_transcript_store(db)
    cutoff_ts = int(time.time()) - max_days * 86400
    candidates = []
    seen_eids = set()
    for p10, arr in phone_idx.items():
        for c in (arr or []):
            eid = str(c.get("entry_id") or "")
            rec_id = str(c.get("recording_id") or "")
            talk_s = int(c.get("talk_sec") or 0)
            ts = int(c.get("ts") or 0)
            if not eid or eid in seen_eids:
                continue
            seen_eids.add(eid)
            if not rec_id or talk_s < min_talk_sec or ts < cutoff_ts:
                continue
            if eid in store:
                continue
            candidates.append((ts, p10, c))

    candidates.sort(key=lambda x: x[0], reverse=True)
    to_run = candidates[:limit]
    done_now = 0
    errors = 0
    previews = []

    for ts, p10, c in to_run:
        eid = str(c["entry_id"])
        rec_id = str(c["recording_id"])
        talk_s = int(c.get("talk_sec") or 0)
        audio = download_mango_recording(rec_id)
        if not audio:
            errors += 1
            continue
        res = transcribe_audio_bytes(audio)
        if not res.get("ok"):
            errors += 1
            continue
        meta = summarize_call_transcript(res.get("text") or "", talk_sec=talk_s)
        store[eid] = {
            "entry_id": eid,
            "recording_id": rec_id,
            "phone10": p10,
            "ts": ts,
            "talk_sec": talk_s,
            "text": res.get("text") or "",
            "summary": meta["summary"],
            "is_voicemail": meta["is_voicemail"],
            "audio_sec": res.get("audio_sec") or 0,
            "transcribed_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        }
        done_now += 1
        if len(previews) < 3:
            previews.append({"talk_sec": talk_s, "chars": len(res.get("text") or ""), "summary": meta["summary"][:160]})
        if done_now % 5 == 0:
            save_transcript_store(db, store)

    if done_now > 0:
        save_transcript_store(db, store)
        try:
            from app.local_ai import invalidate_transcript_cache
            invalidate_transcript_cache()
        except Exception:
            pass

    return {
        "ok": True,
        "transcribed_now": done_now,
        "errors": errors,
        "remaining_candidates": max(0, len(candidates) - len(to_run)),
        "total_cached": len(store),
        "elapsed_sec": round(time.time() - t0, 2),
        "previews": previews,
    }
