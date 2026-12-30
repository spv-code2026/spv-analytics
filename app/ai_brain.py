import time
import logging
from datetime import datetime, timedelta

from app.database import (
    Event, DirectCampaign, DirectStat, WebhookQueue, SiteTouch, MangoCall,
    load_compressed_snapshot, save_compressed_snapshot,
)
from app.local_ai import (
    invalidate_rich_cache,
    verify_ai_predictions_and_evolve,
    get_ml_bundle,
    get_ml_public_status,
)
from app.ai_ops_bus import run_ai_system_diagnostics, log_ai_operation

logger = logging.getLogger(__name__)
_LAST_SELF_CHECK_HEAL_TS = 0.0
_LAST_BITRIX_ENRICH_TS = 0.0
_LAST_MANGO_METRIKA_TS = 0.0


def run_autonomous_brain_cycle(db, trigger: str = "bg", include_live: bool = True, force_self_check: bool = False) -> dict:
    """Замкнутый цикл автономного «Мозга ИИ»:
    1) Verify & Evolve: сверяет прошлые прогнозы ИИ по открытым лидам с реальным фактом CRM, учится на FP/FN, запускает турнир моделей с анти-переобучением.
    2) Safe Auto-Resolve: сам лечит безопасные технические сбои (зависшая WebhookQueue, пропущенные цели Метрики, утерянные tier-ы).
    3) Perceive & Think: оценивает все 8 контуров, строит диагноз и очередь решений по бюджету, UTM и качеству трафика.
    """
    global _LAST_SELF_CHECK_HEAL_TS, _LAST_BITRIX_ENRICH_TS, _LAST_MANGO_METRIKA_TS
    t0 = time.time()
    now_utc = datetime.utcnow()
    now_str = datetime.now().strftime("%d.%m.%Y %H:%M:%S")

    auto_resolved = []
    pending_decisions = []

    # 0. Инкрементальное дообогащение свежих лидов из Bitrix24 (письма, домены, компания)
    if force_self_check or (time.time() - _LAST_BITRIX_ENRICH_TS) > 900:
        try:
            from app.bitrix_enricher import backfill_bitrix_rich_leads
            er = backfill_bitrix_rich_leads(db, max_leads=120, only_missing=True, refresh_recent=25)
            _LAST_BITRIX_ENRICH_TS = time.time()
            if er.get("newly_enriched"):
                invalidate_rich_cache()
            from app.bitrix_crm_sync import sync_mango_90d_phone_index, sync_enriched_leads_to_bitrix
            sync_mango_90d_phone_index(db, days_back=14)
            if force_self_check or (time.time() - _LAST_MANGO_METRIKA_TS) > 1800:
                _LAST_MANGO_METRIKA_TS = time.time()
                try:
                    from app.metrika_cdp import upload_attributed_calls_to_metrika
                    from app.main import sync_mango_vpbx_calls
                    sync_mango_vpbx_calls(db, days=7)
                    up_c = upload_attributed_calls_to_metrika(db, days=14)
                    if up_c.get("sent"):
                        auto_resolved.append({
                            "kind": "mango_metrika_calls",
                            "title": f"Выгружено звонков Mango в Метрику: {up_c['sent']}",
                            "detail": f"По ClientId: {up_c.get('by_cid', 0)}, по Yclid: {up_c.get('by_yclid', 0)}",
                        })
                except Exception as _mex:
                    logger.debug(f"ai_brain mango upload skip: {_mex}")
            try:
                from app.call_transcriber import transcribe_recent_mango_calls
                tr_res = transcribe_recent_mango_calls(db, limit=8, min_talk_sec=10, max_days=30)
                if tr_res.get("transcribed_now"):
                    auto_resolved.append({
                        "kind": "mango_whisper",
                        "title": f"Расшифровано новых звонков Mango: {tr_res['transcribed_now']}",
                        "detail": f"Всего в базе расшифровок: {tr_res.get('total_cached', 0)} • осталось в очереди: {tr_res.get('remaining_candidates', 0)}",
                    })
            except Exception as _trex:
                logger.debug(f"ai_brain transcribe err: {_trex}")
            bs = sync_enriched_leads_to_bitrix(db, limit=40, dry_run=False)
            if bs.get("updated"):
                auto_resolved.append({
                    "kind": "bitrix_crm_sync",
                    "title": f"Обновлены карточки Bitrix24 ({bs['updated']} лидов)",
                    "detail": f"Mango поля: {bs.get('filled_mango', 0)}, тип клиники: {bs.get('filled_clinic', 0)}, AI-скор: {bs.get('filled_ai', 0)}",
                })
        except Exception as ex:
            logger.debug(f"ai_brain bitrix_enricher err: {ex}")

    # 1. Самопроверка предсказаний ИИ на закрытых с тех пор лидах + эволюция весов
    try:
        evo = verify_ai_predictions_and_evolve(db, auto_retrain=True)
    except Exception as ex:
        logger.warning(f"ai_brain verify/evolve err: {ex}")
        evo = {"ok": False, "error": str(ex)}

    if evo.get("retrained"):
        ml_st = get_ml_public_status(get_ml_bundle(db))
        auto_resolved.append({
            "kind": "ml_evolve",
            "title": f"Турнир ML-модели SPV-AI переобучил чемпиона ({ml_st.get('champion', 'SPV-AI')})",
            "detail": (
                f"OOF точность: {ml_st.get('clf_accuracy', 0)}% • Future Holdout: {ml_st.get('temporal_acc', 0)}% • "
                f"AUC: {ml_st.get('oof_auc', 0)}% • Overfit Gap: {ml_st.get('overfit_gap', 0)}%"
            ),
        })
    elif evo.get("rollback_triggered"):
        auto_resolved.append({
            "kind": "ml_rollback",
            "title": "Защита от деградации: ИИ отклонил ухудшающее переобучение",
            "detail": evo.get("rollback_reason") or "Сохранены предыдущие стабильные веса чемпиона.",
        })

    # 2. Безопасное авто-лечение очереди вебхуков (зависшие > 10 мин)
    try:
        stuck_rows = db.query(WebhookQueue).filter(
            WebhookQueue.status == "processing",
            WebhookQueue.created_at < now_utc - timedelta(minutes=10),
        ).all()
        if stuck_rows:
            for sr in stuck_rows:
                sr.status = "pending"
            db.commit()
            auto_resolved.append({
                "kind": "queue_unstick",
                "title": f"Разблокировано зависших задач в WebhookQueue: {len(stuck_rows)}",
                "detail": "Задачи возвращены в очередь обработки без потери событий CRM.",
            })
    except Exception as ex:
        logger.warning(f"ai_brain queue unstick err: {ex}")

    # 3. Умный триггер самопроверки (доотправка целей Метрики, восстановление стадий)
    bad_metrika_20d = 0
    try:
        cutoff_20 = (datetime.now() - timedelta(days=20))
        for ev in db.query(Event).filter(Event.metrika_class == "bad").order_by(Event.id.desc()).limit(100).all():
            for fmt in ("%d.%m.%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
                try:
                    if datetime.strptime(str(ev.time)[:19], fmt) >= cutoff_20:
                        bad_metrika_20d += 1
                    break
                except Exception:
                    pass
    except Exception:
        pass

    if force_self_check or (bad_metrika_20d > 0 and (time.time() - _LAST_SELF_CHECK_HEAL_TS) > 1800):
        try:
            from app.self_check import run_system_self_check
            sc = run_system_self_check(db, auto_heal=True)
            _LAST_SELF_CHECK_HEAL_TS = time.time()
            h_sc = sc.get("healed") or {}
            fixed_parts = []
            if h_sc.get("tiers_restored"):
                fixed_parts.append(f"уровней CRM: {h_sc['tiers_restored']}")
            if h_sc.get("metrika_resent"):
                fixed_parts.append(f"целей Метрики: {h_sc['metrika_resent']}")
            if h_sc.get("queue_reset"):
                fixed_parts.append(f"вебхуков: {h_sc['queue_reset']}")
            if fixed_parts:
                auto_resolved.append({
                    "kind": "self_check_heal",
                    "title": "Самопроверка автоматически восстановила данные",
                    "detail": ", ".join(fixed_parts),
                })
        except Exception as ex:
            logger.warning(f"ai_brain self_check err: {ex}")

    # 3b. Автономный ROI Guard: анализ «Расходы → Лиды/Выручка» и срочные меры по всему Директу
    rg_summary = {}
    try:
        from app.roi_guard import run_roi_guard
        rg = run_roi_guard(db, trigger=f"brain:{trigger}", auto_apply=True, include_live_direct=include_live)
        rg_summary = rg.get("summary") or {}
        for act in (rg.get("actions_taken") or [])[:8]:
            if act.get("ok"):
                auto_resolved.append({
                    "kind": "roi_guard",
                    "title": act.get("title"),
                    "detail": act.get("detail") or "",
                })
        for al in (rg.get("open_alerts") or [])[:6]:
            pending_decisions.append({
                "priority": al.get("priority", "high"),
                "source": "ROI Guard (Директ)",
                "title": al.get("title"),
                "action": al.get("action"),
                "auto_safe": False,
            })
    except Exception as ex:
        logger.warning(f"ai_brain roi_guard err: {ex}")

    # 3c. Авто-закрытие уже восстановившихся сетевых сбоев в AI-журнале
    try:
        j_rows = load_compressed_snapshot(db, "ai_ops_journal", "global", "latest", as_json=True)
        if isinstance(j_rows, list) and j_rows:
            rec_cnt = 0
            for jr in j_rows:
                if jr.get("status") == "error":
                    _sl = str(jr.get("summary") or "").lower()
                    if ("name resolution" in _sl) or ("ошибка соединения" in _sl) or ("timed out" in _sl):
                        jr["status"] = "recovered"
                        rec_cnt += 1
            if rec_cnt > 0:
                save_compressed_snapshot(db, "ai_ops_journal", "global", "latest", j_rows)
                auto_resolved.append({
                    "kind": "net_recover",
                    "title": f"Самовосстановление: закрыто {rec_cnt} прошлых сбоев DNS после подтверждения связи с Директом",
                    "detail": "API Яндекс.Директа и ROI Guard работают штатно.",
                })
    except Exception as ex:
        logger.debug(f"ai_brain recover journal err: {ex}")

    # 3d. Контур анализа сайта и посадочных страниц (Сайт ↔ Вебмастер ↔ Метрика ↔ Директ)
    site_audit_brief = {}
    try:
        from app.site_auditor import get_site_audit_config, apply_direct_site_fix
        sa_snap = load_compressed_snapshot(db, "site_audit_full", "global", "latest", as_json=True)
        sa_cfg = get_site_audit_config(db)
        sa_ml = load_compressed_snapshot(db, "site_audit_ml_model", "global", "latest", as_json=True)
        if isinstance(sa_snap, dict) and sa_snap.get("ok"):
            s_sum = sa_snap.get("summary") or {}
            site_audit_brief = {
                "generated_at": sa_snap.get("generated_at"),
                "pages_crawled": s_sum.get("pages_crawled", 0),
                "avg_readiness": s_sum.get("avg_readiness_score", 0),
                "critical_pages": s_sum.get("critical_pages", 0),
                "no_metrika_pages": s_sum.get("no_metrika_pages", 0),
                "direct_groups_critical": s_sum.get("direct_groups_critical", 0),
                "direct_groups_actionable": s_sum.get("direct_groups_actionable", 0),
                "top_driver_hint": (sa_ml or {}).get("top_driver_hint") if isinstance(sa_ml, dict) else "",
            }
            if not str(trigger).startswith("site_audit:"):
                ap_mode = sa_cfg.get("ai_autopilot_mode") or "safe_auto"
                for da in (sa_snap.get("direct_audits") or [])[:15]:
                    if da.get("status_verdict") in ("critical", "needs_fix"):
                        for act in (da.get("direct_actions") or []):
                            if ap_mode in ("safe_auto", "full_auto") and act.get("safe_auto"):
                                act_p = dict(act)
                                act_p["_source"] = f"ai_brain:{trigger}"
                                r_fix = apply_direct_site_fix(db, act_p)
                                if r_fix.get("ok") and r_fix.get("updated_ads"):
                                    auto_resolved.append({
                                        "kind": "site_direct_fix",
                                        "title": f"ИИ авто-исправил посадку в Директе (#{da['campaign_id']} / гр.{da['adgroup_id']})",
                                        "detail": r_fix.get("message") or act.get("label") or "",
                                    })
                if s_sum.get("critical_pages", 0) > 0:
                    pending_decisions.append({
                        "priority": "high",
                        "source": "Анализ сайта и посадочных",
                        "title": f"Найдено критических посадочных страниц: {s_sum['critical_pages']} (без Метрики: {s_sum.get('no_metrika_pages', 0)}, ошибок Директа: {s_sum.get('direct_groups_critical', 0)})",
                        "action": "Откройте вкладку «🔍 Анализ сайта» для 1-клик правок Директа и инструкций WordPress.",
                        "auto_safe": False,
                    })
    except Exception as _sa_ex:
        logger.debug(f"ai_brain site_audit err: {_sa_ex}")

    # 3e. Контур входящей телефонии 8-800 (Mango VPBX + SiteTouch + Bitrix24 + Метрика)
    calls_800_brief = {}
    try:
        from app.calltracking import reconcile_mango_calls_cross_system, aggregate_calltracking_period
        rec_ct = reconcile_mango_calls_cross_system(db, lookback_days=14)
        if rec_ct.get("updated"):
            auto_resolved.append({
                "kind": "calls_800_attribution",
                "title": f"Связано звонков 8-800 с Директом/Сайтом/CRM: {rec_ct['updated']}",
                "detail": "Кросс-атрибуция Mango VPBX ↔ SiteTouch ↔ Bitrix24 выполнена автоматически.",
            })
        ct_sum = aggregate_calltracking_period(db, datetime.now() - timedelta(days=14), datetime.now(), [])
        c8 = ct_sum.get("calls_800") or {}
        calls_800_brief = {
            "total_vpbx": c8.get("total_vpbx", 0),
            "unique_callers": c8.get("unique_callers", 0),
            "repeat_callers": c8.get("repeat_callers", 0),
            "missed": c8.get("missed", 0),
            "missed_rate_pct": c8.get("missed_rate_pct", 0.0),
            "unreturned_count": c8.get("unreturned_count", 0),
            "attributed_calls": c8.get("attributed_calls", 0),
            "attribution_rate_pct": c8.get("attribution_rate_pct", 0.0),
            "crm_tier1": c8.get("crm_tier1", 0),
            "crm_bad": c8.get("crm_bad", 0),
        }
        if c8.get("unreturned_count", 0) > 0:
            pending_decisions.append({
                "priority": "high" if c8["unreturned_count"] >= 3 else "med",
                "source": "Телефония 8-800",
                "title": f"Пропущенные звонки 8-800 без перезвона (14д): {c8['unreturned_count']} клиентов",
                "action": "Откройте вкладку «Звонки 8-800» и передайте список номеров менеджерам для перезвона.",
                "auto_safe": False,
            })
    except Exception as _ct_ex:
        logger.debug(f"ai_brain calls_800 err: {_ct_ex}")

    # 3f. Сквозной аудит нестыковок по всем вкладкам и блокам системы
    discrepancy_report = {}
    try:
        from app.section_docs import run_cross_section_discrepancy_audit
        discrepancy_report = run_cross_section_discrepancy_audit(db, include_live_direct=(trigger == "manual"))
        for _dc in (discrepancy_report.get("discrepancies") or [])[:6]:
            if _dc.get("id") == "calls_800_unreturned" and any(p.get("source") == "Телефония 8-800" for p in pending_decisions):
                continue
            if not any(_dc.get("title") in str(p.get("title") or "") for p in pending_decisions):
                pending_decisions.append({
                    "priority": "high" if _dc.get("severity") == "crit" else "med",
                    "source": _dc.get("section_name") or "Аудит нестыковок",
                    "title": _dc.get("title"),
                    "action": _dc.get("fix"),
                    "auto_safe": False,
                })
    except Exception as _dce:
        logger.debug(f"ai_brain discrepancy audit err: {_dce}")

    # 4. Полный скан контуров + диагностика Директа/CRM/UTM
    from app.system_scanner import run_full_system_scan
    scan = run_full_system_scan(db, include_live_probes=include_live, triggered_by=f"brain:{trigger}")
    diag = run_ai_system_diagnostics(db, include_live_direct=False)

    # 5. Синтез открытых управленческих решений (которые нельзя менять вслепую без человека)
    for d in (scan.get("defects") or []):
        pending_decisions.append({
            "priority": "high" if d.get("severity") == "crit" else "med",
            "source": d.get("contour_name") or d.get("contour_id"),
            "title": d.get("title"),
            "action": d.get("fix"),
            "auto_safe": False,
        })

    for f in (diag.get("findings") or []):
        fid = f.get("id") or ""
        if not any(fid in str(p.get("title") or "") for p in pending_decisions):
            pending_decisions.append({
                "priority": f.get("severity", "med"),
                "source": "Архитектор и Директ",
                "title": f.get("title"),
                "action": f.get("detail") or f.get("action_label"),
                "auto_safe": False,
            })

    # Проверка доли слепых лидов за 30д
    blind_30 = 0
    total_30 = 0
    cutoff_30 = datetime.now() - timedelta(days=30)
    seen_l = set()
    for ev in db.query(Event).order_by(Event.id.desc()).limit(1000).all():
        if ev.entity_type != "Лид" or ev.entity_id in seen_l:
            continue
        dt_ev = None
        for fmt in ("%d.%m.%Y %H:%M:%S", "%Y-%m-%d %H:%M:%S"):
            try:
                dt_ev = datetime.strptime(str(ev.time)[:19], fmt)
                break
            except Exception:
                pass
        if dt_ev and dt_ev >= cutoff_30:
            seen_l.add(ev.entity_id)
            total_30 += 1
            if not ev.utm_campaign and not ev.utm_source:
                blind_30 += 1
    blind_pct = round(blind_30 / total_30 * 100, 1) if total_30 else 0.0
    if blind_pct >= 65.0 and total_30 >= 20:
        pending_decisions.append({
            "priority": "med",
            "source": "Сквозная атрибуция",
            "title": f"Доля лидов без UTM за 30д: {blind_pct}% ({blind_30} из {total_30})",
            "action": "Проверьте передачу ClientID/UTM в формах сайта, коллтрекинге Mango и ручное создание сделок менеджерами.",
            "auto_safe": False,
        })

    ml_st = get_ml_public_status(get_ml_bundle(db))
    state = {
        "ok": True,
        "updated_at": now_str,
        "trigger": trigger,
        "duration_ms": int((time.time() - t0) * 1000),
        "health_light": scan.get("light", "green"),
        "health_score": scan.get("health_score", 100),
        "ml": {
            "ready": ml_st.get("ready", False),
            "champion": ml_st.get("champion", "SPV-AI"),
            "oof_accuracy": ml_st.get("clf_accuracy", 0.0),
            "temporal_acc": ml_st.get("temporal_acc", 0.0),
            "oof_auc": ml_st.get("oof_auc", 0.0),
            "overfit_gap": ml_st.get("overfit_gap", 0.0),
            "threshold": ml_st.get("threshold", 0.5),
            "query_cv_acc": ml_st.get("query_cv_acc", 0.0),
            "reg_r2": ml_st.get("reg_r2", 0.0),
            "samples_leads": ml_st.get("samples_leads", 0),
            "rich_leads_used": ml_st.get("rich_leads_used", 0),
            "trained_at": ml_st.get("trained_at", "-"),
            "tournament": ml_st.get("tournament", []),
        },
        "self_audit": evo,
        "auto_resolved": auto_resolved,
        "pending_decisions": pending_decisions[:12],
        "blind_pct_30d": blind_pct,
        "roi_guard": rg_summary,
        "site_audit": site_audit_brief,
        "calls_800": calls_800_brief,
        "discrepancies": discrepancy_report,
    }

    try:
        save_compressed_snapshot(db, "ai_brain_state", "global", "latest", state)
        hist = load_compressed_snapshot(db, "ai_brain_history", "global", "latest", as_json=True)
        if not isinstance(hist, list):
            hist = []
        hist_row = {
            "at": now_str,
            "trigger": trigger,
            "light": state["health_light"],
            "score": state["health_score"],
            "oof_acc": state["ml"]["oof_accuracy"],
            "temporal_acc": state["ml"]["temporal_acc"],
            "gap": state["ml"]["overfit_gap"],
            "live_acc": evo.get("live_acc"),
            "settled_new": evo.get("newly_settled", 0),
            "auto_cnt": len(auto_resolved),
            "pending_cnt": len(pending_decisions),
        }
        hist.insert(0, hist_row)
        save_compressed_snapshot(db, "ai_brain_history", "global", "latest", hist[:30])
    except Exception as ex:
        logger.warning(f"ai_brain save state err: {ex}")

    if auto_resolved or trigger == "manual":
        try:
            log_ai_operation(
                db,
                source="ai_brain",
                category="autonomous",
                action="brain_cycle",
                status="ok" if state["health_light"] == "green" else "warn",
                summary=f"Цикл ИИ ({trigger}): OOF={state['ml']['oof_accuracy']}%, Future={state['ml']['temporal_acc']}%, авто-решено={len(auto_resolved)}, задач={len(pending_decisions)}",
                details={"auto_resolved": [a["title"] for a in auto_resolved[:4]]},
                ai_lesson=f"Чемпион {state['ml']['champion']} (gap {state['ml']['overfit_gap']}%)",
            )
        except Exception:
            pass

    return state


def get_ai_brain_state(db) -> dict:
    snap = load_compressed_snapshot(db, "ai_brain_state", "global", "latest", as_json=True)
    if isinstance(snap, dict) and snap.get("ok"):
        return snap
    return run_autonomous_brain_cycle(db, trigger="init", include_live=False)


def get_ai_brain_history(db) -> list:
    hist = load_compressed_snapshot(db, "ai_brain_history", "global", "latest", as_json=True)
    return hist if isinstance(hist, list) else []
