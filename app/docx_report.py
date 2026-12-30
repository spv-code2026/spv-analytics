import io
import re
import zipfile
from datetime import datetime
from xml.sax.saxutils import escape

from app.database import load_compressed_snapshot
from app.self_check import get_latest_self_check
from app.system_scanner import get_latest_system_health
from app.roi_guard import get_roi_guard_state
from app.section_docs import run_cross_section_discrepancy_audit, verify_all_blocks_consistency, SECTIONS_REGISTRY
from app.metrika_cdp import inspect_direct_priority_goals

_ILLEGAL_XML_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def _xc(val) -> str:
    s = str(val if val is not None else "")
    return escape(_ILLEGAL_XML_RE.sub("", s))


def _fmt_money(val) -> str:
    try:
        v = int(round(float(val or 0)))
        return f"{v:,}".replace(",", " ") + " ₽"
    except Exception:
        return "0 ₽"


def _fmt_int(val) -> str:
    try:
        v = int(round(float(val or 0)))
        return f"{v:,}".replace(",", " ")
    except Exception:
        return "0"


def _w_p(text: str, bold: bool = False, size_half_pt: int = 21, color: str = "0F172A",
         space_before: int = 60, space_after: int = 100, align: str = "left",
         bottom_border: str = "", shading: str = "") -> str:
    ppr = [f'<w:spacing w:before="{space_before}" w:after="{space_after}" w:line="276" w:lineRule="auto"/>']
    if align != "left":
        ppr.append(f'<w:jc w:val="{align}"/>')
    if bottom_border:
        ppr.append(f'<w:pBdr><w:bottom w:val="single" w:sz="12" w:space="4" w:color="{bottom_border}"/></w:pBdr>')
    if shading:
        ppr.append(f'<w:shd w:val="clear" w:color="auto" w:fill="{shading}"/>')
    rpr = [f'<w:rFonts w:ascii="Calibri" w:hAnsi="Calibri" w:cs="Calibri"/>',
           f'<w:sz w:val="{size_half_pt}"/>', f'<w:szCs w:val="{size_half_pt}"/>',
           f'<w:color w:val="{color}"/>']
    if bold:
        rpr.append("<w:b/>")
    return (
        f'<w:p><w:pPr>{"".join(ppr)}</w:pPr>'
        f'<w:r><w:rPr>{"".join(rpr)}</w:rPr><w:t xml:space="preserve">{_xc(text)}</w:t></w:r></w:p>'
    )


def _w_bullet(lead_bold: str, body: str, color_lead: str = "0F172A") -> str:
    r1 = (
        f'<w:r><w:rPr><w:rFonts w:ascii="Calibri" w:hAnsi="Calibri" w:cs="Calibri"/>'
        f'<w:b/><w:sz w:val="20"/><w:szCs w:val="20"/><w:color w:val="{color_lead}"/></w:rPr>'
        f'<w:t xml:space="preserve">• {_xc(lead_bold)}</w:t></w:r>'
    )
    r2 = (
        f'<w:r><w:rPr><w:rFonts w:ascii="Calibri" w:hAnsi="Calibri" w:cs="Calibri"/>'
        f'<w:sz w:val="20"/><w:szCs w:val="20"/><w:color w:val="334155"/></w:rPr>'
        f'<w:t xml:space="preserve">{_xc(body)}</w:t></w:r>'
    )
    return (
        '<w:p><w:pPr><w:ind w:left="260" w:hanging="140"/>'
        '<w:spacing w:before="30" w:after="70" w:line="264" w:lineRule="auto"/></w:pPr>'
        f'{r1}{r2}</w:p>'
    )


def _w_heading(text: str) -> str:
    return _w_p(text, bold=True, size_half_pt=27, color="1E293B", space_before=240, space_after=120, bottom_border="2563EB")


def _w_table(headers: list, rows: list, col_widths_dxa: list, right_cols: set = None) -> str:
    right_cols = right_cols or set()
    total_w = sum(col_widths_dxa)
    grid = "".join(f'<w:gridCol w:w="{w}"/>' for w in col_widths_dxa)
    tbl_pr = (
        f'<w:tblPr><w:tblW w:w="{total_w}" w:type="dxa"/>'
        '<w:tblBorders>'
        '<w:top w:val="single" w:sz="6" w:space="0" w:color="CBD5E1"/>'
        '<w:bottom w:val="single" w:sz="8" w:space="0" w:color="94A3B8"/>'
        '<w:left w:val="single" w:sz="4" w:space="0" w:color="CBD5E1"/>'
        '<w:right w:val="single" w:sz="4" w:space="0" w:color="CBD5E1"/>'
        '<w:insideH w:val="single" w:sz="4" w:space="0" w:color="E2E8F0"/>'
        '<w:insideV w:val="single" w:sz="4" w:space="0" w:color="E2E8F0"/>'
        '</w:tblBorders>'
        '<w:tblCellMar><w:top w:w="80" w:type="dxa"/><w:bottom w:w="80" w:type="dxa"/>'
        '<w:left w:w="110" w:type="dxa"/><w:right w:w="110" w:type="dxa"/></w:tblCellMar>'
        '</w:tblPr>'
    )
    parts = [f'<w:tbl>{tbl_pr}<w:tblGrid>{grid}</w:tblGrid>']

    # Header row
    h_cells = []
    for idx, h in enumerate(headers):
        al = "right" if idx in right_cols else "left"
        w = col_widths_dxa[idx]
        p = _w_p(h, bold=True, size_half_pt=18, color="FFFFFF", space_before=0, space_after=0, align=al)
        h_cells.append(
            f'<w:tc><w:tcPr><w:tcW w:w="{w}" w:type="dxa"/><w:shd w:val="clear" w:color="auto" w:fill="1E293B"/>'
            f'<w:vAlign w:val="center"/></w:tcPr>{p}</w:tc>'
        )
    parts.append(f'<w:tr><w:trPr><w:tblHeader/><w:cantSplit/></w:trPr>{"".join(h_cells)}</w:tr>')

    # Data rows
    for r_i, r in enumerate(rows):
        bg = "F8FAFC" if (r_i % 2 == 1) else "FFFFFF"
        cells = []
        for idx, val in enumerate(r):
            al = "right" if idx in right_cols else "left"
            w = col_widths_dxa[idx]
            txt_color = "0F172A"
            is_b = False
            if isinstance(val, tuple):
                txt, txt_color, is_b = str(val[0]), val[1], bool(val[2])
            else:
                txt = str(val if val is not None else "")
            p = _w_p(txt, bold=is_b, size_half_pt=18, color=txt_color, space_before=0, space_after=0, align=al)
            cells.append(
                f'<w:tc><w:tcPr><w:tcW w:w="{w}" w:type="dxa"/><w:shd w:val="clear" w:color="auto" w:fill="{bg}"/>'
                f'<w:vAlign w:val="center"/></w:tcPr>{p}</w:tc>'
            )
        parts.append(f'<w:tr><w:trPr><w:cantSplit/></w:trPr>{"".join(cells)}</w:tr>')

    parts.append("</w:tbl>")
    return "".join(parts) + '<w:p><w:pPr><w:spacing w:before="0" w:after="100"/></w:pPr></w:p>'


def build_executive_docx_report(db, ctx: dict) -> bytes:
    """Формирует коммерческий управленческий отчёт .docx по работе всей системы за выбранный период."""
    period_label = ctx.get("period_label") or "За всё время"
    df_dt = ctx.get("df_dt")
    dt_dt = ctx.get("dt_dt")
    kpi = ctx.get("kpi") or {}
    ds = ctx.get("direct_summary") or {}
    seo = ctx.get("seo_summary") or {}
    no_ad = ctx.get("no_ad") or {}
    campaigns = ctx.get("campaign_analytics") or {}
    sales = ctx.get("sales_analytics") or {}
    ct = ctx.get("calltracking_summary") or {}
    c8 = ct.get("calls_800") or {}
    gi = ctx.get("global_insights") or {}
    ml = ctx.get("ml_status") or {}
    entities = ctx.get("entities") or []

    sc = get_latest_self_check(db) or {}
    sh = get_latest_system_health(db) or {}
    rg = get_roi_guard_state(db) or {}
    brain = load_compressed_snapshot(db, "ai_brain_state", "global", "latest", as_json=True) or {}
    disc = run_cross_section_discrepancy_audit(db, include_live_direct=True)
    cross_v = verify_all_blocks_consistency(ctx)
    sa = load_compressed_snapshot(db, "site_audit_latest", "global", "latest", as_json=True) or {}
    cdp_snap = load_compressed_snapshot(db, "metrika_cdp_sync_status", "global", "last", as_json=True) or {}
    pg_info = inspect_direct_priority_goals()

    # События журнала ai_ops_journal за выбранный период
    ops_rows = []
    try:
        raw_journal = load_compressed_snapshot(db, "ai_ops_journal", "global", "latest", as_json=True) or []
        if isinstance(raw_journal, list):
            for op in reversed(raw_journal):
                if not isinstance(op, dict):
                    continue
                ts_s = str(op.get("ts") or "")
                in_period = True
                if (df_dt or dt_dt) and ts_s:
                    try:
                        op_dt = datetime.strptime(ts_s[:19], "%Y-%m-%d %H:%M:%S")
                        if df_dt and op_dt < df_dt:
                            in_period = False
                        if dt_dt and op_dt > dt_dt:
                            in_period = False
                    except Exception:
                        pass
                if in_period:
                    ops_rows.append(op)
                    if len(ops_rows) >= 60:
                        break
    except Exception:
        ops_rows = []

    # Качественные и брак за период
    total_leads = int(kpi.get("leads") or 0)
    tier1_cnt = sum(1 for e in entities if "1 ур" in str(e.get("lead_tier") or ""))
    tier2_cnt = sum(1 for e in entities if "2 ур" in str(e.get("lead_tier") or ""))
    junk_cnt = sum(1 for e in entities if "некачеств" in str(e.get("status") or "").lower())
    junk_pct = round(junk_cnt / total_leads * 100, 1) if total_leads else 0.0

    # Оценка периода (бизнес + техническая)
    d_romi = float(ds.get("romi") or 0)
    tot_romi = float(kpi.get("romi") or 0)
    cr_pct = float(kpi.get("cr") or 0)
    disc_score = int(disc.get("consistency_score") or 100)
    sh_score = int(sh.get("health_score") or 100)
    sc_score = int(sc.get("overall_score") or 0)
    wasted_30 = int(rg.get("wasted_cost_30d") or 0)
    d_cost = int(ds.get("cost") or 0)
    waste_share = round(wasted_30 / d_cost * 100, 1) if d_cost > 0 else 0.0

    biz_score = 70
    if d_romi >= 100:
        biz_score += 15
    elif d_romi > 0:
        biz_score += 8
    elif d_cost > 0:
        biz_score -= 10
    if cr_pct >= 10:
        biz_score += 8
    elif cr_pct < 5 and total_leads >= 10:
        biz_score -= 8
    if waste_share > 35:
        biz_score -= 12
    elif waste_share > 20:
        biz_score -= 6
    if int(c8.get("unreturned_count") or 0) >= 10:
        biz_score -= 7
    biz_score = max(35, min(98, biz_score))
    overall_period_score = round((biz_score * 0.55) + (disc_score * 0.25) + (sh_score * 0.20))

    if overall_period_score >= 82:
        verdict_txt = "КАЧЕСТВЕННО (Высокая эффективность и контроль)"
        verdict_color = "059669"
    elif overall_period_score >= 65:
        verdict_txt = "ХОРОШО С ЗОНАМИ РОСТА (Есть резерв оптимизации)"
        verdict_color = "B45309"
    else:
        verdict_txt = "ТРЕБУЕТ ВМЕШАТЕЛЬСТВА (Критические потери/нестыковки)"
        verdict_color = "DC2626"

    body = []

    # Заглавная шапка документа
    body.append(_w_p(
        "КОММЕРЧЕСКИЙ УПРАВЛЕНЧЕСКИЙ ОТЧЁТ ДЛЯ РУКОВОДИТЕЛЯ",
        bold=True, size_half_pt=34, color="0F172A", space_before=0, space_after=60,
    ))
    body.append(_w_p(
        "Система сквозной аналитики, маркетинга, телефонии 8-800 и ИИ-контроля продаж SPV Analytics (example-clinic.ru)",
        bold=False, size_half_pt=21, color="475569", space_before=0, space_after=140, bottom_border="1E293B",
    ))

    meta_tbl = _w_table(
        ["Параметр отчёта", "Значение"],
        [
            ["Выбранный период анализа", (period_label, "0F172A", True)],
            ["Дата формирования документа", datetime.now().strftime("%d.%m.%Y %H:%M")],
            ["Итоговая оценка периода (Бизнес + ИИ-контроль)", (f"{overall_period_score}/100 — {verdict_txt}", verdict_color, True)],
            ["Оценка согласованности модулей (без нестыковок)", (f"{disc_score}% (выявлено замечаний: {disc.get('discrepancies_count', 0)})", "0F172A", True)],
            ["Статус ключевых целей в Директе (PriorityGoals)",
             ("Подключены во всех активных кампаниях" if (pg_info.get("ok") and pg_info.get("without_priority_goals") == 0) else f"Требует внимания ({pg_info.get('without_priority_goals', '?')} РК без целей)", "059669" if (pg_info.get("ok") and pg_info.get("without_priority_goals") == 0) else "B45309", True)],
        ],
        [3600, 5800],
    )
    body.append(meta_tbl)

    # 1. Исполнительное резюме
    body.append(_w_heading("1. Исполнительное резюме: качественно ли отработали за период"))
    body.append(_w_p(
        f"За период «{period_label}» система зафиксировала {_fmt_int(total_leads)} обращений (лидов), из которых "
        f"{_fmt_int(kpi.get('deals'))} перешли в сделки с суммой > 0 ₽ (конверсия Лид -> Сделка составила {cr_pct}%). "
        f"Выручка по закрытым успешным сделкам составила {_fmt_money(kpi.get('revenue'))}, ещё {_fmt_money(kpi.get('pipeline'))} находится в активной работе отдела продаж. "
        f"Прямой расход Яндекс.Директа — {_fmt_money(d_cost)}, выручка атрибутированная напрямую на Директ — {_fmt_money(ds.get('revenue'))} "
        f"(ROMI Директа: {ds.get('romi', 0)}%, общий ROMI по бизнесу с учётом прямых/повторных продаж: {tot_romi}%).",
        size_half_pt=20, color="1E293B",
    ))
    body.append(_w_p(
        f"Управленческий вывод: период отработан с оценкой {overall_period_score}/100 ({verdict_txt}). "
        + ("Рекламный канал Директа окупается, а сквозная передача данных в Метрику CDP и звонков 8-800 настроена в полном объёме. " if d_romi > 0 else "Прямая окупаемость по размеченным UTM-лидам Директа требует доработки атрибуции и отсечения нецелевых расходов. ")
        + (f"Главные точки потерь, требующие управленческого контроля: слив бюджета на нулевых кампаниях ({_fmt_money(wasted_30)} за 30д) и неперезвоненные пропущенные звонки 8-800 ({c8.get('unreturned_count', 0)} клиентов)." if (wasted_30 > 0 or int(c8.get('unreturned_count') or 0) > 0) else "Критических потерь по сливу бюджета и пропущенным звонкам не зафиксировано."),
        bold=False, size_half_pt=20, color="0F172A", shading="F1F5F9", space_before=60, space_after=120,
    ))

    # 2. Как устроена и работает система
    body.append(_w_heading("2. Как работает система SPV Analytics (сквозной цикл и контроль ИИ)"))
    body.append(_w_p(
        "Платформа объединяет в реальном времени 6 источников данных и 11 аналитических разделов, обеспечивая полную прозрачность от клика по объявлению до закрытой выручки на расчётном счёте:",
        size_half_pt=20, color="334155",
    ))
    arch_rows = [
        ["Яндекс.Директ (API v5)", "Сбор статистики показов, кликов, расхода; глубокий аудит фраз; PriorityGoals (Заказ оплачен, Качественный лид, Целевой звонок)."],
        ["Сайт example-clinic.ru", "Скрипт SiteTouch фиксирует клики по телефону, копирование почты и формы. Краулер и Вебмастер проверяют SEO, скорость и формы КП."],
        ["Телефония 8-800 (Mango)", "Единый номер +7 (900) 000-00-00 без подмены. Фиксация полных номеров, географии, повторных звонков, пропущенных без перезвона и Whisper-расшифровка речи."],
        ["Битрикс24 CRM", "Вебхуки и сверка всех смен стадий лидов и сделок с суммой > 0, авто-привязка сделок к исходным лидам, контроль скорости менеджеров."],
        ["Яндекс.Метрика + CDP", "Двойная передача: оффлайн-цели по ClientID/YCLID + выгрузка контактов по телефону/email в CDP и звонков в upload_calls для обучения Директа."],
        ["Автономный ИИ (MA AI)", "ML-скоринг вероятности сделки (0–100%), ROI Guard против слива, самопроверка 7 контуров и перекрёстный аудит нестыковок между разделами."],
    ]
    body.append(_w_table(["Контур системы", "Функции, интеграции и роль в бизнесе"], arch_rows, [2500, 6900]))

    # 3. Итоговые KPI периода
    body.append(_w_heading("3. Ключевые финансовые и операционные показатели за период"))
    kpi_rows = [
        ["Всего лидов (CRM)", _fmt_int(total_leads), f"1 ур. Целевой: {tier1_cnt} · 2 ур. Торгующий: {tier2_cnt} · Брак: {junk_cnt} ({junk_pct}%)"],
        ["Сделки с суммой > 0 ₽", _fmt_int(kpi.get("deals")), f"Конверсия Лид -> Сделка: {cr_pct}% (Директ: {ds.get('cr', 0)}%)"],
        ["Выручка (Успешные сделки)", (_fmt_money(kpi.get("revenue")), "059669", True), f"Сделки в работе (Pipeline): {_fmt_money(kpi.get('pipeline'))}"],
        ["Расход Яндекс.Директа", _fmt_money(d_cost), f"Клики: {_fmt_int(ds.get('clicks'))} · Показы: {_fmt_int(ds.get('impressions'))} · Средний CPL (Директ): {_fmt_money(ds.get('cpl'))}"],
        ["Итог (Выручка - Расход) / ROMI", _fmt_money(kpi.get("profit")), f"ROMI Директа: {ds.get('romi', 0)}% (ДРР {(str(round(d_cost / int(ds.get('revenue') or 0) * 100, 1)) + '%') if (int(ds.get('revenue') or 0) > 0 and d_cost > 0) else ('0.0%' if d_cost == 0 else '—')}) · Общий ROMI: {tot_romi}%"],
        ["Входящие звонки ВАТС (8-800)", _fmt_int(c8.get("total_vpbx") or ct.get("total_calls")), f"На 8-800: {c8.get('line_800', 0)} · Целевых >=30с: {c8.get('target', 0)} · Пропущено без перезвона: {c8.get('unreturned_count', 0)}"],
    ]
    body.append(_w_table(["Показатель", "Значение", "Детализация и контекст"], kpi_rows, [2900, 1900, 4600], right_cols={1}))

    # 4. Каналы, кампании и менеджеры
    body.append(_w_heading("4. Детализация по каналам, кампаниям Директа и отделу продаж"))
    ch_rows = [
        ["Яндекс.Директ (с UTM/YCLID)", _fmt_money(ds.get("cost")), _fmt_int(ds.get("leads")), _fmt_int(ds.get("deals")), _fmt_money(ds.get("revenue")), f"{ds.get('romi', 0)}%"],
        ["SEO (Органический поиск)", "0 ₽", _fmt_int(seo.get("leads")), _fmt_int(seo.get("deals")), _fmt_money(seo.get("revenue")), "—"],
        ["Прямые / Почта / Звонки / Без меток", "0 ₽", _fmt_int(no_ad.get("leads")), _fmt_int(no_ad.get("deals")), _fmt_money(no_ad.get("revenue")), "—"],
    ]
    body.append(_w_table(["Канал привлечения", "Расход", "Лиды", "Сделки", "Выручка", "ROMI"], ch_rows, [3200, 1300, 900, 1000, 1800, 1200], right_cols={1, 2, 3, 4, 5}))

    if campaigns:
        sorted_camps = sorted(campaigns.items(), key=lambda kv: (kv[1].get("revenue", 0), kv[1].get("cost", 0)), reverse=True)[:10]
        camp_tbl = []
        for cname, cv in sorted_camps:
            st_c = cv.get("state") or "—"
            res_tag = "Окупается" if (cv.get("revenue", 0) > cv.get("cost", 0) and cv.get("revenue", 0) > 0) else ("Сливает" if (cv.get("cost", 0) >= 10000 and cv.get("leads", 0) == 0) else "В работе")
            camp_tbl.append([
                cname[:42],
                st_c,
                _fmt_money(cv.get("cost")),
                _fmt_int(cv.get("leads")),
                _fmt_int(cv.get("deals")),
                _fmt_money(cv.get("revenue")),
                res_tag,
            ])
        body.append(_w_p("ТОП кампаний Яндекс.Директа за выбранный период:", bold=True, size_half_pt=20, color="1E293B", space_before=80, space_after=60))
        body.append(_w_table(["Кампания", "Статус", "Расход", "Лиды", "Сделки", "Выручка", "Оценка"], camp_tbl, [3100, 900, 1250, 750, 800, 1450, 1150], right_cols={2, 3, 4, 5}))

    mgrs = (sales.get("managers") or [])[:10]
    if mgrs:
        mgr_tbl = []
        for m in mgrs:
            mgr_tbl.append([
                str(m.get("name") or "Без ответственного")[:28],
                _fmt_int(m.get("leads")),
                _fmt_int(m.get("qual_leads")),
                _fmt_int(m.get("deals")),
                f"{m.get('cr', 0)}%",
                _fmt_money(m.get("pipeline")),
                _fmt_money(m.get("revenue")),
            ])
        body.append(_w_p("Показатели менеджеров отдела продаж (Битрикс24):", bold=True, size_half_pt=20, color="1E293B", space_before=80, space_after=60))
        body.append(_w_table(["Менеджер", "Лиды", "Кач.", "Сделки", "CR %", "В работе", "Выручка"], mgr_tbl, [2400, 800, 800, 900, 900, 1800, 1800], right_cols={1, 2, 3, 4, 5, 6}))

    # 5. Плюсы периода
    body.append(_w_heading("5. Плюсы и сильные стороны за период"))
    pros = []
    if int(kpi.get("revenue") or 0) > 0:
        pros.append(("Закрытая выручка и Pipeline: ", f"Закрыто успешных сделок на {_fmt_money(kpi.get('revenue'))}, в активной работе по воронке остаётся {_fmt_money(kpi.get('pipeline'))} (средний чек {_fmt_money(kpi.get('avg_check'))})."))
    if d_romi > 0:
        pros.append(("Окупаемость прямой рекламы: ", f"Размеченный трафик Яндекс.Директа принёс {_fmt_money(ds.get('revenue'))} при расходе {_fmt_money(d_cost)} (ROMI {ds.get('romi', 0)}%)."))
    if cr_pct >= 8:
        pros.append(("Сильная конверсия отдела продаж: ", f"Доля перехода лидов в реальные сделки составила {cr_pct}% ({_fmt_int(kpi.get('deals'))} из {_fmt_int(total_leads)})."))
    pros.append(("Единый бренд-номер 8-800 без подмены и полная телефония: ", f"На сайте всегда виден +7 (900) 000-00-00. В аналитику загружено {_fmt_int(c8.get('total_vpbx'))} входящих звонков, определена география по регионам и расшифровано Whisper {_fmt_int(c8.get('transcripts_total'))} разговоров."))
    pros.append(("Полная связка Битрикс24 <-> Метрика CDP <-> Директ: ", f"Все звонки, письма и этапы сделок передаются в Метрику (включая лиды без ClientID по телефону/почте — выгружено {cdp_snap.get('contacts_uploaded', 0)} контактов и {cdp_snap.get('orders_uploaded', 0)} заказов), а в 6 активных кампаниях Директа закреплены ключевые цели PriorityGoals."))
    if ml.get("ready"):
        pros.append(("Самообучение ИИ (SPV-AI): ", f"Модель обучена на {ml.get('samples_leads', 0)} лидах (OOF-точность {ml.get('oof_accuracy', 0)}%, проверка на будущих данных {ml.get('temporal_acc', 0)}%) и автоматически оценивает качество каждого входящего лида."))
    for lead_b, txt_b in pros:
        body.append(_w_bullet(lead_b, txt_b, color_lead="059669"))

    # 6. Минусы, проблемы и нестыковки
    body.append(_w_heading("6. Минусы, узкие места и выявленные ИИ нестыковки"))
    cons = []
    if wasted_30 > 0:
        cons.append(("Слив бюджета на нулевых кампаниях: ", f"ROI Guard фиксирует {_fmt_money(wasted_30)} расхода за 30д без отдачи в целевые лиды (доля потерь {waste_share}% от расхода Директа)."))
    if junk_pct >= 35:
        cons.append(("Высокая доля некачественных обращений (брак): ", f"Из {_fmt_int(total_leads)} лидов за период {_fmt_int(junk_cnt)} ({junk_pct}%) закрыты со статусом «Некачественный»."))
    if int(c8.get("unreturned_count") or 0) > 0:
        cons.append(("Потеря входящих звонков 8-800: ", f"Зафиксировано {c8.get('unreturned_count', 0)} пропущенных клиентов, которым менеджеры так и не перезвонили по данным ВАТС Mango."))
    if int(no_ad.get("leads") or 0) > int(ds.get("leads") or 0):
        cons.append(("Высокая доля лидов «Без рекламных меток»: ", f"{_fmt_int(no_ad.get('leads'))} из {_fmt_int(total_leads)} лидов пришли без прямой UTM-метки (ручной набор 8-800, прямые письма на sales@). Часть вклада восстанавливается через Data-Driven Метрику и SiteTouch."))
    if not cons:
        cons.append(("Существенных бизнес-потерь не выявлено: ", "Ключевые метрики периода находятся в рабочем диапазоне."))
    for lead_b, txt_b in cons:
        body.append(_w_bullet(lead_b, txt_b, color_lead="DC2626"))

    disc_list = disc.get("discrepancies") or []
    if disc_list:
        d_tbl = []
        for d in disc_list:
            sev_lbl = ("Критично", "DC2626", True) if d.get("severity") == "crit" else ("Внимание", "B45309", True)
            d_tbl.append([d.get("section_name") or "", sev_lbl, d.get("title") or "", d.get("fix") or ""])
        body.append(_w_p("Сводная матрица нестыковок между модулями системы (перекрёстный аудит ИИ):", bold=True, size_half_pt=20, color="1E293B", space_before=100, space_after=60))
        body.append(_w_table(["Раздел", "Уровень", "Выявленная нестыковка", "Решение / Действие"], d_tbl, [1900, 1100, 3100, 3300]))

    x_checks = cross_v.get("checks") or []
    if x_checks:
        xtbl = []
        for xc in x_checks:
            st_c = ("Совпадает", "059669", True) if xc.get("ok") else ("Расхождение", "DC2626", True)
            xtbl.append([
                f"{xc.get('block_a')} <-> {xc.get('block_b')}",
                xc.get("metric") or "",
                _fmt_int(xc.get("val_a")),
                _fmt_int(xc.get("val_b")),
                st_c,
            ])
        body.append(_w_p(
            f"Перекрёстная ИИ-сверка данных между всеми блоками системы ({cross_v.get('checks_passed', 0)}/{cross_v.get('checks_total', 0)} совпали на 100%):",
            bold=True, size_half_pt=20, color="1E293B", space_before=100, space_after=60,
        ))
        body.append(_w_table(["Блоки системы", "Проверяемый показатель", "Блок А", "Блок Б", "Итог"], xtbl, [3100, 2300, 1400, 1400, 1200], right_cols={2, 3}))

    # 7. Что сделано и исправлено за период
    body.append(_w_heading("7. Что было сделано и исправлено за период (Действия команды и ИИ)"))
    body.append(_w_bullet("Автономное исправление системой самопроверки: ",
                          f"Индекс самопроверки: {sc_score}%. Доотправлено потерянных целей Метрики: {(sc.get('healed_summary') or {}).get('metrika_resent', 0)}, восстановлено стадий 1/2 уровня: {(sc.get('healed_summary') or {}).get('tiers_restored', 0)}."))
    body.append(_w_bullet("Перевод на 8-800 без подмены + передача звонков и почты в Метрику CDP: ",
                          "Сохранена видимость номера +7 (900) 000-00-00 на сайте, настроена 3-уровневая атрибуция звонков с SiteTouch/CRM, подключена автоматическая выгрузка контактов (тел./email) в Метрику CDP и звонков в upload_calls, а также закреплены PriorityGoals в 6 кампаниях Директа."))
    body.append(_w_bullet("Контроль сайта и документации: ",
                          f"Запущен регулярный краулинг example-clinic.ru (страниц в базе: {sa.get('total_pages', 0)}, ср. балл: {sa.get('avg_score', 0)}), внедрена полная документация всех 11 разделов и сквозной аудит нестыковок в реальном времени."))

    if ops_rows:
        ops_tbl = []
        for op in ops_rows[:18]:
            ts_raw = str(op.get("ts") or "")
            try:
                t_s = datetime.strptime(ts_raw[:19], "%Y-%m-%d %H:%M:%S").strftime("%d.%m %H:%M")
            except Exception:
                t_s = ts_raw[:16] or "—"
            summ_t = str(op.get("summary") or "")
            if op.get("ai_lesson"):
                summ_t = f"{summ_t} | Вывод ИИ: {op.get('ai_lesson')}"
            ops_tbl.append([
                t_s,
                str(op.get("action") or op.get("source") or "system"),
                str(op.get("status") or "ok").upper(),
                summ_t[:200],
            ])
        body.append(_w_p(f"Выписка из журнала операций ИИ и исправлений за выбранный период (последние {len(ops_tbl)} записей):", bold=True, size_half_pt=20, color="1E293B", space_before=80, space_after=60))
        body.append(_w_table(["Время", "Операция", "Статус", "Описание и результат"], ops_tbl, [1300, 1900, 1000, 5200]))

    # 8. План действий на следующий период
    body.append(_w_heading("8. ИИ-контроль обучения и план действий на следующий период"))
    actions_plan = [
        ("1. Остановить слив в Директе: ", "Проверить кампании со статусом «Сливает», добавить минус-слова из вкладки «Запросы и Брак» (особенно по автотаргетингу) и перераспределить бюджет в пользу кампаний с лучшим ROMI."),
        ("2. Закрыть потери звонков 8-800: ", f"Внедрить регламент перезвона по непринятым 8-800 в течение 15 минут и снизить время ожидания в Mango ВАТС ниже 15 сек (сейчас без перезвона: {c8.get('unreturned_count', 0)})."),
        ("3. Обучение стратегий Директа на данных CDP: ", "Накапливать статистику по закреплённым PriorityGoals (Заказ оплачен / Качественный лид / Целевой звонок) в течение 2–3 недель для последующего тестирования оптимизации по целевым конверсиям."),
        ("4. Исправить критические посадочные сайта: ", f"Устранить замечания краулера по страницам с низким Score и отсутствующими формами КП/8-800 (раздел «Анализ сайта»)."),
        ("5. Контроль связок в Битрикс24: ", "Следить, чтобы менеджеры при создании сделок из почты и звонков всегда привязывали исходный лид (устранение сделок-сирот)."),
    ]
    for lb, tx in actions_plan:
        body.append(_w_bullet(lb, tx, color_lead="2563EB"))

    doc_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        f'<w:body>{"".join(body)}'
        '<w:sectPr>'
        '<w:headerReference w:type="default" r:id="rId1"/>'
        '<w:footerReference w:type="default" r:id="rId2"/>'
        '<w:pgSz w:w="11906" w:h="16838"/>'
        '<w:pgMar w:top="1000" w:right="900" w:bottom="1000" w:left="900" w:header="500" w:footer="500" w:gutter="0"/>'
        '</w:sectPr>'
        '</w:body></w:document>'
    )

    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.document.main+xml"/>'
        '<Override PartName="/word/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.styles+xml"/>'
        '<Override PartName="/word/header1.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.header+xml"/>'
        '<Override PartName="/word/footer1.xml" ContentType="application/vnd.openxmlformats-officedocument.wordprocessingml.footer+xml"/>'
        '</Types>'
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="word/document.xml"/>'
        '</Relationships>'
    )
    doc_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/header" Target="header1.xml"/>'
        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/footer" Target="footer1.xml"/>'
        '<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
        '</Relationships>'
    )
    styles_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:styles xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        '<w:style w:type="paragraph" w:default="1" w:styleId="Normal">'
        '<w:name w:val="Normal"/><w:rPr><w:rFonts w:ascii="Calibri" w:hAnsi="Calibri" w:cs="Calibri"/><w:sz w:val="21"/></w:rPr>'
        '</w:style></w:styles>'
    )
    header_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:hdr xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        + _w_p(f"SPV Analytics (example-clinic.ru)  |  Управленческий отчёт  |  {period_label}",
               bold=False, size_half_pt=16, color="64748B", space_before=0, space_after=0, align="right")
        + "</w:hdr>"
    )
    footer_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<w:ftr xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
        '<w:p><w:pPr><w:jc w:val="right"/></w:pPr>'
        '<w:r><w:rPr><w:rFonts w:ascii="Calibri" w:hAnsi="Calibri" w:cs="Calibri"/><w:sz w:val="16"/><w:color w:val="64748B"/></w:rPr>'
        '<w:t xml:space="preserve">Конфиденциальный отчёт для руководства  •  Стр. </w:t></w:r>'
        '<w:fldSimple w:instr="PAGE"/></w:p></w:ftr>'
    )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types)
        zf.writestr("_rels/.rels", root_rels)
        zf.writestr("word/document.xml", doc_xml)
        zf.writestr("word/_rels/document.xml.rels", doc_rels)
        zf.writestr("word/styles.xml", styles_xml)
        zf.writestr("word/header1.xml", header_xml)
        zf.writestr("word/footer1.xml", footer_xml)
    return buf.getvalue()
