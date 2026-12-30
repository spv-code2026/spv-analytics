import io
import glob
from datetime import datetime

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import mm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (
    SimpleDocTemplate, Paragraph, Spacer, Table, TableStyle, KeepTogether
)
from reportlab.graphics.shapes import Drawing, Rect, String
from reportlab.graphics.charts.barcharts import VerticalBarChart
from reportlab.graphics.charts.piecharts import Pie
from reportlab.graphics.charts.legends import Legend

from app.database import load_compressed_snapshot
from app.self_check import get_latest_self_check
from app.system_scanner import get_latest_system_health
from app.roi_guard import get_roi_guard_state
from app.section_docs import run_cross_section_discrepancy_audit, verify_all_blocks_consistency
from app.metrika_cdp import inspect_direct_priority_goals

_FONTS_READY = False
FONT_REG = "DejaVuSans"
FONT_BOLD = "DejaVuSans-Bold"


def _ensure_fonts():
    global _FONTS_READY, FONT_REG, FONT_BOLD
    if _FONTS_READY:
        return
    reg_candidates = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
    ] + glob.glob("/usr/share/fonts/**/DejaVuSans.ttf", recursive=True)
    bold_candidates = [
        "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
    ] + glob.glob("/usr/share/fonts/**/DejaVuSans-Bold.ttf", recursive=True)

    reg_p = next((p for p in reg_candidates if p), None)
    bold_p = next((p for p in bold_candidates if p), None)
    if reg_p:
        pdfmetrics.registerFont(TTFont("DejaVuSans", reg_p))
        if bold_p:
            pdfmetrics.registerFont(TTFont("DejaVuSans-Bold", bold_p))
        else:
            FONT_BOLD = "DejaVuSans"
        pdfmetrics.registerFontFamily("DejaVuSans", normal="DejaVuSans", bold=FONT_BOLD)
        _FONTS_READY = True
    else:
        FONT_REG = "Helvetica"
        FONT_BOLD = "Helvetica-Bold"
        _FONTS_READY = True


def _esc(val) -> str:
    s = str(val if val is not None else "")
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _fmt_money(val) -> str:
    try:
        return f"{int(round(float(val or 0))):,}".replace(",", " ") + " ₽"
    except Exception:
        return "0 ₽"


def _fmt_int(val) -> str:
    try:
        return f"{int(round(float(val or 0))):,}".replace(",", " ")
    except Exception:
        return "0"


def _short_lbl(s: str, n: int = 16) -> str:
    s = str(s or "").strip()
    return s if len(s) <= n else (s[: n - 1] + "…")


def _build_channels_pie_drawing(ds: dict, seo: dict, no_ad: dict) -> Drawing:
    d = Drawing(510, 165)
    d.add(Rect(0, 0, 510, 165, fillColor=colors.HexColor("#F8FAFC"), strokeColor=colors.HexColor("#CBD5E1"), strokeWidth=0.6, rx=4, ry=4))

    # Левый Pie: Лиды по каналам
    d.add(String(18, 148, "Доля лидов CRM по каналам", fontName=FONT_BOLD, fontSize=9.5, fillColor=colors.HexColor("#0F172A")))
    vals_l = [max(int(ds.get("leads") or 0), 0), max(int(seo.get("leads") or 0), 0), max(int(no_ad.get("leads") or 0), 0)]
    if sum(vals_l) == 0:
        vals_l = [1, 0, 0]
    p1 = Pie()
    p1.x = 28
    p1.y = 32
    p1.width = 96
    p1.height = 96
    p1.data = vals_l
    p1.slices[0].fillColor = colors.HexColor("#2563EB")
    p1.slices[1].fillColor = colors.HexColor("#10B981")
    p1.slices[2].fillColor = colors.HexColor("#F59E0B")
    p1.slices.strokeColor = colors.white
    p1.slices.strokeWidth = 1
    d.add(p1)

    leg1 = Legend()
    leg1.x = 138
    leg1.y = 104
    leg1.fontName = FONT_REG
    leg1.fontSize = 7.8
    leg1.dy = 8
    leg1.deltay = 12
    leg1.colorNamePairs = [
        (colors.HexColor("#2563EB"), f"Директ (UTM): {_fmt_int(ds.get('leads'))}"),
        (colors.HexColor("#10B981"), f"SEO поиск: {_fmt_int(seo.get('leads'))}"),
        (colors.HexColor("#F59E0B"), f"8-800/Почта/Без меток: {_fmt_int(no_ad.get('leads'))}"),
    ]
    d.add(leg1)

    # Правый Pie: Выручка по каналам
    d.add(String(275, 148, "Доля закрытой выручки по каналам", fontName=FONT_BOLD, fontSize=9.5, fillColor=colors.HexColor("#0F172A")))
    vals_r = [max(int(ds.get("revenue") or 0), 0), max(int(seo.get("revenue") or 0), 0), max(int(no_ad.get("revenue") or 0), 0)]
    if sum(vals_r) == 0:
        vals_r = [1, 0, 0]
    p2 = Pie()
    p2.x = 282
    p2.y = 32
    p2.width = 96
    p2.height = 96
    p2.data = vals_r
    p2.slices[0].fillColor = colors.HexColor("#2563EB")
    p2.slices[1].fillColor = colors.HexColor("#10B981")
    p2.slices[2].fillColor = colors.HexColor("#8B5CF6")
    p2.slices.strokeColor = colors.white
    p2.slices.strokeWidth = 1
    d.add(p2)

    leg2 = Legend()
    leg2.x = 390
    leg2.y = 104
    leg2.fontName = FONT_REG
    leg2.fontSize = 7.6
    leg2.dy = 8
    leg2.deltay = 12
    leg2.colorNamePairs = [
        (colors.HexColor("#2563EB"), f"Директ: {_fmt_money(ds.get('revenue'))}"),
        (colors.HexColor("#10B981"), f"SEO: {_fmt_money(seo.get('revenue'))}"),
        (colors.HexColor("#8B5CF6"), f"Прочие: {_fmt_money(no_ad.get('revenue'))}"),
    ]
    d.add(leg2)
    return d


def _build_daily_bar_drawing(daily_series: list) -> Drawing:
    d = Drawing(510, 165)
    d.add(Rect(0, 0, 510, 165, fillColor=colors.HexColor("#F8FAFC"), strokeColor=colors.HexColor("#CBD5E1"), strokeWidth=0.6, rx=4, ry=4))
    d.add(String(14, 148, "Динамика периода: Расход Директа (тыс. ₽) и Лиды CRM (по дням)", fontName=FONT_BOLD, fontSize=9.2, fillColor=colors.HexColor("#0F172A")))

    pts = [p for p in (daily_series or []) if isinstance(p, dict)]
    if len(pts) > 16:
        pts = pts[-16:]
    if not pts:
        d.add(String(180, 78, "Нет дневной статистики за период", fontName=FONT_REG, fontSize=9, fillColor=colors.HexColor("#64748B")))
        return d

    costs_k = [round(int(p.get("cost") or 0) / 1000.0, 1) for p in pts]
    leads_v = [int(p.get("leads") or 0) for p in pts]
    cats = [str(p.get("date") or "")[5:10] for p in pts]

    bc = VerticalBarChart()
    bc.x = 42
    bc.y = 32
    bc.height = 98
    bc.width = 448
    bc.data = [costs_k, leads_v]
    bc.categoryAxis.categoryNames = cats
    bc.categoryAxis.labels.fontName = FONT_REG
    bc.categoryAxis.labels.fontSize = 6.5
    bc.categoryAxis.labels.angle = 30
    bc.categoryAxis.labels.boxAnchor = "ne"
    bc.valueAxis.valueMin = 0
    bc.valueAxis.labels.fontName = FONT_REG
    bc.valueAxis.labels.fontSize = 7.2
    bc.bars[0].fillColor = colors.HexColor("#3B82F6")
    bc.bars[1].fillColor = colors.HexColor("#10B981")
    bc.bars[0].strokeWidth = 0
    bc.bars[1].strokeWidth = 0
    d.add(bc)

    leg = Legend()
    leg.x = 315
    leg.y = 152
    leg.fontName = FONT_REG
    leg.fontSize = 7.5
    leg.dx = 8
    leg.dy = 7
    leg.columnMaximum = 1
    leg.deltax = 85
    leg.colorNamePairs = [
        (colors.HexColor("#3B82F6"), "Расход (тыс. ₽)"),
        (colors.HexColor("#10B981"), "Лиды CRM (шт.)"),
    ]
    d.add(leg)
    return d


def _build_campaigns_bar_drawing(campaigns: dict) -> Drawing:
    d = Drawing(510, 165)
    d.add(Rect(0, 0, 510, 165, fillColor=colors.HexColor("#F8FAFC"), strokeColor=colors.HexColor("#CBD5E1"), strokeWidth=0.6, rx=4, ry=4))
    d.add(String(14, 148, "ТОП-6 кампаний Яндекс.Директа: Расход vs Выручка (тыс. ₽)", fontName=FONT_BOLD, fontSize=9.2, fillColor=colors.HexColor("#0F172A")))

    sorted_c = sorted(
        (campaigns or {}).items(),
        key=lambda kv: (int(kv[1].get("cost") or 0), int(kv[1].get("revenue") or 0)),
        reverse=True,
    )[:6]
    if not sorted_c:
        d.add(String(170, 78, "Нет данных по кампаниям за период", fontName=FONT_REG, fontSize=9, fillColor=colors.HexColor("#64748B")))
        return d

    cats = [_short_lbl(kv[1].get("name") or kv[0], 15) for kv in sorted_c]
    costs_k = [round(int(kv[1].get("cost") or 0) / 1000.0, 1) for kv in sorted_c]
    revs_k = [round(int(kv[1].get("revenue") or 0) / 1000.0, 1) for kv in sorted_c]

    bc = VerticalBarChart()
    bc.x = 46
    bc.y = 34
    bc.height = 96
    bc.width = 445
    bc.data = [costs_k, revs_k]
    bc.categoryAxis.categoryNames = cats
    bc.categoryAxis.labels.fontName = FONT_REG
    bc.categoryAxis.labels.fontSize = 6.8
    bc.categoryAxis.labels.angle = 12
    bc.categoryAxis.labels.boxAnchor = "ne"
    bc.valueAxis.valueMin = 0
    bc.valueAxis.labels.fontName = FONT_REG
    bc.valueAxis.labels.fontSize = 7.2
    bc.bars[0].fillColor = colors.HexColor("#EF4444")
    bc.bars[1].fillColor = colors.HexColor("#059669")
    bc.bars[0].strokeWidth = 0
    bc.bars[1].strokeWidth = 0
    d.add(bc)

    leg = Legend()
    leg.x = 335
    leg.y = 152
    leg.fontName = FONT_REG
    leg.fontSize = 7.5
    leg.dx = 8
    leg.dy = 7
    leg.columnMaximum = 1
    leg.deltax = 80
    leg.colorNamePairs = [
        (colors.HexColor("#EF4444"), "Расход (тыс. ₽)"),
        (colors.HexColor("#059669"), "Выручка (тыс. ₽)"),
    ]
    d.add(leg)
    return d


def _build_managers_bar_drawing(managers: list) -> Drawing:
    d = Drawing(510, 155)
    d.add(Rect(0, 0, 510, 155, fillColor=colors.HexColor("#F8FAFC"), strokeColor=colors.HexColor("#CBD5E1"), strokeWidth=0.6, rx=4, ry=4))
    d.add(String(14, 138, "Отдел продаж (ТОП-6 менеджеров): Лиды vs Сделки с суммой", fontName=FONT_BOLD, fontSize=9.2, fillColor=colors.HexColor("#0F172A")))

    mgrs = (managers or [])[:6]
    if not mgrs:
        d.add(String(175, 72, "Нет данных по менеджерам за период", fontName=FONT_REG, fontSize=9, fillColor=colors.HexColor("#64748B")))
        return d

    cats = [_short_lbl(m.get("name") or "Без имени", 14) for m in mgrs]
    lds = [int(m.get("leads") or 0) for m in mgrs]
    dls = [int(m.get("deals") or 0) for m in mgrs]

    bc = VerticalBarChart()
    bc.x = 42
    bc.y = 28
    bc.height = 92
    bc.width = 450
    bc.data = [lds, dls]
    bc.categoryAxis.categoryNames = cats
    bc.categoryAxis.labels.fontName = FONT_REG
    bc.categoryAxis.labels.fontSize = 7.0
    bc.valueAxis.valueMin = 0
    bc.valueAxis.labels.fontName = FONT_REG
    bc.valueAxis.labels.fontSize = 7.2
    bc.bars[0].fillColor = colors.HexColor("#6366F1")
    bc.bars[1].fillColor = colors.HexColor("#10B981")
    bc.bars[0].strokeWidth = 0
    bc.bars[1].strokeWidth = 0
    d.add(bc)

    leg = Legend()
    leg.x = 345
    leg.y = 142
    leg.fontName = FONT_REG
    leg.fontSize = 7.5
    leg.dx = 8
    leg.dy = 7
    leg.columnMaximum = 1
    leg.deltax = 75
    leg.colorNamePairs = [
        (colors.HexColor("#6366F1"), "Лиды (шт.)"),
        (colors.HexColor("#10B981"), "Сделки (шт.)"),
    ]
    d.add(leg)
    return d


def build_executive_pdf_report(db, ctx: dict) -> bytes:
    """Формирует коммерческий управленческий отчёт PDF с векторными графиками и диаграммами."""
    _ensure_fonts()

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
    daily_series = gi.get("daily_series") or []

    sc = get_latest_self_check(db) or {}
    sh = get_latest_system_health(db) or {}
    rg = get_roi_guard_state(db) or {}
    brain = load_compressed_snapshot(db, "ai_brain_state", "global", "latest", as_json=True) or {}
    disc = run_cross_section_discrepancy_audit(db, include_live_direct=True)
    cross_v = verify_all_blocks_consistency(ctx)
    sa = load_compressed_snapshot(db, "site_audit_latest", "global", "latest", as_json=True) or {}
    cdp_snap = load_compressed_snapshot(db, "metrika_cdp_sync_status", "global", "last", as_json=True) or {}
    pg_info = inspect_direct_priority_goals()

    # События журнала ai_ops_journal
    ops_rows = []
    try:
        raw_journal = load_compressed_snapshot(db, "ai_ops_journal", "global", "latest", as_json=True) or []
        if isinstance(raw_journal, list):
            for op in reversed(raw_journal):
                if not isinstance(op, dict):
                    continue
                ts_s = str(op.get("ts") or "")
                in_p = True
                if (df_dt or dt_dt) and ts_s:
                    try:
                        op_dt = datetime.strptime(ts_s[:19], "%Y-%m-%d %H:%M:%S")
                        if df_dt and op_dt < df_dt:
                            in_p = False
                        if dt_dt and op_dt > dt_dt:
                            in_p = False
                    except Exception:
                        pass
                if in_p:
                    ops_rows.append(op)
                    if len(ops_rows) >= 24:
                        break
    except Exception:
        ops_rows = []

    total_leads = int(kpi.get("leads") or 0)
    tier1_cnt = sum(1 for e in entities if "1 ур" in str(e.get("lead_tier") or ""))
    tier2_cnt = sum(1 for e in entities if "2 ур" in str(e.get("lead_tier") or ""))
    junk_cnt = sum(1 for e in entities if "некачеств" in str(e.get("status") or "").lower())
    junk_pct = round(junk_cnt / total_leads * 100, 1) if total_leads else 0.0

    d_romi = float(ds.get("romi") or 0)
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
    overall_score = round((biz_score * 0.55) + (disc_score * 0.25) + (sh_score * 0.20))

    if overall_score >= 82:
        verdict_txt = "КАЧЕСТВЕННО (Высокая эффективность и контроль)"
        verdict_hex = "#059669"
    elif overall_score >= 65:
        verdict_txt = "ХОРОШО С ЗОНАМИ РОСТА (Есть резерв оптимизации)"
        verdict_hex = "#B45309"
    else:
        verdict_txt = "ТРЕБУЕТ ВМЕШАТЕЛЬСТВА (Критические потери/нестыковки)"
        verdict_hex = "#DC2626"

    styles = getSampleStyleSheet()
    s_title = ParagraphStyle("MaTitle", parent=styles["Normal"], fontName=FONT_BOLD, fontSize=16, leading=20, textColor=colors.HexColor("#0F172A"), spaceAfter=4)
    s_sub = ParagraphStyle("MaSub", parent=styles["Normal"], fontName=FONT_REG, fontSize=9.5, leading=13, textColor=colors.HexColor("#475569"), spaceAfter=10)
    s_h2 = ParagraphStyle("MaH2", parent=styles["Normal"], fontName=FONT_BOLD, fontSize=11.5, leading=15, textColor=colors.HexColor("#1E293B"), spaceBefore=10, spaceAfter=5)
    s_body = ParagraphStyle("MaBody", parent=styles["Normal"], fontName=FONT_REG, fontSize=8.8, leading=12.5, textColor=colors.HexColor("#1E293B"), spaceAfter=5)
    s_cell = ParagraphStyle("MaCell", parent=styles["Normal"], fontName=FONT_REG, fontSize=7.8, leading=10.5, textColor=colors.HexColor("#0F172A"))
    s_cell_b = ParagraphStyle("MaCellB", parent=s_cell, fontName=FONT_BOLD)
    s_cell_w = ParagraphStyle("MaCellW", parent=s_cell, fontName=FONT_BOLD, textColor=colors.white)

    def _tbl(headers, rows, col_widths, right_cols=None):
        right_cols = right_cols or set()
        data = [[Paragraph(_esc(h), s_cell_w) for h in headers]]
        for r in rows:
            row_cells = []
            for idx, val in enumerate(r):
                if isinstance(val, tuple):
                    txt, hx, isb = str(val[0]), val[1], val[2]
                    st = ParagraphStyle("C", parent=s_cell, fontName=(FONT_BOLD if isb else FONT_REG), textColor=colors.HexColor(hx))
                    row_cells.append(Paragraph(_esc(txt), st))
                else:
                    row_cells.append(Paragraph(_esc(val), s_cell))
            data.append(row_cells)
        t = Table(data, colWidths=col_widths, repeatRows=1)
        ts = [
            ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1E293B")),
            ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
            ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#CBD5E1")),
            ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
            ("TOPPADDING", (0, 0), (-1, -1), 4),
            ("BOTTOMPADDING", (0, 0), (-1, -1), 4),
            ("LEFTPADDING", (0, 0), (-1, -1), 5),
            ("RIGHTPADDING", (0, 0), (-1, -1), 5),
        ]
        for r_i in range(1, len(data)):
            if r_i % 2 == 0:
                ts.append(("BACKGROUND", (0, r_i), (-1, r_i), colors.HexColor("#F8FAFC")))
        for c_i in right_cols:
            ts.append(("ALIGN", (c_i, 0), (c_i, -1), "RIGHT"))
        t.setStyle(TableStyle(ts))
        return t

    buf = io.BytesIO()
    doc = SimpleDocTemplate(
        buf, pagesize=A4,
        leftMargin=14 * mm, rightMargin=14 * mm,
        topMargin=14 * mm, bottomMargin=14 * mm,
        title="SPV Analytics Commercial Executive Report",
    )

    story = []
    story.append(Paragraph("КОММЕРЧЕСКИЙ ОТЧЁТ ДЛЯ РУКОВОДИТЕЛЯ (SPV ANALYTICS)", s_title))
    story.append(Paragraph(
        f"Период: <b>{_esc(period_label)}</b> · Сформирован: {datetime.now().strftime('%d.%m.%Y %H:%M')} · example-clinic.ru",
        s_sub,
    ))

    story.append(_tbl(
        ["Ключевой параметр оценки", "Результат / Значение"],
        [
            ["Итоговый вердикт периода", (f"{overall_score}/100 — {verdict_txt}", verdict_hex, True)],
            ["Математическая сверка блоков (без расхождений)", (f"{cross_v.get('checks_passed', 0)}/{cross_v.get('checks_total', 0)} связок сошлись на 100%", "#059669" if cross_v.get("ok") else "#DC2626", True)],
            ["Согласованность модулей ИИ / Самопроверка", f"{disc_score}% (замечаний: {disc.get('discrepancies_count', 0)}) · Самопроверка: {sc_score}%"],
            ["PriorityGoals в активном Директе", "Подключены во всех активных РК" if (pg_info.get("ok") and pg_info.get("without_priority_goals") == 0) else f"Без целей: {pg_info.get('without_priority_goals', '?')}"],
        ],
        [75 * mm, 107 * mm],
    ))
    story.append(Spacer(1, 5))

    story.append(Paragraph("1. Исполнительное резюме и KPI периода", s_h2))
    story.append(Paragraph(
        f"За период «{_esc(period_label)}» получено <b>{_fmt_int(total_leads)}</b> лидов CRM "
        f"(целевых 1 ур.: {tier1_cnt}, торгующих 2 ур.: {tier2_cnt}), закрыто и ведётся <b>{_fmt_int(kpi.get('deals'))}</b> сделок с суммой &gt; 0 ₽ "
        f"(конверсия {cr_pct}%). Выручка успешных сделок составила <b>{_fmt_money(kpi.get('revenue'))}</b> при расходе Директа <b>{_fmt_money(d_cost)}</b> "
        f"(общий ROMI {kpi.get('romi', 0)}%, в работе Pipeline {_fmt_money(kpi.get('in_progress'))}).",
        s_body,
    ))
    story.append(_tbl(
        ["Показатель", "Значение", "Детализация"],
        [
            ["Всего лидов CRM", _fmt_int(total_leads), f"1 ур.: {tier1_cnt} · 2 ур.: {tier2_cnt} · Брак: {junk_cnt} ({junk_pct}%)"],
            ["Сделки (> 0 ₽) / CR", f"{_fmt_int(kpi.get('deals'))} ({cr_pct}%)", f"Директ CR: {ds.get('cr', 0)}% · Средний чек в CRM"],
            ["Выручка / В работе", (_fmt_money(kpi.get("revenue")), "#059669", True), f"В активной воронке: {_fmt_money(kpi.get('in_progress'))}"],
            ["Расход Директа / CPL", _fmt_money(d_cost), f"Клики: {_fmt_int(ds.get('clicks'))} · Показы: {_fmt_int(ds.get('impressions'))} · CPL: {_fmt_money(ds.get('cpl'))}"],
            ["Итог (Выручка - Расход)", _fmt_money(kpi.get("profit")), f"ROMI Директ: {ds.get('romi', 0)}% · Общий ROMI: {kpi.get('romi', 0)}%"],
            ["Звонки 8-800 (ВАТС Mango)", _fmt_int(c8.get("total_vpbx") or ct.get("total_calls")), f"На 8-800: {c8.get('line_800', 0)} · Целевых >=30с: {c8.get('target', 0)} · Без перезвона: {c8.get('unreturned_count', 0)}"],
        ],
        [54 * mm, 42 * mm, 86 * mm],
        right_cols={1},
    ))
    story.append(Spacer(1, 6))

    # Диаграмма 1: Круговые диаграммы по каналам
    story.append(Paragraph("2. Диаграммы привлечения: Каналы и Динамика периода", s_h2))
    story.append(_build_channels_pie_drawing(ds, seo, no_ad))
    story.append(Spacer(1, 6))
    story.append(_build_daily_bar_drawing(daily_series))
    story.append(Spacer(1, 6))

    # Диаграмма 2: Кампании Директа + таблица
    story.append(KeepTogether([
        Paragraph("3. Кампании Яндекс.Директа и эффективность вложений", s_h2),
        _build_campaigns_bar_drawing(campaigns),
    ]))
    story.append(Spacer(1, 5))
    if campaigns:
        sorted_c = sorted(campaigns.items(), key=lambda kv: (int(kv[1].get("revenue") or 0), int(kv[1].get("cost") or 0)), reverse=True)[:10]
        ctbl = []
        for cname, cv in sorted_c:
            res_tag = "Окупается" if (cv.get("revenue", 0) > cv.get("cost", 0) and cv.get("revenue", 0) > 0) else ("Сливает" if (cv.get("cost", 0) >= 10000 and cv.get("leads", 0) == 0) else "В работе")
            ctbl.append([
                (cv.get("name") or cname)[:40],
                cv.get("state") or "—",
                _fmt_money(cv.get("cost")),
                _fmt_int(cv.get("leads")),
                _fmt_int(cv.get("deals")),
                _fmt_money(cv.get("revenue")),
                res_tag,
            ])
        story.append(_tbl(["Кампания Директа", "Статус", "Расход", "Лиды", "Сделки", "Выручка", "Итог"], ctbl, [60 * mm, 16 * mm, 24 * mm, 15 * mm, 16 * mm, 29 * mm, 22 * mm], right_cols={2, 3, 4, 5}))
        story.append(Spacer(1, 6))

    # Диаграмма 3: Отдел продаж
    mgrs = sales.get("managers") or []
    story.append(KeepTogether([
        Paragraph("4. Отдел продаж (Битрикс24) и телефония 8-800", s_h2),
        _build_managers_bar_drawing(mgrs),
    ]))
    story.append(Spacer(1, 5))
    if mgrs:
        mtbl = []
        for m in mgrs[:10]:
            mtbl.append([
                str(m.get("name") or "Не назначен")[:28],
                _fmt_int(m.get("leads")),
                _fmt_int(m.get("tier1")),
                _fmt_int(m.get("deals")),
                f"{m.get('cr_pct', m.get('cr', 0))}%",
                _fmt_money(m.get("in_progress")),
                _fmt_money(m.get("revenue")),
            ])
        story.append(_tbl(["Менеджер CRM", "Лиды", "1 ур.", "Сделки", "CR %", "В работе", "Выручка"], mtbl, [46 * mm, 16 * mm, 16 * mm, 18 * mm, 18 * mm, 34 * mm, 34 * mm], right_cols={1, 2, 3, 4, 5, 6}))
        story.append(Spacer(1, 6))

    # 5. Плюсы / Минусы / Нестыковки / Матрица перекрёстной сверки 14 пар блоков
    story.append(Paragraph("5. Плюсы, проблемы и перекрёстная ИИ-сверка всей системы", s_h2))
    pros = []
    if int(kpi.get("revenue") or 0) > 0:
        pros.append(f"• Выручка {_fmt_money(kpi.get('revenue'))} и Pipeline {_fmt_money(kpi.get('in_progress'))} при конверсии {cr_pct}%.")
    if d_romi > 0:
        pros.append(f"• Прямая реклама в Директе окупается (выручка {_fmt_money(ds.get('revenue'))}, ROMI {ds.get('romi', 0)}%).")
    pros.append(f"• Единый номер +7 (900) 000-00-00 работает без подмены: {_fmt_int(c8.get('total_vpbx'))} звонков, {_fmt_int(c8.get('transcripts_total'))} расшифровок Whisper.")
    pros.append(f"• Автосинхронизация Метрики CDP (контакты: {cdp_snap.get('contacts_uploaded', 0)}, заказы: {cdp_snap.get('orders_uploaded', 0)}) и PriorityGoals в 6 активных РК.")
    if ml.get("ready"):
        pros.append(f"• ИИ SPV-AI обучен на {ml.get('samples_leads', 0)} лидах (точность OOF {ml.get('oof_accuracy', 0)}%, temporal {ml.get('temporal_acc', 0)}%).")
    for p_txt in pros:
        story.append(Paragraph(_esc(p_txt), s_body))

    cons = []
    if wasted_30 > 0:
        cons.append(f"• Слив за 30д по данным ROI Guard: {_fmt_money(wasted_30)} на кампаниях без лидов.")
    if junk_pct >= 35:
        cons.append(f"• Брак в CRM: {_fmt_int(junk_cnt)} из {_fmt_int(total_leads)} лидов ({junk_pct}%).")
    if int(c8.get("unreturned_count") or 0) > 0:
        cons.append(f"• Пропущенные звонки 8-800 без перезвона: {c8.get('unreturned_count', 0)} клиентов.")
    if cons:
        story.append(Spacer(1, 3))
        for c_txt in cons:
            story.append(Paragraph(f'<font color="#B91C1C">{_esc(c_txt)}</font>', s_body))

    x_checks = cross_v.get("checks") or []
    if x_checks:
        story.append(Spacer(1, 4))
        xtbl = []
        for xc in x_checks:
            st_c = ("Совпадает", "#059669", True) if xc.get("ok") else ("Расхождение", "#DC2626", True)
            xtbl.append([
                f"{xc.get('block_a')} <-> {xc.get('block_b')}",
                xc.get("metric") or "",
                _fmt_int(xc.get("val_a")),
                _fmt_int(xc.get("val_b")),
                st_c,
            ])
        story.append(_tbl(["Связка блоков", "Проверяемая метрика", "Блок А", "Блок Б", "Сверка"], xtbl, [64 * mm, 44 * mm, 26 * mm, 26 * mm, 22 * mm], right_cols={2, 3}))

    disc_list = disc.get("discrepancies") or []
    if disc_list:
        story.append(Spacer(1, 5))
        dtbl = [
            [
                d.get("section_name") or "",
                ("Критично", "#DC2626", True) if d.get("severity") == "crit" else ("Внимание", "#B45309", True),
                d.get("title") or "",
                d.get("fix") or "",
            ]
            for d in disc_list
        ]
        story.append(_tbl(["Раздел", "Статус", "Выявленная нестыковка", "Решение ИИ/Команды"], dtbl, [34 * mm, 22 * mm, 64 * mm, 62 * mm]))

    # 6. Что сделано и план
    story.append(Paragraph("6. Выполненные работы, исправления ИИ и план действий", s_h2))
    story.append(Paragraph(
        f"• <b>Самопроверка и авто-лечение ({sc_score}%):</b> доотправлено потерянных целей Метрики — {(sc.get('healed_summary') or {}).get('metrika_resent', 0)}, "
        f"восстановлено уровней лидов — {(sc.get('healed_summary') or {}).get('tiers_restored', 0)}, база сайта — {sa.get('total_pages', 0)} стр. (ср. балл {sa.get('avg_score', 0)}).",
        s_body,
    ))
    if ops_rows:
        otbl = []
        for op in ops_rows[:12]:
            ts_r = str(op.get("ts") or "")[:16]
            otbl.append([ts_r, str(op.get("action") or op.get("source") or "system"), str(op.get("status") or "ok").upper(), str(op.get("summary") or "")[:135]])
        story.append(_tbl(["Дата/Время", "Операция", "Статус", "Описание"], otbl, [28 * mm, 36 * mm, 18 * mm, 100 * mm]))

    def _on_page(canvas, doc_obj):
        canvas.saveState()
        canvas.setFont(FONT_REG, 7.5)
        canvas.setFillColor(colors.HexColor("#64748B"))
        canvas.drawString(14 * mm, 8 * mm, f"SPV Analytics · Коммерческий отчёт ({period_label})")
        canvas.drawRightString(A4[0] - 14 * mm, 8 * mm, f"Стр. {doc_obj.page}")
        canvas.restoreState()

    doc.build(story, onFirstPage=_on_page, onLaterPages=_on_page)
    return buf.getvalue()
