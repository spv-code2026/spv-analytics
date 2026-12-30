import io
import re
import zipfile
from datetime import datetime
from xml.sax.saxutils import escape

from app.database import Event, DirectStat

_ILLEGAL_XML_RE = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f]")


def _xml_clean(val) -> str:
    s = str(val if val is not None else "")
    s = _ILLEGAL_XML_RE.sub("", s)
    return escape(s)


def _col_letter(idx_1: int) -> str:
    res = ""
    n = idx_1
    while n > 0:
        n, rem = divmod(n - 1, 26)
        res = chr(65 + rem) + res
    return res


def _cell_str(ref: str, val, style: int = 0) -> str:
    txt = _xml_clean(val)
    return f'<c r="{ref}" t="inlineStr" s="{style}"><is><t xml:space="preserve">{txt}</t></is></c>'


def _cell_num(ref: str, val, style: int = 2) -> str:
    try:
        n = int(round(float(val or 0)))
    except Exception:
        n = 0
    return f'<c r="{ref}" t="n" s="{style}"><v>{n}</v></c>'


def _build_sheet_xml(headers: list, rows: list, col_widths: list, num_cols: set, text_force_cols: set) -> str:
    parts = [
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>',
        '<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">',
        '<sheetViews><sheetView workbookViewId="0"><pane ySplit="1" topLeftCell="A2" activePane="bottomLeft" state="frozen"/></sheetView></sheetViews>',
        '<sheetFormatPr defaultRowHeight="18"/>',
        '<cols>',
    ]
    for idx, w in enumerate(col_widths, 1):
        parts.append(f'<col min="{idx}" max="{idx}" width="{w}" customWidth="1"/>')
    parts.append('</cols><sheetData>')

    # Header row
    h_cells = []
    for c_i, h in enumerate(headers, 1):
        h_cells.append(_cell_str(f"{_col_letter(c_i)}1", h, style=1))
    parts.append(f'<row r="1" ht="24" customHeight="1">{"".join(h_cells)}</row>')

    # Data rows
    for r_idx, row in enumerate(rows, 2):
        r_cells = []
        for c_i, val in enumerate(row, 1):
            ref = f"{_col_letter(c_i)}{r_idx}"
            if c_i in num_cols:
                r_cells.append(_cell_num(ref, val, style=2))
            elif c_i in text_force_cols:
                r_cells.append(_cell_str(ref, val, style=3))
            else:
                r_cells.append(_cell_str(ref, val, style=0))
        parts.append(f'<row r="{r_idx}">{"".join(r_cells)}</row>')

    last_col = _col_letter(max(len(headers), 1))
    last_row = max(len(rows) + 1, 1)
    parts.append(f'</sheetData><autoFilter ref="A1:{last_col}{last_row}"/></worksheet>')
    return "".join(parts)


def build_ma_analytics_xlsx(db, translate_status_fn, clean_utm_content_fn) -> bytes:
    db_events = db.query(Event).order_by(Event.id.asc()).all()

    headers_1 = [
        "Дата и время", "Тип", "ID в CRM", "Название", "Точка входа",
        "Уровень лида", "Статус", "Сумма (₽)", "ID Клиента", "YCLID",
        "Статус отправки", "Источник", "Канал", "Кампания", "Объявление", "Запрос",
    ]
    widths_1 = [20, 10, 11, 38, 24, 18, 22, 14, 23, 23, 24, 14, 12, 18, 28, 30]
    rows_1 = []

    leads_cnt, deals_cnt, won_cnt, won_sum, cid_cnt, yclid_cnt = 0, 0, 0, 0, 0, 0
    for r in db_events:
        c_id = str(r.client_id or "").strip()
        if c_id == "Нет":
            c_id = ""
        y_id = str(r.yclid or "").strip()
        st_ru = translate_status_fn(r.status)
        amt = int(r.amount or 0)
        if r.entity_type == "Лид":
            leads_cnt += 1
        elif r.entity_type == "Сделка":
            deals_cnt += 1
            if "успеш" in st_ru.lower():
                won_cnt += 1
                won_sum += amt
        if c_id:
            cid_cnt += 1
        if y_id:
            yclid_cnt += 1

        rows_1.append([
            r.time or "",
            r.entity_type or "",
            r.entity_id or "",
            r.title or "",
            r.entry_channel or "",
            r.lead_tier or "",
            st_ru,
            amt,
            c_id,
            y_id,
            r.metrika_status or "",
            r.utm_source or "",
            r.utm_medium or "",
            r.utm_campaign or "",
            clean_utm_content_fn(r.utm_content),
            r.utm_term or "",
        ])

    sheet1_xml = _build_sheet_xml(headers_1, rows_1, widths_1, num_cols={8}, text_force_cols={3, 9, 10})

    # Лист 2: Сводка
    d_rows = db.query(DirectStat).all()
    d_clicks = sum(int(x.clicks or 0) for x in d_rows)
    d_cost = sum(int(x.cost or 0) for x in d_rows)
    headers_2 = ["Показатель", "Значение", "Примечание"]
    widths_2 = [36, 18, 52]
    rows_2 = [
        ["Дата формирования отчёта", datetime.now().strftime("%d.%m.%Y %H:%M:%S"), "Выгрузка SPV Analytics"],
        ["Всего записей событий (Event)", len(db_events), "Полная история изменений статусов лидов и сделок"],
        ["Записей по лидам", leads_cnt, "Лиды Битрикс24"],
        ["Записей по сделкам (сумма > 0)", deals_cnt, "Сделки Битрикс24 с ненулевой суммой"],
        ["Успешных сделок (записи)", won_cnt, "Сделки со статусом «Сделка успешна»"],
        ["Сумма успешных сделок (₽)", won_sum, "По записям в выгрузке"],
        ["Событий с ClientID Метрики", cid_cnt, "Длинные числовые ID сохранены как текст без E+18"],
        ["Событий с YCLID", yclid_cnt, "ID кликов Яндекс.Директа"],
        ["Кликов Яндекс.Директа (в БД)", d_clicks, "Сумма по таблице DirectStat"],
        ["Расход Яндекс.Директа (₽, в БД)", d_cost, "Сумма по таблице DirectStat"],
    ]
    sheet2_xml = _build_sheet_xml(headers_2, rows_2, widths_2, num_cols=set(), text_force_cols={2})

    content_types = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
        '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
        '<Default Extension="xml" ContentType="application/xml"/>'
        '<Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>'
        '<Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>'
        '<Override PartName="/xl/styles.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.styles+xml"/>'
        '</Types>'
    )
    root_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>'
        '</Relationships>'
    )
    wb_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" '
        'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
        '<sheets>'
        '<sheet name="События CRM" sheetId="1" r:id="rId1"/>'
        '<sheet name="Сводка" sheetId="2" r:id="rId2"/>'
        '</sheets></workbook>'
    )
    wb_rels = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">'
        '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>'
        '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/>'
        '<Relationship Id="rId3" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/styles" Target="styles.xml"/>'
        '</Relationships>'
    )
    styles_xml = (
        '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
        '<styleSheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">'
        '<fonts count="2">'
        '<font><sz val="11"/><name val="Calibri"/></font>'
        '<font><b/><sz val="11"/><color rgb="FFFFFFFF"/><name val="Calibri"/></font>'
        '</fonts>'
        '<fills count="3">'
        '<fill><patternFill patternType="none"/></fill>'
        '<fill><patternFill patternType="gray125"/></fill>'
        '<fill><patternFill patternType="solid"><fgColor rgb="FF1E293B"/></patternFill></fill>'
        '</fills>'
        '<borders count="2">'
        '<border><left/><right/><top/><bottom/><diagonal/></border>'
        '<border><left style="thin"><color rgb="FFCBD5E1"/></left><right style="thin"><color rgb="FFCBD5E1"/></right><top style="thin"><color rgb="FFCBD5E1"/></top><bottom style="thin"><color rgb="FFCBD5E1"/></bottom><diagonal/></border>'
        '</borders>'
        '<cellStyleXfs count="1"><xf numFmtId="0" fontId="0" fillId="0" borderId="0"/></cellStyleXfs>'
        '<cellXfs count="4">'
        '<xf numFmtId="0" fontId="0" fillId="0" borderId="0" xfId="0"/>'
        '<xf numFmtId="0" fontId="1" fillId="2" borderId="1" xfId="0" applyFont="1" applyFill="1" applyBorder="1"><alignment vertical="center"/></xf>'
        '<xf numFmtId="3" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"><alignment horizontal="right"/></xf>'
        '<xf numFmtId="49" fontId="0" fillId="0" borderId="0" xfId="0" applyNumberFormat="1"/>'
        '</cellXfs>'
        '</styleSheet>'
    )

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("[Content_Types].xml", content_types)
        zf.writestr("_rels/.rels", root_rels)
        zf.writestr("xl/workbook.xml", wb_xml)
        zf.writestr("xl/_rels/workbook.xml.rels", wb_rels)
        zf.writestr("xl/styles.xml", styles_xml)
        zf.writestr("xl/worksheets/sheet1.xml", sheet1_xml)
        zf.writestr("xl/worksheets/sheet2.xml", sheet2_xml)
    return buf.getvalue()
