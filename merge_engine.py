"""
merge_engine.py - accurate, self-verifying spreadsheet merge engine.

Design rules (these are what make the output trustworthy):

1. Values are copied exactly as the source stores them.
   - Text stays text (so "00123" keeps its leading zeros).
   - Numbers stay numbers, dates stay real dates, blanks stay blank.
   - Headers keep every character, including %, Rs/₹, #, & and @.
2. Nothing is changed silently. Every row that is not copied (blank rows,
   repeated header rows, optional "Total" rows) is counted and reported.
3. Every merge is verified before it is offered for download:
   - rows in source == rows in output, per file and per sheet;
   - every non-empty source cell appears in the output, in the same row,
     under the same column (checked with a per-row fingerprint);
   - the total of every numeric column matches the source total;
   - the saved .xlsx file is re-opened and compared cell by cell with
     what was meant to be written.

Supported inputs (detected from the file *content*, not only the name):
  .xlsx .xlsm .xltx .xltm   Excel workbook / macro / template (Office Open XML)
  .xlsb                     Excel binary workbook
  .xls                      Excel 97-2003 workbook (also the HTML and XML
                            "fake .xls" files exported by banks, ERPs, Tally...)
  .xml                      Excel 2003 XML spreadsheet
  .ods                      OpenDocument spreadsheet (LibreOffice, Google Sheets)
  .csv .tsv .txt            Delimited text (delimiter and encoding auto-detected)
"""

import csv
import datetime as dt
import io
import math
import os
import re
import struct
import unicodedata
import zipfile
import xml.etree.ElementTree as ET
from collections import Counter, OrderedDict
from difflib import SequenceMatcher

from openpyxl import Workbook, load_workbook
from openpyxl.cell import WriteOnlyCell
from openpyxl.cell.cell import ILLEGAL_CHARACTERS_RE
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.styles.numbers import BUILTIN_FORMATS, is_date_format
from openpyxl.utils import get_column_letter
from openpyxl.utils.datetime import CALENDAR_MAC_1904, WINDOWS_EPOCH, from_excel

SUPPORTED_EXTENSIONS = (
    'xlsx', 'xlsm', 'xltx', 'xltm', 'xlsb', 'xls', 'xml', 'ods', 'csv', 'tsv', 'txt',
)

SOURCE_FILE_COL = 'Source_File'
SOURCE_SHEET_COL = 'Source_Sheet'

# Workbooks up to this size are fully loaded, which lets us read merged
# header cells and detect formulas that have no saved result.
FULL_LOAD_LIMIT = 8 * 1024 * 1024
EXCEL_MAX_ROWS = 1048576
EXCEL_MAX_COLS = 16384
EXCEL_MAX_TEXT = 32767

DATE_FORMAT = 'dd-mm-yyyy'
DATETIME_FORMAT = 'dd-mm-yyyy hh:mm:ss'
TIME_FORMAT = 'hh:mm:ss'

HEADER_SCAN_ROWS = 30
TOTAL_ROW_RE = re.compile(r'^\s*(grand\s*|sub\s*-?\s*)?totals?\b', re.IGNORECASE)
PLAIN_NUMBER_RE = re.compile(r'^[+-]?(\d+)(\.\d+)?$')
SCI_NUMBER_RE = re.compile(r'^[+-]?\d+(\.\d+)?[eE][+-]?\d+$')
WESTERN_GROUPED_RE = re.compile(r'^[+-]?\d{1,3}(,\d{3})+(\.\d+)?$')
INDIAN_GROUPED_RE = re.compile(r'^[+-]?\d{1,2}(,\d{2})*,\d{3}(\.\d+)?$')
ISO_DATE_RE = re.compile(r'^(\d{4})-(\d{2})-(\d{2})(?:[ T](\d{2}):(\d{2})(?::(\d{2}))?)?$')

XLS_ERROR_TEXT = {0x00: '#NULL!', 0x07: '#DIV/0!', 0x0F: '#VALUE!', 0x17: '#REF!',
                  0x1D: '#NAME?', 0x24: '#NUM!', 0x2A: '#N/A', 0x2B: '#GETTING_DATA'}


class FileReadError(Exception):
    """A file could not be read. The message is safe to show to the user."""


# --------------------------------------------------------------------------
# Small helpers
# --------------------------------------------------------------------------

def is_blank(value):
    return value is None or (isinstance(value, str) and value.strip() == '')


def _is_number(value):
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _tidy_number(value):
    """Integral floats from .xls/.xlsb/.ods become ints (same value, cleaner)."""
    if isinstance(value, float):
        if math.isnan(value) or math.isinf(value):
            return None
        if value.is_integer() and abs(value) < 2 ** 53:
            return int(value)
    return value


def normalize_key(name):
    """Key used to decide that two headers are the same column.

    Only differences that never change meaning are ignored: upper/lower case,
    extra spaces, underscores vs spaces, and a trailing '.' or ':'.
    """
    text = unicodedata.normalize('NFKC', str(name)).casefold()
    text = re.sub(r'[\s_]+', ' ', text).strip()
    text = text.rstrip('.:').strip()
    return text


def _header_text(value):
    """Display text for a header cell, keeping every character."""
    if value is None:
        return ''
    if isinstance(value, bool):
        return 'TRUE' if value else 'FALSE'
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if isinstance(value, dt.datetime):
        if value.time() == dt.time(0, 0):
            return value.strftime('%d-%m-%Y')
        return value.strftime('%d-%m-%Y %H:%M:%S')
    if isinstance(value, dt.date):
        return value.strftime('%d-%m-%Y')
    text = str(value)
    return re.sub(r'\s+', ' ', text).strip()


def _is_texty(value):
    """True for a cell that reads like a label (text that is not a number)."""
    if not isinstance(value, str):
        return False
    text = value.strip()
    if not text:
        return False
    plain = text.replace(',', '')
    return not (PLAIN_NUMBER_RE.match(plain) or SCI_NUMBER_RE.match(plain))


def convert_text_value(text, delimiter=','):
    """Turn a cell read from a text file (CSV, HTML table...) into a value.

    Conversions are only made when they are lossless:
      - '' -> blank
      - '1500', '-12.75', '1,500.00', '1,23,456' -> number
        (but NOT '00123', NOT numbers with more than 15 digits)
      - '2024-03-31' / '2024-03-31 14:05' -> date
    Everything else is kept as the exact original text.
    """
    if text is None:
        return None
    if text == '' or text.strip() == '':
        return None
    s = text.strip()
    candidate = None
    if PLAIN_NUMBER_RE.match(s):
        candidate = s
    elif delimiter != ';' and (WESTERN_GROUPED_RE.match(s) or INDIAN_GROUPED_RE.match(s)):
        candidate = s.replace(',', '')
    if candidate is not None:
        m = PLAIN_NUMBER_RE.match(candidate)
        int_part = m.group(1)
        frac_part = m.group(2) or ''
        if len(int_part) > 1 and int_part.startswith('0'):
            return text  # leading zero: a code, keep as text
        digits = len(int_part.lstrip('0')) + len(frac_part[1:] if frac_part else '')
        if digits > 15:
            return text  # Excel would lose precision; keep as text
        if frac_part:
            return float(candidate)
        return int(candidate)
    m = ISO_DATE_RE.match(s)
    if m:
        try:
            y, mo, d = int(m.group(1)), int(m.group(2)), int(m.group(3))
            if m.group(4) is not None:
                return dt.datetime(y, mo, d, int(m.group(4)), int(m.group(5)), int(m.group(6) or 0))
            return dt.datetime(y, mo, d)
        except ValueError:
            return text
    return text


def _excel_safe(value):
    """Apply the only changes Excel forces on us (reported to the user)."""
    if isinstance(value, str):
        cleaned = ILLEGAL_CHARACTERS_RE.sub('', value)
        if len(cleaned) > EXCEL_MAX_TEXT:
            cleaned = cleaned[:EXCEL_MAX_TEXT]
        return cleaned
    if isinstance(value, dt.datetime) and value.tzinfo is not None:
        return value.replace(tzinfo=None)
    return value


def canon(value):
    """Comparable form of a cell value (used by the verification checks)."""
    if value is None:
        return None
    vtype = type(value)
    if vtype is str:
        return ('s', value)
    if vtype is int or vtype is float:
        return ('n', float(value))
    if isinstance(value, bool):
        return ('b', value)
    if isinstance(value, (int, float)):
        return ('n', float(value))
    if isinstance(value, dt.datetime):
        ms = round(value.microsecond / 1000.0)
        base = value.replace(microsecond=0) + dt.timedelta(milliseconds=ms)
        return ('d', base.isoformat())
    if isinstance(value, dt.date):
        return ('d', dt.datetime(value.year, value.month, value.day).isoformat())
    if isinstance(value, dt.time):
        secs = value.hour * 3600 + value.minute * 60 + value.second + value.microsecond / 1e6
        return ('t', round(secs, 3))
    if isinstance(value, dt.timedelta):
        return ('td', round(value.total_seconds(), 3))
    return ('s', str(value))


def display_value(value):
    """JSON-friendly value for the on-screen preview."""
    if value is None:
        return ''
    if isinstance(value, bool):
        return 'TRUE' if value else 'FALSE'
    if isinstance(value, dt.datetime):
        if value.time() == dt.time(0, 0):
            return value.strftime('%d-%m-%Y')
        return value.strftime('%d-%m-%Y %H:%M:%S')
    if isinstance(value, dt.date):
        return value.strftime('%d-%m-%Y')
    if isinstance(value, dt.time):
        return value.strftime('%H:%M:%S')
    if isinstance(value, dt.timedelta):
        return str(value)
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return ''
    return value


# --------------------------------------------------------------------------
# Raw sheet container
# --------------------------------------------------------------------------

class RawSheet:
    """A sheet exactly as read: a grid of native values (row/col 0-based)."""

    def __init__(self, name, rows, formats=None, merges=None, hidden=False):
        self.name = name
        self.rows = rows          # list of lists of values
        self.formats = formats    # parallel list of lists of number formats, or None
        self.merges = merges or []  # (min_row, min_col, max_row, max_col), 0-based
        self.hidden = hidden
        self.notes = []

    def cell(self, r, c):
        if r < len(self.rows) and c < len(self.rows[r]):
            return self.rows[r][c]
        return None

    def fmt(self, r, c):
        if self.formats is None or r >= len(self.formats) or c >= len(self.formats[r]):
            return None
        return self.formats[r][c]


def _append_row(rows, formats, values, fmts=None):
    end = len(values)
    while end and values[end - 1] is None:
        end -= 1
    rows.append(list(values[:end]))
    if formats is not None:
        formats.append(list(fmts[:end]) if fmts is not None else [None] * end)


# --------------------------------------------------------------------------
# Format detection
# --------------------------------------------------------------------------

def detect_format(path):
    with open(path, 'rb') as fh:
        head = fh.read(4096)
    if not head:
        raise FileReadError('The file is empty.')
    if head.startswith(b'PK\x03\x04'):
        try:
            with zipfile.ZipFile(path) as zf:
                names = set(zf.namelist())
                if 'xl/workbook.bin' in names:
                    return 'xlsb'
                if 'xl/workbook.xml' in names:
                    return 'ooxml'
                if '[Content_Types].xml' in names and \
                        b'spreadsheetml' in zf.read('[Content_Types].xml'):
                    return 'ooxml_other'
                if 'mimetype' in names:
                    mime = zf.read('mimetype').decode('ascii', 'ignore')
                    if 'opendocument.spreadsheet' in mime:
                        return 'ods'
        except zipfile.BadZipFile:
            raise FileReadError('The file is damaged (it is not a valid Excel/ZIP file).')
        raise FileReadError('This ZIP file is not an Excel or OpenDocument spreadsheet.')
    if head.startswith(b'\xD0\xCF\x11\xE0\xA1\xB1\x1A\xE1'):
        return 'xls'
    text = _decode_head(head).lstrip('﻿ \t\r\n').lower()
    if text.startswith('<'):
        if 'urn:schemas-microsoft-com:office:spreadsheet' in text:
            return 'spreadsheetml'
        if '<html' in text or '<table' in text or '<!doctype html' in text:
            return 'html'
        # Could be an XML spreadsheet whose namespace is further down
        with open(path, 'rb') as fh:
            more = _decode_head(fh.read(65536)).lower()
        if 'urn:schemas-microsoft-com:office:spreadsheet' in more:
            return 'spreadsheetml'
        if '<table' in more:
            return 'html'
        raise FileReadError('This XML file is not an Excel spreadsheet.')
    return 'text'


def _decode_head(raw):
    if raw.startswith(b'\xff\xfe') or raw.startswith(b'\xfe\xff'):
        return raw.decode('utf-16', 'ignore')
    return raw.decode('utf-8', 'ignore')


def read_file(path, filename):
    """Read any supported file into a list of RawSheet objects."""
    kind = detect_format(path)
    try:
        if kind == 'ooxml':
            return _read_ooxml(path), kind
        if kind == 'ooxml_other':
            return _read_ooxml_openpyxl(path), kind
        if kind == 'xlsb':
            return _read_xlsb(path), kind
        if kind == 'xls':
            return _read_xls(path), kind
        if kind == 'ods':
            return _read_ods(path), kind
        if kind == 'html':
            return _read_html(path), kind
        if kind == 'spreadsheetml':
            return _read_spreadsheetml(path), kind
        return _read_text(path, filename), kind
    except FileReadError:
        raise
    except Exception as exc:  # pragma: no cover - defensive
        raise FileReadError(f'Could not read this file ({type(exc).__name__}: {str(exc)[:120]}).')


# --------------------------------------------------------------------------
# Readers
# --------------------------------------------------------------------------

# ---- .xlsx / .xlsm / .xltx / .xltm ---------------------------------------
#
# A fast streaming reader built on lxml. It follows the same rules as
# openpyxl (the tests check that both give identical values on every test
# file) and is several times faster on large files. If it fails on an
# unusual file, openpyxl is used instead.

NS_MAIN = 'http://schemas.openxmlformats.org/spreadsheetml/2006/main'
NS_REL = 'http://schemas.openxmlformats.org/officeDocument/2006/relationships'
NS_PKG_REL = 'http://schemas.openxmlformats.org/package/2006/relationships'
XSTRING_ESCAPE_RE = re.compile(r'_x([0-9A-Fa-f]{4})_')
CELL_REF_RE = re.compile(r'^\$?([A-Za-z]{1,3})\$?(\d+)$')


def _unescape_xstring(text):
    """Excel stores some characters as _xHHHH_ (e.g. _x000D_ for a line break)."""
    if '_x' not in text:
        return text
    return XSTRING_ESCAPE_RE.sub(lambda m: chr(int(m.group(1), 16)), text)


def _col_index(letters):
    n = 0
    for ch in letters.upper():
        n = n * 26 + (ord(ch) - 64)
    return n - 1


def _string_item_text(node):
    """Text of a shared/inline string item: plain <t> or rich-text runs, not phonetic <rPh>."""
    t_tag, r_tag = f'{{{NS_MAIN}}}t', f'{{{NS_MAIN}}}r'
    parts = []
    for child in node:
        if child.tag == t_tag:
            parts.append(child.text or '')
        elif child.tag == r_tag:
            for sub in child:
                if sub.tag == t_tag:
                    parts.append(sub.text or '')
    return _unescape_xstring(''.join(parts))


def _zip_target(base_dir, target):
    if target.startswith('/'):
        return target.lstrip('/')
    parts = (base_dir + '/' + target).split('/')
    out = []
    for p in parts:
        if p == '..':
            if out:
                out.pop()
        elif p and p != '.':
            out.append(p)
    return '/'.join(out)


def _fast_read_ooxml(path):
    sheets = []
    with zipfile.ZipFile(path) as zf:
        ctx = _workbook_context(zf)
        for name, hidden, target in ctx['sheets']:
            sheets.append(_fast_read_sheet(zf, target, name, hidden, ctx['shared'], ctx['xf_formats'],
                                           ctx['date_styles'], ctx['td_styles'], ctx['epoch']))
    return sheets


def _workbook_context(zf):
    from lxml import etree
    from openpyxl.styles.numbers import is_timedelta_format

    names = set(zf.namelist())
    wb_root = etree.fromstring(zf.read('xl/workbook.xml'))
    if wb_root.tag != f'{{{NS_MAIN}}}workbook':
        raise ValueError('unsupported workbook namespace')  # e.g. Strict OOXML: use openpyxl
    pr = wb_root.find(f'{{{NS_MAIN}}}workbookPr')
    epoch = CALENDAR_MAC_1904 if (pr is not None and pr.get('date1904') in ('1', 'true')) else WINDOWS_EPOCH

    rels = {}
    rel_types = {}
    if 'xl/_rels/workbook.xml.rels' in names:
        for rel in etree.fromstring(zf.read('xl/_rels/workbook.xml.rels')):
            target = _zip_target('xl', rel.get('Target', ''))
            rels[rel.get('Id')] = target
            rel_types[target] = rel.get('Type', '')

    shared = []
    sst_path = next((t for t, typ in rel_types.items() if typ.endswith('/sharedStrings')), 'xl/sharedStrings.xml')
    if sst_path in names:
        with zf.open(sst_path) as fh:
            for _, node in etree.iterparse(fh, events=('end',), tag=f'{{{NS_MAIN}}}si'):
                shared.append(_string_item_text(node))
                node.clear()

    xf_formats = []
    styles_path = next((t for t, typ in rel_types.items() if typ.endswith('/styles')), 'xl/styles.xml')
    if styles_path in names:
        st = etree.fromstring(zf.read(styles_path))
        custom = {}
        nf = st.find(f'{{{NS_MAIN}}}numFmts')
        if nf is not None:
            for f in nf:
                try:
                    custom[int(f.get('numFmtId'))] = f.get('formatCode')
                except (TypeError, ValueError):
                    pass
        xfs = st.find(f'{{{NS_MAIN}}}cellXfs')
        if xfs is not None:
            for xf in xfs:
                try:
                    fid = int(xf.get('numFmtId', 0))
                except ValueError:
                    fid = 0
                xf_formats.append(custom.get(fid) or BUILTIN_FORMATS.get(fid) or 'General')
    date_styles = {i for i, f in enumerate(xf_formats) if f != 'General' and is_date_format(f)}
    td_styles = {i for i in date_styles if is_timedelta_format(xf_formats[i])}

    sheet_entries = []
    sheet_list = wb_root.find(f'{{{NS_MAIN}}}sheets')
    for sh in (sheet_list if sheet_list is not None else []):
        rid = sh.get(f'{{{NS_REL}}}id')
        target = rels.get(rid)
        if not target or not rel_types.get(target, '').endswith('/worksheet') or target not in names:
            continue
        sheet_entries.append((sh.get('name'), sh.get('state', 'visible') != 'visible', target))
    if not sheet_entries and sheet_list is not None and len(sheet_list):
        raise ValueError('no worksheets resolved')
    return {'sheets': sheet_entries, 'shared': shared, 'xf_formats': xf_formats,
            'date_styles': date_styles, 'td_styles': td_styles, 'epoch': epoch}


def _fast_read_sheet(zf, target, name, hidden, shared, xf_formats, date_styles, td_styles, epoch):
    rows, formats, merges = [], [], []
    state = {'missing_formula': 0}
    for kind, a, b, c in _iter_sheet_xml(zf, target, shared, xf_formats, date_styles, td_styles, epoch, state):
        if kind == 'merge':
            merges.append(a)
            continue
        while len(rows) < a - 1:
            _append_row(rows, formats, [])
        _append_row(rows, formats, b, c)
    sheet = RawSheet(name, rows, formats, merges, hidden=hidden)
    if state['missing_formula']:
        sheet.notes.append(
            f'{state["missing_formula"]} formula cell(s) have no saved result, so they are blank in the output. '
            'Open the file in Excel, press Save, and upload it again to include them.')
    return sheet


def _iter_sheet_xml(zf, target, shared, xf_formats, date_styles, td_styles, epoch, state):
    """Stream a worksheet: yields ('row', row_number, values, formats) and
    ('merge', (r1, c1, r2, c2), None, None)."""
    from lxml import etree
    from openpyxl.utils.datetime import from_ISO8601
    row_tag, c_tag = f'{{{NS_MAIN}}}row', f'{{{NS_MAIN}}}c'
    v_tag, f_tag, is_tag = f'{{{NS_MAIN}}}v', f'{{{NS_MAIN}}}f', f'{{{NS_MAIN}}}is'
    merge_tag = f'{{{NS_MAIN}}}mergeCell'
    row_counter = 0
    with zf.open(target) as fh:
        for _, el in etree.iterparse(fh, events=('end',), tag=(row_tag, merge_tag), huge_tree=True):
            if el.tag == merge_tag:
                ref = el.get('ref', '')
                if ':' in ref:
                    a, b = ref.split(':', 1)
                    ma, mb = CELL_REF_RE.match(a), CELL_REF_RE.match(b)
                    if ma and mb:
                        yield ('merge', (int(ma.group(2)) - 1, _col_index(ma.group(1)),
                                         int(mb.group(2)) - 1, _col_index(mb.group(1))), None, None)
                el.clear()
                continue
            r_attr = el.get('r')
            row_idx = int(r_attr) if r_attr else row_counter + 1
            row_counter = row_idx
            values, fmts = [], []
            col = -1
            for c in el:
                if c.tag != c_tag:
                    continue
                ref = c.get('r')
                if ref:
                    m = CELL_REF_RE.match(ref)
                    col = _col_index(m.group(1)) if m else col + 1
                else:
                    col += 1
                t = c.get('t', 'n')
                s_attr = c.get('s')
                style = int(s_attr) if s_attr else 0
                value = None
                has_formula = False
                v_text = None
                inline = None
                for child in c:
                    if child.tag == v_tag:
                        v_text = child.text
                    elif child.tag == f_tag:
                        has_formula = True
                    elif child.tag == is_tag:
                        inline = child
                if t == 'inlineStr':
                    value = _string_item_text(inline) if inline is not None else None
                elif v_text:
                    if t == 'n':
                        value = float(v_text) if ('.' in v_text or 'E' in v_text or 'e' in v_text) else int(v_text)
                        if style in date_styles:
                            try:
                                value = from_excel(value, epoch, timedelta=style in td_styles)
                            except (OverflowError, ValueError):
                                value = '#VALUE!'
                    elif t == 's':
                        value = shared[int(v_text)]
                    elif t == 'b':
                        value = bool(int(v_text))
                    elif t == 'str':
                        value = _unescape_xstring(v_text)
                    elif t == 'e':
                        value = v_text
                    elif t == 'd':
                        value = from_ISO8601(v_text)
                    else:
                        value = v_text
                elif has_formula:
                    state['missing_formula'] = state.get('missing_formula', 0) + 1
                if value is None:
                    continue
                while len(values) < col:
                    values.append(None)
                    fmts.append(None)
                values.append(value)
                fmts.append(xf_formats[style] if style < len(xf_formats) else None)
            el.clear()
            while el.getprevious() is not None:
                del el.getparent()[0]
            yield ('row', row_idx, values, fmts)


def _read_ooxml(path):
    try:
        return _fast_read_ooxml(path)
    except Exception:
        return _read_ooxml_openpyxl(path)


def _read_ooxml_openpyxl(path):
    full = os.path.getsize(path) <= FULL_LOAD_LIMIT
    with open(path, 'rb') as fh:
        data = fh.read()
    try:
        wb = load_workbook(io.BytesIO(data), data_only=True, read_only=not full)
    except Exception as exc:
        raise FileReadError(f'Could not open this Excel workbook ({str(exc)[:120]}).')
    formula_wb = None
    if full:
        try:
            formula_wb = load_workbook(io.BytesIO(data), data_only=False, read_only=True)
        except Exception:
            formula_wb = None

    sheets = []
    for ws in wb.worksheets:
        rows, formats = [], []
        if not full:
            ws.reset_dimensions()
            for row in ws.iter_rows():
                values, fmts = [], []
                for cell in row:
                    col = getattr(cell, 'column', None)
                    if col is None:
                        continue
                    while len(values) < col - 1:
                        values.append(None)
                        fmts.append(None)
                    values.append(cell.value)
                    fmts.append(getattr(cell, 'number_format', None))
                row_idx = getattr(row[0], 'row', None) if row else None
                if row_idx is not None:
                    while len(rows) < row_idx - 1:
                        _append_row(rows, formats, [])
                _append_row(rows, formats, values, fmts)
            merges = []
        else:
            max_row, max_col = ws.max_row, ws.max_column
            for row in ws.iter_rows(min_row=1, min_col=1, max_row=max_row, max_col=max_col):
                values = [c.value for c in row]
                fmts = [c.number_format for c in row]
                _append_row(rows, formats, values, fmts)
            merges = [(m.min_row - 1, m.min_col - 1, m.max_row - 1, m.max_col - 1)
                      for m in ws.merged_cells.ranges]
        sheet = RawSheet(ws.title, rows, formats, merges, hidden=(ws.sheet_state != 'visible'))

        if formula_wb is not None and ws.title in formula_wb.sheetnames:
            missing = 0
            fws = formula_wb[ws.title]
            for r_idx, frow in enumerate(fws.iter_rows(min_row=1, min_col=1, values_only=True)):
                for c_idx, fval in enumerate(frow):
                    if isinstance(fval, str) and fval.startswith('=') and sheet.cell(r_idx, c_idx) is None:
                        missing += 1
            if missing:
                sheet.notes.append(
                    f'{missing} formula cell(s) have no saved result, so they are blank in the output. '
                    'Open the file in Excel, press Save, and upload it again to include them.')
        sheets.append(sheet)
    try:
        wb.close()
        if formula_wb is not None:
            formula_wb.close()
    except Exception:
        pass
    return sheets


def _read_xls(path):
    import xlrd
    try:
        book = xlrd.open_workbook(path, formatting_info=True, on_demand=True)
    except Exception:
        try:
            book = xlrd.open_workbook(path, on_demand=True)
        except Exception as exc:
            msg = str(exc)
            if 'encrypt' in msg.lower() or 'workbook is encrypted' in msg.lower():
                raise FileReadError('This file is password-protected. Remove the password in Excel and upload it again.')
            raise FileReadError('Could not open this .xls file. If it is password-protected, '
                                'remove the password; otherwise open it in Excel and save it as .xlsx.')
    has_formats = bool(getattr(book, 'xf_list', None))
    sheets = []
    for idx in range(book.nsheets):
        sh = book.sheet_by_index(idx)
        rows, formats = [], []
        for r in range(sh.nrows):
            values, fmts = [], []
            for c in range(sh.ncols):
                cell = sh.cell(r, c)
                ctype, v = cell.ctype, cell.value
                fmt = None
                if has_formats:
                    try:
                        xf = book.xf_list[cell.xf_index]
                        fmt = book.format_map[xf.format_key].format_str
                    except Exception:
                        fmt = None
                if ctype in (xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK):
                    v = None
                elif ctype == xlrd.XL_CELL_NUMBER:
                    v = _tidy_number(v)
                elif ctype == xlrd.XL_CELL_DATE:
                    try:
                        if v < 1:
                            dtv = xlrd.xldate.xldate_as_datetime(v, book.datemode)
                            v = dtv.time()
                        else:
                            v = xlrd.xldate.xldate_as_datetime(v, book.datemode)
                    except Exception:
                        v = _tidy_number(v)
                elif ctype == xlrd.XL_CELL_BOOLEAN:
                    v = bool(v)
                elif ctype == xlrd.XL_CELL_ERROR:
                    v = xlrd.error_text_from_code.get(v, '#ERROR')
                values.append(v)
                fmts.append(fmt if fmt and fmt != 'General' else None)
            _append_row(rows, formats, values, fmts)
        merges = [(rlo, clo, rhi - 1, chi - 1) for (rlo, rhi, clo, chi) in getattr(sh, 'merged_cells', [])]
        sheets.append(RawSheet(sh.name, rows, formats, merges, hidden=bool(getattr(sh, 'visibility', 0))))
        book.unload_sheet(idx)
    return sheets


# ---- .xlsb (Excel binary) ------------------------------------------------

def _biff12_records(buf):
    """Yield (record_id, payload) from a BIFF12 stream.

    Record ids use the same raw-byte convention as pyxlsb's biff12 constants.
    """
    pos, n = 0, len(buf)
    while pos < n:
        rid = 0
        for i in range(4):
            if pos >= n:
                return
            b = buf[pos]; pos += 1
            rid += b << (8 * i)
            if not b & 0x80:
                break
        size = 0
        for i in range(4):
            if pos >= n:
                return
            b = buf[pos]; pos += 1
            size += (b & 0x7F) << (7 * i)
            if not b & 0x80:
                break
        yield rid, buf[pos:pos + size]
        pos += size


def _xlsb_number_formats(zf):
    """Map each cell style (XF index) to its number-format string."""
    try:
        buf = zf.read('xl/styles.bin')
    except KeyError:
        return []
    custom = {}
    xf_fmt_ids = []
    in_cell_xfs = False
    for rid, data in _biff12_records(buf):
        if rid == 44 and len(data) >= 6:          # BrtFmt
            ifmt = struct.unpack_from('<H', data, 0)[0]
            nchars = struct.unpack_from('<I', data, 2)[0]
            custom[ifmt] = data[6:6 + nchars * 2].decode('utf-16-le', 'ignore')
        elif rid == 0x04E9:                       # BrtBeginCellXFs
            in_cell_xfs = True
        elif rid == 0x04EA:                       # BrtEndCellXFs
            in_cell_xfs = False
        elif rid == 47 and in_cell_xfs and len(data) >= 4:  # BrtXF
            xf_fmt_ids.append(struct.unpack_from('<H', data, 2)[0])
    result = []
    for fid in xf_fmt_ids:
        result.append(custom.get(fid) or BUILTIN_FORMATS.get(fid) or 'General')
    return result


def _xlsb_is_1904(zf):
    try:
        buf = zf.read('xl/workbook.bin')
    except KeyError:
        return False
    for rid, data in _biff12_records(buf):
        if rid == 0x0199 and len(data) >= 4:       # BrtWbProp
            return bool(struct.unpack_from('<I', data, 0)[0] & 0x01)
    return False


def _read_xlsb(path):
    from pyxlsb import open_workbook
    from pyxlsb import biff12

    with zipfile.ZipFile(path) as zf:
        xf_formats = _xlsb_number_formats(zf)
        epoch = CALENDAR_MAC_1904 if _xlsb_is_1904(zf) else WINDOWS_EPOCH

    def convert(value, style):
        fmt = xf_formats[style] if 0 <= style < len(xf_formats) else None
        if isinstance(value, float) and fmt and fmt != 'General' and is_date_format(fmt):
            try:
                return from_excel(value, epoch=epoch), fmt
            except Exception:
                return _tidy_number(value), fmt
        return _tidy_number(value) if isinstance(value, float) else value, (fmt if fmt != 'General' else None)

    sheets = []
    try:
        wb = open_workbook(path)
    except Exception as exc:
        raise FileReadError(f'Could not open this .xlsb file ({str(exc)[:120]}).')
    with wb:
        for idx, name in enumerate(wb.sheets, start=1):
            with wb.get_sheet(idx) as ws:
                grid, fmt_grid = {}, {}
                max_r = -1
                reader = ws._reader
                reader.seek(ws._data_offset)
                row_num = -1
                for rid, item in reader:
                    if rid == biff12.ROW:
                        row_num = item.r
                    elif biff12.BLANK <= rid <= biff12.FORMULA_BOOLERR:
                        if row_num < 0:
                            continue
                        v = item.v
                        style = (item.style or 0) & 0xFFFFFF
                        if rid == biff12.STRING and ws._stringtable is not None:
                            v = ws._stringtable[v]
                        elif rid in (biff12.BOOLERR, biff12.FORMULA_BOOLERR):
                            try:
                                v = XLS_ERROR_TEXT.get(int(v, 16), '#ERROR')
                            except Exception:
                                v = '#ERROR'
                        elif rid == biff12.BLANK:
                            v = None
                        v, fmt = convert(v, style)
                        if v is None:
                            continue
                        grid.setdefault(row_num, {})[item.c] = v
                        fmt_grid.setdefault(row_num, {})[item.c] = fmt
                        max_r = max(max_r, row_num)
                    elif rid == biff12.SHEETDATA_END:
                        break
                rows, formats = [], []
                for r in range(max_r + 1):
                    cells = grid.get(r, {})
                    width = (max(cells) + 1) if cells else 0
                    values = [cells.get(c) for c in range(width)]
                    fmts = [fmt_grid.get(r, {}).get(c) for c in range(width)]
                    _append_row(rows, formats, values, fmts)
                sheets.append(RawSheet(name, rows, formats))
    return sheets


def _read_ods(path):
    import pandas as pd
    try:
        frames = pd.read_excel(path, sheet_name=None, header=None, engine='odf', dtype=object)
    except Exception as exc:
        raise FileReadError(f'Could not open this .ods file ({str(exc)[:120]}).')
    sheets = []
    for name, df in frames.items():
        rows = []
        for record in df.itertuples(index=False, name=None):
            values = []
            for v in record:
                if v is None:
                    values.append(None)
                    continue
                try:
                    if pd.isna(v):
                        values.append(None)
                        continue
                except (TypeError, ValueError):
                    pass
                if isinstance(v, pd.Timestamp):
                    v = v.to_pydatetime()
                elif hasattr(v, 'item') and not isinstance(v, (str, bytes)):
                    v = v.item()
                if isinstance(v, float):
                    v = _tidy_number(v)
                values.append(v)
            _append_row(rows, None, values)
        sheets.append(RawSheet(str(name), rows))
    return sheets


def _read_html(path):
    from lxml import html as lxml_html
    with open(path, 'rb') as fh:
        raw = fh.read()
    try:
        doc = lxml_html.fromstring(raw)
    except Exception as exc:
        raise FileReadError(f'Could not read this HTML-based Excel file ({str(exc)[:120]}).')
    sheets = []
    tables = [t for t in doc.iter('table') if not t.findall('.//table')]
    for t_idx, table in enumerate(tables, start=1):
        rows = []
        pending = {}  # col -> (remaining_rows, value) for rowspan
        for tr in table.iter('tr'):
            values = []
            col = 0
            cells = [c for c in tr if c.tag in ('td', 'th')]
            ci = 0
            while ci < len(cells) or col in pending:
                if col in pending:
                    remaining, _ = pending[col]
                    values.append(None)
                    if remaining <= 1:
                        del pending[col]
                    else:
                        pending[col] = (remaining - 1, None)
                    col += 1
                    continue
                cell = cells[ci]; ci += 1
                text = cell.text_content()
                text = text.replace('\xa0', ' ')
                text = re.sub(r'[ \t\r\n]+', ' ', text).strip()
                values.append(convert_text_value(text))
                try:
                    colspan = max(1, int(cell.get('colspan', 1)))
                    rowspan = max(1, int(cell.get('rowspan', 1)))
                except ValueError:
                    colspan, rowspan = 1, 1
                if rowspan > 1:
                    pending[col] = (rowspan - 1, None)
                for extra in range(1, colspan):
                    values.append(None)
                    if rowspan > 1:
                        pending[col + extra] = (rowspan - 1, None)
                col += colspan
            _append_row(rows, None, values)
        if any(rows):
            name = f'Table {t_idx}' if len(tables) > 1 else 'Sheet1'
            sheets.append(RawSheet(name, rows))
    if not sheets:
        raise FileReadError('No table was found inside this file.')
    return sheets


def _read_spreadsheetml(path):
    ns = {'ss': 'urn:schemas-microsoft-com:office:spreadsheet'}
    ss = '{urn:schemas-microsoft-com:office:spreadsheet}'
    try:
        tree = ET.parse(path)
    except ET.ParseError as exc:
        raise FileReadError(f'This XML spreadsheet is damaged ({str(exc)[:120]}).')
    root = tree.getroot()
    sheets = []
    for ws in root.findall('ss:Worksheet', ns):
        name = ws.get(ss + 'Name') or f'Sheet{len(sheets) + 1}'
        rows, merges = [], []
        table = ws.find('ss:Table', ns)
        if table is not None:
            r = -1
            for row in table.findall('ss:Row', ns):
                idx = row.get(ss + 'Index')
                r = int(idx) - 1 if idx else r + 1
                while len(rows) < r:
                    rows.append([])
                values = []
                c = -1
                for cell in row.findall('ss:Cell', ns):
                    cidx = cell.get(ss + 'Index')
                    c = int(cidx) - 1 if cidx else c + 1
                    while len(values) < c:
                        values.append(None)
                    data = cell.find('ss:Data', ns)
                    v = None
                    if data is not None:
                        typ = data.get(ss + 'Type', 'String')
                        txt = ''.join(data.itertext())
                        if typ == 'Number':
                            try:
                                v = _tidy_number(float(txt))
                            except ValueError:
                                v = txt
                        elif typ == 'DateTime':
                            try:
                                v = dt.datetime.fromisoformat(txt.replace('Z', '')[:26])
                            except ValueError:
                                v = txt
                        elif typ == 'Boolean':
                            v = txt.strip() in ('1', 'true', 'TRUE')
                        else:
                            v = txt if txt != '' else None
                    values.append(v)
                    across = int(cell.get(ss + 'MergeAcross', 0) or 0)
                    down = int(cell.get(ss + 'MergeDown', 0) or 0)
                    if across or down:
                        merges.append((r, c, r + down, c + across))
                    for _ in range(across):
                        values.append(None)
                    c += across
                _append_row(rows, None, values)
        sheets.append(RawSheet(name, rows, None, merges))
    return sheets


def _read_text(path, filename):
    with open(path, 'rb') as fh:
        raw = fh.read()
    if raw.startswith(b'\xef\xbb\xbf'):
        text = raw[3:].decode('utf-8', 'replace')
    elif raw.startswith(b'\xff\xfe') or raw.startswith(b'\xfe\xff'):
        text = raw.decode('utf-16')
    else:
        try:
            text = raw.decode('utf-8')
        except UnicodeDecodeError:
            try:
                text = raw.decode('cp1252')
            except UnicodeDecodeError:
                text = raw.decode('latin-1')
    if '\x00' in text[:2000]:
        raise FileReadError('This does not look like a spreadsheet or text file.')

    sample = text[:65536]
    ext = filename.rsplit('.', 1)[-1].lower() if '.' in filename else ''
    delimiter = None
    try:
        delimiter = csv.Sniffer().sniff(sample, delimiters=',;\t|').delimiter
    except csv.Error:
        delimiter = None
    if delimiter is None:
        first_line = sample.split('\n', 1)[0]
        counts = {d: first_line.count(d) for d in (',', ';', '\t', '|')}
        best = max(counts, key=counts.get)
        delimiter = best if counts[best] > 0 else ('\t' if ext == 'tsv' else ',')

    rows = []
    reader = csv.reader(io.StringIO(text, newline=''), delimiter=delimiter)
    for record in reader:
        _append_row(rows, None, [convert_text_value(v, delimiter) for v in record])
    sheet_name = 'CSV' if ext == 'csv' else ('TSV' if ext == 'tsv' else 'Text')
    return [RawSheet(sheet_name, rows)]


# --------------------------------------------------------------------------
# Header detection and table building
# --------------------------------------------------------------------------

class SourceTable:
    """One source sheet after header detection, ready to merge."""

    def __init__(self, filename, sheet, raw):
        self.filename = filename
        self.sheet = sheet
        self.raw = raw
        self.header_rows = []       # 0-based raw row indices used as header
        self.data_start = 0         # 0-based raw row index where data starts
        self.columns = []           # list of (raw_col_idx, display_name, key)
        self.rows = []              # list of (raw_row_idx, [values per column], [fmts per column])
        self.excluded = []          # list of (raw_row_idx, reason)
        self.blank_rows = 0
        self.notes = list(raw.notes)

    @property
    def label(self):
        return f'{self.filename} - {self.sheet}'


def _nonblank_count(row):
    return sum(1 for v in row if not is_blank(v))


def _merge_fill_header(raw, r, width):
    """Header row values with horizontally merged cells filled in."""
    values = [raw.cell(r, c) for c in range(width)]
    for (r1, c1, r2, c2) in raw.merges:
        if r1 <= r <= r2:
            top_left = raw.cell(r1, c1)
            for c in range(c1, min(c2, width - 1) + 1):
                if values[c] is None:
                    values[c] = top_left
    return values


def detect_header(raw):
    """Return (header_row_indices, data_start) for a sheet.

    The header is the first row (in the top 30) that is about as wide as the
    data and is made mostly of labels. Title rows ("ABC Pvt Ltd - Salary
    Register") are skipped because they only fill one or two cells.
    A second header row is used when the sheet has grouped headers, e.g.
    "January" spanning "Qty" and "Amount".
    """
    rows = raw.rows
    if not rows:
        return [], 0
    widths = [_nonblank_count(r) for r in rows[:300]]
    max_width = max(widths) if widths else 0
    if max_width == 0:
        return [], 0
    need = max(1, math.ceil(max_width * 0.5)) if max_width > 1 else 1

    header = None
    for r in range(min(HEADER_SCAN_ROWS, len(rows))):
        row = rows[r]
        filled = [v for v in row if not is_blank(v)]
        if len(filled) < need:
            continue
        texty = sum(1 for v in filled if _is_texty(v) or isinstance(v, (dt.date, dt.datetime)))
        if texty / len(filled) >= 0.6:
            header = r
            break
    if header is None:
        return [], next((i for i, w in enumerate(widths) if w > 0), 0)

    header_rows = [header]
    nxt = header + 1
    if nxt < len(rows):
        width = max(len(rows[header]), len(rows[nxt]))
        top = rows[header] + [None] * (width - len(rows[header]))
        sub = rows[nxt] + [None] * (width - len(rows[nxt]))
        sub_filled = [v for v in sub if not is_blank(v)]
        merged_group = any(r1 == header and r2 == header and c2 > c1 for (r1, c1, r2, c2) in raw.merges)
        vertical_merge = any(r1 == header and r2 >= nxt for (r1, c1, r2, c2) in raw.merges)
        top_only = any(not is_blank(top[c]) and is_blank(sub[c]) for c in range(width))
        sub_only = any(is_blank(top[c]) and not is_blank(sub[c]) for c in range(width))
        all_labels = bool(sub_filled) and all(_is_texty(v) for v in sub_filled)
        if all_labels and sub_only and (merged_group or vertical_merge or top_only):
            header_rows.append(nxt)
    data_start = header_rows[-1] + 1
    return header_rows, data_start


def build_table(raw, filename, column_map=None):
    """Detect the header of a raw sheet and collect its data rows."""
    table = SourceTable(filename, raw.name, raw)
    if raw.hidden:
        table.notes.append('This sheet is hidden in the workbook; its data is included.')
    header_rows, data_start = detect_header(raw)
    table.header_rows = header_rows
    table.data_start = data_start

    width = 0
    for r in range(len(raw.rows)):
        width = max(width, len(raw.rows[r]))
    if width == 0:
        return table

    # Column names
    if header_rows:
        top = _merge_fill_header(raw, header_rows[0], width)
        if len(header_rows) == 2:
            sub = [raw.cell(header_rows[1], c) for c in range(width)]
            names = []
            last_parent = None
            for c in range(width):
                parent = top[c]
                if is_blank(parent) and not raw.merges:
                    parent = last_parent if not is_blank(sub[c]) else None
                else:
                    last_parent = parent if not is_blank(parent) else last_parent
                p, s = _header_text(parent), _header_text(sub[c])
                if p and s and p != s:
                    names.append(f'{p} - {s}')
                else:
                    names.append(p or s)
        else:
            names = [_header_text(v) for v in top]
    else:
        names = [''] * width
        table.notes.append('No header row was found; columns are named by their Excel letter.')

    # Columns that have a header or any data are kept (nothing is dropped).
    has_data = [False] * width
    for r in range(data_start, len(raw.rows)):
        row = raw.rows[r]
        for c in range(min(len(row), width)):
            if not is_blank(row[c]):
                has_data[c] = True
    seen = Counter()
    for c in range(width):
        name = names[c]
        if not name and not has_data[c]:
            continue
        if not name:
            name = f'Column {get_column_letter(c + 1)}'
        key = normalize_key(name)
        if column_map and key in column_map:
            key = column_map[key]
        seen[key] += 1
        if seen[key] > 1:
            name = f'{name} ({seen[key]})'
            key = f'{key} ({seen[key]})'
        table.columns.append((c, name, key))

    header_keys = {}
    if header_rows:
        for (c, name, key) in table.columns:
            hv = raw.cell(header_rows[-1], c)
            if not is_blank(hv):
                header_keys[c] = normalize_key(_header_text(hv))

    for r in range(data_start, len(raw.rows)):
        row = raw.rows[r]
        if all(is_blank(v) for v in row):
            table.blank_rows += 1
            continue
        if header_keys and _is_repeated_header(row, header_keys):
            table.excluded.append((r, 'repeated header row'))
            continue
        values = [row[c] if c < len(row) else None for (c, _, _) in table.columns]
        fmts = [raw.fmt(r, c) for (c, _, _) in table.columns]
        table.rows.append((r, values, fmts))
    return table


def _is_repeated_header(row, header_keys):
    """A row that repeats the header text (common in page-by-page exports)."""
    matches = 0
    for c, v in enumerate(row):
        if is_blank(v):
            continue
        if c not in header_keys or not isinstance(v, str) or normalize_key(v) != header_keys[c]:
            return False
        matches += 1
    return matches >= 2 or (matches == 1 and len(header_keys) == 1)


def looks_like_total_row(values):
    for v in values[:3]:
        if is_blank(v):
            continue
        return isinstance(v, str) and bool(TOTAL_ROW_RE.match(v))
    return False


# --------------------------------------------------------------------------
# Merge
# --------------------------------------------------------------------------

class MergeResult:
    def __init__(self):
        self.columns = []          # display names, in output order
        self.keys = []             # normalized keys, parallel to columns
        self.rows = []             # output rows (lists of values)
        self.formats = []          # parallel number formats (lists) per row
        self.row_source = []       # index into tables for each output row
        self.tables = []
        self.changes = Counter()   # 'illegal_chars', 'truncated_text'
        self.warnings = []
        self.suggestions = []
        self.verification = None
        self.source_columns = True


def merge_tables(tables, add_source_columns=True, exclude_total_rows=False):
    result = MergeResult()
    result.tables = tables
    result.source_columns = add_source_columns

    order = OrderedDict()
    for t in tables:
        for (_, name, key) in t.columns:
            if key not in order:
                order[key] = name
    keys = list(order.keys())
    names = [order[k] for k in keys]
    if add_source_columns:
        # Avoid clashing with a real column named Source_File/Source_Sheet
        sf, ss = SOURCE_FILE_COL, SOURCE_SHEET_COL
        while normalize_key(sf) in order:
            sf = '_' + sf
        while normalize_key(ss) in order:
            ss = '_' + ss
        names = [sf, ss] + names
        keys = ['\x00source_file', '\x00source_sheet'] + keys
    result.columns = names
    result.keys = keys
    key_pos = {k: i for i, k in enumerate(keys)}
    ncols = len(keys)

    for t_idx, t in enumerate(tables):
        positions = [key_pos[key] for (_, _, key) in t.columns]
        kept = []
        for (r, values, fmts) in t.rows:
            if looks_like_total_row(values):
                if exclude_total_rows:
                    t.excluded.append((r, 'total row'))
                    continue
                t.total_rows_kept = getattr(t, 'total_rows_kept', 0) + 1
            out = [None] * ncols
            out_fmt = [None] * ncols
            if add_source_columns:
                out[0], out[1] = t.filename, t.sheet
            for pos, v, f in zip(positions, values, fmts):
                safe = _excel_safe(v)
                if isinstance(v, str) and safe != v:
                    if len(ILLEGAL_CHARACTERS_RE.sub('', v)) > EXCEL_MAX_TEXT:
                        result.changes['truncated_text'] += 1
                    else:
                        result.changes['illegal_chars'] += 1
                out[pos] = safe
                out_fmt[pos] = f
            kept.append((out, out_fmt))
        for out, out_fmt in kept:
            result.rows.append(out)
            result.formats.append(out_fmt)
            result.row_source.append(t_idx)
    return result


def suggest_similar_columns(tables, result):
    """Columns with different names that probably mean the same thing.

    They are NOT merged automatically (that could be wrong); the user is
    asked. Two columns are only suggested if they never appear together in
    the same sheet.
    """
    data_keys = [k for k in result.keys if not k.startswith('\x00')]
    names = dict(zip(result.keys, result.columns))
    together = set()
    for t in tables:
        ks = [key for (_, _, key) in t.columns]
        for i, a in enumerate(ks):
            for b in ks[i + 1:]:
                together.add((a, b))
                together.add((b, a))
    suggestions = []
    for i, a in enumerate(data_keys):
        for b in data_keys[i + 1:]:
            if (a, b) in together:
                continue
            reason = _similar_reason(a, b)
            if reason:
                suggestions.append({'from': names[b], 'to': names[a], 'reason': reason})
    return suggestions[:20]


def _similar_reason(a, b):
    sa, sb = re.sub(r'[^0-9a-z\u0080-￿]', '', a), re.sub(r'[^0-9a-z\u0080-￿]', '', b)
    if sa and sa == sb:
        return 'Same name apart from punctuation'
    ta, tb = a.split(), b.split()
    if len(ta) == len(tb) and len(ta) > 0:
        if all(x.startswith(y) or y.startswith(x) for x, y in zip(ta, tb)) and \
                any(len(x) >= 2 and len(y) >= 2 for x, y in zip(ta, tb)):
            return 'One name looks like a short form of the other'
    ratio = SequenceMatcher(None, a, b).ratio()
    if ratio >= 0.85 and min(len(a), len(b)) >= 4:
        return 'Names are almost the same'
    return None


# --------------------------------------------------------------------------
# Verification
# --------------------------------------------------------------------------

def _row_fingerprint(pairs):
    # Both sides list cells in the same (source column) order, so no sorting
    # is needed: any shift of a value to another column changes the key.
    return tuple(pairs)


def verify(result):
    """Check the merged rows against the raw source grids.

    The source side is recomputed directly from the raw sheets (not from the
    merged rows), so a mistake in the merge step shows up as a mismatch.
    """
    tables = result.tables
    key_pos = {k: i for i, k in enumerate(result.keys)}
    out_by_table = [[] for _ in tables]
    for row, t_idx in zip(result.rows, result.row_source):
        out_by_table[t_idx].append(row)

    numeric_keys = [k for k in result.keys if not k.startswith('\x00')]
    src_totals = {k: [] for k in numeric_keys}
    out_totals = {k: [] for k in numeric_keys}
    has_number = Counter()

    sources = []
    all_ok = True
    total_source_rows = total_output_rows = total_cells = 0
    for t_idx, t in enumerate(tables):
        raw = t.raw
        col_key = {c: key for (c, _, key) in t.columns}
        excluded = {r for (r, _) in t.excluded}
        src_prints = Counter()
        src_rows = 0
        cells = 0
        for r in range(t.data_start, len(raw.rows)):
            row = raw.rows[r]
            if all(is_blank(v) for v in row):
                continue
            src_rows += 1
            if r in excluded:
                continue
            pairs = []
            for c, v in enumerate(row):
                if is_blank(v):
                    continue
                key = col_key.get(c)
                if key is None:
                    pairs.append(('\x00missing-column', canon(v)))
                    continue
                v = _excel_safe(v)
                pairs.append((key, canon(v)))
                cells += 1
                if _is_number(v):
                    src_totals[key].append(v)
                    has_number[key] += 1
            src_prints[_row_fingerprint(pairs)] += 1

        out_prints = Counter()
        for row in out_by_table[t_idx]:
            pairs = []
            for key in col_key.values():
                v = row[key_pos[key]]
                if is_blank(v):
                    continue
                pairs.append((key, canon(v)))
                if _is_number(v):
                    out_totals[key].append(v)
            out_prints[_row_fingerprint(pairs)] += 1
            if result.source_columns:
                if row[0] != t.filename or row[1] != t.sheet:
                    out_prints[('\x00bad-source',)] += 1

        n_excluded = len(t.excluded)
        n_out = len(out_by_table[t_idx])
        rows_ok = src_rows - n_excluded == n_out
        cells_ok = src_prints == out_prints
        missing_cells = sum((src_prints - out_prints).values())
        ok = rows_ok and cells_ok
        all_ok = all_ok and ok
        total_source_rows += src_rows
        total_output_rows += n_out
        total_cells += cells
        reasons = Counter(reason for (_, reason) in t.excluded)
        sources.append({
            'file': t.filename,
            'sheet': t.sheet,
            'header_row': (t.header_rows[0] + 1) if t.header_rows else None,
            'header_rows': len(t.header_rows),
            'source_rows': src_rows,
            'excluded_rows': n_excluded,
            'excluded_detail': dict(reasons),
            'output_rows': n_out,
            'cells_checked': cells,
            'rows_ok': rows_ok,
            'cells_ok': cells_ok,
            'mismatched_rows': missing_cells,
            'ok': ok,
        })

    column_checks = []
    names = dict(zip(result.keys, result.columns))
    for key in numeric_keys:
        if not has_number[key]:
            continue
        s_total = math.fsum(src_totals[key])
        o_total = math.fsum(out_totals[key])
        ok = s_total == o_total
        all_ok = all_ok and ok
        column_checks.append({
            'column': names[key],
            'source_total': _clean_total(s_total),
            'output_total': _clean_total(o_total),
            'difference': _clean_total(o_total - s_total),
            'numbers': has_number[key],
            'ok': ok,
        })

    return {
        'passed': all_ok,
        'source_rows': total_source_rows,
        'output_rows': total_output_rows,
        'excluded_rows': sum(s['excluded_rows'] for s in sources),
        'cells_checked': total_cells,
        'sources': sources,
        'columns': column_checks,
        'file_check': None,  # filled in after the file is written
    }


def _clean_total(v):
    if isinstance(v, float) and v.is_integer() and abs(v) < 2 ** 53:
        return int(v)
    return round(v, 10) if isinstance(v, float) else v


def collect_warnings(result):
    warnings = []
    for t in result.tables:
        for note in t.notes:
            warnings.append(f'{t.label}: {note}')
        if getattr(t, 'total_rows_kept', 0):
            warnings.append(
                f'{t.label}: {t.total_rows_kept} row(s) look like "Total" rows and were included. '
                'If you add up the merged columns, these may be counted twice. '
                'Tick "Leave out Total rows" to exclude them.')
        if t.blank_rows:
            pass  # blank rows are always skipped and shown in the report
    if result.changes['illegal_chars']:
        warnings.append(f'{result.changes["illegal_chars"]} cell(s) contained invisible control characters '
                        'that Excel cannot store; those characters were removed.')
    if result.changes['truncated_text']:
        warnings.append(f'{result.changes["truncated_text"]} cell(s) had more than 32,767 characters '
                        '(Excel\'s limit) and were shortened.')
    if len(result.rows) + 1 > EXCEL_MAX_ROWS:
        warnings.append('The merged data has more rows than Excel allows on one sheet (1,048,576).')
    return warnings


# --------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------

HEADER_FONT = Font(bold=True, color='FFFFFF', size=11)
HEADER_FILL = PatternFill(start_color='1E3C72', end_color='1E3C72', fill_type='solid')
HEADER_ALIGN = Alignment(horizontal='center', vertical='center', wrap_text=True)
THIN = Side(style='thin', color='000000')
HEADER_BORDER = Border(left=THIN, right=THIN, top=THIN, bottom=THIN)
PASS_FILL = PatternFill(start_color='D4EDDA', end_color='D4EDDA', fill_type='solid')
FAIL_FILL = PatternFill(start_color='F8D7DA', end_color='F8D7DA', fill_type='solid')
SECTION_FONT = Font(bold=True, size=12, color='1E3C72')


def _output_format(value, fmt):
    if fmt and fmt != 'General':
        return fmt
    if isinstance(value, dt.datetime):
        if value.time() == dt.time(0, 0):
            return DATE_FORMAT
        return DATETIME_FORMAT
    if isinstance(value, dt.date):
        return DATE_FORMAT
    if isinstance(value, dt.time):
        return TIME_FORMAT
    return None


def _make_cell(ws, value, fmt):
    """A cell that is written exactly; text starting with '=' stays text."""
    out_fmt = _output_format(value, fmt)
    is_formula_like = isinstance(value, str) and value.startswith('=')
    if out_fmt is None and not is_formula_like:
        return value
    cell = WriteOnlyCell(ws, value=value)
    if is_formula_like:
        cell.data_type = 's'
    if out_fmt:
        cell.number_format = out_fmt
    return cell


def _header_cell(ws, value):
    cell = WriteOnlyCell(ws, value=value)
    if isinstance(value, str) and value.startswith('='):
        cell.data_type = 's'
    cell.font = HEADER_FONT
    cell.fill = HEADER_FILL
    cell.alignment = HEADER_ALIGN
    cell.border = HEADER_BORDER
    return cell


def write_output(result, path):
    wb = Workbook(write_only=True)
    ws = wb.create_sheet('Merged_Data')

    # Column widths from the header and the first rows
    widths = [len(str(c)) for c in result.columns]
    for row in result.rows[:1000]:
        for i, v in enumerate(row):
            if v is None:
                continue
            ln = len(str(display_value(v)))
            if ln > widths[i]:
                widths[i] = ln
    for i, w in enumerate(widths, start=1):
        ws.column_dimensions[get_column_letter(i)].width = max(8, min(w + 2, 50))
    ws.freeze_panes = 'A2'
    if result.columns:
        ws.auto_filter.ref = f'A1:{get_column_letter(len(result.columns))}{max(1, len(result.rows) + 1)}'

    ws.append([_header_cell(ws, name) for name in result.columns])
    for row, fmts in zip(result.rows, result.formats):
        ws.append([_make_cell(ws, v, f) for v, f in zip(row, fmts)])

    _write_verification_sheet(wb, result)
    wb.save(path)


def _write_verification_sheet(wb, result):
    v = result.verification
    ws = wb.create_sheet('Verification')
    for col, width in zip('ABCDEFGHI', (34, 24, 12, 16, 16, 16, 16, 14, 40)):
        ws.column_dimensions[col].width = width

    def title(text):
        c = WriteOnlyCell(ws, value=text)
        c.font = Font(bold=True, size=14, color='1E3C72')
        return c

    def section(text):
        c = WriteOnlyCell(ws, value=text)
        c.font = SECTION_FONT
        return c

    def result_cell(ok, text_ok='PASS', text_fail='FAIL'):
        c = WriteOnlyCell(ws, value=('✔ ' + text_ok) if ok else ('✘ ' + text_fail))
        c.fill = PASS_FILL if ok else FAIL_FILL
        c.font = Font(bold=True, color='155724' if ok else '721C24')
        return c

    ws.append([title('Merge Verification Report')])
    ws.append(['Created', dt.datetime.now().strftime('%d-%m-%Y %H:%M:%S')])
    status = WriteOnlyCell(ws, value=(
        f'PASSED - all {v["output_rows"]:,} rows and {v["cells_checked"]:,} cells were matched against the source files.'
        if v['passed'] else
        'ATTENTION - some checks did not match. See the rows marked FAIL below.'))
    status.font = Font(bold=True, color='155724' if v['passed'] else '721C24')
    status.fill = PASS_FILL if v['passed'] else FAIL_FILL
    ws.append(['Overall result', status])
    ws.append(['File check', 'This file was re-opened after saving and compared cell by cell '
                             'before it was offered for download.'])
    ws.append([])

    ws.append([section('1. Rows and cells, per source sheet')])
    ws.append([_header_cell(ws, h) for h in (
        'File', 'Sheet', 'Header row', 'Rows in source', 'Rows left out', 'Rows in merged file',
        'Cells checked', 'Result', 'Rows left out (reason)')])
    for s in v['sources']:
        detail = ', '.join(f'{n} {reason}' for reason, n in s['excluded_detail'].items()) or '-'
        ws.append([s['file'], s['sheet'], s['header_row'] or '-', s['source_rows'], s['excluded_rows'],
                   s['output_rows'], s['cells_checked'], result_cell(s['ok']), detail])
    ws.append([])

    ws.append([section('2. Column totals (every column that contains numbers)')])
    ws.append([_header_cell(ws, h) for h in (
        'Column', 'Total in source files', 'Total in merged file', 'Difference', 'Numbers counted', 'Result')])
    if not v['columns']:
        ws.append(['No numeric columns found.'])
    for c in v['columns']:
        ws.append([c['column'], c['source_total'], c['output_total'], c['difference'], c['numbers'],
                   result_cell(c['ok'])])
    ws.append([])

    ws.append([section('3. Notes')])
    notes = list(result.warnings)
    notes.append('Blank rows inside the data are not copied (they carry no data).')
    notes.append('Values are copied exactly: text stays text (leading zeros kept), numbers stay numbers, '
                 'dates stay dates, blank cells stay blank.')
    for n in notes:
        ws.append([n])


def readback_check(path, result):
    """Re-open the saved file and compare every cell with the merged rows.

    The file is read with an independent XML reader (not the library that
    wrote it), row by row, so this works for large files too.
    """
    try:
        with zipfile.ZipFile(path) as zf:
            ctx = _workbook_context(zf)
            target = next((t for (n, _, t) in ctx['sheets'] if n == 'Merged_Data'), None)
            if target is None:
                return {'passed': False, 'message': 'The merged sheet is missing from the saved file.'}
            ncols = len(result.columns)
            expected_row = 1
            data_rows = 0
            for kind, row_no, values, _ in _iter_sheet_xml(zf, target, ctx['shared'], ctx['xf_formats'],
                                                           ctx['date_styles'], ctx['td_styles'],
                                                           ctx['epoch'], {}):
                if kind != 'row':
                    continue
                if row_no != expected_row:
                    return {'passed': False, 'message': f'Row {expected_row} is missing in the saved file.'}
                actual = list(values[:ncols]) + [None] * (ncols - len(values))
                if len(values) > ncols and any(not is_blank(v) for v in values[ncols:]):
                    return {'passed': False, 'message': f'Row {row_no} has extra cells in the saved file.'}
                expected = result.columns if row_no == 1 else result.rows[row_no - 2] \
                    if row_no - 2 < len(result.rows) else None
                if expected is None:
                    return {'passed': False, 'message': 'The saved file has more rows than expected.'}
                for i in range(ncols):
                    e, a = expected[i], actual[i]
                    if type(e) is type(a) and e == a:
                        continue
                    if is_blank(e) and is_blank(a):
                        continue
                    if canon(e) != canon(a):
                        return {'passed': False,
                                'message': f'Row {row_no}, column "{result.columns[i]}" differs in the saved file.'}
                if row_no > 1:
                    data_rows += 1
                expected_row += 1
        if data_rows != len(result.rows):
            return {'passed': False, 'message': 'The saved file has a different number of rows.'}
        return {'passed': True, 'message': f'All {data_rows:,} rows re-read from the saved file and matched.'}
    except Exception as exc:
        return {'passed': False, 'message': f'The saved file could not be re-checked ({str(exc)[:100]}).'}


# --------------------------------------------------------------------------
# Top level
# --------------------------------------------------------------------------

def merge_files(file_entries, output_path, add_source_columns=True, exclude_total_rows=False,
                column_map=None):
    """Merge files and write the verified output.

    file_entries: list of (path_on_disk, original_filename)
    column_map:   optional {header name: header name to merge it into}
    Returns (MergeResult, file_errors) where file_errors is a list of
    {'file': name, 'error': message}.
    """
    key_map = {}
    for src, dst in (column_map or {}).items():
        if src and dst:
            key_map[normalize_key(src)] = normalize_key(dst)
    # Resolve chains (a->b, b->c) so everything lands on the final name
    for k in list(key_map):
        seen = {k}
        target = key_map[k]
        while target in key_map and target not in seen:
            seen.add(target)
            target = key_map[target]
        key_map[k] = target

    tables, file_errors = [], []
    for path, filename in file_entries:
        try:
            sheets, _kind = read_file(path, filename)
        except FileReadError as exc:
            file_errors.append({'file': filename, 'error': str(exc)})
            continue
        found = False
        for raw in sheets:
            t = build_table(raw, filename, key_map)
            if not t.columns:
                continue
            if not t.rows and not t.excluded:
                t.notes.append('This sheet has a header but no data rows.')
            tables.append(t)
            found = True
        if not found:
            file_errors.append({'file': filename, 'error': 'No data was found in this file.'})

    result = merge_tables(tables, add_source_columns, exclude_total_rows)
    if result.columns and len(result.columns) > EXCEL_MAX_COLS:
        raise FileReadError('The merged data has more columns than Excel allows (16,384).')
    if len(result.rows) + 1 > EXCEL_MAX_ROWS:
        raise FileReadError(
            f'The merged data has {len(result.rows):,} rows, more than Excel allows on one sheet '
            '(1,048,576). Please merge the files in smaller groups.')
    result.suggestions = suggest_similar_columns(tables, result)
    result.warnings = collect_warnings(result)
    result.verification = verify(result)
    if result.rows:
        write_output(result, output_path)
        result.verification['file_check'] = readback_check(output_path, result)
        if not result.verification['file_check']['passed']:
            result.verification['passed'] = False
    return result, file_errors
