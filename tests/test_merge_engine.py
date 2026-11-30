"""Accuracy tests for the merge engine.

Run from the repository root:
    python -m unittest discover -s tests -v

The .xlsb/.xlsx pairs in tests/fixtures come from the pandas test suite
(BSD-3 licence) and contain the same data saved in both formats.
Tests that need LibreOffice (to create .xls and .ods files) are skipped
when `soffice` is not installed.
"""
import datetime as dt
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

from openpyxl import Workbook, load_workbook

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

import merge_engine as M  # noqa: E402

FIXTURES = os.path.join(ROOT, 'tests', 'fixtures')
SOFFICE = shutil.which('soffice') or shutil.which('libreoffice')


def make_salary_book(path):
    """A realistic messy register: title rows, ₹/% headers, codes with
    leading zeros, blanks, dates, a Total row and a repeated header row."""
    wb = Workbook()
    ws = wb.active
    ws.title = 'March'
    ws.append(['ABC Pvt Ltd - Salary Register March 2024'])
    ws.append([])
    ws.append(['Emp Code', 'Employee Name', 'Amount (₹)', 'Growth %', 'Join Date', 'Bonus', 'Remarks'])
    ws.append(['00123', 'Ravi', 1500.5, 0.1, dt.datetime(2024, 1, 15), None, '=not a formula'])
    ws.append(['00456', 'Sita', 2000, 0.05, dt.datetime(2024, 2, 1), 300, None])
    ws.append([])
    ws.append(['Emp Code', 'Employee Name', 'Amount (₹)', 'Growth %', 'Join Date', 'Bonus', 'Remarks'])
    ws.append(['00789', 'Amit', 999.99, 0.07, dt.datetime(2024, 3, 10), 0, 'joined late'])
    ws.append(['Total', None, 4500.49, None, None, 300, None])
    ws['D4'].number_format = '0%'
    ws['G4'].data_type = 's'   # text that starts with '=' (not a formula)
    wb.save(path)


def make_second_book(path):
    wb = Workbook()
    ws = wb.active
    ws.title = 'April'
    ws.append(['EMP CODE', 'Emp Name', 'Amount (₹)', 'Growth %', 'Join Date', 'Department'])
    ws.append(['01010', 'Kiran', 1750, 0.02, dt.datetime(2023, 12, 1), 'Accounts'])
    ws.append(['01011', 'Meena', 1250.25, None, dt.datetime(2023, 11, 20), 'Sales'])
    wb.save(path)


def make_grouped_header_book(path):
    wb = Workbook()
    ws = wb.active
    ws.title = 'Sales'
    ws.append(['Region', 'January', None, 'February', None])
    ws.append([None, 'Qty', 'Amount', 'Qty', 'Amount'])
    ws.append(['North', 10, 1000, 12, 1200])
    ws.append(['South', 5, 500, 7, 700])
    ws.merge_cells('B1:C1')
    ws.merge_cells('D1:E1')
    ws.merge_cells('A1:A2')
    wb.save(path)


def soffice_convert(src, fmt, outdir):
    subprocess.run([SOFFICE, '--headless', '--convert-to', fmt, '--outdir', outdir, src],
                   check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=120)
    base = os.path.splitext(os.path.basename(src))[0]
    return os.path.join(outdir, base + '.' + fmt.split(':')[0])


class EngineTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.out = os.path.join(self.tmp, 'merged.xlsx')

    def tearDown(self):
        shutil.rmtree(self.tmp, ignore_errors=True)

    def path(self, name):
        return os.path.join(self.tmp, name)

    def merged_rows(self):
        wb = load_workbook(self.out)
        ws = wb['Merged_Data']
        rows = [list(r) for r in ws.iter_rows(values_only=True)]
        return rows[0], rows[1:], wb

    # ---------------------------------------------------------------- core
    def test_values_are_copied_exactly(self):
        a = self.path('a.xlsx')
        make_salary_book(a)
        result, errors = M.merge_files([(a, 'a.xlsx')], self.out, with_report=True)
        self.assertEqual(errors, [])
        header, rows, wb = self.merged_rows()
        self.assertEqual(header, ['Source_File', 'Source_Sheet', 'Emp Code', 'Employee Name',
                                  'Amount (₹)', 'Growth %', 'Join Date', 'Bonus', 'Remarks'])
        ravi = rows[0]
        self.assertEqual(ravi[2], '00123')                        # leading zeros kept
        self.assertEqual(ravi[4], 1500.5)
        self.assertEqual(ravi[6], dt.datetime(2024, 1, 15))       # real date
        self.assertIsNone(ravi[7])                                # blank stays blank (not 0)
        self.assertEqual(ravi[8], '=not a formula')               # text, not a formula
        ws = wb['Merged_Data']
        self.assertEqual(ws['I2'].data_type, 's')
        self.assertEqual(ws['F2'].number_format, '0%')            # source format kept
        self.assertEqual(rows[2][7], 0)                           # a real zero stays zero

    def test_title_rows_skipped_and_repeated_header_removed(self):
        a = self.path('a.xlsx')
        make_salary_book(a)
        result, _ = M.merge_files([(a, 'a.xlsx')], self.out, with_report=True)
        src = result.verification['sources'][0]
        self.assertEqual(src['header_row'], 3)
        self.assertEqual(src['excluded_detail'], {'repeated header row': 1})
        names = [r[3] for r in result.rows]
        self.assertEqual(names, ['Ravi', 'Sita', 'Amit', None])  # Total row kept by default
        self.assertTrue(any('Total' in w for w in result.warnings))
        self.assertTrue(result.verification['passed'])

    def test_exclude_total_rows_option(self):
        a = self.path('a.xlsx')
        make_salary_book(a)
        result, _ = M.merge_files([(a, 'a.xlsx')], self.out, with_report=True, exclude_total_rows=True)
        self.assertEqual(len(result.rows), 3)
        self.assertTrue(result.verification['passed'])
        amount = next(c for c in result.verification['columns'] if c['column'] == 'Amount (₹)')
        self.assertAlmostEqual(amount['output_total'], 1500.5 + 2000 + 999.99, places=9)

    def test_case_and_space_differences_merge_but_different_names_do_not(self):
        a, b = self.path('a.xlsx'), self.path('b.xlsx')
        make_salary_book(a)
        make_second_book(b)
        result, _ = M.merge_files([(a, 'a.xlsx'), (b, 'b.xlsx')], self.out, with_report=True)
        self.assertIn('Emp Code', result.columns)
        self.assertNotIn('EMP CODE', result.columns)     # same column, different case
        self.assertIn('Emp Name', result.columns)        # different name: kept separate...
        self.assertEqual(result.columns.index('Employee Name') + 0, 3)
        sugg = [(s['from'], s['to']) for s in result.suggestions]
        self.assertIn(('Emp Name', 'Employee Name'), sugg)   # ...but suggested to the user
        self.assertTrue(result.verification['passed'])

    def test_column_map_combines_columns(self):
        a, b = self.path('a.xlsx'), self.path('b.xlsx')
        make_salary_book(a)
        make_second_book(b)
        result, _ = M.merge_files([(a, 'a.xlsx'), (b, 'b.xlsx')], self.out, with_report=True,
                                  column_map={'Emp Name': 'Employee Name'})
        self.assertNotIn('Emp Name', result.columns)
        col = result.columns.index('Employee Name')
        self.assertEqual([r[col] for r in result.rows][-2:], ['Kiran', 'Meena'])
        self.assertTrue(result.verification['passed'])

    def test_column_order_follows_first_file(self):
        a, b = self.path('a.xlsx'), self.path('b.xlsx')
        make_salary_book(a)
        make_second_book(b)
        result, _ = M.merge_files([(a, 'a.xlsx'), (b, 'b.xlsx')], self.out, with_report=True)
        self.assertEqual(result.columns[:9], ['Source_File', 'Source_Sheet', 'Emp Code', 'Employee Name',
                                              'Amount (₹)', 'Growth %', 'Join Date', 'Bonus', 'Remarks'])
        self.assertEqual(result.columns[9:], ['Emp Name', 'Department'])

    def test_without_source_columns(self):
        a = self.path('a.xlsx')
        make_salary_book(a)
        result, _ = M.merge_files([(a, 'a.xlsx')], self.out, with_report=True, add_source_columns=False)
        self.assertEqual(result.columns[0], 'Emp Code')
        self.assertTrue(result.verification['passed'])

    def test_grouped_two_row_header(self):
        p = self.path('g.xlsx')
        make_grouped_header_book(p)
        result, _ = M.merge_files([(p, 'g.xlsx')], self.out, with_report=True)
        self.assertEqual(result.columns[2:], ['Region', 'January - Qty', 'January - Amount',
                                              'February - Qty', 'February - Amount'])
        self.assertEqual(len(result.rows), 2)
        self.assertTrue(result.verification['passed'])

    def test_verification_catches_a_lost_row(self):
        a = self.path('a.xlsx')
        make_salary_book(a)
        result, _ = M.merge_files([(a, 'a.xlsx')], self.out, with_report=True)
        # Simulate a merge bug: drop one row and re-verify
        result.rows.pop(0)
        result.formats.pop(0)
        result.row_source.pop(0)
        v = M.verify(result)
        self.assertFalse(v['passed'])
        self.assertFalse(v['sources'][0]['rows_ok'])

    def test_verification_catches_a_changed_value(self):
        a = self.path('a.xlsx')
        make_salary_book(a)
        result, _ = M.merge_files([(a, 'a.xlsx')], self.out, with_report=True)
        result.rows[0][2] = '123'   # leading zeros lost
        v = M.verify(result)
        self.assertFalse(v['passed'])
        self.assertFalse(v['sources'][0]['cells_ok'])

    def test_verification_catches_a_shifted_column(self):
        a = self.path('a.xlsx')
        make_salary_book(a)
        result, _ = M.merge_files([(a, 'a.xlsx')], self.out, with_report=True)
        row = result.rows[1]
        row[4], row[7] = row[7], row[4]   # Amount and Bonus swapped in one row
        self.assertFalse(M.verify(result)['passed'])

    def test_readback_catches_a_damaged_file(self):
        a = self.path('a.xlsx')
        make_salary_book(a)
        result, _ = M.merge_files([(a, 'a.xlsx')], self.out, with_report=True)
        self.assertTrue(result.verification['file_check']['passed'])
        wb = load_workbook(self.out)
        wb['Merged_Data']['E2'] = 1
        wb.save(self.out)
        self.assertFalse(M.readback_check(self.out, result)['passed'])

    # ------------------------------------------------------------ formats
    def test_csv_values(self):
        p = self.path('c.csv')
        with open(p, 'w', encoding='utf-8', newline='') as fh:
            fh.write('Emp Code,Name,Amount,Joined,Account No,Note\n')
            fh.write('00123,Ravi,"1,500.50",2024-01-15,123456789012345678,"multi\nline"\n')
            fh.write('456,Sita,"1,23,456",15/01/2024,42,\n')
        result, errors = M.merge_files([(p, 'c.csv')], self.out, with_report=True)
        self.assertEqual(errors, [])
        r1, r2 = result.rows
        self.assertEqual(r1[2], '00123')
        self.assertEqual(r1[4], 1500.5)
        self.assertEqual(r1[5], dt.datetime(2024, 1, 15))
        self.assertEqual(r1[6], '123456789012345678')      # >15 digits stays text
        self.assertEqual(r1[7], 'multi\nline')
        self.assertEqual(r2[2], 456)
        self.assertEqual(r2[4], 123456)                    # Indian grouping
        self.assertEqual(r2[5], '15/01/2024')              # ambiguous date kept as text
        self.assertTrue(result.verification['passed'])

    def test_semicolon_csv_does_not_misread_decimal_commas(self):
        p = self.path('eu.csv')
        with open(p, 'w', encoding='cp1252', newline='') as fh:
            fh.write('Name;Betrag\nMüller;1,50\nSchmidt;2,75\n')
        result, _ = M.merge_files([(p, 'eu.csv')], self.out, with_report=True)
        self.assertEqual(result.columns[2:], ['Name', 'Betrag'])
        self.assertEqual(result.rows[0][2:], ['Müller', '1,50'])

    def test_xlsb_matches_xlsx(self):
        for base in ('test1', 'times_1900', 'times_1904'):
            xb, _ = M.read_file(os.path.join(FIXTURES, base + '.xlsb'), base + '.xlsb')
            xx, _ = M.read_file(os.path.join(FIXTURES, base + '.xlsx'), base + '.xlsx')
            self.assertEqual(len(xb), len(xx))
            for sb, sx in zip(xb, xx):
                self.assertEqual([[M.canon(v) for v in r] for r in sb.rows],
                                 [[M.canon(v) for v in r] for r in sx.rows], f'{base} {sb.name}')

    def test_xlsb_merge(self):
        p = os.path.join(FIXTURES, 'test1.xlsb')
        result, errors = M.merge_files([(p, 'test1.xlsb')], self.out, with_report=True)
        self.assertEqual(errors, [])
        self.assertTrue(result.verification['passed'])
        self.assertIsInstance(result.rows[0][2], dt.datetime)

    def test_html_disguised_as_xls(self):
        p = self.path('bank.xls')
        with open(p, 'w', encoding='utf-8') as fh:
            fh.write('<html><body><table>'
                     '<tr><th>Txn Date</th><th>Narration</th><th>Chq No</th><th>Debit</th></tr>'
                     '<tr><td>2024-04-01</td><td>NEFT &amp; charges</td><td>000123</td><td>1,250.00</td></tr>'
                     '<tr><td>2024-04-02</td><td>ATM</td><td></td><td>500</td></tr>'
                     '</table></body></html>')
        result, errors = M.merge_files([(p, 'bank.xls')], self.out, with_report=True)
        self.assertEqual(errors, [])
        self.assertEqual(result.columns[2:], ['Txn Date', 'Narration', 'Chq No', 'Debit'])
        self.assertEqual(result.rows[0][2:], [dt.datetime(2024, 4, 1), 'NEFT & charges', '000123', 1250.0])
        self.assertTrue(result.verification['passed'])

    def test_xml_spreadsheet_2003(self):
        p = self.path('old.xml')
        with open(p, 'w', encoding='utf-8') as fh:
            fh.write('<?xml version="1.0"?>\n'
                     '<Workbook xmlns="urn:schemas-microsoft-com:office:spreadsheet" '
                     'xmlns:ss="urn:schemas-microsoft-com:office:spreadsheet">'
                     '<Worksheet ss:Name="Data"><Table>'
                     '<Row><Cell><Data ss:Type="String">Code</Data></Cell>'
                     '<Cell><Data ss:Type="String">Value</Data></Cell>'
                     '<Cell><Data ss:Type="String">When</Data></Cell></Row>'
                     '<Row><Cell><Data ss:Type="String">007</Data></Cell>'
                     '<Cell><Data ss:Type="Number">12.5</Data></Cell>'
                     '<Cell><Data ss:Type="DateTime">2024-05-06T00:00:00.000</Data></Cell></Row>'
                     '<Row><Cell ss:Index="2"><Data ss:Type="Number">3</Data></Cell></Row>'
                     '</Table></Worksheet></Workbook>')
        result, errors = M.merge_files([(p, 'old.xml')], self.out, with_report=True)
        self.assertEqual(errors, [])
        self.assertEqual(result.rows[0][2:], ['007', 12.5, dt.datetime(2024, 5, 6)])
        self.assertEqual(result.rows[1][2:], [None, 3, None])
        self.assertTrue(result.verification['passed'])

    def test_macro_and_template_workbooks(self):
        for ext in ('xlsm', 'xltx'):
            p = self.path('a.' + ext)
            make_salary_book(p)
            result, errors = M.merge_files([(p, 'a.' + ext)], self.out, with_report=True)
            self.assertEqual(errors, [], ext)
            self.assertEqual(result.rows[0][2], '00123')

    @unittest.skipUnless(SOFFICE, 'LibreOffice not installed')
    def test_xls_and_ods_match_xlsx(self):
        a = self.path('a.xlsx')
        make_salary_book(a)
        xls = soffice_convert(a, 'xls', self.tmp)
        ods = soffice_convert(a, 'ods', self.tmp)
        base, _ = M.merge_files([(a, 'a.xlsx')], self.out, with_report=True)
        for p in (xls, ods):
            out = self.path('m_' + os.path.basename(p) + '.xlsx')
            result, errors = M.merge_files([(p, 'a.xlsx')], out, with_report=True)
            self.assertEqual(errors, [], p)
            self.assertTrue(result.verification['passed'], p)
            self.assertEqual([[M.canon(v) for v in r[2:]] for r in result.rows],
                             [[M.canon(v) for v in r[2:]] for r in base.rows], p)

    def test_formula_without_saved_result_is_reported(self):
        p = self.path('f.xlsx')
        wb = Workbook()
        ws = wb.active
        ws.append(['Item', 'Qty', 'Value'])
        ws.append(['Pen', 2, '=B2*10'])   # never calculated, so no saved result
        wb.save(p)
        result, _ = M.merge_files([(p, 'f.xlsx')], self.out, with_report=True)
        self.assertTrue(any('formula' in w for w in result.warnings))

    def test_fast_reader_matches_openpyxl(self):
        """The fast .xlsx reader must give exactly what openpyxl gives."""
        paths = [os.path.join(FIXTURES, f) for f in os.listdir(FIXTURES) if f.endswith('.xlsx')]
        for maker, name in ((make_salary_book, 's.xlsx'), (make_second_book, 'b.xlsx'),
                            (make_grouped_header_book, 'g.xlsx')):
            maker(self.path(name))
            paths.append(self.path(name))
        a = self.path('a.xlsx')
        make_salary_book(a)
        M.merge_files([(a, 'a.xlsx'), (os.path.join(FIXTURES, 'test1.xlsx'), 't.xlsx')], self.out, with_report=True)
        paths.append(self.out)   # our own output too
        for p in paths:
            fast = M._fast_read_ooxml(p)
            slow = M._read_ooxml_openpyxl(p)
            self.assertEqual([s.name for s in fast], [s.name for s in slow], p)
            for f, o in zip(fast, slow):
                self.assertEqual([[M.canon(v) for v in r] for r in f.rows],
                                 [[M.canon(v) for v in r] for r in o.rows], f'{p} {f.name}')
                ff = [[x for x, v in zip(fr, vr) if v is not None] for fr, vr in zip(f.formats, f.rows)]
                of = [[x for x, v in zip(orow, vr) if v is not None] for orow, vr in zip(o.formats, o.rows)]
                self.assertEqual(ff, of, f'{p} {f.name} formats')

    def test_excel_escaped_characters_are_decoded(self):
        p = self.path('esc.xlsx')
        wb = Workbook()
        ws = wb.active
        ws.append(['Name', 'Note'])
        ws.append(['A', 'x'])
        wb.save(p)
        # Rewrite the shared string the way Excel stores a line break
        import zipfile
        src = zipfile.ZipFile(p)
        out_p = self.path('esc2.xlsx')
        with zipfile.ZipFile(out_p, 'w') as dst:
            for item in src.infolist():
                data = src.read(item.filename)
                if item.filename.endswith('.xml'):
                    data = data.replace(b'<t>x</t>', b'<t>line1_x000D_line2 a_x005F_x000D_b</t>')
                dst.writestr(item, data)
        src.close()
        sheets = M._fast_read_ooxml(out_p)
        self.assertEqual(sheets[0].rows[1][1], 'line1\rline2 a_x000D_b')

    def test_default_merge_writes_one_sheet(self):
        a = self.path('a.xlsx')
        make_salary_book(a)
        result, _ = M.merge_files([(a, 'a.xlsx')], self.out)
        self.assertIsNone(result.verification)
        wb = load_workbook(self.out, read_only=True)
        self.assertEqual(wb.sheetnames, ['Merged_Data'])
        wb.close()

    def test_formatted_empty_rows_are_not_stored(self):
        # Real files often have formatting down to row 1,048,576
        import zipfile
        base = self.path('base.xlsx')
        make_second_book(base)
        heavy = self.path('heavy.xlsx')
        src = zipfile.ZipFile(base)
        with zipfile.ZipFile(heavy, 'w', zipfile.ZIP_DEFLATED) as dst:
            for item in src.infolist():
                data = src.read(item.filename)
                if item.filename.startswith('xl/worksheets/sheet'):
                    empty = ''.join(f'<row r="{n}" s="1" customFormat="1"/>' for n in range(10, 1048577))
                    data = data.replace(b'</sheetData>', empty.encode() + b'</sheetData>')
                dst.writestr(item.filename, data)
        src.close()
        sheets, _ = M.read_file(heavy, 'heavy.xlsx')
        self.assertEqual(len(sheets[0].rows), 3)
        result, _ = M.merge_files([(heavy, 'heavy.xlsx')], self.out)
        self.assertEqual(len(result.rows), 2)

    def test_unreadable_file_is_reported_not_silently_skipped(self):
        bad = self.path('bad.xlsx')
        with open(bad, 'wb') as fh:
            fh.write(b'PK\x03\x04 this is not really a zip')
        a = self.path('a.xlsx')
        make_salary_book(a)
        result, errors = M.merge_files([(a, 'a.xlsx'), (bad, 'bad.xlsx')], self.out, with_report=True)
        self.assertEqual(len(errors), 1)
        self.assertEqual(errors[0]['file'], 'bad.xlsx')
        self.assertTrue(result.rows)

    def test_large_merge_is_verified(self):
        p = self.path('big.xlsx')
        wb = Workbook(write_only=True)
        ws = wb.create_sheet('Data')
        ws.append(['ID', 'Name', 'Amount', 'Date'])
        for i in range(20000):
            ws.append([f'{i:06d}', f'Name {i}', i * 1.25, dt.datetime(2024, 1, 1) + dt.timedelta(days=i % 365)])
        wb.save(p)
        result, _ = M.merge_files([(p, 'big.xlsx'), (p, 'big2.xlsx')], self.out, with_report=True)
        self.assertEqual(len(result.rows), 40000)
        self.assertTrue(result.verification['passed'])
        self.assertTrue(result.verification['file_check']['passed'])


if __name__ == '__main__':
    unittest.main()
