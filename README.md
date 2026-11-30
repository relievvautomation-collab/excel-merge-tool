# Excel Sheet Consolidator

Free online tool that merges many spreadsheet files, and all their sheets,
into **one Excel tab**.

## Supported files

| Type | Extensions |
| --- | --- |
| Excel workbook / macro / template | `.xlsx` `.xlsm` `.xltx` `.xltm` |
| Excel binary workbook | `.xlsb` |
| Excel 97-2003 | `.xls` (also the HTML / XML "fake .xls" files exported by banks, Tally, ERPs) |
| Excel 2003 XML | `.xml` |
| OpenDocument | `.ods` |
| Text | `.csv` `.tsv` `.txt` (delimiter and encoding detected automatically) |

The format is detected from the file's content, not only its name.

## Accuracy rules

- Values are copied exactly: text stays text (`00123` keeps its zeros), numbers
  stay numbers, dates stay dates, blank cells stay blank, and text that starts
  with `=` is not turned into a formula.
- Headers keep every character (`Amount (₹)`, `Growth %`, ...).
- Columns are matched by name, ignoring only case, extra spaces and underscores.
  The column order follows the first file.
- Blank rows and repeated header rows are left out; `Total` rows can optionally
  be left out too.
- Formatting applied to empty rows (down to row 1,048,576) is ignored, so such
  files stay fast and light.

## Run locally

```bash
pip install -r requirements.txt
python app.py            # http://localhost:10000
```

## Tests

The website merges without extra checks to stay fast. The test suite runs the
same merge with `with_report=True`, which checks every row, cell and numeric
column total against the source files, to prove the merge is exact.

```bash
python -m unittest discover -s tests -v
```

The `.xls`/`.ods` tests use LibreOffice (`soffice`) to create files and are
skipped when it is not installed. The `.xlsb`/`.xlsx` pairs in
`tests/fixtures` come from the pandas test suite (BSD-3 licence).
