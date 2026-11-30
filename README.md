# Excel Sheet Consolidator

Free online tool that merges many spreadsheet files into one Excel sheet, and
**verifies every merge** before the file can be downloaded.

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
  Similar names (`Emp Name` / `Employee Name`) are *suggested*, never merged
  silently. The user can combine them with one click.
- Nothing is dropped silently. Blank rows, repeated header rows and (optionally)
  `Total` rows are counted and listed in the report.

## Verification (every merge)

1. Rows in each source sheet = rows in the merged file (after the listed exclusions).
2. Every non-empty source cell is found in the same row and under the same column.
3. The total of every numeric column matches the source total.
4. The saved `.xlsx` is re-opened with an independent reader and compared cell by
   cell. If this fails, the file is not offered for download.

The results are shown on screen and written to a **Verification** sheet in the output.

## Run locally

```bash
pip install -r requirements.txt
python app.py            # http://localhost:10000
```

## Tests

```bash
python -m unittest discover -s tests -v
```

The `.xls`/`.ods` tests use LibreOffice (`soffice`) to create files and are
skipped when it is not installed. The `.xlsb`/`.xlsx` pairs in
`tests/fixtures` come from the pandas test suite (BSD-3 licence).
