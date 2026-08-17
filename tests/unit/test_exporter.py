import io
import zipfile

from app.services.exporter import export_xlsx
from openpyxl import load_workbook


def test_xlsx_export_strips_illegal_document_characters_and_truncates_cells():
    payload = "ok\x00\x07\x1f" + ("x" * 40_000)
    content = export_xlsx([{"title": payload, "attachments": [{"document": {"pages": [{"page": 1, "text": payload}]}}]}])

    workbook = load_workbook(io.BytesIO(content), read_only=True)
    expected = "ok" + ("x" * (32_767 - 2))
    assert expected in list(next(workbook["Данные"].iter_rows(min_row=2, values_only=True)))
    assert expected in list(next(workbook["Вложения"].iter_rows(min_row=2, values_only=True)))


def test_xlsx_export_keeps_formula_looking_crawled_text_as_text():
    content = export_xlsx([{"title": "=HYPERLINK(\"https://example.com\")"}])

    workbook = load_workbook(io.BytesIO(content), read_only=True, data_only=False)
    assert workbook["Данные"]["A2"].value == '=HYPERLINK("https://example.com")'
    with zipfile.ZipFile(io.BytesIO(content)) as archive:
        assert b"<f>" not in archive.read("xl/worksheets/sheet1.xml")
