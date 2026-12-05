"""Unit tests for the file checks shared by the local and the cloud pipeline.

Run inside the Airflow container:
    docker compose exec airflow python -m unittest discover -s tests -v
"""
import json
import unittest

from pipeline.config import SOURCES
from pipeline.validate import ValidationError, validate_bytes

FLIGHT_COLUMNS = SOURCES["flights"]["required_columns"]


def flights_file(columns: list[str], rows: int) -> bytes:
    return json.dumps({"headers": columns, "rows": [["x"] * len(columns)] * rows}).encode()


class ValidateBytesTest(unittest.TestCase):
    def test_valid_file_passes(self):
        result = validate_bytes("flights", flights_file(FLIGHT_COLUMNS, 5_001))

        self.assertEqual(result["rows"], 5_001)

    def test_missing_column_is_rejected(self):
        columns = [c for c in FLIGHT_COLUMNS if c != "Date"]

        with self.assertRaisesRegex(ValidationError, "missing columns.*Date"):
            validate_bytes("flights", flights_file(columns, 5_001))

    def test_truncated_file_is_rejected_by_row_range(self):
        with self.assertRaisesRegex(ValidationError, "10 rows"):
            validate_bytes("flights", flights_file(FLIGHT_COLUMNS, 10))

    def test_unparseable_file_is_rejected(self):
        with self.assertRaisesRegex(ValidationError, "cannot be parsed"):
            validate_bytes("flights", b"<html>rate limited</html>")

    def test_csv_with_quoted_newline_counts_rows_correctly(self):
        header = ",".join(SOURCES["airports"]["required_columns"])
        row = ",".join(['"multi\nline"'] + ["x"] * (len(SOURCES["airports"]["required_columns"]) - 1))
        data = (header + "\n" + "\n".join([row] * 80_000) + "\n").encode()

        self.assertEqual(validate_bytes("airports", data)["rows"], 80_000)


if __name__ == "__main__":
    unittest.main()
