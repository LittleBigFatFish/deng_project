"""Unit tests for the in-memory conversion used by the cloud ingestion.

Run inside the Airflow container (no extra packages needed):
    docker compose exec airflow python -m unittest discover -s tests -v
"""
import json
import unittest

from pipeline.gcs import json_table_to_ndjson


def ndjson_rows(data: bytes) -> list[dict]:
    return [json.loads(line) for line in data.decode("utf-8").splitlines()]


class JsonTableToNdjsonTest(unittest.TestCase):
    def test_one_object_per_row_with_normalised_keys(self):
        source = {"headers": ["ID", "Aircraft Tail #", "DEP: Code"], "rows": [[1, "N908JE", "PBI"], [2, "N212JE", "TEB"]]}

        rows = ndjson_rows(json_table_to_ndjson(json.dumps(source).encode()))

        self.assertEqual(rows, [
            {"id": "1", "aircraft_tail_num": "N908JE", "dep_code": "PBI"},
            {"id": "2", "aircraft_tail_num": "N212JE", "dep_code": "TEB"},
        ])

    def test_missing_and_empty_values_become_null_like_the_postgres_load(self):
        source = {"headers": ["Flight_No.", "Comment", "Known"], "rows": [[None, "", "Yes"]]}

        rows = ndjson_rows(json_table_to_ndjson(json.dumps(source).encode()))

        self.assertEqual(rows, [{"flight_no": None, "comment": None, "known": "Yes"}])

    def test_non_ascii_names_survive_unchanged(self):
        source = {"headers": ["First Last"], "rows": [["Zoë Ñúñez"]]}

        rows = ndjson_rows(json_table_to_ndjson(json.dumps(source).encode()))

        self.assertEqual(rows[0]["first_last"], "Zoë Ñúñez")

    def test_broken_source_format_raises(self):
        with self.assertRaises(KeyError):
            json_table_to_ndjson(b'{"rows": []}')


if __name__ == "__main__":
    unittest.main()
