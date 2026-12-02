from datetime import date, datetime

from lakehouse.mongo_export import to_documents


def test_documents_get_stable_ids_and_mongo_friendly_types():
    rows = [{"Year": 2024, "Month": 1, "total": float("nan"), "day": date(2024, 1, 1)}]
    doc = to_documents(rows, ["Year", "Month"])[0]
    assert doc["_id"] == "2024|1"
    assert doc["total"] is None
    assert doc["day"] == datetime(2024, 1, 1)
