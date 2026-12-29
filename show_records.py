"""Print parsed pilgrim records from darshanmanagement.warequestsparsed."""
from sqlalchemy import select

from srjbtk_registration import _get_wa_engine, _resolve_table

eng = _get_wa_engine()
parsed_tbl = _resolve_table(["warequestsparsed", "warequestparsed"], target_engine=eng)

with eng.connect() as conn:
    print(f"\n--- {eng.url.database}.{parsed_tbl.fullname} ---")
    for row in conn.execute(select(parsed_tbl).limit(50)):
        print(dict(row._mapping))
