"""
FastAPI endpoint & background scheduler for SRJBTK WhatsApp registration.

- POST /warequests       -> inserts raw WhatsApp content into darshanmanagement.warequests,
                            gets requestid, and schedules parsing into warequestsparsed.
- POST /warequests/sync  -> parses any requestid in warequests missing from warequestsparsed.
- GET  /warequests/{id}  -> returns request + parsed rows from warequestsparsed.
- Background poller      -> periodically checks warequests vs warequestsparsed for new requestids.

Run: uvicorn api:app --host 0.0.0.0 --port 8000
"""
import asyncio
import json
import logging
import os
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import BackgroundTasks, FastAPI, HTTPException, Request
from sqlalchemy import String, cast, select

from srjbtk_registration import (
    _load_tables,
    insert_warequest,
    process_single_request,
    process_warequests,
)

log = logging.getLogger("srjbtk.api")
SYNC_INTERVAL_SECONDS = int(os.getenv("SYNC_INTERVAL_SECONDS", "60"))


async def _periodic_sync_loop():
    while True:
        try:
            summary = await asyncio.to_thread(process_warequests)
            if summary["processed_requests"]:
                log.info("Scheduled sync: %s", summary)
        except RuntimeError as exc:
            log.error("Scheduled sync skipped: %s", exc)
        except Exception:
            log.exception("Scheduled sync failed")
        await asyncio.sleep(SYNC_INTERVAL_SECONDS)


@asynccontextmanager
async def lifespan(_app: FastAPI):
    task = asyncio.create_task(_periodic_sync_loop())
    try:
        yield
    finally:
        task.cancel()


app = FastAPI(title="SRJBTK WhatsApp Registration API", lifespan=lifespan)


@app.post("/warequests")
@app.post("/whatsapp/registration")
async def create_warequest(
    request: Request,
    background_tasks: BackgroundTasks,
    sender: Optional[str] = None,
):
    raw_text = (await request.body()).decode("utf-8", errors="replace").strip()
    if not raw_text:
        raise HTTPException(status_code=400, detail="request body is required")

    content_type = (request.headers.get("content-type") or "").lower()
    req_sender = sender or request.headers.get("x-sender")
    text_body = raw_text

    if "application/json" in content_type or raw_text.startswith("{"):
        try:
            data = json.loads(raw_text)
            if isinstance(data, dict):
                text_body = (data.get("content") or data.get("message") or "").strip()
                req_sender = data.get("sender") or req_sender
        except json.JSONDecodeError:
            if "application/json" in content_type:
                raise HTTPException(status_code=400, detail="invalid JSON body")

    if not text_body:
        raise HTTPException(status_code=400, detail="content is required")

    request_id = insert_warequest(content=text_body, sender=req_sender)
    background_tasks.add_task(process_single_request, request_id)
    return {"status": "scheduled", "requestid": request_id}


@app.post("/warequests/sync")
def sync_warequests(limit: int = 100):
    return process_warequests(limit=limit)


@app.get("/warequests/{request_id}")
def get_warequest(request_id: str):
    eng, req_tbl, parsed_tbl, req_id_col, _, parsed_req_id_col = _load_tables()
    with eng.connect() as conn:
        req_row = conn.execute(
            select(req_tbl).where(cast(req_tbl.c[req_id_col], String) == request_id)
        ).first()
        if not req_row:
            raise HTTPException(status_code=404, detail="requestid not found")

        parsed_rows = [
            dict(r._mapping)
            for r in conn.execute(
                select(parsed_tbl).where(cast(parsed_tbl.c[parsed_req_id_col], String) == request_id)
            )
        ]
    return {"request": dict(req_row._mapping), "parsed": parsed_rows}
