"""FastAPI webhook. Run:  uvicorn app:app --reload"""
from fastapi import FastAPI
from pydantic import BaseModel

from srjbtk_registration import build_reply, init_db, process_devotee_message

app = FastAPI(title="SRJBTK Registration")
init_db()


class Incoming(BaseModel):
    message: str
    sender: str | None = None   # WhatsApp number of the person who posted


@app.post("/whatsapp/registration")
def register(payload: Incoming):
    result = process_devotee_message(payload.message, sender=payload.sender)
    return {"reply": build_reply(result), **result}


@app.get("/health")
def health():
    return {"ok": True}
