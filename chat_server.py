import json
import os
from datetime import datetime
from typing import Dict, Optional

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from sqlalchemy import Boolean, Column, Integer, String, create_engine, inspect, text
from sqlalchemy.orm import declarative_base, sessionmaker

raw_db_url = os.getenv("DATABASE_URL", "sqlite:///./whatsapp_clone.db").strip()
if raw_db_url.startswith("postgres://"):
    DATABASE_URL = raw_db_url.replace("postgres://", "postgresql+psycopg://", 1)
elif raw_db_url.startswith("postgresql://"):
    DATABASE_URL = raw_db_url.replace("postgresql://", "postgresql+psycopg://", 1)
else:
    DATABASE_URL = raw_db_url

is_sqlite = DATABASE_URL.startswith("sqlite")
engine = create_engine(
    DATABASE_URL,
    connect_args={"check_same_thread": False} if is_sqlite else {},
    pool_pre_ping=True,
)
SessionLocal = sessionmaker(autocommit=False, autoflush=False, bind=engine)
Base = declarative_base()


class Message(Base):
    __tablename__ = "messages"

    id = Column(Integer, primary_key=True, index=True)
    sender_id = Column(String, index=True, nullable=False)
    receiver_id = Column(String, index=True, nullable=False)
    content = Column(String, nullable=False)
    time = Column(String, nullable=False)
    is_read = Column(Boolean, default=False, nullable=False)


Base.metadata.create_all(bind=engine)

# Ensure is_read column exists on existing tables across SQLite and PostgreSQL
inspector = inspect(engine)
if "messages" in inspector.get_table_names():
    existing_cols = {col["name"] for col in inspector.get_columns("messages")}
    if "is_read" not in existing_cols:
        with engine.begin() as conn:
            conn.execute(
                text("ALTER TABLE messages ADD COLUMN is_read BOOLEAN NOT NULL DEFAULT FALSE")
            )

app = FastAPI(title="WhatsApp Clone Backend")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

active_connections: Dict[str, WebSocket] = {}


@app.get("/")
def health_check():
    return {"status": "ok", "online_users": list(active_connections.keys())}


@app.get("/chats/{user_id}")
def get_chats(user_id: str, known_peers: str = "user_2,user_3,user_4"):
    db = SessionLocal()
    try:
        peer_list = [
            p.strip()
            for p in known_peers.split(",")
            if p.strip() and p.strip() != user_id
        ]
        rows = (
            db.query(Message)
            .filter((Message.sender_id == user_id) | (Message.receiver_id == user_id))
            .order_by(Message.id.asc())
            .all()
        )

        latest_by_peer: Dict[str, Optional[Message]] = {}
        for r in rows:
            peer = r.receiver_id if r.sender_id == user_id else r.sender_id
            if peer and peer != user_id:
                latest_by_peer[peer] = r

        for peer in peer_list:
            latest_by_peer.setdefault(peer, None)

        return [
            {
                "peer_id": peer,
                "last_message": last_msg.content if last_msg else "Tap to start chatting",
                "time": last_msg.time if last_msg else "",
                "online": peer in active_connections,
            }
            for peer, last_msg in latest_by_peer.items()
        ]
    finally:
        db.close()


@app.get("/messages")
def get_messages(user_a: str, user_b: str):
    db = SessionLocal()
    try:
        rows = (
            db.query(Message)
            .filter(
                ((Message.sender_id == user_a) & (Message.receiver_id == user_b))
                | ((Message.sender_id == user_b) & (Message.receiver_id == user_a))
            )
            .order_by(Message.id.asc())
            .all()
        )
        return [
            {
                "id": r.id,
                "sender_id": r.sender_id,
                "receiver_id": r.receiver_id,
                "content": r.content,
                "time": r.time,
                "is_read": bool(r.is_read),
            }
            for r in rows
        ]
    finally:
        db.close()


@app.websocket("/ws/{user_id}")
async def websocket_endpoint(websocket: WebSocket, user_id: str):
    await websocket.accept()
    active_connections[user_id] = websocket
    try:
        while True:
            raw_data = await websocket.receive_text()
            data = json.loads(raw_data)
            event_type = data.get("type", "message")
            receiver_id = str(data.get("receiver_id", ""))

            if event_type == "typing":
                if receiver_id in active_connections:
                    await active_connections[receiver_id].send_text(
                        json.dumps({
                            "type": "typing",
                            "sender_id": user_id,
                            "receiver_id": receiver_id,
                            "is_typing": bool(data.get("is_typing", False)),
                        })
                    )
                continue

            if event_type == "read":
                if receiver_id:
                    db = SessionLocal()
                    try:
                        db.query(Message).filter(
                            (Message.sender_id == receiver_id)
                            & (Message.receiver_id == user_id)
                            & (Message.is_read == False)  # noqa: E712
                        ).update({"is_read": True}, synchronize_session=False)
                        db.commit()
                    finally:
                        db.close()

                if receiver_id in active_connections:
                    await active_connections[receiver_id].send_text(
                        json.dumps({
                            "type": "read",
                            "reader_id": user_id,
                            "sender_id": receiver_id,
                        })
                    )
                continue

            content = str(data.get("content", ""))
            time_str = str(data.get("time") or datetime.now().strftime("%H:%M"))
            if not receiver_id or not content:
                continue

            db = SessionLocal()
            try:
                db_msg = Message(
                    sender_id=str(data.get("sender_id", user_id)),
                    receiver_id=receiver_id,
                    content=content,
                    time=time_str,
                    is_read=False,
                )
                db.add(db_msg)
                db.commit()
                db.refresh(db_msg)
                msg_id = db_msg.id
            finally:
                db.close()

            msg_record = {
                "type": "message",
                "id": msg_id,
                "sender_id": str(data.get("sender_id", user_id)),
                "receiver_id": receiver_id,
                "content": content,
                "time": time_str,
                "is_read": False,
            }

            if receiver_id in active_connections:
                await active_connections[receiver_id].send_text(json.dumps(msg_record))
    except WebSocketDisconnect:
        active_connections.pop(user_id, None)
