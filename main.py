from fastapi import FastAPI, WebSocket, WebSocketDisconnect, UploadFile, File
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from typing import List, Dict
import shutil
import os
import sqlite3
import json
from datetime import datetime
import yt_dlp
import urllib.request
import urllib.parse
import re

app = FastAPI()

app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_credentials=True, allow_methods=["*"], allow_headers=["*"])

if not os.path.exists("uploads"): os.makedirs("uploads")
app.mount("/uploads", StaticFiles(directory="uploads"), name="uploads")

def init_db():
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT, 
            room_id TEXT, 
            sender TEXT,
            message TEXT,
            is_read INTEGER DEFAULT 0
        )
    """)
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS group_members (
            group_id TEXT,
            username TEXT
        )
    """)
    conn.commit()
    conn.close()

def save_message(room_id: str, sender: str, msg: str) -> int:
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute("INSERT INTO messages (room_id, sender, message) VALUES (?, ?, ?)", (room_id, sender, msg))
    msg_id = cursor.lastrowid
    conn.commit()
    conn.close()
    return msg_id

def update_message_in_db(msg_id: int, new_text: str):
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute("SELECT message FROM messages WHERE id = ?", (msg_id,))
    row = cursor.fetchone()
    if row:
        msg_data = json.loads(row[0])
        msg_data["text"] = new_text
        msg_data["is_edited"] = True
        cursor.execute("UPDATE messages SET message = ? WHERE id = ?", (json.dumps(msg_data), msg_id))
        conn.commit()
    conn.close()

def delete_message_from_db(msg_id: int):
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute("DELETE FROM messages WHERE id = ?", (msg_id,))
    conn.commit()
    conn.close()

def toggle_reaction_in_db(msg_id: int, username: str, emoji: str):
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute("SELECT message FROM messages WHERE id = ?", (msg_id,))
    row = cursor.fetchone()
    reactions = {}
    if row:
        msg_data = json.loads(row[0])
        if "reactions" not in msg_data:
            msg_data["reactions"] = {}
        
        if emoji not in msg_data["reactions"]:
            msg_data["reactions"][emoji] = []
            
        if username in msg_data["reactions"][emoji]:
            msg_data["reactions"][emoji].remove(username)
            if len(msg_data["reactions"][emoji]) == 0:
                del msg_data["reactions"][emoji]
        else:
            msg_data["reactions"][emoji].append(username)
            
        reactions = msg_data["reactions"]
        cursor.execute("UPDATE messages SET message = ? WHERE id = ?", (json.dumps(msg_data), msg_id))
        conn.commit()
    conn.close()
    return reactions

def get_history(room_id: str):
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute("SELECT id, message, is_read FROM messages WHERE room_id = ?", (room_id,))
    rows = cursor.fetchall()
    conn.close()
    history = []
    for row in rows:
        msg_id, msg_json, is_read = row
        msg_data = json.loads(msg_json)
        msg_data["id"] = msg_id
        msg_data["is_read"] = is_read
        history.append(json.dumps(msg_data))
    return history

init_db()

@app.post("/join_group/{group_name}/{username}")
def join_group(group_name: str, username: str):
    room_id = f"group_{group_name}"
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute("SELECT 1 FROM group_members WHERE group_id = ? AND username = ?", (room_id, username))
    if not cursor.fetchone():
        cursor.execute("INSERT INTO group_members (group_id, username) VALUES (?, ?)", (room_id, username))
    conn.commit()
    conn.close()
    return {"room_id": room_id, "status": "ok"}

@app.get("/chats/{username}")
def get_user_chats(username: str):
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    chats = {}
    
    cursor.execute("SELECT group_id FROM group_members WHERE username = ?", (username,))
    user_groups = [row[0] for row in cursor.fetchall()]
    for gid in user_groups:
        g_name = gid.replace("group_", "")
        chats[g_name] = {"unread": 0, "last_message": "Нет сообщений", "timestamp": "", "room_id": gid, "is_group": True, "friend": g_name}

    cursor.execute("SELECT room_id, sender, message, is_read FROM messages")
    rows = cursor.fetchall()
    conn.close()
    
    for room_id, sender, msg_json, is_read in rows:
        msg_data = json.loads(msg_json)
        if room_id.startswith("group_"):
            if room_id in user_groups:
                g_name = room_id.replace("group_", "")
                chats[g_name]["last_message"] = msg_data.get("text", "")
                chats[g_name]["timestamp"] = msg_data.get("timestamp", "")
                if sender != username and is_read == 0:
                    chats[g_name]["unread"] += 1
        else:
            users = room_id.split("_")
            if username in users:
                friend = users[0] if users[1] == username else users[1]
                if friend not in chats:
                    chats[friend] = {"unread": 0, "last_message": "", "timestamp": "", "room_id": room_id, "is_group": False, "friend": friend}
                chats[friend]["last_message"] = msg_data.get("text", "")
                chats[friend]["timestamp"] = msg_data.get("timestamp", "")
                if sender != username and is_read == 0:
                    chats[friend]["unread"] += 1
            
    chat_list = [v for k, v in chats.items()]
    chat_list.sort(key=lambda x: x["timestamp"] if x["timestamp"] else "0", reverse=True)
    return chat_list

class ConnectionManager:
    def __init__(self):
        self.rooms: Dict[str, List[WebSocket]] = {}
        # Теперь храним словарь: msg_id -> { имя_пользователя: время_в_секундах }
        self.cinema_viewers: Dict[str, Dict[str, float]] = {}

    async def connect(self, websocket: WebSocket, room_id: str):
        await websocket.accept()
        if room_id not in self.rooms: self.rooms[room_id] = []
        self.rooms[room_id].append(websocket)

    def disconnect(self, websocket: WebSocket, room_id: str, client_id: str):
        if room_id in self.rooms and websocket in self.rooms[room_id]:
            self.rooms[room_id].remove(websocket)
            if len(self.rooms[room_id]) == 0: del self.rooms[room_id]
        
        # Удаляем из кинозала при обрыве связи
        for msg_id in list(self.cinema_viewers.keys()):
            if client_id in self.cinema_viewers[msg_id]:
                del self.cinema_viewers[msg_id][client_id]
                import asyncio
                asyncio.create_task(self.broadcast(json.dumps({
                    "type": "wp_viewers",
                    "msg_id": msg_id,
                    "viewers": self.cinema_viewers[msg_id]
                }), room_id))

    async def broadcast(self, message: str, room_id: str):
        if room_id in self.rooms:
            for connection in self.rooms[room_id]:
                await connection.send_text(message)

manager = ConnectionManager()

@app.post("/read/{room_id}/{username}")
async def mark_as_read(room_id: str, username: str):
    conn = sqlite3.connect("chat.db")
    cursor = conn.cursor()
    cursor.execute("SELECT id FROM messages WHERE room_id = ? AND sender != ? AND is_read = 0", (room_id, username))
    unread_ids = [row[0] for row in cursor.fetchall()]
    cursor.execute("UPDATE messages SET is_read = 1 WHERE room_id = ? AND sender != ?", (room_id, username))
    conn.commit()
    conn.close()
    if unread_ids:
        read_event = json.dumps({"type": "read_receipt", "message_ids": unread_ids})
        await manager.broadcast(read_event, room_id)
    return {"status": "ok"}

@app.post("/upload")
async def upload_file(file: UploadFile = File(...)):
    file_location = f"uploads/{file.filename}"
    with open(file_location, "wb+") as file_object:
        shutil.copyfileobj(file.file, file_object)
    return {"url": f"/uploads/{file.filename}"}

@app.get("/download_music")
def download_music(query: str):
    ydl_opts = {
        'format': 'm4a/bestaudio/best',
        'outtmpl': 'uploads/%(id)s.%(ext)s',
        'quiet': True,
        'noplaylist': True
    }
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(f"ytsearch1:{query}", download=True)
            video = info['entries'][0]
            file_url = f"/uploads/{video['id']}.m4a"
            return {"url": file_url, "status": "ok"}
    except Exception as e:
        return {"status": "error"}

@app.get("/search_rutube")
def search_rutube(query: str):
    url = f"https://rutube.ru/api/search/video/?query={urllib.parse.quote(query)}&limit=15"
    req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64)'})
    
    try:
        with urllib.request.urlopen(req) as response:
            data = json.loads(response.read().decode())
            results = []
            
            for track in data.get('results', []):
                vid_id = track.get('id') or track.get('video_id')
                if not vid_id and track.get('video_url'):
                    match = re.search(r'/video/([a-zA-Z0-9]+)', track.get('video_url'))
                    if match:
                        vid_id = match.group(1)
                
                if vid_id:
                    results.append({
                        "id": vid_id,
                        "title": track.get('title', 'Без названия'),
                        "author": track.get('author', {}).get('name', 'RuTube'),
                        "thumbnail": track.get('thumbnail_url', 'https://via.placeholder.com/90x50/1a1a2e/00f2fe?text=RuTube')
                    })
            return {"status": "ok", "results": results}
    except Exception as e:
        return {"status": "error"}

@app.websocket("/ws/{room_id}/{client_id}")
async def websocket_endpoint(websocket: WebSocket, room_id: str, client_id: str):
    await manager.connect(websocket, room_id)
    history = get_history(room_id)
    for old_msg in history: await websocket.send_text(old_msg)
        
    try:
        while True:
            data = await websocket.receive_text()
            try:
                parsed_data = json.loads(data)
                msg_type = parsed_data.get("type")
                
                if msg_type == "status_event":
                    parsed_data["sender"] = client_id
                    await manager.broadcast(json.dumps(parsed_data), room_id)
                    continue
                
                # ---> ЛОГИКА СИНХРОННОГО КИНОЗАЛА С ТАЙМИНГАМИ <---
                elif msg_type == "wp_join":
                    msg_id = str(parsed_data.get("msg_id"))
                    if msg_id not in manager.cinema_viewers:
                        manager.cinema_viewers[msg_id] = {}
                    manager.cinema_viewers[msg_id][client_id] = 0.0 # Время по умолчанию
                    
                    await manager.broadcast(json.dumps({
                        "type": "wp_viewers", "msg_id": msg_id, "viewers": manager.cinema_viewers[msg_id]
                    }), room_id)
                    continue

                elif msg_type == "wp_leave":
                    msg_id = str(parsed_data.get("msg_id"))
                    if msg_id in manager.cinema_viewers and client_id in manager.cinema_viewers[msg_id]:
                        del manager.cinema_viewers[msg_id][client_id]
                        await manager.broadcast(json.dumps({
                            "type": "wp_viewers", "msg_id": msg_id, "viewers": manager.cinema_viewers[msg_id]
                        }), room_id)
                    continue
                
                # Постоянное обновление времени каждого пользователя
                elif msg_type == "wp_time_update":
                    msg_id = str(parsed_data.get("msg_id"))
                    current_time = float(parsed_data.get("time", 0))
                    if msg_id in manager.cinema_viewers and client_id in manager.cinema_viewers[msg_id]:
                        manager.cinema_viewers[msg_id][client_id] = current_time
                        await manager.broadcast(json.dumps({
                            "type": "wp_viewers", "msg_id": msg_id, "viewers": manager.cinema_viewers[msg_id]
                        }), room_id)
                    continue

                elif msg_type == "wp_command":
                    # Пересылаем команду всем участникам комнаты, КРОМЕ отправителя
                    if room_id in manager.rooms:
                        for connection in manager.rooms[room_id]:
                            if connection != websocket:
                                await connection.send_text(data)
                    continue
                # ----------------------------------------
                
                elif msg_type == "delete_message":
                    msg_id = parsed_data.get("id")
                    delete_message_from_db(msg_id)
                    await manager.broadcast(json.dumps({"type": "delete_message", "id": msg_id}), room_id)
                    continue
                
                elif msg_type == "edit_message":
                    msg_id = parsed_data.get("id")
                    new_text = parsed_data.get("text")
                    update_message_in_db(msg_id, new_text)
                    await manager.broadcast(json.dumps({"type": "edit_message", "id": msg_id, "text": new_text}), room_id)
                    continue

                elif msg_type == "reaction":
                    msg_id = parsed_data.get("id")
                    emoji = parsed_data.get("emoji")
                    new_reactions = toggle_reaction_in_db(msg_id, client_id, emoji)
                    await manager.broadcast(json.dumps({"type": "reaction", "id": msg_id, "reactions": new_reactions}), room_id)
                    continue
                
                msg_text = parsed_data.get("text", "")
                reply_to = parsed_data.get("reply_to", None) 
            except Exception as e:
                msg_text = data
                reply_to = None
                
            message_data = {
                "type": "chat_message",
                "sender": client_id,
                "text": msg_text,
                "timestamp": datetime.now().isoformat(),
                "is_read": 0,
                "reactions": {} 
            }
            if reply_to: message_data["reply_to"] = reply_to

            json_message = json.dumps(message_data)
            msg_id = save_message(room_id, client_id, json_message)
            message_data["id"] = msg_id
            await manager.broadcast(json.dumps(message_data), room_id)
            
    except WebSocketDisconnect:
        manager.disconnect(websocket, room_id, client_id)