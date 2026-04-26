#!/usr/bin/env python3
"""
THE NILE - Server
Run: python3 nile_server.py
Then open nile_client.html in your browser
"""

import asyncio
import json
import hashlib
import sqlite3
import random
import os
import time
import threading
from http.server import HTTPServer, SimpleHTTPRequestHandler

# ── Database setup ────────────────────────────────────────────────────────────
DB_PATH = "nile.db"

def init_db():
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.executescript("""
        CREATE TABLE IF NOT EXISTS users (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            username TEXT UNIQUE NOT NULL,
            email TEXT UNIQUE NOT NULL,
            password_hash TEXT NOT NULL,
            avatar TEXT DEFAULT '𓆣',
            color TEXT DEFAULT '#c9a84c',
            created_at REAL DEFAULT (strftime('%s','now'))
        );
        CREATE TABLE IF NOT EXISTS friendships (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            user_id INTEGER,
            friend_id INTEGER,
            UNIQUE(user_id, friend_id)
        );
        CREATE TABLE IF NOT EXISTS channels (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT NOT NULL,
            icon TEXT DEFAULT '𓂀',
            description TEXT DEFAULT '',
            created_by INTEGER,
            created_at REAL DEFAULT (strftime('%s','now'))
        );
        CREATE TABLE IF NOT EXISTS messages (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            channel_id INTEGER,
            user_id INTEGER,
            content TEXT NOT NULL,
            created_at REAL DEFAULT (strftime('%s','now'))
        );
        CREATE TABLE IF NOT EXISTS channel_members (
            channel_id INTEGER,
            user_id INTEGER,
            UNIQUE(channel_id, user_id)
        );
    """)

    # Default channels
    c.execute("SELECT COUNT(*) FROM channels")
    if c.fetchone()[0] == 0:
        default_channels = [
            ("general", "𓂀", "A place for everyone"),
            ("ancient-arts", "𓇼", "Art, music & culture"),
            ("river-talk", "𓆣", "Random conversations"),
        ]
        c.executemany("INSERT INTO channels (name, icon, description) VALUES (?,?,?)", default_channels)

    conn.commit()
    conn.close()

def hash_password(pw):
    return hashlib.sha256(pw.encode()).hexdigest()

AVATARS = ['𓁿','𓂀','𓃾','𓄿','𓅓','𓆣','𓇼','𓈖','𓉐','𓊖']
COLORS  = ['#c9a84c','#4a90c4','#3a7a5a','#9a6ac4','#c44a6a','#4ac4a8','#c47a4a','#c44444','#44c4c4']

# ── WebSocket Server (pure asyncio, no external deps) ─────────────────────────
import struct
import base64

connected_clients = {}  # {websocket_writer: user_id}
client_info = {}        # {websocket_writer: {reader, writer, user_id}}

def make_ws_accept(key):
    magic = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
    combined = key.strip() + magic
    sha = hashlib.sha1(combined.encode()).digest()
    return base64.b64encode(sha).decode()

async def ws_send(writer, data: dict):
    payload = json.dumps(data, ensure_ascii=False).encode('utf-8')
    length = len(payload)
    if length < 126:
        header = bytes([0x81, length])
    elif length < 65536:
        header = bytes([0x81, 126]) + struct.pack('>H', length)
    else:
        header = bytes([0x81, 127]) + struct.pack('>Q', length)
    try:
        writer.write(header + payload)
        await writer.drain()
    except Exception:
        pass

async def ws_recv(reader):
    try:
        header = await reader.readexactly(2)
        fin_op = header[0]
        masked_len = header[1]
        masked = bool(masked_len & 0x80)
        length = masked_len & 0x7F
        if length == 126:
            length = struct.unpack('>H', await reader.readexactly(2))[0]
        elif length == 127:
            length = struct.unpack('>Q', await reader.readexactly(8))[0]
        if masked:
            mask = await reader.readexactly(4)
        data = await reader.readexactly(length)
        if masked:
            data = bytes(b ^ mask[i % 4] for i, b in enumerate(data))
        op = fin_op & 0x0F
        return op, data
    except Exception:
        return None, None

async def broadcast(data: dict, exclude_writer=None):
    for w in list(client_info.keys()):
        if w != exclude_writer:
            await ws_send(w, data)

async def broadcast_to_channel(channel_id, data: dict, exclude_writer=None):
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT user_id FROM channel_members WHERE channel_id=?", (channel_id,))
    members = {row[0] for row in c.fetchall()}
    conn.close()
    for w, info in list(client_info.items()):
        uid = info.get('user_id')
        if uid in members and w != exclude_writer:
            await ws_send(w, data)

# ── Message handlers ──────────────────────────────────────────────────────────

async def handle_register(writer, data):
    username = data.get('username','').strip()
    email    = data.get('email','').strip()
    password = data.get('password','')

    if not username or not email or not password:
        await ws_send(writer, {'type':'register_result','ok':False,'reason':'All fields required'})
        return
    if len(password) < 8:
        await ws_send(writer, {'type':'register_result','ok':False,'reason':'Password must be at least 8 characters'})
        return
    if '@' not in email:
        await ws_send(writer, {'type':'register_result','ok':False,'reason':'Invalid email format'})
        return

    # The Nile's random rejection (20%)
    if random.random() < 0.20:
        reasons = [
            'The stars are not aligned — try again',
            'The Nile floods unpredictably. Retry.',
            'Your name echoes strangely in these waters',
            'The papyrus is wet. Wait and try again.',
        ]
        await ws_send(writer, {'type':'register_result','ok':False,'reason':random.choice(reasons)})
        return

    avatar = random.choice(AVATARS)
    color  = random.choice(COLORS)
    try:
        conn = sqlite3.connect(DB_PATH)
        c = conn.cursor()
        c.execute(
            "INSERT INTO users (username,email,password_hash,avatar,color) VALUES (?,?,?,?,?)",
            (username, email, hash_password(password), avatar, color)
        )
        user_id = c.lastrowid
        # Add to all default channels
        c.execute("SELECT id FROM channels")
        for (ch_id,) in c.fetchall():
            c.execute("INSERT OR IGNORE INTO channel_members VALUES (?,?)", (ch_id, user_id))
        conn.commit()
        conn.close()
        await ws_send(writer, {'type':'register_result','ok':True,'user_id':user_id,'username':username,'avatar':avatar,'color':color})
    except sqlite3.IntegrityError as e:
        msg = 'Username already taken' if 'username' in str(e) else 'Email already registered'
        await ws_send(writer, {'type':'register_result','ok':False,'reason':msg})

async def handle_login(writer, data):
    username = data.get('username','').strip()
    password = data.get('password','')
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT id,username,avatar,color FROM users WHERE username=? AND password_hash=?",
              (username, hash_password(password)))
    row = c.fetchone()
    conn.close()
    if not row:
        await ws_send(writer, {'type':'login_result','ok':False,'reason':'Wrong username or password'})
        return
    user_id, uname, avatar, color = row
    client_info[writer]['user_id'] = user_id
    connected_clients[writer] = user_id
    # Notify others this user is online
    await broadcast({'type':'user_online','user_id':user_id,'username':uname}, exclude_writer=writer)
    await ws_send(writer, {'type':'login_result','ok':True,'user_id':user_id,'username':uname,'avatar':avatar,'color':color})

async def handle_get_channels(writer, data):
    user_id = client_info[writer].get('user_id')
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        SELECT ch.id, ch.name, ch.icon, ch.description
        FROM channels ch
        JOIN channel_members cm ON cm.channel_id=ch.id
        WHERE cm.user_id=?
        ORDER BY ch.id
    """, (user_id,))
    channels = [{'id':r[0],'name':r[1],'icon':r[2],'desc':r[3]} for r in c.fetchall()]
    conn.close()
    await ws_send(writer, {'type':'channels_list','channels':channels})

async def handle_get_friends(writer, data):
    user_id = client_info[writer].get('user_id')
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        SELECT u.id, u.username, u.avatar, u.color
        FROM users u
        JOIN friendships f ON f.friend_id=u.id
        WHERE f.user_id=?
    """, (user_id,))
    friends = []
    online_ids = set(connected_clients.values())
    for r in c.fetchall():
        friends.append({'id':r[0],'username':r[1],'avatar':r[2],'color':r[3],'online': r[0] in online_ids})
    conn.close()
    await ws_send(writer, {'type':'friends_list','friends':friends})

async def handle_add_friend(writer, data):
    user_id  = client_info[writer].get('user_id')
    friend_name = data.get('username','').strip()
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT id FROM users WHERE username=?", (friend_name,))
    row = c.fetchone()
    if not row:
        conn.close()
        await ws_send(writer, {'type':'add_friend_result','ok':False,'reason':'User not found'})
        return
    friend_id = row[0]
    if friend_id == user_id:
        conn.close()
        await ws_send(writer, {'type':'add_friend_result','ok':False,'reason':'Cannot add yourself'})
        return
    try:
        c.execute("INSERT INTO friendships (user_id, friend_id) VALUES (?,?)", (user_id, friend_id))
        c.execute("INSERT OR IGNORE INTO friendships (user_id, friend_id) VALUES (?,?)", (friend_id, user_id))
        conn.commit()
    except sqlite3.IntegrityError:
        conn.close()
        await ws_send(writer, {'type':'add_friend_result','ok':False,'reason':'Already friends'})
        return
    conn.close()
    await ws_send(writer, {'type':'add_friend_result','ok':True,'message':f'{friend_name} added!'})

async def handle_get_messages(writer, data):
    channel_id = data.get('channel_id')
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("""
        SELECT m.id, u.username, u.avatar, u.color, m.content, m.created_at
        FROM messages m JOIN users u ON m.user_id=u.id
        WHERE m.channel_id=? ORDER BY m.created_at DESC LIMIT 80
    """, (channel_id,))
    rows = c.fetchall()
    conn.close()
    msgs = [{'id':r[0],'author':r[1],'avatar':r[2],'color':r[3],'text':r[4],'ts':r[5]} for r in reversed(rows)]
    await ws_send(writer, {'type':'messages_list','channel_id':channel_id,'messages':msgs})

async def handle_send_message(writer, data):
    user_id    = client_info[writer].get('user_id')
    channel_id = data.get('channel_id')
    content    = data.get('content','').strip()
    if not content or not user_id:
        return
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("SELECT username, avatar, color FROM users WHERE id=?", (user_id,))
    u = c.fetchone()
    c.execute("INSERT INTO messages (channel_id, user_id, content) VALUES (?,?,?)", (channel_id, user_id, content))
    msg_id = c.lastrowid
    ts = time.time()
    conn.commit()
    conn.close()
    msg = {'type':'new_message','channel_id':channel_id,'id':msg_id,'author':u[0],'avatar':u[1],'color':u[2],'text':content,'ts':ts}
    await broadcast(msg)

async def handle_create_channel(writer, data):
    user_id = client_info[writer].get('user_id')
    name = data.get('name','').strip().lower().replace(' ','-')
    icon = data.get('icon','𓂀')
    desc = data.get('desc','')
    if not name:
        return
    conn = sqlite3.connect(DB_PATH)
    c = conn.cursor()
    c.execute("INSERT INTO channels (name,icon,description,created_by) VALUES (?,?,?,?)", (name,icon,desc,user_id))
    ch_id = c.lastrowid
    # Add creator
    c.execute("INSERT INTO channel_members VALUES (?,?)", (ch_id, user_id))
    conn.commit()
    conn.close()
    ch = {'type':'channel_created','channel':{'id':ch_id,'name':name,'icon':icon,'desc':desc}}
    await ws_send(writer, ch)

# ── WebSocket connection handler ──────────────────────────────────────────────

HANDLERS = {
    'register':     handle_register,
    'login':        handle_login,
    'get_channels': handle_get_channels,
    'get_friends':  handle_get_friends,
    'add_friend':   handle_add_friend,
    'get_messages': handle_get_messages,
    'send_message': handle_send_message,
    'create_channel': handle_create_channel,
}

async def handle_client(reader, writer):
    # HTTP upgrade
    try:
        request = b''
        while b'\r\n\r\n' not in request:
            chunk = await reader.read(4096)
            if not chunk:
                return
            request += chunk
        lines = request.decode('utf-8', errors='replace').split('\r\n')
        headers = {}
        for line in lines[1:]:
            if ':' in line:
                k,v = line.split(':',1)
                headers[k.strip().lower()] = v.strip()
        ws_key = headers.get('sec-websocket-key','')
        accept = make_ws_accept(ws_key)
        response = (
            "HTTP/1.1 101 Switching Protocols\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
        )
        writer.write(response.encode())
        await writer.drain()
    except Exception as e:
        return

    client_info[writer] = {'reader': reader, 'writer': writer, 'user_id': None}

    try:
        while True:
            op, raw = await ws_recv(reader)
            if op is None or op == 8:  # close
                break
            if op == 1 and raw:  # text
                try:
                    msg = json.loads(raw.decode('utf-8'))
                    mtype = msg.get('type')
                    handler = HANDLERS.get(mtype)
                    if handler:
                        await handler(writer, msg)
                except Exception as e:
                    print(f"Handler error: {e}")
    except Exception:
        pass
    finally:
        uid = client_info.pop(writer, {}).get('user_id')
        connected_clients.pop(writer, None)
        writer.close()
        if uid:
            await broadcast({'type':'user_offline','user_id':uid})

# ── HTTP server for client HTML ───────────────────────────────────────────────

class SilentHandler(SimpleHTTPRequestHandler):
    def log_message(self, *a): pass
    def do_GET(self):
        if self.path == '/' or self.path == '/index.html':
            self.path = '/nile_client.html'
        return super().do_GET()

def run_http(port=8765):
    os.chdir(os.path.dirname(os.path.abspath(__file__)))
    server = HTTPServer(('localhost', port), SilentHandler)
    server.serve_forever()

# ── Main ──────────────────────────────────────────────────────────────────────

async def main():
    init_db()
    print("╔══════════════════════════════════════╗")
    print("║        𓆣  THE NILE SERVER  𓆣        ║")
    print("╠══════════════════════════════════════╣")
    print("║  WebSocket : ws://localhost:8080     ║")
    print("║  Client    : http://localhost:8765   ║")
    print("║                                      ║")
    print("║  Open browser → http://localhost:8765║")
    print("║  Press Ctrl+C to stop               ║")
    print("╚══════════════════════════════════════╝")

    # HTTP server in background thread
    t = threading.Thread(target=run_http, args=(8765,), daemon=True)
    t.start()

    # WebSocket server
    server = await asyncio.start_server(handle_client, 'localhost', 8080)
    async with server:
        await server.serve_forever()

if __name__ == '__main__':
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n𓆣 The Nile rests. Goodbye.")
