"""Database ownership for an independently paired field receiver."""

from contextlib import closing
import json
import os
import sqlite3


def bind_database(path, customer_id, gateway_id):
    """Bind a new file or verify an existing one before any station schema writes."""
    path.parent.mkdir(parents=True, exist_ok=True)
    marker = path.parent / ".huineng-instance.json"
    if marker.exists():
        owner = json.loads(marker.read_text(encoding="utf-8"))
        if not isinstance(owner, dict) or owner.get("instanceId") != customer_id:
            raise ValueError("数据目录已绑定其他客户实例。")

    # Exclusive creation distinguishes a new file from every unregistered
    # database, including empty files. Never adopt one on the basis of its name.
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    except FileExistsError:
        new = False
    else:
        os.close(fd)
        new = True

    identity = (customer_id, gateway_id)
    uri = path.as_uri() + ("?mode=rw" if new else "?mode=ro")
    try:
        with closing(sqlite3.connect(uri, uri=True, timeout=3)) as db, db:
            if new:
                db.execute("BEGIN IMMEDIATE")
                db.execute("""CREATE TABLE field_receiver_owner (
                    id INTEGER PRIMARY KEY CHECK (id=1), customer TEXT NOT NULL, gateway TEXT NOT NULL
                )""")
                db.execute("INSERT INTO field_receiver_owner VALUES (1, ?, ?)", identity)
            elif db.execute("SELECT customer, gateway FROM field_receiver_owner").fetchall() != [identity]:
                raise ValueError("独立接收数据库的站点或网关不匹配，请核对配对文件和 --db。")
    except sqlite3.Error:
        raise ValueError("无法核验独立接收数据库归属。请检查数据库或为 --db 指定全新文件，不能直接使用未登记的旧库。") from None
