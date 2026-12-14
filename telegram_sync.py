#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""把本地 market_data.db 发到 Telegram / 从 Telegram 下载历史库。

与 Rust 版 rust_crawler/src/telegram.rs 对齐：
  * 配置文件 telegram.json（bot_token / chat_id / last_file_id），格式一致
  * 发送：WAL checkpoint -> gzip -> 按 19MB 分包 mp_db.partXX.bin
          -> mp_db.manifest.json 清单 -> bot 简介写 MANIFEST= 指针
          -> 删旧组消息 -> 删本机库
  * 下载：读简介 MANIFEST= 指针 -> 下清单 -> 按包下载拼接 -> 解压校验
          -> 备份 .bak 后覆盖本机库
  * 文件名、说明文字、manifest JSON 字段与 Rust 版完全一致

安全开关（Rust 版没有，实测用）：
  --keep-old    上传新组后不删除 Telegram 里的旧组
  --keep-local  上传成功后不删除本机数据库
  不加开关时行为与 Rust 版一致。

用法:
  python telegram_sync.py send [--db market_data.db] [--keep-old] [--keep-local]
  python telegram_sync.py download [--db market_data.db]
  python telegram_sync.py resync
配置默认读同目录 telegram.json，可用 --config 指定；也可用环境变量
TELEGRAM_BOT_TOKEN / TELEGRAM_CHAT_ID 覆盖。
"""
from __future__ import annotations

import argparse
import gzip
import json
import os
import shutil
import sqlite3
import sys
import tempfile
import time
import urllib.parse
import urllib.request
import uuid
from datetime import datetime
from pathlib import Path

PART_MAX = 19 * 1024 * 1024
MANIFEST_MARK = "MANIFEST="
FILE_ID_MARK = "FILEID="
API = "https://api.telegram.org"


def log(msg: str) -> None:
    print(msg, flush=True)


# --------------------------------------------------------------------------- #
# 配置
# --------------------------------------------------------------------------- #
def cfg_path(config: str | None) -> Path:
    if config:
        return Path(config)
    return Path(__file__).resolve().parent / "telegram.json"


def load_cfg(config: str | None = None) -> dict:
    cfg = {"bot_token": "", "chat_id": "", "last_file_id": ""}
    p = cfg_path(config)
    if p.is_file():
        try:
            cfg.update(json.loads(p.read_text(encoding="utf-8")))
        except Exception:
            pass
    if os.environ.get("TELEGRAM_BOT_TOKEN"):
        cfg["bot_token"] = os.environ["TELEGRAM_BOT_TOKEN"]
    if os.environ.get("TELEGRAM_CHAT_ID"):
        cfg["chat_id"] = os.environ["TELEGRAM_CHAT_ID"]
    return cfg


def save_cfg(cfg: dict, config: str | None = None) -> None:
    cfg_path(config).write_text(
        json.dumps(cfg, ensure_ascii=False, indent=2), encoding="utf-8")


# --------------------------------------------------------------------------- #
# Telegram Bot API（纯标准库）
# --------------------------------------------------------------------------- #
def _api(token: str, method: str, fields: dict | None = None,
         file_field: tuple[str, str, bytes] | None = None,
         timeout: int = 300) -> dict:
    url = f"{API}/bot{token}/{method}"
    if file_field is None:
        if fields:
            data = urllib.parse.urlencode(fields).encode()
            req = urllib.request.Request(url, data=data)
        else:
            req = urllib.request.Request(url)
    else:
        boundary = "----pachong" + uuid.uuid4().hex
        body = b""
        for k, v in (fields or {}).items():
            body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                     f'name="{k}"\r\n\r\n{v}\r\n').encode()
        name, filename, content = file_field
        body += (f"--{boundary}\r\nContent-Disposition: form-data; "
                 f'name="{name}"; filename="{filename}"\r\n'
                 "Content-Type: application/octet-stream\r\n\r\n").encode()
        body += content + f"\r\n--{boundary}--\r\n".encode()
        req = urllib.request.Request(url, data=body, headers={
            "Content-Type": f"multipart/form-data; boundary={boundary}"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8", "replace"))


def send_document(token: str, chat: str, filename: str, content: bytes,
                  caption: str) -> dict:
    v = _api(token, "sendDocument",
             {"chat_id": chat, "caption": caption},
             ("document", filename, content))
    if v.get("ok") is not True:
        raise RuntimeError(f"Telegram 拒绝: {str(v)[:300]}")
    doc = v.get("result", {}).get("document", {})
    if not doc.get("file_id"):
        raise RuntimeError("响应里没有 file_id")
    return {"file_id": doc["file_id"],
            "message_id": v["result"].get("message_id", 0)}


def delete_message(token: str, chat: str, message_id: int) -> None:
    if not message_id:
        return
    try:
        _api(token, "deleteMessage",
             {"chat_id": chat, "message_id": str(message_id)}, timeout=30)
    except Exception:
        pass


def cleanup_messages(token: str, chat: str, ids: list[int]) -> None:
    for mid in ids:
        delete_message(token, chat, mid)
        time.sleep(0.05)
    if ids:
        log(f"已请求删除 {len(ids)} 条旧消息")


def read_description(token: str) -> str:
    v = _api(token, "getMyDescription", {}, timeout=30)
    if v.get("ok") is not True:
        raise RuntimeError(str(v)[:200])
    return v.get("result", {}).get("description", "") or ""


def publish_pointer(token: str, description: str) -> None:
    v = _api(token, "setMyDescription", {"description": description},
             timeout=30)
    if v.get("ok") is not True:
        raise RuntimeError(str(v)[:200])


def download_file(token: str, file_id: str) -> bytes:
    q = urllib.parse.urlencode({"file_id": file_id})
    with urllib.request.urlopen(f"{API}/bot{token}/getFile?{q}",
                                timeout=60) as resp:
        v = json.loads(resp.read().decode("utf-8", "replace"))
    if "too big" in str(v).lower():
        raise RuntimeError("有分片超过机器人下载上限（约 20MB）")
    path = v.get("result", {}).get("file_path")
    if not path:
        raise RuntimeError(f"getFile 无效: {str(v)[:200]}")
    with urllib.request.urlopen(f"{API}/file/bot{token}/{path}",
                                timeout=300) as resp:
        return resp.read()


# --------------------------------------------------------------------------- #
# 简介指针解析（与 Rust 版一致）
# --------------------------------------------------------------------------- #
def synced_description(file_id: str, msg_ids: list[int]) -> str:
    msgs = ",".join(str(i) for i in msg_ids if i)
    full = (f"MarketPulse 历史库同步（程序自动维护，请勿改） "
            f"{MANIFEST_MARK}{file_id} MSGS={msgs}")
    if len(full) <= 512:
        return full
    last = next((i for i in reversed(msg_ids) if i), 0)
    return (f"MarketPulse 历史库同步（程序自动维护，请勿改） "
            f"{MANIFEST_MARK}{file_id} MSGS={last}")


def parse_msg_ids(desc: str) -> list[int]:
    idx = desc.find("MSGS=")
    if idx < 0:
        return []
    out = []
    for s in desc[idx + 5:].split()[0].split(",") if desc[idx + 5:].split() else []:
        try:
            n = int(s.strip())
        except ValueError:
            continue
        if n:
            out.append(n)
    return out


def parse_mark(desc: str, mark: str) -> str | None:
    idx = desc.find(mark)
    if idx < 0:
        return None
    rest = desc[idx + len(mark):].split()
    return rest[0].strip() if rest and rest[0].strip() else None


def parse_published_ptr(desc: str) -> tuple[str, str] | None:
    fid = parse_mark(desc, MANIFEST_MARK)
    if fid:
        return ("manifest", fid)
    fid = parse_mark(desc, FILE_ID_MARK)
    if fid:
        return ("legacy", fid)
    return None


def collect_old_message_ids(token: str) -> list[int]:
    try:
        desc = read_description(token)
    except Exception as e:
        log(f"读当前组失败（仍会发新组）: {e}")
        return []
    ids = parse_msg_ids(desc)
    ptr = parse_published_ptr(desc)
    if ptr and ptr[0] == "manifest":
        try:
            dbset = json.loads(download_file(token, ptr[1]).decode())
            for p in dbset.get("parts", []):
                if p.get("message_id") and p["message_id"] not in ids:
                    ids.append(p["message_id"])
            mm = dbset.get("manifest_message_id", 0)
            if mm and mm not in ids:
                ids.append(mm)
        except Exception as e:
            log(f"当前清单下载失败（仍会发新组）: {e}")
    elif ptr and ptr[0] == "legacy":
        log("旧版是单文件，对话里那条需要你在 Telegram 里手动删。")
    return ids


# --------------------------------------------------------------------------- #
# 发送
# --------------------------------------------------------------------------- #
def send_database(db_path: str, cfg: dict, config: str | None = None,
                  keep_old: bool = False, keep_local: bool = False) -> None:
    token = (cfg.get("bot_token") or "").strip()
    chat = (cfg.get("chat_id") or "").strip()
    if not token or not chat:
        raise RuntimeError("请先填 Bot Token 和 Chat ID")
    if not Path(db_path).is_file():
        raise RuntimeError(f"找不到数据库: {db_path}")

    log("正在把 WAL 刷进主库，避免发出去的是半成品…")
    try:
        conn = sqlite3.connect(db_path)
        conn.execute("PRAGMA wal_checkpoint(TRUNCATE);")
        conn.close()
    except Exception as e:
        log(f"打开库做 checkpoint 失败（仍尝试拷贝）: {e}")

    tmp = Path(tempfile.gettempdir())
    raw = tmp / "marketpulse_send.db"
    gz_path = tmp / "marketpulse_send.db.gz"
    shutil.copyfile(db_path, raw)
    log("正在压缩数据库…")
    with open(raw, "rb") as src, gzip.open(gz_path, "wb",
                                            compresslevel=1) as dst:
        shutil.copyfileobj(src, dst)
    raw.unlink(missing_ok=True)
    size = gz_path.stat().st_size
    nparts = max(1, (size + PART_MAX - 1) // PART_MAX)
    log(f"压缩后 {size / 1048576:.1f} MB，将拆成 {nparts} 个包"
        f"（每包不超过 19MB）")

    old_msg_ids = collect_old_message_ids(token)
    log("正在发给 Telegram…")
    stamp = datetime.now().strftime("%Y-%m-%d %H:%M")
    new_parts, uploaded = [], []
    try:
        with open(gz_path, "rb") as gz:
            idx = 0
            while True:
                chunk = gz.read(PART_MAX)
                if not chunk:
                    break
                caption = (f"MarketPulse 库 {idx + 1}/{nparts}  {stamp}\n"
                           "发完后只保留这一组")
                doc = send_document(token, chat, f"mp_db.part{idx:02}.bin",
                                    chunk, caption)
                log(f"已上传第 {idx + 1}/{nparts} 包")
                uploaded.append(doc["message_id"])
                new_parts.append({"i": idx, "file_id": doc["file_id"],
                                  "message_id": doc["message_id"],
                                  "size": len(chunk)})
                idx += 1
                time.sleep(0.2)
    except Exception:
        gz_path.unlink(missing_ok=True)
        cleanup_messages(token, chat, uploaded)
        raise
    gz_path.unlink(missing_ok=True)
    if not new_parts:
        raise RuntimeError("压缩包是空的，没有可发的内容")

    dbset = {"v": 2, "kind": "gz-parts",
             "total_bytes": sum(p["size"] for p in new_parts),
             "created": stamp, "parts": new_parts,
             "manifest_message_id": 0}
    try:
        man_doc = send_document(
            token, chat, "mp_db.manifest.json",
            json.dumps(dbset, ensure_ascii=False,
                       separators=(",", ":")).encode(),
            "MarketPulse 库清单（请用程序下载，勿改）")
    except Exception:
        cleanup_messages(token, chat, uploaded)
        raise
    uploaded.append(man_doc["message_id"])

    if keep_old:
        # 实测安全模式：不切换简介指针、不删旧组，只撤回本次测试消息可选
        log("安全模式（--keep-old）：未切换简介指针，旧组保留。"
            f"本次测试消息号: {uploaded}")
        return

    stored = dict(cfg)
    stored["last_file_id"] = man_doc["file_id"]
    save_cfg(stored, config)
    try:
        publish_pointer(token, synced_description(man_doc["file_id"],
                                                  uploaded))
        log("已切换到新的一组库（旧组即将从对话里删掉）。")
    except Exception as e:
        cleanup_messages(token, chat, uploaded)
        raise RuntimeError(f"新库已上传，但切换清单失败，已撤回新包: {e}")

    old_only = [i for i in old_msg_ids if i not in uploaded]
    if old_only:
        log("正在删除 Telegram 里的旧组…")
        cleanup_messages(token, chat, old_only)

    if keep_local:
        log("安全模式（--keep-local）：本机数据库保留。")
        return
    for suffix in ("-wal", "-shm", ""):
        p = Path(db_path + suffix)
        if p.exists():
            p.unlink()
    log("本机数据库已删除，当前唯一一份在 Telegram。"
        "继续爬请先点「下载历史库」。")


# --------------------------------------------------------------------------- #
# 下载
# --------------------------------------------------------------------------- #
def install_history_bytes(content: bytes, dest_db: str) -> None:
    if content[:2] == b"\x1f\x8b":
        log("正在解压 gzip…")
        decoded = gzip.decompress(content)
    else:
        decoded = content
    if not decoded.startswith(b"SQLite format 3"):
        raise RuntimeError("这不是 SQLite 数据库（解压后文件头不对）")
    dest = Path(dest_db)
    if dest.exists():
        bak = dest.with_suffix(".db.bak")
        log(f"当前库备份为 {bak}")
        shutil.copyfile(dest, bak)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(decoded)
    Path(dest_db + "-wal").unlink(missing_ok=True)
    Path(dest_db + "-shm").unlink(missing_ok=True)
    conn = sqlite3.connect(dest_db)
    tables = [r[0] for r in conn.execute(
        "select name from sqlite_master where type='table'")]
    conn.close()
    log(f"历史库已就绪（{len(decoded) / 1048576:.1f} MB，"
        f"{len(tables)} 张表）。")


def download_parts(token: str, dbset: dict, db_path: str) -> None:
    parts = sorted(dbset.get("parts", []), key=lambda p: p["i"])
    if not parts:
        raise RuntimeError("清单里没有分片")
    gz = b""
    for n, p in enumerate(parts):
        log(f"正在下载第 {n + 1}/{len(parts)} 包…")
        chunk = download_file(token, p["file_id"])
        if p.get("size") and len(chunk) != p["size"]:
            log(f"第 {n + 1} 包大小不符（清单 {p['size']}，"
                f"实际 {len(chunk)}），仍继续拼接")
        gz += chunk
    log(f"各包已齐，共 {len(gz) / 1048576:.1f} MB，开始解压")
    install_history_bytes(gz, db_path)


def download_latest_database(db_path: str, cfg: dict) -> None:
    token = (cfg.get("bot_token") or "").strip()
    if not token:
        raise RuntimeError("请先填 Bot Token")
    log("正在读取当前这一组库的清单…")
    try:
        ptr = parse_published_ptr(read_description(token))
    except Exception as e:
        log(f"读 bot 简介失败: {e}")
        ptr = None
    if ptr and ptr[0] == "manifest":
        log("已找到当前组清单，开始按包下载。")
        dbset = json.loads(download_file(token, ptr[1]).decode())
        download_parts(token, dbset, db_path)
        return
    file_id = ""
    if ptr and ptr[0] == "legacy":
        log("检测到旧版单文件，按整包下载。")
        file_id = ptr[1]
    if not file_id and (cfg.get("last_file_id") or "").strip():
        file_id = cfg["last_file_id"].strip()
        log("简介没有清单，改用本机记下的编号。")
    if not file_id:
        raise RuntimeError("没有找到历史库。请先在任一台电脑点「发送数据库」。")
    content = download_file(token, file_id)
    try:
        dbset = json.loads(content.decode())
        download_parts(token, dbset, db_path)
        return
    except Exception:
        pass
    log(f"已下载 {len(content) / 1048576:.1f} MB")
    install_history_bytes(content, db_path)


def resync_published_file_id(cfg: dict) -> None:
    token = (cfg.get("bot_token") or "").strip()
    if not token:
        return
    if parse_published_ptr(read_description(token)):
        return
    fid = (cfg.get("last_file_id") or "").strip()
    if not fid:
        return
    publish_pointer(
        token,
        f"MarketPulse 历史库同步（程序自动维护，请勿改） {FILE_ID_MARK}{fid}")
    log("已把本机记下的编号补进 bot 简介。")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(
        description="MarketPulse 数据库 Telegram 同步（与 Rust 版对齐）")
    sub = parser.add_subparsers(dest="cmd", required=True)
    for name in ("send", "download"):
        p = sub.add_parser(name)
        p.add_argument("--db", default="market_data.db")
        p.add_argument("--config", default=None)
        if name == "send":
            p.add_argument("--keep-old", action="store_true",
                           help="安全模式：不切换简介指针、不删旧组")
            p.add_argument("--keep-local", action="store_true",
                           help="安全模式：上传后不删本机库")
    p = sub.add_parser("resync")
    p.add_argument("--config", default=None)
    args = parser.parse_args(argv)
    cfg = load_cfg(args.config)
    try:
        if args.cmd == "send":
            send_database(args.db, cfg, args.config,
                          keep_old=args.keep_old,
                          keep_local=args.keep_local)
        elif args.cmd == "download":
            download_latest_database(args.db, cfg)
        else:
            resync_published_file_id(cfg)
    except Exception as e:
        print(f"失败: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
