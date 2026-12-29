# -*- coding: utf-8 -*-
"""并发安全原子写（M-20261224-22 根治固定 `.tmp` 竞态）。

背景：旧实现统一使用 `path + ".tmp"` 作为临时文件，服务线程与自检进程并发写同一路径时
会互相抢占同一个临时名（日志出现 `No such file or directory: ...json.tmp`），
导致工作镜像与两份备份哈希分叉。

本模块约定：
  1) 唯一临时名：`<path>.tmp.<pid>.<thread>.<random>`，不同进程/线程/多轮写入互不冲突；
  2) 先写临时文件并 fsync，再 `os.replace` 原子替换（同目录同分区，替换是原子的）；
  3) 写后校验：临时文件字节数必须等于期望长度，否则视为失败并重试；
  4) 失败重试：线性退避，仍失败才抛出异常，绝不留下半截目标文件；
  5) `atomic_write_many` 用于「同一份字节写多副本」（工作镜像/平台备份/云盘导出）；
  6) `verify_copies` 逐副本 sha256 比对，供双备份一致性核验复用。
"""
from __future__ import annotations

import hashlib
import json
import os
import random
import threading
import time
from typing import Any, Dict, Iterable, Optional, Tuple

DEFAULT_RETRIES = 6
RETRY_BACKOFF_SEC = 0.05


def _tmp_name(path: str) -> str:
    return "%s.tmp.%d.%d.%x" % (path, os.getpid(), threading.get_ident(),
                                random.randrange(1 << 30))


def _to_bytes(data: Any) -> bytes:
    if isinstance(data, bytes):
        return data
    if isinstance(data, bytearray):
        return bytes(data)
    if isinstance(data, str):
        return data.encode("utf-8")
    raise TypeError("atomic_write expects bytes/str, got %r" % type(data))


def atomic_write(path: str, data: Any, retries: int = DEFAULT_RETRIES) -> None:
    """原子写单个文件：唯一临时名 + fsync + 长度校验 + 重试 + os.replace。"""
    payload = _to_bytes(data)
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    last_err: Optional[BaseException] = None
    for attempt in range(max(1, int(retries))):
        tmp = _tmp_name(path)
        try:
            with open(tmp, "wb") as fh:
                fh.write(payload)
                fh.flush()
                try:
                    os.fsync(fh.fileno())
                except OSError:
                    pass
            if os.path.getsize(tmp) != len(payload):
                raise IOError("short write: %s" % tmp)
            os.replace(tmp, path)
            return
        except BaseException as e:  # noqa: BLE001 - 记录后重试
            last_err = e
            try:
                if os.path.exists(tmp):
                    os.remove(tmp)
            except OSError:
                pass
            if attempt + 1 < max(1, int(retries)):
                time.sleep(RETRY_BACKOFF_SEC * (attempt + 1))
    raise IOError("atomic_write failed for %s: %s" % (path, last_err))


def atomic_write_json(path: str, obj: Any, indent: Optional[int] = 2,
                      retries: int = DEFAULT_RETRIES) -> None:
    text = json.dumps(obj, ensure_ascii=False, indent=indent)
    atomic_write(path, text.encode("utf-8"), retries=retries)


def atomic_write_many(items: Iterable[Tuple[str, Any]],
                      retries: int = DEFAULT_RETRIES) -> None:
    """同一份字节写多个副本路径（逐文件唯一临时名，互不抢占）。

    items: [(path, data), ...]；按顺序写，任一失败抛出异常。
    多副本一致性由调用方随后用 verify_copies 核验。
    """
    for path, data in items:
        atomic_write(path, data, retries=retries)


def file_sha256(path: str, buf: int = 1 << 20) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as fh:
        for block in iter(lambda: fh.read(buf), b""):
            h.update(block)
    return h.hexdigest()


def verify_copies(paths: Iterable[str]) -> Dict[str, Any]:
    """逐副本哈希一致性校验；缺失与不一致分别列出，绝不谎称一致。"""
    paths = list(paths)
    hashes, missing = [], []
    for p in paths:
        if os.path.isfile(p):
            try:
                hashes.append((p, file_sha256(p)))
            except OSError:
                missing.append(p)
        else:
            missing.append(p)
    uniq = {h for _, h in hashes}
    ok = (not missing) and len(uniq) == 1 and len(hashes) == len(paths)
    return {
        "ok": bool(ok),
        "status": "ok" if ok else ("missing" if missing else "mismatch"),
        "sha256": hashes[0][1] if (ok and hashes) else None,
        "copies": [{"path": p, "exists": os.path.isfile(p),
                    "sha256": dict(hashes).get(p)} for p in paths],
        "mismatches": [] if ok else [p for p, h in hashes if h != hashes[0][1]],
        "missing": missing,
        "checked_at": time.strftime("%Y-%m-%dT%H:%M:%S+08:00", time.localtime(time.time() + 8 * 3600)),
    }


def self_test() -> None:
    import concurrent.futures as cf
    import tempfile

    with tempfile.TemporaryDirectory(prefix="atomic_io_selftest_") as td:
        # 1) 基本写读回
        p = os.path.join(td, "a.json")
        atomic_write(p, b'{"ok":true}')
        assert open(p, "rb").read() == b'{"ok":true}'
        assert not [f for f in os.listdir(td) if ".tmp." in f]

        # 2) 8 线程并发写同一路径：不得抛错、不得残留临时文件、最终内容必为某次完整写入
        payloads = [json.dumps({"round": i, "pad": "x" * 2048}, ensure_ascii=False).encode()
                    for i in range(8)]

        def _w(i: int) -> None:
            for _ in range(15):
                atomic_write(p, payloads[i])

        with cf.ThreadPoolExecutor(max_workers=8) as ex:
            list(ex.map(_w, range(8)))
        body = open(p, "rb").read()
        assert body in payloads, "concurrent write produced torn content"
        assert not [f for f in os.listdir(td) if ".tmp." in f], os.listdir(td)

        # 3) 多副本一致写 + verify_copies
        copies = [os.path.join(td, n) for n in ("c1.json", "c2.json", "sub/c3.json")]
        smart = json.dumps({"date": "2026-12-24", "items": [1, 2, 3]}, ensure_ascii=False).encode()
        atomic_write_many([(c, smart) for c in copies])
        v = verify_copies(copies)
        assert v["ok"] and v["sha256"] and len(v["copies"]) == 3 and not v["missing"]
        # 副本被改坏必须检出
        atomic_write(copies[1], b'{"broken":true}')
        assert verify_copies(copies)["status"] == "mismatch"

        # 4) 跨进程并发（多进程同时唯一临时名互不冲突）
        code = (
            "import sys;sys.path.insert(0,%r);"
            "import engine.atomic_io as A, json, os;"
            "p=%r\nfor i in range(20): A.atomic_write(p, json.dumps({'pid':os.getpid(),'i':i,'v':'y'*1024}).encode())"
            % (os.path.dirname(os.path.dirname(os.path.abspath(__file__))), p)
        )
        import subprocess
        procs = [subprocess.Popen([__import__("sys").executable, "-c", code]) for _ in range(6)]
        for pr in procs:
            assert pr.wait() == 0
        body = open(p, "rb").read()
        d = json.loads(body.decode())
        assert "pid" in d and d["v"] == "y" * 1024
        assert not [f for f in os.listdir(td) if ".tmp." in f]

    print("atomic_io self-test OK: unique-tmp + fsync+size + retry, 8-thread same-file, "
          "6-process concurrent, multi-copy verify")


if __name__ == "__main__":
    self_test()
