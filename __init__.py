"""
comfyui-live-preview

A ComfyUI extension that broadcasts live step-by-step generation previews to
any number of connected WebSocket clients, regardless of which client_id (if
any) submitted the job and regardless of which sampler node is running.

It hooks comfy_execution.progress's ProgressHandler registry (the same
extension point ComfyUI's own CLI progress bar and WebUI handler use), so it
sees every step of every job in-process -- no separate relay, no dependency
on the per-client_id WebSocket routing that ComfyUI's built-in /ws uses.

Exposes ws://<host>/live_preview/ws as a pure broadcast channel: every
connected socket gets every message, in connection order they arrive, no
per-client filtering.

Wire format (all messages are UTF-8 JSON text frames, except image frames
which are a JSON text frame immediately followed by one binary frame holding
the raw image bytes described by that JSON's "mime" field):

  {"type": "progress", "node_id": ..., "value": ..., "max": ...,
   "state": "running", "prompt_id": ..., "ts": ..., "has_image": true,
   "mime": "image/jpeg"}          -> followed by one binary frame (the image)

  {"type": "progress", ..., "has_image": false}   -> no binary frame follows

  {"type": "finished", "node_id": ..., "prompt_id": ..., "ts": ...}

  {"type": "clip", "prompt_id": ..., "label": ..., "step": ..., "total": ...,
   "fps": ..., "ts": ..., "mime": "video/mp4"}   -> followed by one binary
                                      frame (the whole video at that sampling
                                      step, sent by broadcast_clip())

  {"type": "idle"}                -> sent to a newly-connected client when
                                      nothing has happened yet this server run
"""

import asyncio
import io
import json
import logging
import os
import time
from collections import deque

import aiohttp
from aiohttp import web

from server import PromptServer
from comfy_execution.progress import ProgressHandler, add_progress_handler

_preview_sockets = set()
_latest_status = {"type": "idle"}

try:
    import psutil
except Exception:      # psutil missing → messages simply carry no "mem"
    psutil = None


def _sysmem():
    """Memory snapshot for the page's log (GiB, 1 decimal): this ComfyUI process (rss), truly
    free RAM pages and swap used. Not "used/available": on macOS 27 psutil derives available
    from "inactive" pages, which counted 87 GiB on a 64 GiB Mac (2026-12-16) → negative "used".
    None if psutil is unavailable."""
    if psutil is None:
        return None
    try:
        g = 2 ** 30
        return {"rss": round(psutil.Process().memory_info().rss / g, 1),
                "free": round(psutil.virtual_memory().free / g, 1),
                "swap": round(psutil.swap_memory().used / g, 1)}
    except Exception:
        return None


def _get_loop():
    instance = PromptServer.instance
    return getattr(instance, "loop", None) if instance is not None else None


async def _broadcast(meta_json, img_bytes):
    dead = []
    for ws in list(_preview_sockets):
        try:
            await ws.send_str(meta_json)
            if img_bytes is not None:
                await ws.send_bytes(img_bytes)
        except Exception:
            dead.append(ws)
    for ws in dead:
        _preview_sockets.discard(ws)


def _schedule_broadcast(meta, img_bytes):
    global _latest_status
    _latest_status = meta
    loop = _get_loop()
    if loop is None:
        return
    meta_json = json.dumps(meta)
    try:
        asyncio.run_coroutine_threadsafe(_broadcast(meta_json, img_bytes), loop)
    except Exception:
        logging.exception("[live-preview] failed to schedule broadcast")


def broadcast_clip(meta, data):
    """Send one preview CLIP (e.g. a short in-memory MP4 of the whole video at the
    current sampling step) to every connected page: JSON text frame + one binary
    frame, same wire format as image previews. Used by the VideoStripPreview pack.
    Does NOT update _latest_status: that one is replayed to newly connecting pages
    as a text frame only, and a clip header without its bytes would stall them.

      {"type": "clip", "prompt_id", "label", "step", "total", "fps", "ts",
       "mime": "video/mp4"}          -> followed by one binary frame (the MP4)
    """
    _send_only({**meta, "mem": _sysmem(), "bytes": len(data)}, data)
    _log_event(meta.get("prompt_id"), f"clip step {meta.get('step')}/{meta.get('total')} ({len(data) // 1024} KB)")


def _send_only(meta, data=None):
    """Broadcast without touching _latest_status (clips, log lines)."""
    loop = _get_loop()
    if loop is None:
        return
    try:
        asyncio.run_coroutine_threadsafe(_broadcast(json.dumps(meta), data), loop)
    except Exception:
        logging.exception("[live-preview] failed to schedule broadcast")


# Server-side log (Michael 2026-12-16): the page only displays it, so it survives page refreshes (not ComfyUI
# restarts: in memory). Every new page gets {"type": "log_history", "entries": [...]} right after connecting;
# new entries go out as {"type": "log", "entry": {ts, job, text, mem}}.
_log = deque(maxlen=500)
_labels = {}


def _label(prompt_id):
    """'296/0001' from the job's SaveVideo/SaveImage filename_prefix (claude_sorted/296_name/0001_name), else id[:8]."""
    if not prompt_id:
        return None
    if prompt_id in _labels:
        return _labels[prompt_id]
    try:
        q = PromptServer.instance.prompt_queue
        item = next((v for v in q.currently_running.values() if v[1] == prompt_id), None) \
            or (q.history.get(prompt_id) or {}).get("prompt")
        for node in (item[2] if item else {}).values():
            title = (node.get("_meta") or {}).get("title", "")
            if isinstance(title, str) and title.startswith("label:"):      # e.g. scout jobs without a save node
                _labels[prompt_id] = title[6:].strip()
                return _labels[prompt_id]
            prefix = (node.get("inputs") or {}).get("filename_prefix")
            if node.get("class_type") in ("SaveVideo", "SaveImage") and isinstance(prefix, str):
                parts = prefix.split("/")
                if len(parts) >= 2 and parts[-2].split("_")[0].isdigit():
                    _labels[prompt_id] = f"{parts[-2].split('_')[0]}/{parts[-1].split('_')[0]}"
                    return _labels[prompt_id]
    except Exception:
        pass
    return prompt_id[:8]


def _log_event(prompt_id, text):
    entry = {"ts": time.time(), "job": _label(prompt_id), "text": text, "mem": _sysmem()}
    _log.append(entry)
    _send_only({"type": "log", "entry": entry})


def _state_name(state):
    try:
        inner = state.get("state") if isinstance(state, dict) else None
        if inner is not None:
            return getattr(inner, "value", str(inner))
    except Exception:
        pass
    return str(state)


# ETA bookkeeping (server side, so a page opened mid-job still gets it via the _latest_status replay).
# Job start = ComfyUI's reset_progress_state() call at the start of every prompt (hooked below), i.e. before model loading.
_timing = {"prompt": None, "started": None, "node": None, "node_started": None,
           "last_value": None, "last_t": None, "step_s": []}


def _job_started(prompt_id):
    _timing.update(prompt=prompt_id, started=time.time(), node=None, last_value=None, step_s=[])
    _log_event(prompt_id, "job started")


def _eta(prompt_id, node_id, value, max_value):
    """{started, node_started, sec_per_step, eta_s} for the running sampler (or None values early on).
    sec_per_step = mean of the measured steps after the first one (the first includes warm-up)."""
    now = time.time()
    t = _timing
    if prompt_id != t["prompt"]:                     # page/handler saw no job start (e.g. ComfyUI just started)
        _job_started(prompt_id)
    if node_id != t["node"] or t["last_value"] is None or value is None or value < t["last_value"]:
        t.update(node=node_id, node_started=now, last_value=value, last_t=now, step_s=[])
    elif value > t["last_value"]:
        t["step_s"].append((now - t["last_t"]) / (value - t["last_value"]))
        t.update(last_value=value, last_t=now)
    steps = t["step_s"][1:] or t["step_s"]
    sps = sum(steps) / len(steps) if steps else None
    left = (max_value - value) * sps if sps is not None and max_value and value is not None else None
    return {"started": t["started"], "node_started": t["node_started"],
            "sec_per_step": round(sps, 2) if sps is not None else None,
            "eta_s": round(left, 1) if left is not None else None}


class LivePreviewHandler(ProgressHandler):
    def __init__(self):
        super().__init__("live_preview")

    def update_handler(self, node_id, value, max_value, state, prompt_id, image=None):
        try:
            meta = {
                "type": "progress",
                "node_id": node_id,
                "value": value,
                "max": max_value,
                "state": _state_name(state),
                "prompt_id": prompt_id,
                "ts": time.time(),
                "has_image": image is not None,
                "mem": _sysmem(),
                "job": _eta(prompt_id, node_id, value, max_value),
            }
            img_bytes = None
            if image is not None:
                image_type, pil_image, _max_size = image
                fmt = "PNG" if image_type == "PNG" else "JPEG"
                buf = io.BytesIO()
                if fmt == "JPEG":
                    pil_image = pil_image.convert("RGB")
                    pil_image.save(buf, format="JPEG", quality=85)
                else:
                    pil_image.save(buf, format="PNG")
                img_bytes = buf.getvalue()
                meta["mime"] = "image/jpeg" if fmt == "JPEG" else "image/png"
                _log_event(prompt_id, f"preview step {value}/{max_value}")
            _schedule_broadcast(meta, img_bytes)
        except Exception:
            logging.exception("[live-preview] update_handler failed")

    def finish_handler(self, node_id, state, prompt_id):
        try:
            meta = {
                "type": "finished",
                "node_id": node_id,
                "prompt_id": prompt_id,
                "ts": time.time(),
            }
            _schedule_broadcast(meta, None)
        except Exception:
            logging.exception("[live-preview] finish_handler failed")


# comfy_execution.progress.reset_progress_state() replaces the global
# ProgressRegistry with a brand-new (handler-less) instance at the start of
# EVERY prompt execution (see execution.py, PromptExecutor.execute_async):
#   reset_progress_state(prompt_id, dynamic_prompt)
#   add_progress_handler(WebUIProgressHandler(self.server))
# ...so a handler registered once at import time is silently dropped the
# moment the first prompt runs. Core works around this by re-adding its own
# WebUIProgressHandler right after every reset; we do the same for ours by
# wrapping execution.py's *own* module-level name (not just the
# comfy_execution.progress one -- execution.py already did
# `from comfy_execution.progress import reset_progress_state`, a separate
# binding that patching the source module alone would not affect).
_shared_handler = LivePreviewHandler()
add_progress_handler(_shared_handler)

try:
    import execution as _execution_module

    _original_reset_progress_state = _execution_module.reset_progress_state

    # *args/**kwargs: core's signature changes over time (it gained client_id
    # in Dec 2026); a fixed signature here crashes ComfyUI's prompt worker.
    def _reset_progress_state_and_reattach(*args, **kwargs):
        _original_reset_progress_state(*args, **kwargs)
        try:                                           # job start for the ETA (prompt_id is the first argument)
            _job_started(kwargs.get("prompt_id", args[0] if args else None))
        except Exception:
            pass
        try:
            add_progress_handler(_shared_handler)
        except Exception:
            logging.exception("[live-preview] failed to re-attach handler; "
                              "no live preview for this prompt")

    _execution_module.reset_progress_state = _reset_progress_state_and_reattach

    # Job end + saved files for every job. ComfyUI only sends "executed"/"execution_success" over /ws when the job
    # was submitted WITH a client_id (execution.py: `if server.client_id is not None`, add_message broadcast=False),
    # so API-queued jobs never announce their results. PromptQueue.task_done runs at the end of every job with the
    # outputs → broadcast {"type": "job_done", prompt_id, status, outputs: {node: {"images": [...]}}, ts}.
    _original_task_done = _execution_module.PromptQueue.task_done

    def _task_done_and_announce(self, item_id, *args, **kwargs):
        running = self.currently_running.get(item_id)
        result = _original_task_done(self, item_id, *args, **kwargs)
        try:
            prompt_id = running[1] if running is not None else None
            entry = self.history.get(prompt_id) or {}
            outputs = {node: {"images": out.get("images", [])} for node, out in (entry.get("outputs") or {}).items()
                       if isinstance(out, dict) and out.get("images")}
            _timing.update(prompt=None, started=None, node=None)
            files = [img.get("filename") for out in outputs.values() for img in out["images"] if isinstance(img, dict)]
            status = (entry.get("status") or {}).get("status_str") or "done"
            _log_event(prompt_id, f"job {status} · saved {', '.join(files) if files else 'nothing'}")
            _schedule_broadcast({"type": "job_done", "prompt_id": prompt_id,
                                 "status": (entry.get("status") or {}).get("status_str"),
                                 "outputs": outputs, "ts": time.time(), "mem": _sysmem()}, None)
        except Exception:
            logging.exception("[live-preview] job_done announcement failed")
        return result

    _execution_module.PromptQueue.task_done = _task_done_and_announce
except Exception:
    logging.exception("[live-preview] failed to hook execution.reset_progress_state; "
                       "preview will only work for the very first prompt run")


@PromptServer.instance.routes.get("/live_preview/ws")
async def live_preview_ws(request):
    ws = web.WebSocketResponse()
    await ws.prepare(request)
    _preview_sockets.add(ws)
    try:
        await ws.send_str(json.dumps(_latest_status))
        await ws.send_str(json.dumps({"type": "log_history", "entries": list(_log)}))
        async for msg in ws:
            if msg.type == aiohttp.WSMsgType.ERROR:
                break
            # Pure broadcast channel: client->server messages (pings, etc.)
            # are intentionally ignored.
    finally:
        _preview_sockets.discard(ws)
    return ws


_PAGE_PATH = os.path.join(os.path.dirname(__file__), "web_page", "index.html")


@PromptServer.instance.routes.get("/live_preview")
@PromptServer.instance.routes.get("/live_preview/")
async def live_preview_page(request):
    # Served from ComfyUI's own port so it's same-origin with the ws route
    # above -- a page served from a different port (e.g. a separate
    # php -S process) gets 403'd on the WS handshake by ComfyUI's default
    # origin-only middleware (server.py), which exists to stop random
    # websites from reaching a local ComfyUI instance.
    return web.FileResponse(_PAGE_PATH)


class LivePreviewNode:
    """
    Drop anywhere in any workflow. Shows a live preview of whatever is
    currently generating on this ComfyUI server, regardless of which
    sampler node is actually running. Needs no inputs and does nothing
    during graph execution -- all of its behavior is the on-canvas widget
    (see web/live_preview.js), driven by its own independent
    connection to ws://<host>/live_preview/ws.
    """

    @classmethod
    def INPUT_TYPES(cls):
        return {"required": {}}

    RETURN_TYPES = ()
    FUNCTION = "noop"
    OUTPUT_NODE = True
    CATEGORY = "utils/preview"

    def noop(self):
        return {}


NODE_CLASS_MAPPINGS = {
    "LivePreview": LivePreviewNode,
}
NODE_DISPLAY_NAME_MAPPINGS = {
    "LivePreview": "Live Preview",
}
WEB_DIRECTORY = "web"

__all__ = ["NODE_CLASS_MAPPINGS", "NODE_DISPLAY_NAME_MAPPINGS", "WEB_DIRECTORY"]
