"""
Structured, thread-safe Activity Pipeline / Timeline tracker for VOD Orchestrator.

Tracks active and recently completed jobs end-to-end:
- live_clean_vod: recording -> waiting_vod -> vod_check -> download -> ocr_chapters -> youtube_upload -> done
- live_fallback:  recording -> waiting_vod -> vod_check -> ffmpeg_remux -> ocr_chapters -> youtube_upload -> done
- catchup:        queued -> download -> ocr_chapters -> youtube_upload -> done
- manual_ocr:     fetch_local -> ocr_scan -> apply_chapters -> done

Design guarantees:
- Thread-safe under a single RLock.
- Progress updates are purely in-memory (never trigger disk writes).
- Completed jobs are bounded to MAX_PIPELINE_HISTORY (10) for atomic state.json persistence.
- Monotonic revision counter supports throttled SSE pushes without polling overhead.
"""

import copy
import time
import uuid
import threading
from typing import Any, Dict, List, Optional


MAX_PIPELINE_HISTORY = 10

STEP_TEMPLATES: Dict[str, List[str]] = {
    "live_clean_vod": [
        "recording",
        "waiting_vod",
        "vod_check",
        "download",
        "ocr_chapters",
        "youtube_upload",
        "done",
    ],
    "live_fallback": [
        "recording",
        "waiting_vod",
        "vod_check",
        "ffmpeg_remux",
        "ocr_chapters",
        "youtube_upload",
        "done",
    ],
    "catchup": [
        "queued",
        "download",
        "ocr_chapters",
        "youtube_upload",
        "done",
    ],
    "manual_ocr": [
        "fetch_local",
        "ocr_scan",
        "apply_chapters",
        "done",
    ],
}

VALID_STEP_STATUSES = {"pending", "active", "done", "skipped", "error"}
VALID_JOB_STATUSES = {"queued", "active", "done", "cancelled", "error"}


def _make_step(key: str) -> Dict[str, Any]:
    return {
        "key": key,
        "status": "pending",
        "started_at": None,
        "ended_at": None,
        "duration_sec": None,
        "detail": "",
        "progress": None,
    }


def _normalize_progress(
    percent: Optional[float] = None,
    speed: str = "",
    downloaded_bytes: Optional[int] = None,
    total_bytes: Optional[int] = None,
    eta_sec: Optional[int] = None,
    indeterminate: Optional[bool] = None,
) -> Dict[str, Any]:
    pct_val: Optional[float] = None
    if percent is not None:
        try:
            f_pct = float(percent)
            if f_pct == f_pct:  # reject NaN
                pct_val = round(max(0.0, min(100.0, f_pct)), 1)
        except (TypeError, ValueError):
            pct_val = None

    dl_val: Optional[int] = None
    if downloaded_bytes is not None:
        try:
            iv = int(downloaded_bytes)
            if iv >= 0:
                dl_val = iv
        except (TypeError, ValueError):
            dl_val = None

    tot_val: Optional[int] = None
    if total_bytes is not None:
        try:
            iv = int(total_bytes)
            if iv > 0:
                tot_val = iv
        except (TypeError, ValueError):
            tot_val = None

    eta_val: Optional[int] = None
    if eta_sec is not None:
        try:
            iv = int(round(float(eta_sec)))
            if iv >= 0:
                eta_val = iv
        except (TypeError, ValueError):
            eta_val = None

    is_indet = (pct_val is None) if indeterminate is None else bool(indeterminate)
    return {
        "percent": pct_val,
        "speed": str(speed or "").strip(),
        "downloaded_bytes": dl_val,
        "total_bytes": tot_val,
        "eta_sec": eta_val,
        "indeterminate": is_indet,
    }


def _calc_duration(started_at: Optional[float], ended_at: Optional[float], now: float) -> Optional[float]:
    if started_at is None:
        return None
    ref = ended_at if ended_at is not None else now
    try:
        return round(max(0.0, float(ref) - float(started_at)), 1)
    except (TypeError, ValueError):
        return None


def _sanitize_persisted_job(raw: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(raw, dict):
        return None
    job_id = str(raw.get("id") or "").strip()
    kind = str(raw.get("kind") or "").strip()
    if not job_id or kind not in STEP_TEMPLATES:
        return None
    raw_steps = raw.get("steps")
    if not isinstance(raw_steps, list) or not raw_steps:
        return None

    steps = []
    for st in raw_steps:
        if not isinstance(st, dict) or not st.get("key"):
            continue
        status = str(st.get("status") or "pending")
        if status not in VALID_STEP_STATUSES:
            status = "pending"
        steps.append({
            "key": str(st["key"]),
            "status": status,
            "started_at": float(st["started_at"]) if st.get("started_at") is not None else None,
            "ended_at": float(st["ended_at"]) if st.get("ended_at") is not None else None,
            "duration_sec": float(st["duration_sec"]) if st.get("duration_sec") is not None else None,
            "detail": str(st.get("detail") or ""),
            "progress": None,
        })
    if not steps:
        return None

    status = str(raw.get("status") or "done")
    if status not in VALID_JOB_STATUSES:
        status = "done"

    created_at = float(raw.get("created_at") or raw.get("started_at") or 0.0)
    started_at = float(raw.get("started_at") or created_at)
    ended_at = float(raw["ended_at"]) if raw.get("ended_at") is not None else None
    duration_sec = (
        float(raw["duration_sec"])
        if raw.get("duration_sec") is not None
        else (_calc_duration(started_at, ended_at, ended_at or started_at) or 0.0)
    )

    return {
        "id": job_id,
        "kind": kind,
        "status": status,
        "streamer": str(raw.get("streamer") or ""),
        "cle_unique": str(raw.get("cle_unique") or ""),
        "plateforme": str(raw.get("plateforme") or ""),
        "title": str(raw.get("title") or ""),
        "session_id": str(raw.get("session_id") or ""),
        "filename": str(raw.get("filename") or ""),
        "vod_id": str(raw.get("vod_id") or ""),
        "video_id": str(raw.get("video_id") or ""),
        "url_youtube": str(raw.get("url_youtube") or ""),
        "ocr_job_id": str(raw.get("ocr_job_id") or ""),
        "source_path": str(raw.get("source_path") or ""),
        "created_at": created_at,
        "started_at": started_at,
        "ended_at": ended_at,
        "duration_sec": duration_sec,
        "outcome": str(raw.get("outcome") or ""),
        "steps": steps,
    }


class PipelineTracker:
    """Thread-safe tracker for active and recently completed pipeline jobs."""

    def __init__(self, max_history: int = MAX_PIPELINE_HISTORY):
        self.max_history = max(1, int(max_history))
        self._lock = threading.RLock()
        self._cond = threading.Condition(self._lock)
        self._active: Dict[str, Dict[str, Any]] = {}
        self._completed: List[Dict[str, Any]] = []  # newest first
        self._by_session: Dict[str, str] = {}
        self._by_filename: Dict[str, str] = {}
        self._by_cle_rec: Dict[str, str] = {}
        self._by_ocr_job: Dict[str, str] = {}
        self._by_video_ocr: Dict[str, str] = {}
        self._by_path_ocr: Dict[str, str] = {}
        self._revision: int = 0

    def _bump(self) -> int:
        self._revision += 1
        self._cond.notify_all()
        return self._revision

    def get_revision(self) -> int:
        with self._lock:
            return self._revision

    def wait_for_change(self, last_revision: int, timeout: float = 0.75) -> int:
        with self._lock:
            if self._revision != last_revision:
                return self._revision
            self._cond.wait(timeout=max(0.05, float(timeout)))
            return self._revision

    def _get_step(self, job: Dict[str, Any], step_key: str) -> Optional[Dict[str, Any]]:
        for st in job["steps"]:
            if st["key"] == step_key:
                return st
        return None

    def _find_any_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        if job_id in self._active:
            return self._active[job_id]
        for j in self._completed:
            if j["id"] == job_id:
                return j
        return None

    def create_job(
        self,
        kind: str,
        streamer: str = "",
        cle_unique: str = "",
        plateforme: str = "",
        title: str = "",
        session_id: str = "",
        filename: str = "",
        vod_id: str = "",
        video_id: str = "",
        ocr_job_id: str = "",
        source_path: str = "",
        initial_step: Optional[str] = None,
        initial_detail: str = "",
        started_at: Optional[float] = None,
        job_id: Optional[str] = None,
    ) -> str:
        if kind not in STEP_TEMPLATES:
            raise ValueError(f"Unknown pipeline job kind: {kind}")

        ts = float(started_at) if started_at is not None else time.time()
        jid = job_id or f"pl_{int(ts * 1000)}_{uuid.uuid4().hex[:6]}"
        steps = [_make_step(k) for k in STEP_TEMPLATES[kind]]

        job_status = "active"
        if initial_step:
            for st in steps:
                if st["key"] == initial_step:
                    st["status"] = "active"
                    st["started_at"] = ts
                    st["detail"] = str(initial_detail or "")
                    if initial_step == "queued":
                        job_status = "queued"
                    break

        job = {
            "id": jid,
            "kind": kind,
            "status": job_status,
            "streamer": str(streamer or ""),
            "cle_unique": str(cle_unique or ""),
            "plateforme": str(plateforme or ""),
            "title": str(title or ""),
            "session_id": str(session_id or ""),
            "filename": str(filename or ""),
            "vod_id": str(vod_id or ""),
            "video_id": str(video_id or ""),
            "url_youtube": "",
            "ocr_job_id": str(ocr_job_id or ""),
            "source_path": str(source_path or ""),
            "created_at": ts,
            "started_at": ts,
            "ended_at": None,
            "duration_sec": 0.0,
            "outcome": "",
            "steps": steps,
        }

        with self._lock:
            self._active[jid] = job
            if session_id:
                self._by_session[session_id] = jid
            if filename:
                self._by_filename[filename] = jid
            if kind in ("live_clean_vod", "live_fallback") and cle_unique and initial_step == "recording":
                self._by_cle_rec[cle_unique] = jid
            if ocr_job_id:
                self._by_ocr_job[ocr_job_id] = jid
            if kind == "manual_ocr":
                if video_id:
                    self._by_video_ocr[video_id] = jid
                if source_path:
                    self._by_path_ocr[source_path] = jid
            self._bump()
        return jid

    def update_meta(self, job_id: str, **fields: Any) -> bool:
        if not job_id:
            return False
        with self._lock:
            job = self._find_any_job(job_id)
            if job is None:
                return False
            allowed = {
                "streamer", "cle_unique", "plateforme", "title", "session_id",
                "filename", "vod_id", "video_id", "url_youtube", "ocr_job_id",
                "source_path", "outcome", "status",
            }
            changed = False
            for k, v in fields.items():
                if k not in allowed or v is None:
                    continue
                val = str(v)
                if job.get(k) != val:
                    job[k] = val
                    changed = True
                if k == "session_id" and val and job_id in self._active:
                    self._by_session[val] = job_id
                elif k == "filename" and val and job_id in self._active:
                    self._by_filename[val] = job_id
                elif k == "ocr_job_id" and val:
                    self._by_ocr_job[val] = job_id
                elif k == "video_id" and val and job["kind"] == "manual_ocr":
                    self._by_video_ocr[val] = job_id
                elif k == "source_path" and val and job["kind"] == "manual_ocr":
                    self._by_path_ocr[val] = job_id
            if changed:
                self._bump()
            return True

    def bind_session(self, job_id: str, session_id: str) -> bool:
        if not job_id or not session_id:
            return False
        with self._lock:
            job = self._active.get(job_id)
            if job is None:
                return False
            job["session_id"] = str(session_id)
            self._by_session[str(session_id)] = job_id
            if job.get("cle_unique") and self._by_cle_rec.get(job["cle_unique"]) == job_id:
                self._by_cle_rec.pop(job["cle_unique"], None)
            self._bump()
            return True

    def bind_filename(self, job_id: str, filename: str) -> bool:
        if not job_id or not filename:
            return False
        with self._lock:
            job = self._active.get(job_id)
            if job is None:
                return False
            job["filename"] = str(filename)
            self._by_filename[str(filename)] = job_id
            self._bump()
            return True

    def find_by_cle_recording(self, cle_unique: str) -> Optional[str]:
        with self._lock:
            jid = self._by_cle_rec.get(str(cle_unique or ""))
            if jid and jid in self._active:
                return jid
            return None

    def find_by_session(self, session_id: str) -> Optional[str]:
        with self._lock:
            jid = self._by_session.get(str(session_id or ""))
            if jid and jid in self._active:
                return jid
            return None

    def find_by_filename(self, filename: str) -> Optional[str]:
        with self._lock:
            jid = self._by_filename.get(str(filename or ""))
            if jid and jid in self._active:
                return jid
            return None

    def find_by_ocr_job(self, ocr_job_id: str) -> Optional[str]:
        with self._lock:
            jid = self._by_ocr_job.get(str(ocr_job_id or ""))
            if jid and self._find_any_job(jid) is not None:
                return jid
            return None

    def find_latest_ocr_for_video(self, video_id: str) -> Optional[str]:
        with self._lock:
            jid = self._by_video_ocr.get(str(video_id or ""))
            if jid and self._find_any_job(jid) is not None:
                return jid
            return None

    def find_latest_ocr_for_path(self, source_path: str) -> Optional[str]:
        with self._lock:
            jid = self._by_path_ocr.get(str(source_path or ""))
            if jid and self._find_any_job(jid) is not None:
                return jid
            return None

    def get_job(self, job_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            j = self._find_any_job(job_id)
            return copy.deepcopy(j) if j is not None else None

    def start_step(
        self,
        job_id: str,
        step_key: str,
        detail: Optional[str] = None,
        now: Optional[float] = None,
        auto_close_previous: bool = True,
    ) -> bool:
        if not job_id:
            return False
        ts = float(now) if now is not None else time.time()
        with self._lock:
            job = self._active.get(job_id)
            if job is None:
                return False
            target = self._get_step(job, step_key)
            if target is None:
                return False

            if auto_close_previous:
                for st in job["steps"]:
                    if st["key"] != step_key and st["status"] == "active":
                        st["status"] = "done"
                        st["ended_at"] = ts
                        st["duration_sec"] = _calc_duration(st["started_at"], ts, ts)
                        st["progress"] = None

            if target["started_at"] is None:
                target["started_at"] = ts
            target["ended_at"] = None
            target["duration_sec"] = None
            target["status"] = "active"
            if detail is not None:
                target["detail"] = str(detail)
            job["status"] = "queued" if step_key == "queued" else "active"
            self._bump()
            return True

    def complete_step(
        self,
        job_id: str,
        step_key: str,
        detail: Optional[str] = None,
        now: Optional[float] = None,
    ) -> bool:
        if not job_id:
            return False
        ts = float(now) if now is not None else time.time()
        with self._lock:
            job = self._active.get(job_id)
            if job is None:
                return False
            target = self._get_step(job, step_key)
            if target is None:
                return False
            if target["started_at"] is None:
                target["started_at"] = ts
            target["ended_at"] = ts
            target["duration_sec"] = _calc_duration(target["started_at"], ts, ts)
            target["status"] = "done"
            target["progress"] = None
            if detail is not None:
                target["detail"] = str(detail)
            self._bump()
            return True

    def skip_step(
        self,
        job_id: str,
        step_key: str,
        detail: str = "",
        now: Optional[float] = None,
    ) -> bool:
        if not job_id:
            return False
        with self._lock:
            job = self._active.get(job_id)
            if job is None:
                return False
            target = self._get_step(job, step_key)
            if target is None:
                return False
            target["status"] = "skipped"
            target["ended_at"] = None
            target["duration_sec"] = None
            target["progress"] = None
            if detail:
                target["detail"] = str(detail)
            self._bump()
            return True

    def fail_step(
        self,
        job_id: str,
        step_key: str,
        detail: str = "",
        now: Optional[float] = None,
    ) -> bool:
        if not job_id:
            return False
        ts = float(now) if now is not None else time.time()
        with self._lock:
            job = self._active.get(job_id)
            if job is None:
                return False
            target = self._get_step(job, step_key)
            if target is None:
                return False
            if target["started_at"] is None:
                target["started_at"] = ts
            target["ended_at"] = ts
            target["duration_sec"] = _calc_duration(target["started_at"], ts, ts)
            target["status"] = "error"
            target["progress"] = None
            if detail:
                target["detail"] = str(detail)
            self._bump()
            return True

    def update_progress(
        self,
        job_id: str,
        step_key: str,
        percent: Optional[float] = None,
        speed: str = "",
        downloaded_bytes: Optional[int] = None,
        total_bytes: Optional[int] = None,
        eta_sec: Optional[int] = None,
        indeterminate: Optional[bool] = None,
        detail: Optional[str] = None,
    ) -> bool:
        """Purely in-memory progress update (never persists to disk)."""
        if not job_id:
            return False
        with self._lock:
            job = self._active.get(job_id)
            if job is None:
                return False
            target = self._get_step(job, step_key)
            if target is None:
                return False
            target["progress"] = _normalize_progress(
                percent=percent,
                speed=speed,
                downloaded_bytes=downloaded_bytes,
                total_bytes=total_bytes,
                eta_sec=eta_sec,
                indeterminate=indeterminate,
            )
            if detail is not None:
                target["detail"] = str(detail)
            self._bump()
            return True

    def switch_to_fallback(
        self,
        job_id: str,
        vod_check_detail: str = "VOD unavailable",
        now: Optional[float] = None,
    ) -> bool:
        """Converts an active live_clean_vod job to live_fallback (download -> ffmpeg_remux)."""
        if not job_id:
            return False
        ts = float(now) if now is not None else time.time()
        with self._lock:
            job = self._active.get(job_id)
            if job is None:
                return False
            job["kind"] = "live_fallback"
            vc = self._get_step(job, "vod_check")
            if vc is not None:
                if vc["started_at"] is None:
                    vc["started_at"] = ts
                vc["ended_at"] = ts
                vc["duration_sec"] = _calc_duration(vc["started_at"], ts, ts)
                vc["status"] = "done"
                vc["progress"] = None
                if vod_check_detail:
                    vc["detail"] = str(vod_check_detail)

            replaced = False
            for idx, st in enumerate(job["steps"]):
                if st["key"] == "download":
                    job["steps"][idx] = _make_step("ffmpeg_remux")
                    replaced = True
                    break
                if st["key"] == "ffmpeg_remux":
                    replaced = True
                    break
            if not replaced:
                # Insert right after vod_check
                insert_idx = next((i + 1 for i, s in enumerate(job["steps"]) if s["key"] == "vod_check"), 0)
                job["steps"].insert(insert_idx, _make_step("ffmpeg_remux"))
            self._bump()
            return True

    def finish_job(
        self,
        job_id: str,
        status: str = "done",
        outcome: str = "done",
        detail: str = "",
        now: Optional[float] = None,
        skip_remaining: bool = False,
        skip_detail: str = "",
    ) -> Optional[Dict[str, Any]]:
        if not job_id:
            return None
        ts = float(now) if now is not None else time.time()
        if status not in VALID_JOB_STATUSES:
            status = "done"

        with self._lock:
            job = self._active.pop(job_id, None)
            if job is None:
                return None

            for st in job["steps"]:
                if st["key"] == "done":
                    continue
                if st["status"] == "active":
                    st["status"] = "error" if status == "error" else "done"
                    st["ended_at"] = ts
                    st["duration_sec"] = _calc_duration(st["started_at"], ts, ts)
                    st["progress"] = None
                elif skip_remaining and st["status"] == "pending":
                    st["status"] = "skipped"
                    st["progress"] = None
                    if skip_detail and not st["detail"]:
                        st["detail"] = str(skip_detail)

            done_step = self._get_step(job, "done")
            if done_step is not None:
                done_step["started_at"] = ts
                done_step["ended_at"] = ts
                done_step["duration_sec"] = 0.0
                done_step["progress"] = None
                done_step["status"] = "error" if status == "error" else "done"
                if detail:
                    done_step["detail"] = str(detail)

            job["status"] = status
            job["outcome"] = str(outcome or status)
            job["ended_at"] = ts
            job["duration_sec"] = _calc_duration(job["started_at"], ts, ts) or 0.0

            # Clean live/session/filename indexes
            if job.get("session_id") and self._by_session.get(job["session_id"]) == job_id:
                self._by_session.pop(job["session_id"], None)
            if job.get("filename") and self._by_filename.get(job["filename"]) == job_id:
                self._by_filename.pop(job["filename"], None)
            if job.get("cle_unique") and self._by_cle_rec.get(job["cle_unique"]) == job_id:
                self._by_cle_rec.pop(job["cle_unique"], None)

            # Insert at head (most recent first) and enforce bounded history
            self._completed = [j for j in self._completed if j["id"] != job_id]
            self._completed.insert(0, job)
            if len(self._completed) > self.max_history:
                evicted = self._completed[self.max_history:]
                del self._completed[self.max_history:]
                evicted_ids = {j["id"] for j in evicted}
                for mapping in (self._by_ocr_job, self._by_video_ocr, self._by_path_ocr):
                    for k in [key for key, val in mapping.items() if val in evicted_ids]:
                        mapping.pop(k, None)

            self._bump()
            return copy.deepcopy(job)

    def update_completed_step(
        self,
        job_id: str,
        step_key: str,
        status: str = "done",
        detail: str = "",
        outcome: Optional[str] = None,
        done_detail: Optional[str] = None,
        video_id: Optional[str] = None,
        url_youtube: Optional[str] = None,
        now: Optional[float] = None,
    ) -> bool:
        """Updates a step on an already-archived job (e.g. manual_ocr after Apply/Save)."""
        if not job_id or status not in VALID_STEP_STATUSES:
            return False
        ts = float(now) if now is not None else time.time()
        with self._lock:
            job = self._find_any_job(job_id)
            if job is None:
                return False
            st = self._get_step(job, step_key)
            if st is None:
                return False
            if st["started_at"] is None:
                st["started_at"] = ts
            st["ended_at"] = ts if status in ("done", "error") else None
            st["duration_sec"] = _calc_duration(st["started_at"], st["ended_at"], ts) if st["ended_at"] else None
            st["status"] = status
            st["progress"] = None
            if detail:
                st["detail"] = str(detail)

            if video_id:
                job["video_id"] = str(video_id)
            if url_youtube:
                job["url_youtube"] = str(url_youtube)
            if outcome is not None:
                job["outcome"] = str(outcome)
            if done_detail is not None:
                ds = self._get_step(job, "done")
                if ds is not None:
                    ds["detail"] = str(done_detail)
            if job.get("ended_at") is not None:
                job["ended_at"] = max(float(job["ended_at"]), ts)
                job["duration_sec"] = _calc_duration(job["started_at"], job["ended_at"], ts) or job["duration_sec"]
            self._bump()
            return True

    def clear(self) -> None:
        with self._lock:
            self._active.clear()
            self._completed.clear()
            self._by_session.clear()
            self._by_filename.clear()
            self._by_cle_rec.clear()
            self._by_ocr_job.clear()
            self._by_video_ocr.clear()
            self._by_path_ocr.clear()
            self._bump()

    def export_history_for_state(self) -> List[Dict[str, Any]]:
        """Returns a JSON-serializable list of the most recent completed jobs for state.json."""
        with self._lock:
            out = []
            for j in self._completed[:self.max_history]:
                item = copy.deepcopy(j)
                for st in item["steps"]:
                    st["progress"] = None
                out.append(item)
            return out

    def load_history_from_state(self, raw_history: Any) -> int:
        """Restores completed jobs from state.json, keeping at most max_history valid entries."""
        if not isinstance(raw_history, list):
            return 0
        cleaned: List[Dict[str, Any]] = []
        seen_ids = set()
        for entry in raw_history:
            item = _sanitize_persisted_job(entry)
            if item is None or item["id"] in seen_ids:
                continue
            seen_ids.add(item["id"])
            cleaned.append(item)
            if len(cleaned) >= self.max_history:
                break
        with self._lock:
            self._completed = cleaned
            self._by_ocr_job = {
                j["ocr_job_id"]: j["id"]
                for j in cleaned
                if j.get("ocr_job_id")
            }
            self._by_video_ocr = {}
            self._by_path_ocr = {}
            for j in reversed(cleaned):  # oldest first so newest wins
                if j["kind"] == "manual_ocr":
                    if j.get("video_id"):
                        self._by_video_ocr[j["video_id"]] = j["id"]
                    if j.get("source_path"):
                        self._by_path_ocr[j["source_path"]] = j["id"]
            self._bump()
            return len(cleaned)

    def reconcile_waiting_sessions(self, sessions: List[Dict[str, Any]], now: Optional[float] = None) -> int:
        """Ensures restored post-live waiting sessions have an active timeline job at waiting_vod."""
        if not isinstance(sessions, list):
            return 0
        ts = float(now) if now is not None else time.time()
        created = 0
        with self._lock:
            for s in sessions:
                if not isinstance(s, dict):
                    continue
                sid = str(s.get("session_id") or "").strip()
                if not sid or sid in self._by_session:
                    continue
                debut = float(s.get("start_ts") or s.get("debut_timestamp") or ts)
                fin_rec = float(s.get("end_ts") or s.get("heure_fin") or ts)
                jid = self.create_job(
                    kind="live_clean_vod",
                    streamer=str(s.get("nom") or ""),
                    cle_unique=str(s.get("cle_unique") or ""),
                    plateforme=str(s.get("plateforme") or ""),
                    title=str(s.get("prefixe_date") or ""),
                    session_id=sid,
                    started_at=debut,
                )
                job = self._active[jid]
                rec_step = self._get_step(job, "recording")
                if rec_step is not None:
                    rec_step["status"] = "done"
                    rec_step["started_at"] = debut
                    rec_step["ended_at"] = fin_rec
                    rec_step["duration_sec"] = _calc_duration(debut, fin_rec, fin_rec)
                    rec_step["detail"] = "Restored session"
                wait_step = self._get_step(job, "waiting_vod")
                if wait_step is not None:
                    wait_step["status"] = "active"
                    wait_step["started_at"] = fin_rec
                    wait_step["detail"] = str(s.get("prefixe_date") or "")
                created += 1
            if created:
                self._bump()
        return created

    def export_snapshot(self, now: Optional[float] = None) -> Dict[str, Any]:
        """Returns a JSON-serializable snapshot of active and recent completed jobs."""
        ts = float(now) if now is not None else time.time()
        with self._lock:
            active_list = []
            for j in self._active.values():
                item = copy.deepcopy(j)
                item["duration_sec"] = _calc_duration(item.get("started_at"), item.get("ended_at"), ts) or 0.0
                for st in item["steps"]:
                    if st["status"] == "active":
                        st["duration_sec"] = _calc_duration(st.get("started_at"), None, ts)
                active_list.append(item)

            recent_list = copy.deepcopy(self._completed[:self.max_history])
            return {
                "active": active_list,
                "recent": recent_list,
                "revision": self._revision,
            }
