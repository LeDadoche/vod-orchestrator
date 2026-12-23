"""Tests for lightweight i18n (EN default, FR secondary), locale parity, tone neutrality, and backend English responses."""

import base64
import json
import os
import re
import sys
import urllib.error
import urllib.request

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import discord_notifier
import system_health
import tool_updater
import twitch_recovery
import web_ui

LOCALES_DIR = os.path.join(ROOT_DIR, "locales")
WEB_ASSETS_DIR = os.path.join(ROOT_DIR, "web_assets")


def _flatten_dict(obj, prefix=""):
    flat = {}
    for k, v in obj.items():
        full = f"{prefix}.{k}" if prefix else k
        if isinstance(v, dict):
            flat.update(_flatten_dict(v, full))
        else:
            flat[full] = v
    return flat


def _load_locale(lang):
    path = os.path.join(LOCALES_DIR, f"{lang}.json")
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _start_test_server(tmp_path, auth_token=""):
    cfg_dir = tmp_path / "cfg"
    data_dir = tmp_path / "data"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    data_dir.mkdir(parents=True, exist_ok=True)

    (cfg_dir / "config.json").write_text(json.dumps({"base_dir": str(data_dir)}), encoding="utf-8")
    (cfg_dir / "streamers.json").write_text(json.dumps({"streamers": []}), encoding="utf-8")
    (cfg_dir / "secrets.json").write_text(json.dumps({}), encoding="utf-8")

    env_keys = (
        "ORCH_CONFIG_DIR",
        "ORCH_STATE_DIR",
        "ORCH_SECRETS_DIR",
        "ORCH_LOG_DIR",
        "ORCH_DATA_DIR",
        "ORCH_WEB_TOKEN",
    )
    old_env = {k: os.environ.get(k) for k in env_keys}
    os.environ["ORCH_CONFIG_DIR"] = str(cfg_dir)
    os.environ["ORCH_STATE_DIR"] = str(cfg_dir)
    os.environ["ORCH_SECRETS_DIR"] = str(cfg_dir)
    os.environ["ORCH_LOG_DIR"] = str(tmp_path / "logs")
    os.environ["ORCH_DATA_DIR"] = str(data_dir)
    os.environ.pop("ORCH_WEB_TOKEN", None)

    srv = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=None, auth_token=auth_token)
    srv.demarrer()
    port = srv.httpd.server_address[1]
    return srv, port, old_env


def _stop_test_server(srv, old_env):
    srv.arreter()
    for k, v in old_env.items():
        if v is None:
            os.environ.pop(k, None)
        else:
            os.environ[k] = v


def test_locales_en_fr_key_and_placeholder_parity():
    en = _flatten_dict(_load_locale("en"))
    fr = _flatten_dict(_load_locale("fr"))

    assert len(en) >= 600
    assert set(en.keys()) == set(fr.keys()), (
        f"Missing in FR: {sorted(set(en) - set(fr))}; Extra in FR: {sorted(set(fr) - set(en))}"
    )

    placeholder_re = re.compile(r"\{[a-zA-Z0-9_]+\}")
    for key in sorted(en.keys()):
        assert isinstance(en[key], str) and en[key].strip(), f"Empty EN value for {key}"
        assert isinstance(fr[key], str) and fr[key].strip(), f"Empty FR value for {key}"
        en_ph = set(placeholder_re.findall(en[key]))
        fr_ph = set(placeholder_re.findall(fr[key]))
        assert en_ph == fr_ph, f"Placeholder mismatch on {key}: EN={en_ph} vs FR={fr_ph}"


def test_tone_neutrality_en_and_fr():
    en = _flatten_dict(_load_locale("en"))
    fr = _flatten_dict(_load_locale("fr"))

    personal_en_re = re.compile(r"\b(you|your|yours|yourself|yourselves)\b", re.IGNORECASE)
    en_hits = [(k, v) for k, v in en.items() if personal_en_re.search(v)]
    assert en_hits == [], f"Personal phrasing found in en.json: {en_hits}"

    tutoiement_fr_re = re.compile(
        r"\b(tu|ton|ta|tes|toi|t'as|t'es|t'en|"
        r"choisis|saisis|clique|pense|mets|coche|retire|glisse|colle|"
        r"réessaie|exporte|ajoute|exécute|installe|place|définis)\b",
        re.IGNORECASE,
    )
    fr_hits = [(k, v) for k, v in fr.items() if tutoiement_fr_re.search(v)]
    assert fr_hits == [], f"Informal/personal phrasing found in fr.json: {fr_hits}"


def test_index_html_i18n_keys_and_no_hardcoded_french():
    en = _flatten_dict(_load_locale("en"))
    fr = _flatten_dict(_load_locale("fr"))

    html_path = os.path.join(WEB_ASSETS_DIR, "index.html")
    with open(html_path, "r", encoding="utf-8") as f:
        html = f.read()

    assert '<html lang="en">' in html
    assert "<title>VOD Orchestrator</title>" in html
    assert '<script src="/i18n.js"></script>' in html
    assert 'class="lang-switch"' in html
    assert 'data-lang-btn="en"' in html
    assert 'data-lang-btn="fr"' in html

    attr_keys = set(
        re.findall(
            r'data-i18n(?:-(?:placeholder|title|aria-label|tip|label))?="([a-zA-Z0-9_.-]+)"',
            html,
        )
    )
    js_keys = set(re.findall(r"(?<![A-Za-z0-9_.])t\(\s*['\"]([a-zA-Z0-9_.-]+)['\"]", html))
    all_used_keys = attr_keys | js_keys
    assert len(all_used_keys) >= 300

    missing_en = sorted(k for k in all_used_keys if k not in en)
    missing_fr = sorted(k for k in all_used_keys if k not in fr)
    assert missing_en == [], f"Keys used in index.html missing in en.json: {missing_en}"
    assert missing_fr == [], f"Keys used in index.html missing in fr.json: {missing_fr}"

    # Verify no hardcoded French accented UI lines remain (excluding OW2 map format examples)
    allowed_examples = ("Népal (Nepal)", "Observatoire : Gibraltar")
    french_accents = re.compile(r"[àâäéèêëîïôöùûüçÀÂÄÉÈÊËÎÏÔÖÙÛÜÇ]")
    stray_lines = []
    for idx, line in enumerate(html.splitlines(), start=1):
        if any(ex in line for ex in allowed_examples):
            continue
        if french_accents.search(line):
            stray_lines.append((idx, line.strip()[:120]))
    assert stray_lines == [], f"Hardcoded French accented text found in index.html: {stray_lines}"

    # Verify manifest is in English
    with open(os.path.join(WEB_ASSETS_DIR, "manifest.webmanifest"), "r", encoding="utf-8") as f:
        manifest = json.load(f)
    assert manifest["name"] == "VOD Orchestrator"
    assert not french_accents.search(manifest.get("description", ""))


def test_webui_serves_i18n_assets_and_enforces_locale_whitelist(tmp_path):
    srv, port, old_env = _start_test_server(tmp_path, auth_token="")
    try:
        base = f"http://127.0.0.1:{port}"

        with urllib.request.urlopen(f"{base}/i18n.js", timeout=5) as r:
            assert r.status == 200
            assert "javascript" in (r.headers.get("Content-Type") or "")
            js = r.read().decode("utf-8")
            assert "global.I18N = I18N" in js
            assert "global.t = t" in js

        for lang in ("en", "fr"):
            with urllib.request.urlopen(f"{base}/locales/{lang}.json", timeout=5) as r:
                assert r.status == 200
                assert "application/json" in (r.headers.get("Content-Type") or "")
                served = json.loads(r.read().decode("utf-8"))
                assert served == _load_locale(lang)

        # Strict whitelist blocks unknown locales and traversal attempts
        for bad_path in ("/locales/de.json", "/locales/..%2Fsecrets.json", "/locales/en.json.bak"):
            with pytest.raises(urllib.error.HTTPError) as exc:
                urllib.request.urlopen(f"{base}{bad_path}", timeout=5)
            assert exc.value.code == 404
    finally:
        _stop_test_server(srv, old_env)


def test_webui_auth_error_english_and_locale_protected(tmp_path):
    token = "NeutralToken#2026"
    srv, port, old_env = _start_test_server(tmp_path, auth_token=token)
    try:
        base = f"http://127.0.0.1:{port}"

        with pytest.raises(urllib.error.HTTPError) as exc:
            urllib.request.urlopen(f"{base}/api/status", timeout=5)
        assert exc.value.code == 401
        err_body = json.loads(exc.value.read().decode("utf-8"))
        assert err_body["error"] == "Authentication required"

        with pytest.raises(urllib.error.HTTPError) as exc_loc:
            urllib.request.urlopen(f"{base}/locales/en.json", timeout=5)
        assert exc_loc.value.code == 401

        b64 = base64.b64encode(f"user:{token}".encode("utf-8")).decode("ascii")
        req = urllib.request.Request(f"{base}/locales/en.json", headers={"Authorization": f"Basic {b64}"})
        with urllib.request.urlopen(req, timeout=5) as r:
            assert r.status == 200
            assert "nav" in json.loads(r.read().decode("utf-8"))
    finally:
        _stop_test_server(srv, old_env)


def test_backend_messages_neutral_english():
    personal_en_re = re.compile(r"\b(you|your|yours|yourself)\b", re.IGNORECASE)
    french_accents = re.compile(r"[àâäéèêëîïôöùûüçÀÂÄÉÈÊËÎÏÔÖÙÛÜÇ]")

    assert len(discord_notifier.EVENEMENTS_DISCORD_DEFAUT) == 15
    for eid, ev in discord_notifier.EVENEMENTS_DISCORD_DEFAUT.items():
        for field in ("label", "groupe", "titre", "corps"):
            txt = ev[field]
            assert not personal_en_re.search(txt), f"Personal English in Discord event {eid}.{field}: {txt}"
            assert not french_accents.search(txt), f"French accents in Discord event {eid}.{field}: {txt}"

    # Busy refusal in tool_updater must be neutral technical English
    with pytest.raises(RuntimeError) as exc_busy:
        tool_updater.mettre_a_jour_outil(
            "streamlink",
            est_occupe_cb=lambda: (True, "active live recording (MN3_chzzk)"),
        )
    msg_busy = str(exc_busy.value)
    assert "update refused" in msg_busy.lower()
    assert not personal_en_re.search(msg_busy)

    # System health roles normalized in English
    assert system_health._deviner_role_processus("python.exe", "orchestrateur.py", est_racine=True) == "orchestrator"
    assert system_health._deviner_role_processus("streamlink.exe", "streamlink ...") == "recording"
    assert system_health._deviner_role_processus("youtubeuploader.exe", "youtubeuploader ...") == "upload"
    assert system_health._deviner_role_processus("ffmpeg.exe", "ffmpeg -skip_frame nokey") == "ocr"
    assert system_health._deviner_role_processus("yt-dlp.exe", "yt-dlp ...") == "download"

    # Built-in Twitch recovery source note in English
    assert all(not french_accents.search(s.get("note", "")) for s in twitch_recovery.SOURCES_TWITCH_DEFAUT)
