"""Unit tests for yt-dlp proxy validation, cookie probe proxy support, retro_chapitres pacing/fail-fast, and Web UI config validation."""

import json
import logging
import os
import random
import sys
import time
import urllib.error
import urllib.request
from unittest.mock import MagicMock, patch

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import cookie_health
import retro_chapitres
import vod_common
import web_ui
from process_runner import ResultatCommande


# ==============================================================================
# 1. Proxy URL validation & credential masking (vod_common)
# ==============================================================================

@pytest.mark.parametrize(
    "raw,expected",
    [
        ("", ""),
        (None, ""),
        ("http://127.0.0.1:1080", "http://127.0.0.1:1080"),
        ("https://proxy.example.com:8443", "https://proxy.example.com:8443"),
        ("socks5://127.0.0.1:1080", "socks5://127.0.0.1:1080"),
        ("socks5h://user:secret@127.0.0.1:1080", "socks5h://user:secret@127.0.0.1:1080"),
        ("socks5://[::1]:1080", "socks5://[::1]:1080"),
    ],
)
def test_valider_url_proxy_valides(raw, expected):
    assert vod_common.valider_url_proxy(raw) == expected


@pytest.mark.parametrize(
    "bad",
    [
        "file:///etc/passwd",
        "ftp://127.0.0.1:21",
        "http://",
        "http://:1080",
        "-x",
        "--exec=whoami",
        "http://127.0.0.1:1080 --cookies foo.txt",
        " http://127.0.0.1:1080",
        "http://127.0.0.1:1080\nfoo",
        "http://127.0.0.1:1080\rfoo",
        "http://127.0.0.1:1080\x00",
        "http://127.0.0.1:99999",
        "http://127.0.0.1:0",
        12345,
    ],
)
def test_valider_url_proxy_rejets(bad):
    with pytest.raises(ValueError):
        vod_common.valider_url_proxy(bad)


def test_masquer_credentials_url():
    assert vod_common.masquer_credentials_url("") == ""
    assert vod_common.masquer_credentials_url(None) == ""
    assert vod_common.masquer_credentials_url("http://127.0.0.1:1080") == "http://127.0.0.1:1080"

    masked = vod_common.masquer_credentials_url("http://alice:S3cr3tPass@127.0.0.1:1080")
    assert masked == "http://***@127.0.0.1:1080"
    assert "alice" not in masked
    assert "S3cr3tPass" not in masked

    masked_socks = vod_common.masquer_credentials_url("socks5h://token123@proxy.local:1080")
    assert masked_socks == "socks5h://***@proxy.local:1080"
    assert "token123" not in masked_socks

    masked_v6 = vod_common.masquer_credentials_url("socks5://u:p@[::1]:1080")
    assert masked_v6 == "socks5://***@[::1]:1080"


# ==============================================================================
# 2. Cookie health probe proxy support (cookie_health & web_ui)
# ==============================================================================

def _write_sample_cookies(path):
    exp = int(time.time() + 60 * 86400)
    path.write_text(
        f"# Netscape HTTP Cookie File\n.youtube.com\tTRUE\t/\tTRUE\t{exp}\tSAPISID\tdummy\n",
        encoding="utf-8",
    )


def test_cookie_health_tester_sonde_passes_proxy(tmp_path):
    p = tmp_path / "yt_cookies.txt"
    _write_sample_cookies(p)
    seen = {}

    def fake_runner(cmd):
        seen["cmd"] = list(cmd)
        return 0, ""

    res = cookie_health.tester_sonde(
        str(p),
        force=True,
        runner=fake_runner,
        proxy="http://127.0.0.1:1080",
    )
    assert res["resultat"] == "ok"
    assert "--proxy" in seen["cmd"]
    assert seen["cmd"][seen["cmd"].index("--proxy") + 1] == "http://127.0.0.1:1080"


@pytest.mark.parametrize("bad", ["file:///etc/passwd", "htp://127.0.0.1:1080", "http://alice:topsecret@127.0.0.1:abc"])
def test_cookie_health_tester_sonde_blocks_invalid_proxy(tmp_path, bad):
    p = tmp_path / "yt_cookies.txt"
    _write_sample_cookies(p)
    calls = []

    res = cookie_health.tester_sonde(
        str(p), force=True, runner=lambda cmd: calls.append(cmd) or (0, ""), proxy=bad,
    )
    assert calls == []  # yt-dlp never launched: no direct connection
    assert res["resultat"] == "unknown"
    assert "blocked" in res["detail"]
    assert "topsecret" not in res["detail"]
    assert cookie_health.lire_etat(str(p))["invalide"] is False


def test_cookie_health_tester_sonde_redacts_creds(tmp_path):
    p = tmp_path / "yt_cookies.txt"
    _write_sample_cookies(p)
    seen = {}

    def fake_runner(cmd):
        seen["cmd"] = list(cmd)
        return 1, "ERROR: unable to connect via http://alice:topsecret@127.0.0.1:1080"

    res = cookie_health.tester_sonde(
        str(p),
        force=True,
        runner=fake_runner,
        proxy="http://alice:topsecret@127.0.0.1:1080",
    )
    assert "--proxy" in seen["cmd"]
    assert res["resultat"] == "unknown"
    assert "topsecret" not in res["detail"]
    assert "alice" not in res["detail"]
    assert "***@127.0.0.1:1080" in res["detail"]


def test_webui_cookie_probe_uses_config_proxy_and_env_fallback(tmp_path, monkeypatch):
    cfg_dir = tmp_path / "cfg"
    data_dir = tmp_path / "data"
    cfg_dir.mkdir()
    data_dir.mkdir()
    cookies_file = cfg_dir / "yt_cookies.txt"
    _write_sample_cookies(cookies_file)
    (cfg_dir / "config.json").write_text(
        json.dumps({"base_dir": str(data_dir), "yt_dlp_proxy": "http://127.0.0.1:1080"}),
        encoding="utf-8",
    )
    (cfg_dir / "streamers.json").write_text(json.dumps({"streamers": []}), encoding="utf-8")
    (cfg_dir / "secrets.json").write_text(json.dumps({}), encoding="utf-8")

    monkeypatch.setenv("ORCH_CONFIG_DIR", str(cfg_dir))
    monkeypatch.setenv("ORCH_STATE_DIR", str(cfg_dir))
    monkeypatch.setenv("ORCH_SECRETS_DIR", str(cfg_dir))
    monkeypatch.setenv("ORCH_LOGS_DIR", str(tmp_path / "logs"))
    monkeypatch.delenv("ORCH_YTDLP_PROXY", raising=False)

    ctx = web_ui.WebUIContext(orchestrateur_mod=None)
    calls = []

    def fake_sonde(path, **kwargs):
        calls.append((path, kwargs))
        return {"ts": time.time(), "resultat": "ok", "detail": ""}

    monkeypatch.setattr(cookie_health, "tester_sonde", fake_sonde)
    res = ctx.tester_cookies_ytdlp()
    assert res["ok"] is True
    assert calls[-1][1]["proxy"] == "http://127.0.0.1:1080"

    # Empty config proxy falls back to ORCH_YTDLP_PROXY
    (cfg_dir / "config.json").write_text(
        json.dumps({"base_dir": str(data_dir), "yt_dlp_proxy": ""}),
        encoding="utf-8",
    )
    monkeypatch.setenv("ORCH_YTDLP_PROXY", "socks5h://127.0.0.1:1080")
    ctx.tester_cookies_ytdlp()
    assert calls[-1][1]["proxy"] == "socks5h://127.0.0.1:1080"

    # Invalid config proxy is forwarded as is (the probe blocks it), never replaced by a direct connection
    (cfg_dir / "config.json").write_text(
        json.dumps({"base_dir": str(data_dir), "yt_dlp_proxy": "htp://127.0.0.1:1080"}),
        encoding="utf-8",
    )
    ctx.tester_cookies_ytdlp()
    assert calls[-1][1]["proxy"] == "htp://127.0.0.1:1080"
    (cfg_dir / "config.json").write_text(
        json.dumps({"base_dir": str(data_dir), "yt_dlp_proxy": ""}),
        encoding="utf-8",
    )

    # Background probe _planifier_sonde_cookies also forwards resolved proxy
    monkeypatch.setattr(cookie_health, "SONDE_AUTO", True)
    started = []

    class _SyncThread:
        def __init__(self, target, **kwargs):
            self._target = target
        def start(self):
            started.append(True)
            self._target()

    with patch("web_ui.threading.Thread", _SyncThread):
        ctx._planifier_sonde_cookies(str(cookies_file))
    assert started == [True]
    assert calls[-1][1]["proxy"] == "socks5h://127.0.0.1:1080"


# ==============================================================================
# 3. retro_chapitres: proxy resolution, --proxy arg, fail-fast, pacing
# ==============================================================================

def test_resoudre_proxy_ytdlp_priority(tmp_path, monkeypatch):
    cfg = tmp_path / "config.json"
    cfg.write_text(json.dumps({"yt_dlp_proxy": "http://127.0.0.1:3128"}), encoding="utf-8")

    monkeypatch.delenv("ORCH_YTDLP_PROXY", raising=False)
    assert retro_chapitres.resoudre_proxy_ytdlp(chemin_config=str(cfg)) == "http://127.0.0.1:3128"

    monkeypatch.setenv("ORCH_YTDLP_PROXY", "socks5://127.0.0.1:1080")
    assert retro_chapitres.resoudre_proxy_ytdlp(chemin_config=str(cfg)) == "socks5://127.0.0.1:1080"

    assert (
        retro_chapitres.resoudre_proxy_ytdlp(proxy="http://127.0.0.1:8088", chemin_config=str(cfg))
        == "http://127.0.0.1:8088"
    )

    monkeypatch.delenv("ORCH_YTDLP_PROXY", raising=False)
    assert retro_chapitres.resoudre_proxy_ytdlp(chemin_config=str(tmp_path / "missing.json")) == ""

    with pytest.raises(ValueError):
        retro_chapitres.resoudre_proxy_ytdlp(proxy="file:///etc/passwd", chemin_config=str(cfg))


def test_telecharger_video_legere_yt_passes_proxy_and_masks_logs(tmp_path, caplog, monkeypatch):
    monkeypatch.delenv("ORCH_YTDLP_PROXY", raising=False)
    dl_dir = tmp_path / "dl"
    dl_dir.mkdir()
    seen_cmd = []

    def fake_exec(cmd, **kwargs):
        seen_cmd.append(list(cmd))
        (dl_dir / "abc12345678.mp4").write_bytes(b"video-bytes")
        return ResultatCommande(returncode=0, lignes=["136|mp4|avc1|1280x720|30"], sortie_extrait="", duree_sec=0.2)

    with caplog.at_level(logging.INFO, logger="OrchestrateurVOD.RetroChapitres"), \
         patch("retro_chapitres.executer_commande_streamee", side_effect=fake_exec):
        out = retro_chapitres.telecharger_video_legere_yt(
            "abc12345678",
            str(dl_dir),
            chemin_config=str(tmp_path / "missing.json"),
            proxy="http://bob:hunter2@127.0.0.1:1080",
        )

    assert out.endswith("abc12345678.mp4")
    assert len(seen_cmd) == 1
    assert "--proxy" in seen_cmd[0]
    assert seen_cmd[0][seen_cmd[0].index("--proxy") + 1] == "http://bob:hunter2@127.0.0.1:1080"
    assert "proxy=http://***@127.0.0.1:1080" in caplog.text
    assert "hunter2" not in caplog.text
    assert "bob" not in caplog.text


def test_telecharger_video_legere_yt_raises_dedicated_subclasses(tmp_path, monkeypatch):
    monkeypatch.delenv("ORCH_YTDLP_PROXY", raising=False)
    dl_dir = tmp_path / "dl_err"
    dl_dir.mkdir()

    def fake_auth_err(cmd, **kwargs):
        msg = "ERROR: [youtube] abc12345678: Sign in to confirm you're not a bot"
        return ResultatCommande(returncode=1, lignes=[msg], sortie_extrait=msg, duree_sec=0.1)

    with patch("retro_chapitres.executer_commande_streamee", side_effect=fake_auth_err):
        with pytest.raises(retro_chapitres.YtDlpAuthError) as exc_info:
            retro_chapitres.telecharger_video_legere_yt(
                "abc12345678",
                str(dl_dir),
                chemin_config=str(tmp_path / "missing.json"),
            )
        assert isinstance(exc_info.value, RuntimeError)

    def fake_403_err(cmd, **kwargs):
        msg = "ERROR: unable to download video data: HTTP Error 403: Forbidden"
        return ResultatCommande(returncode=1, lignes=[msg], sortie_extrait=msg, duree_sec=0.1)

    with patch("retro_chapitres.executer_commande_streamee", side_effect=fake_403_err):
        with pytest.raises(retro_chapitres.YtDlpBlockedError) as exc_info:
            retro_chapitres.telecharger_video_legere_yt(
                "abc12345678",
                str(dl_dir),
                chemin_config=str(tmp_path / "missing.json"),
            )
        assert isinstance(exc_info.value, RuntimeError)


def test_calculer_attente_lot_rules():
    rng = random.Random(42)

    # No download -> never sleep
    assert retro_chapitres.calculer_attente_lot(1, False, rng=rng) == (0.0, False)
    assert retro_chapitres.calculer_attente_lot(12, False, delay_fixe=10.0, rng=rng) == (0.0, False)

    # --delay 0 disables all waiting, including periodic long pause
    assert retro_chapitres.calculer_attente_lot(1, True, delay_fixe=0, rng=rng) == (0.0, False)
    assert retro_chapitres.calculer_attente_lot(12, True, delay_fixe=0.0, rng=rng) == (0.0, False)

    # Explicit fixed --delay > 0
    assert retro_chapitres.calculer_attente_lot(12, True, delay_fixe=7.5, rng=rng) == (7.5, False)

    # Bounded random delay on normal download
    for n in (1, 2, 11):
        sec, is_long = retro_chapitres.calculer_attente_lot(
            n, True, delay_min=15.0, delay_max=45.0, pause_every=12, pause_min=120.0, pause_max=240.0, rng=rng
        )
        assert is_long is False
        assert 15.0 <= sec <= 45.0

    # Periodic long pause every N downloads
    for n in (12, 24):
        sec, is_long = retro_chapitres.calculer_attente_lot(
            n, True, delay_min=15.0, delay_max=45.0, pause_every=12, pause_min=120.0, pause_max=240.0, rng=rng
        )
        assert is_long is True
        assert 120.0 <= sec <= 240.0

    # pause_every=0 disables periodic long pause
    sec, is_long = retro_chapitres.calculer_attente_lot(
        12, True, delay_min=15.0, delay_max=45.0, pause_every=0, pause_min=120.0, pause_max=240.0, rng=rng
    )
    assert is_long is False
    assert 15.0 <= sec <= 45.0


@pytest.mark.parametrize(
    "exc_cls",
    [retro_chapitres.YtDlpAuthError, retro_chapitres.YtDlpBlockedError],
)
def test_main_video_batch_fail_fast_on_auth_or_403(exc_cls, monkeypatch, caplog):
    processed = []

    def fake_traiter(**kwargs):
        processed.append(kwargs["video_id"])
        raise exc_cls("fatal yt-dlp error")

    monkeypatch.setattr(sys, "argv", ["retro_chapitres.py", "--video", "aaaaaaaaaaa", "bbbbbbbbbbb", "ccccccccccc", "--apply"])
    monkeypatch.delenv("ORCH_YTDLP_PROXY", raising=False)
    monkeypatch.setattr(retro_chapitres, "FICHIER_CONFIG", "/nonexistent/config.json")
    monkeypatch.setattr(retro_chapitres, "creer_client_youtube", lambda **kw: MagicMock())
    monkeypatch.setattr(retro_chapitres, "traiter_video_youtube", fake_traiter)

    with caplog.at_level(logging.ERROR, logger="OrchestrateurVOD.RetroChapitres"), \
         patch("retro_chapitres.time.sleep") as m_sleep:
        retro_chapitres.main()

    assert processed == ["aaaaaaaaaaa"]
    m_sleep.assert_not_called()
    assert "--video aaaaaaaaaaa bbbbbbbbbbb ccccccccccc --apply" in caplog.text


def test_main_playlist_forwards_cookies_proxy_and_fail_fast(monkeypatch, caplog):
    seen_calls = []

    def fake_traiter(**kwargs):
        seen_calls.append(kwargs)
        if kwargs["video_id"] == "aaaaaaaaaaa":
            kwargs["meta_out"]["downloaded"] = False  # translated without download -> no sleep!
            return True
        raise retro_chapitres.YtDlpBlockedError("HTTP 403 Forbidden")

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "retro_chapitres.py",
            "--playlist",
            "PLTEST12345678",
            "--cookies",
            "yt_cookies.txt",
            "--cookies-from-browser",
            "firefox",
            "--proxy",
            "http://127.0.0.1:1080",
            "--apply",
        ],
    )
    monkeypatch.delenv("ORCH_YTDLP_PROXY", raising=False)
    monkeypatch.setattr(retro_chapitres, "FICHIER_CONFIG", "/nonexistent/config.json")
    monkeypatch.setattr(retro_chapitres, "creer_client_youtube", lambda **kw: MagicMock())
    monkeypatch.setattr(
        retro_chapitres,
        "lister_videos_playlist_yt",
        lambda yt, pl: [("aaaaaaaaaaa", "Vid 1"), ("bbbbbbbbbbb", "Vid 2"), ("ccccccccccc", "Vid 3")],
    )
    monkeypatch.setattr(retro_chapitres, "traiter_video_youtube", fake_traiter)

    with caplog.at_level(logging.ERROR, logger="OrchestrateurVOD.RetroChapitres"), \
         patch("retro_chapitres.time.sleep") as m_sleep:
        retro_chapitres.main()

    assert [c["video_id"] for c in seen_calls] == ["aaaaaaaaaaa", "bbbbbbbbbbb"]
    assert seen_calls[0]["cookies_file"] == "yt_cookies.txt"
    assert seen_calls[0]["cookies_browser"] == "firefox"
    assert seen_calls[0]["proxy"] == "http://127.0.0.1:1080"
    m_sleep.assert_not_called()
    assert '--playlist "PLTEST12345678" --start-index 2 --apply' in caplog.text


def test_traiter_video_youtube_sets_downloaded_meta_only_on_ytdlp(tmp_path, monkeypatch):
    fake_item = {
        "snippet": {
            "title": "MN3 VOD 20 12 2026",
            "description": "Intro\n\n0:00 Queue\n10:00 네팔\n20:00 리장 타워",
            "categoryId": "20",
            "publishedAt": "2026-12-20T12:00:00Z",
        }
    }
    monkeypatch.setattr(retro_chapitres, "recuperer_infos_video_yt", lambda yt, vid: fake_item)

    # Case 1: existing chapters translated (no download)
    meta_tr = {}
    with patch("retro_chapitres.telecharger_video_legere_yt") as m_dl:
        res = retro_chapitres.traiter_video_youtube(
            MagicMock(),
            "abc12345678",
            lang_arg="ko",
            format_arg="ko_en",
            meta_out=meta_tr,
        )
    assert isinstance(res, bool)
    assert res is True
    assert meta_tr["downloaded"] is False
    m_dl.assert_not_called()

    # Case 2: --force-ocr triggers telecharger_video_legere_yt -> downloaded=True
    fake_vid = tmp_path / "abc12345678.mp4"
    fake_vid.write_bytes(b"0")
    meta_dl = {}
    with patch("retro_chapitres.telecharger_video_legere_yt", return_value=str(fake_vid)) as m_dl, \
         patch("retro_chapitres.MoteurOCR", return_value=MagicMock()), \
         patch(
             "retro_chapitres.detecter_chapitres_video",
             return_value={"lignes": ["0:00 Queue", "10:00 Nepal"], "bloc_texte": "0:00 Queue\n10:00 Nepal", "stats": {}},
         ):
        res2 = retro_chapitres.traiter_video_youtube(
            MagicMock(),
            "abc12345678",
            lang_arg="ko",
            format_arg="en",
            force_ocr=True,
            proxy="http://127.0.0.1:1080",
            meta_out=meta_dl,
        )
    assert res2 is True
    assert meta_dl["downloaded"] is True
    assert m_dl.call_args.kwargs["proxy"] == "http://127.0.0.1:1080"


# ==============================================================================
# 4. Web UI PUT /api/config validation for yt_dlp_proxy & pacing settings
# ==============================================================================

def _put_json(url, payload):
    req = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
        method="PUT",
    )
    with urllib.request.urlopen(req, timeout=5) as r:
        return r.status, json.loads(r.read().decode("utf-8"))


def test_webui_api_config_proxy_and_pacing_validation(tmp_path, monkeypatch):
    cfg_dir = tmp_path / "cfg"
    data_dir = tmp_path / "data"
    cfg_dir.mkdir()
    data_dir.mkdir()
    (cfg_dir / "config.json").write_text(json.dumps({"base_dir": str(data_dir)}), encoding="utf-8")
    (cfg_dir / "streamers.json").write_text(json.dumps({"streamers": []}), encoding="utf-8")
    (cfg_dir / "secrets.json").write_text(json.dumps({}), encoding="utf-8")

    monkeypatch.setenv("ORCH_CONFIG_DIR", str(cfg_dir))
    monkeypatch.setenv("ORCH_STATE_DIR", str(cfg_dir))
    monkeypatch.setenv("ORCH_SECRETS_DIR", str(cfg_dir))
    monkeypatch.setenv("ORCH_LOGS_DIR", str(tmp_path / "logs"))
    monkeypatch.delenv("ORCH_WEB_TOKEN", raising=False)

    srv = web_ui.ServeurWebUI(host="127.0.0.1", port=0, orchestrateur_mod=None, auth_token="")
    srv.demarrer()
    base = f"http://127.0.0.1:{srv.httpd.server_address[1]}"
    try:
        # Reject invalid proxy URLs
        for bad_proxy in (
            "file:///etc/passwd",
            "--exec=bad",
            "http://127.0.0.1:1080 --cookies x",
            "http://127.0.0.1:1080\nbad",
        ):
            with pytest.raises(urllib.error.HTTPError) as exc:
                _put_json(f"{base}/api/config", {"yt_dlp_proxy": bad_proxy})
            assert exc.value.code == 400

        # Reject invalid pacing values / inverted min > max
        for bad_payload in (
            {"yt_dlp_delay_min_sec": -1},
            {"yt_dlp_delay_min_sec": 60, "yt_dlp_delay_max_sec": 30},
            {"yt_dlp_pause_every_n": -2},
            {"yt_dlp_pause_min_sec": 300, "yt_dlp_pause_max_sec": 120},
        ):
            with pytest.raises(urllib.error.HTTPError) as exc:
                _put_json(f"{base}/api/config", bad_payload)
            assert exc.value.code == 400

        # Save valid proxy + pacing config
        code, res = _put_json(
            f"{base}/api/config",
            {
                "yt_dlp_proxy": "http://127.0.0.1:1080",
                "yt_dlp_delay_min_sec": 20.0,
                "yt_dlp_delay_max_sec": 50.0,
                "yt_dlp_pause_every_n": 10,
                "yt_dlp_pause_min_sec": 150.0,
                "yt_dlp_pause_max_sec": 300.0,
            },
        )
        assert code == 200
        assert res["ok"] is True
        assert res["config"]["yt_dlp_proxy"] == "http://127.0.0.1:1080"
        assert res["config"]["yt_dlp_delay_min_sec"] == 20.0
        assert res["config"]["yt_dlp_delay_max_sec"] == 50.0
        assert res["config"]["yt_dlp_pause_every_n"] == 10
        assert res["config"]["yt_dlp_pause_min_sec"] == 150.0
        assert res["config"]["yt_dlp_pause_max_sec"] == 300.0

        # Clear proxy back to empty string -> valid
        code2, res2 = _put_json(f"{base}/api/config", {"yt_dlp_proxy": ""})
        assert code2 == 200
        assert res2["config"]["yt_dlp_proxy"] == ""
    finally:
        srv.arreter()
