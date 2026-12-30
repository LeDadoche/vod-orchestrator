"""Sauvegarde quotidienne (dossier par défaut, vérification) et sauvegarde chiffrée des secrets."""

import json
import os
import sys

import pytest

ROOT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT_DIR not in sys.path:
    sys.path.insert(0, ROOT_DIR)

import backup_critique
import sauvegarde_secrets
import vod_common


@pytest.fixture
def chemins(tmp_path, monkeypatch):
    for v in ("ORCH_CONFIG_DIR", "ORCH_STATE_DIR", "ORCH_SECRETS_DIR", "ORCH_LOGS_DIR"):
        monkeypatch.setenv(v, str(tmp_path))
    (tmp_path / "state.json").write_text("{}", encoding="utf-8")
    (tmp_path / "secrets.json").write_text('{"x": "faux"}', encoding="utf-8")
    return vod_common.resoudre_chemins_runtime(str(tmp_path))


def test_dossier_defaut_suit_config(chemins, tmp_path):
    assert backup_critique.dossier_backup_defaut(chemins) == str(tmp_path / "backups_critiques")
    (tmp_path / "config.json").write_text(json.dumps({"backup_dir": "D:/Sauvegardes"}), encoding="utf-8")
    assert backup_critique.dossier_backup_defaut(chemins) == "D:/Sauvegardes"


def test_cli_cree_verifie_et_exclut_les_secrets(chemins, tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["backup_critique.py"])
    backup_critique.main()
    (archive,) = (tmp_path / "backups_critiques").iterdir()
    ok, rapport = backup_critique.verifier_archive_backup(str(archive))
    assert ok and rapport["inclut_secrets"] is False and rapport["fichiers_verifies"] == 1


def test_cli_code_retour_si_verification_echoue(chemins, monkeypatch):
    monkeypatch.setattr(sys, "argv", ["backup_critique.py"])
    monkeypatch.setattr(backup_critique, "verifier_archive_backup", lambda p: (False, {"erreurs": ["x"]}))
    with pytest.raises(SystemExit) as e:
        backup_critique.main()
    assert e.value.code == 1


def test_archive_valide_si_fichier_remplace_pendant_la_sauvegarde(chemins, tmp_path, monkeypatch):
    """L'appli peut réécrire state.json entre deux accès : contenu et empreinte doivent rester cohérents."""
    vrai_getmtime = os.path.getmtime

    def getmtime_puis_remplacement(p):
        r = vrai_getmtime(p)
        if os.path.basename(p) == "state.json":
            with open(p, "w", encoding="utf-8") as f:
                f.write('{"nouveau": "contenu plus long"}')
        return r

    monkeypatch.setattr(backup_critique.os.path, "getmtime", getmtime_puis_remplacement)
    res = backup_critique.creer_backup_critique(str(tmp_path / "out"), chemins=chemins)
    assert backup_critique.verifier_archive_backup(res["chemin"])[0] is True


def test_secrets_liste_et_destination(chemins, tmp_path):
    assert [os.path.basename(p) for p in sauvegarde_secrets.lister_secrets(chemins)] == ["secrets.json"]
    assert sauvegarde_secrets.est_dans_dossier(str(tmp_path / "a"), str(tmp_path)) is True
    assert sauvegarde_secrets.est_dans_dossier(str(tmp_path) + "2", str(tmp_path)) is False
