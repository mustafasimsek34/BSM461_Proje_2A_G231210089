"""Spark UI açıkken aşama ve görev dağılımı kanıtını kaydeder."""
import argparse
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path
from urllib.parse import quote
from urllib.request import urlopen


def oku(url):
    with urlopen(url, timeout=10) as yanit:
        return json.load(yanit)


def tarayici():
    for ad in ("msedge", "chrome", "chromium"):
        yol = shutil.which(ad)
        if yol:
            return yol
    for kok in ("ProgramFiles(x86)", "ProgramFiles"):
        yol = Path(os.environ.get(kok, ".")) / "Microsoft/Edge/Application/msedge.exe"
        if yol.is_file():
            return str(yol)
    raise SystemExit("Chromium tabanlı tarayıcının yolunu --tarayici ile verin")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ui", default="http://localhost:4040")
    p.add_argument("--kanit", type=Path, default=Path("kanit"))
    p.add_argument("--tarayici")
    a = p.parse_args()
    ui = a.ui.rstrip("/")
    uygulama = oku(f"{ui}/api/v1/applications")[0]
    assert uygulama["name"] == "toplu-satis", uygulama["name"]
    api = f"{ui}/api/v1/applications/{quote(uygulama['id'], safe='')}"
    asamalar = oku(f"{api}/stages?status=complete")
    uygun = [r for r in asamalar if r["numCompleteTasks"] > 1]
    asama = max(uygun, key=lambda r: r["executorRunTime"])
    adim, deneme = asama["stageId"], asama["attemptId"]
    gorev = oku(f"{api}/stages/{adim}/{deneme}/taskSummary?quantiles=0,0.25,0.5,0.75,0.99,1")
    a.kanit.mkdir(parents=True, exist_ok=True)
    (a.kanit / "spark-ui-gorevler.json").write_text(json.dumps(
        {"uygulama": uygulama["id"], "asama": adim, "deneme": deneme,
         "tamamlanan_gorevler": asama["numCompleteTasks"], "dagilim": gorev}, indent=2), encoding="utf-8")
    with tempfile.TemporaryDirectory(prefix="bsm461-edge-") as profil:
        for sayfa, dosya in (("stages/", "spark-ui-asamalar.png"),
                             (f"stages/stage/?id={adim}&attempt={deneme}", "spark-ui-gorevler.png")):
            hedef = (a.kanit / dosya).resolve()
            subprocess.run([a.tarayici or tarayici(), "--headless", "--disable-gpu", "--no-first-run",
                            "--window-size=1440,1300", "--virtual-time-budget=15000", f"--user-data-dir={profil}",
                            f"--screenshot={hedef}", f"{ui}/{sayfa}"], check=True, timeout=35)
            assert hedef.stat().st_size > 1000, hedef


if __name__ == "__main__":
    main()
