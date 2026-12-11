"""Başka bir denemeden kalan Kafka ve Spark durumunu kullanmadan canlı demo açar."""

import argparse
import os
import subprocess
import sys
from pathlib import Path
from uuid import uuid4


PROJE = Path(__file__).resolve().parents[1]


def compose(*komut, ortam=None, sonuc_al=False):
    sonuc = subprocess.run(
        ["docker", "compose", "--profile", "servis", *komut],
        cwd=PROJE,
        env=ortam,
        check=True,
        capture_output=sonuc_al,
        text=True,
    )
    return sonuc.stdout.strip() if sonuc_al else None


def yeni_demo():
    kimlik = uuid4().hex[:12]
    konu = f"satis-demo-{kimlik}"
    ortam = {**os.environ, "SATIS_KONU": konu, "SATIS_DB": f"satis_demo_{kimlik}"}
    compose("up", "-d", "--build", "--wait", "kafka", "s3", "araclar", "mongo", ortam=ortam)
    compose("run", "--rm", "--no-deps", "s3-kur", ortam=ortam)
    compose("exec", "-T", "araclar", "python", "araclar/uretici.py",
            "--grup", "G231210089", "--sablon", "satis", "--boyutlar", ortam=ortam)
    compose("exec", "-T", "-w", "/kit/araclar", "araclar", "python", "-c",
            "import sys; from ortak import satis_konusu; satis_konusu(sys.argv[1])", konu, ortam=ortam)
    compose("up", "-d", "--build", "satis-akis", "satis-pano", ortam=ortam)
    return konu


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("islem", choices=("baslat", "devam", "tablo"))
    parser.add_argument("--hiz", type=int, default=50)
    parser.add_argument("--sure", type=int, default=0, help="Saniye. 0 ise Ctrl+C’ye kadar üretir.")
    args = parser.parse_args()
    if args.hiz <= 0 or args.sure < 0:
        parser.error("--hiz pozitif, --sure sıfır veya pozitif olmalıdır.")

    try:
        if args.islem == "tablo":
            compose("exec", "satis-pano", "python", "-u", "araclar/canli_tablolar.py")
        else:
            konu = yeni_demo() if args.islem == "baslat" else compose(
                "exec", "-T", "satis-akis", "printenv", "SATIS_KONU", sonuc_al=True
            )
            compose("exec", "araclar", "python", "-u", "araclar/uretici.py", "--grup", "G231210089",
                    "--sablon", "satis", "--konu", konu, "--hiz", str(args.hiz), "--sure", str(args.sure))
    except KeyboardInterrupt:
        return 130
    except subprocess.CalledProcessError as hata:
        if hata.stderr:
            print(hata.stderr.strip())
        return hata.returncode
    return 0


if __name__ == "__main__":
    sys.stdout.reconfigure(errors="replace")
    sys.stderr.reconfigure(errors="replace")
    raise SystemExit(main())
