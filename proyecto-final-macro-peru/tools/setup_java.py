"""Descarga OpenJDK 21 portátil y winutils.exe para ejecutar PySpark en Windows sin configuración global."""

import os
import platform
import shutil
import urllib.request
import zipfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
JAVA_BASE_DIR = PROJECT_ROOT / ".java"
JDK_DIR = JAVA_BASE_DIR / "jdk-21"
HADOOP_BIN_DIR = JAVA_BASE_DIR / "hadoop" / "bin"

ADOPTIUM_JDK21_URL = (
    "https://api.adoptium.net/v3/binary/latest/21/ga/windows/x64/jdk/hotspot/normal/eclipse"
)
WINUTILS_BASE_URL = (
    "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin"
)


def download_file(url: str, dest: Path) -> None:
    print(f"Descargando {url} ...")
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=120) as response, open(dest, "wb") as out:
        shutil.copyfileobj(response, out)


def setup_windows_spark_deps() -> None:
    if platform.system() != "Windows":
        print("Sistema no Windows detectado. No se requiere winutils.")
        return

    JAVA_BASE_DIR.mkdir(parents=True, exist_ok=True)
    HADOOP_BIN_DIR.mkdir(parents=True, exist_ok=True)

    # 1. Instalar JDK 21 portátil si no existe
    java_exe = JDK_DIR / "bin" / "java.exe"
    if not java_exe.exists():
        zip_path = JAVA_BASE_DIR / "jdk21.zip"
        download_file(ADOPTIUM_JDK21_URL, zip_path)
        print("Extrayendo OpenJDK 21...")
        with zipfile.ZipFile(zip_path, "r") as zf:
            zf.extractall(JAVA_BASE_DIR)
        extracted_folders = [
            p for p in JAVA_BASE_DIR.iterdir() if p.is_dir() and p.name.startswith("jdk-")
        ]
        if extracted_folders:
            extracted_folders[0].rename(JDK_DIR)
        zip_path.unlink(missing_ok=True)
        print(f"JDK 21 listo en: {JDK_DIR}")
    else:
        print(f"JDK 21 ya instalado en: {JDK_DIR}")

    # 2. Descargar winutils.exe y hadoop.dll para Delta Lake en Windows
    for filename in ("winutils.exe", "hadoop.dll"):
        target = HADOOP_BIN_DIR / filename
        if not target.exists():
            download_file(f"{WINUTILS_BASE_URL}/{filename}", target)
            print(f"{filename} listo en: {target}")
        else:
            print(f"{filename} ya existe.")

    print("\nEntorno Java/Hadoop local configurado correctamente.")


if __name__ == "__main__":
    setup_windows_spark_deps()