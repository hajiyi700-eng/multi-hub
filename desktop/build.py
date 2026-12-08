"""Build the Windows desktop host against the official WebView2 SDK."""

import io
import os
import pathlib
import shutil
import subprocess
import sys
import urllib.request
import zipfile


SDK_VERSION = "1.0.4370.26"
SDK_NAME = f"microsoft.web.webview2.{SDK_VERSION}.nupkg"
SDK_URL = f"https://api.nuget.org/v3-flatcontainer/microsoft.web.webview2/{SDK_VERSION}/{SDK_NAME}"
DESKTOP = pathlib.Path(__file__).resolve().parent
OUTPUT = DESKTOP / "bin"


def install_sdk() -> None:
    files = {
        "lib/net462/Microsoft.Web.WebView2.Core.dll": "Microsoft.Web.WebView2.Core.dll",
        "lib/net462/Microsoft.Web.WebView2.WinForms.dll": "Microsoft.Web.WebView2.WinForms.dll",
        "runtimes/win-x64/native/WebView2Loader.dll": "WebView2Loader.dll",
    }
    stamp = OUTPUT / "webview2-sdk.txt"
    if stamp.is_file() and stamp.read_text().strip() == SDK_VERSION and all((OUTPUT / name).is_file() for name in files.values()):
        return
    with urllib.request.urlopen(SDK_URL, timeout=45) as response:
        package = io.BytesIO(response.read())
    with zipfile.ZipFile(package) as archive:
        for member, name in files.items():
            with archive.open(member) as source, (OUTPUT / name).open("wb") as target:
                shutil.copyfileobj(source, target)
    stamp.write_text(SDK_VERSION + "\n", encoding="ascii")


def build() -> pathlib.Path:
    OUTPUT.mkdir(exist_ok=True)
    install_sdk()
    compiler = pathlib.Path(os.environ["WINDIR"]) / "Microsoft.NET/Framework64/v4.0.30319/csc.exe"
    binary = OUTPUT / "MultiHub.exe"
    references = ["System.Windows.Forms.dll", "System.Drawing.dll", "System.Web.Extensions.dll",
                  OUTPUT / "Microsoft.Web.WebView2.Core.dll", OUTPUT / "Microsoft.Web.WebView2.WinForms.dll"]
    subprocess.run([str(compiler), "/nologo", "/target:winexe", "/platform:x64", "/optimize+",
                    "/utf8output", f"/out:{binary}", f"/win32manifest:{DESKTOP / 'MultiHub.manifest'}",
                    *[f"/reference:{item}" for item in references],
                    str(DESKTOP / "MultiHub.cs")], check=True)
    shutil.copyfile(DESKTOP / "MultiHub.exe.config", OUTPUT / "MultiHub.exe.config")
    (OUTPUT / "python-path.txt").write_text(sys.executable + "\n", encoding="utf-8")
    return binary


if __name__ == "__main__":
    print(build())
