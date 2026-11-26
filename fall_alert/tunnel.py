"""Open a public HTTPS address for this PC so phones can reach the server.

Phones that are not on the same Wi-Fi cannot use localhost. iPhone also
refuses the motion sensor unless the page is HTTPS. A tunnel fixes both:
it gives one https link, and the pages already turn that into a secure
WebSocket (wss) by themselves.

ngrok is used when an account token is available
(environment variable NGROK_AUTHTOKEN, or an ngrok config already on
this PC). Otherwise a Cloudflare quick tunnel is used. It needs no
account and still returns an https link.
"""

from pathlib import Path
import atexit
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.request
import zipfile

PORT_API = 4040
_tunnel_process = None


def _track(process):
    global _tunnel_process
    _tunnel_process = process


def _stop_tunnel():
    if _tunnel_process is not None and _tunnel_process.poll() is None:
        _tunnel_process.terminate()


atexit.register(_stop_tunnel)
BIN_DIR = Path(__file__).parent / "bin"
NGROK_ZIP = "https://bin.equinox.io/c/bNyj1mQVY4c/ngrok-v3-stable-windows-amd64.zip"
CLOUDFLARED_EXE = (
    "https://github.com/cloudflare/cloudflared/releases/latest/download/"
    "cloudflared-windows-amd64.exe"
)


def lan_ip():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.connect(("8.8.8.8", 80))
        return sock.getsockname()[0]
    except OSError:
        return "127.0.0.1"
    finally:
        sock.close()


def _download(url, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    print(f"Downloading {destination.name}...", flush=True)
    urllib.request.urlretrieve(url, destination)


def ngrok_path():
    found = shutil.which("ngrok")
    if found:
        return found
    local = BIN_DIR / "ngrok.exe"
    if local.exists():
        return str(local)
    try:
        _download(NGROK_ZIP, BIN_DIR / "ngrok.zip")
        with zipfile.ZipFile(BIN_DIR / "ngrok.zip") as archive:
            archive.extract("ngrok.exe", BIN_DIR)
    except Exception as error:
        print(f"Could not download ngrok: {error}", flush=True)
        return None
    return str(local) if local.exists() else None


def cloudflared_path():
    found = shutil.which("cloudflared")
    if found:
        return found
    local = BIN_DIR / "cloudflared.exe"
    if local.exists():
        return str(local)
    try:
        _download(CLOUDFLARED_EXE, local)
    except Exception as error:
        print(f"Could not download cloudflared: {error}", flush=True)
        return None
    return str(local) if local.exists() else None


def _ngrok_has_token():
    if os.environ.get("NGROK_AUTHTOKEN"):
        return True
    candidates = [
        Path(os.environ.get("LOCALAPPDATA", "")) / "ngrok" / "ngrok.yml",
        Path.home() / ".ngrok2" / "ngrok.yml",
        Path.home() / "AppData" / "Local" / "ngrok" / "ngrok.yml",
    ]
    for path in candidates:
        if path.is_file() and "authtoken" in path.read_text(encoding="utf-8", errors="ignore"):
            return True
    return False


def _read_ngrok_url():
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{PORT_API}/api/tunnels", timeout=2) as response:
            import json
            payload = json.loads(response.read().decode())
    except Exception:
        return None
    https = None
    for tunnel in payload.get("tunnels", []):
        url = tunnel.get("public_url", "")
        if url.startswith("https://"):
            https = url
    return https


def _start_ngrok(port):
    if not _ngrok_has_token():
        print("ngrok needs a free account token (NGROK_AUTHTOKEN). Using Cloudflare instead.", flush=True)
        return None
    executable = ngrok_path()
    if not executable:
        return None
    # ngrok can start before the Python server is listening.
    process = subprocess.Popen(
        [executable, "http", str(port), "--log=stdout"],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    _track(process)
    deadline = time.time() + 20
    while time.time() < deadline:
        if process.poll() is not None:
            print("ngrok exited before creating a tunnel. Check the authtoken.", flush=True)
            return None
        url = _read_ngrok_url()
        if url:
            return url
        time.sleep(0.4)
    process.terminate()
    print("ngrok did not return a public URL.", flush=True)
    return None


def _start_cloudflare(port):
    executable = cloudflared_path()
    if not executable:
        return None
    process = subprocess.Popen(
        [executable, "tunnel", "--url", f"http://127.0.0.1:{port}"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        bufsize=1,
    )
    _track(process)
    found = {}
    ready = threading.Event()

    def read_output():
        # Keep draining the pipe so the tunnel process does not block.
        for line in process.stdout:
            if ready.is_set():
                continue
            if "https://" not in line or "trycloudflare.com" not in line:
                continue
            for part in line.replace("|", " ").split():
                if part.startswith("https://") and "trycloudflare.com" in part:
                    found["url"] = part.strip().rstrip(".,)")
                    ready.set()

    threading.Thread(target=read_output, daemon=True).start()
    if not ready.wait(40):
        if process.poll() is not None:
            print("Cloudflare tunnel exited before creating a link.", flush=True)
        else:
            print("Cloudflare tunnel did not return a public URL.", flush=True)
            process.terminate()
        return None
    return found.get("url")


def start_tunnel(port):
    """Start a public HTTPS tunnel. Returns the base URL, or None."""
    url = _start_ngrok(port)
    if url:
        return url.rstrip("/")
    url = _start_cloudflare(port)
    if url:
        return url.rstrip("/")
    return None


if __name__ == "__main__":
    chosen = start_tunnel(int(sys.argv[1]) if len(sys.argv) > 1 else 8080)
    print(chosen or "no tunnel")
