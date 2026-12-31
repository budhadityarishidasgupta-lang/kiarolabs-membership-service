"""MIR-05 start, stop and synthetic account commands."""
import argparse
import json
import os
import socket
import subprocess
import sys
import time
from pathlib import Path
from urllib.parse import quote


BACKEND = Path(__file__).resolve().parents[1]
ROOT = BACKEND.parent
SETTINGS = ROOT / "private-settings.json"
STOP = ROOT / "stop-request"
STATE = ROOT / "running.json"
LOCK = ROOT / "runtime.lock"
LOGS = ROOT / "logs"
PG_BIN = Path("C:/Program Files/PostgreSQL/17/bin")
PGDATA = ROOT / "pgdata"
BACKEND_SHA = "215117e78a219262aeb3d1e2abb1ed691b224a0e"
FRONTEND_SHA = "f54a63b6e96be00c971a2d12c6a0ec92609aa562"
WEB_PORT = 8080
API_PORT = 8000
DB_PORT = 55432
HOST = "127.0.0.1"


def build_environment():
    settings = json.loads(SETTINGS.read_text(encoding="utf-8"))
    env = {key: value for key, value in os.environ.items()
           if not key.upper().startswith(("PG", "SMTP", "GUMROAD_", "RENDER_", "VERCEL_", "OPENAI_"))
           and key.upper() not in {"HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "DATABASE_URL", "JWT_SECRET"}}
    deps = ROOT.parent / "pr02-python-deps"
    env.update(
        KIAROLABS_MIRROR="1", PYTHONUTF8="1", PYTHONIOENCODING="utf-8",
        PYTHONPATH=os.pathsep.join(map(str, (BACKEND, deps))),
        DATABASE_URL=f"postgresql://mir05_local:{quote(settings['db_password'], safe='')}@{HOST}:{DB_PORT}/kiarolabs_mir05",
        JWT_SECRET=f"mir05-{settings['jwt_secret']}",
        PDF_BRANDING_SERVICE_URL=f"http://{HOST}:{WEB_PORT}/__mirror__/branding",
        GIT_SHA=BACKEND_SHA,
    )
    return env


def is_listening(port):
    with socket.socket() as sock:
        sock.settimeout(0.5)
        return sock.connect_ex((HOST, port)) == 0


def process_exists(pid):
    if os.name == "nt":
        import ctypes
        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.argtypes = [ctypes.c_ulong, ctypes.c_int, ctypes.c_ulong]
        kernel32.OpenProcess.restype = ctypes.c_void_p
        handle = kernel32.OpenProcess(0x1000, False, pid)
        if not handle:
            error = ctypes.get_last_error()
            if error == 87:
                return False
            raise OSError(error, "Cannot verify process existence")
        kernel32.CloseHandle(handle)
        return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def fixture_postmaster_running():
    try:
        fields = (PGDATA / "postmaster.pid").read_text(encoding="utf-8").splitlines()
        pid = int(fields[0])
        if Path(fields[1]).resolve() != PGDATA.resolve() or int(fields[3]) != DB_PORT or fields[5] != HOST:
            return False
    except (OSError, ValueError, IndexError):
        return False
    return process_exists(pid)


def wait_for_port(port, child=None):
    for _ in range(120):
        if is_listening(port):
            return
        if child is not None and child.poll() is not None:
            break
        time.sleep(0.25)
    raise RuntimeError(f"Mirror port {port} did not start within 30 seconds. Check local logs.")


def wait_for_release(port):
    for _ in range(40):
        if not is_listening(port):
            return
        time.sleep(0.25)
    raise RuntimeError(f"Mirror port {port} did not release within 10 seconds.")


def prepare_database(env):
    proc = subprocess.run([sys.executable, "-m", "mirror.fixture"], cwd=BACKEND, env=env,
                          capture_output=True, text=True, timeout=120)
    if proc.stdout:
        print(proc.stdout, end="", flush=True)
    if proc.returncode:
        if proc.stderr:
            print(proc.stderr, end="", file=sys.stderr, flush=True)
        raise RuntimeError(f"MIR-05 fixture preparation failed with exit code {proc.returncode}.")


def launch(args, name, env):
    with (LOGS / f"{name}.log").open("a", encoding="utf-8") as log:
        return subprocess.Popen(args, cwd=BACKEND, env=env, stdout=log, stderr=subprocess.STDOUT,
                                creationflags=subprocess.CREATE_NO_WINDOW)


def stop_database(env):
    if not fixture_postmaster_running():
        raise RuntimeError("Refusing to stop PostgreSQL: postmaster PID is not verifiably live and fixture-owned.")
    try:
        proc = subprocess.run([str(PG_BIN / "pg_ctl.exe"), "-D", str(PGDATA), "stop", "-m", "fast", "-w"],
                              env=env, check=True, capture_output=True, text=True, timeout=30,
                              creationflags=subprocess.CREATE_NO_WINDOW)
        if proc.stdout:
            print(proc.stdout.strip())
    except subprocess.CalledProcessError as exc:
        detail = ((exc.stdout or "") + (exc.stderr or "")).strip()
        raise RuntimeError(f"Fixture pg_ctl stop failed ({exc.returncode}): {detail}") from exc
    wait_for_release(DB_PORT)
    if fixture_postmaster_running():
        raise RuntimeError("PostgreSQL stop returned but its fixture postmaster PID remains active.")


def acquire_lock():
    fd = os.open(LOCK, os.O_CREAT | os.O_EXCL | os.O_WRONLY)
    with os.fdopen(fd, "w", encoding="utf-8") as lock:
        lock.write(json.dumps({"pid": os.getpid(), "created": time.time()}))


def serve(env):
    LOGS.mkdir(exist_ok=True)
    try:
        acquire_lock()
    except FileExistsError as exc:
        raise RuntimeError(f"Lifecycle lock exists at {LOCK}; verify its owner before starting.") from exc
    children = []
    own_db = False
    state_written = False
    try:
        if STATE.exists():
            raise RuntimeError("Existing runtime state remains; inspect the recorded processes before starting.")
        if any(is_listening(p) for p in (API_PORT, WEB_PORT, DB_PORT)):
            raise RuntimeError("One or more service ports are occupied; refusing to adopt an existing service.")
        if not (ROOT / "growth-leap-studio" / "dist" / "index.html").exists():
            raise RuntimeError("Build the frontend in mirror mode first.")
        STOP.unlink(missing_ok=True)
        own_db = True
        db = launch([str(PG_BIN / "postgres.exe"), "-D", str(PGDATA), "-h", HOST,
                     "-p", str(DB_PORT), "-c", "shared_buffers=32MB", "-c", "max_connections=12"],
                    "postgres", env)
        wait_for_port(DB_PORT, db)
        if not fixture_postmaster_running():
            raise RuntimeError("Started database listener does not match the MIR-05 fixture identity.")
        prepare_database(env)
        backend = launch([sys.executable, "-m", "uvicorn", "app.main:app", "--host", HOST,
                          "--port", str(API_PORT)], "backend", env)
        children.append(backend)
        wait_for_port(API_PORT, backend)
        frontend = launch([sys.executable, "-m", "mirror.static_server"], "frontend", env)
        children.append(frontend)
        wait_for_port(WEB_PORT, frontend)
        state = {"supervisor": os.getpid(), "backend": backend.pid, "frontend": frontend.pid,
                 "postgres": int((PGDATA / "postmaster.pid").read_text(encoding="utf-8").splitlines()[0]),
                 "root": str(ROOT)}
        STATE.write_text(json.dumps(state), encoding="utf-8")
        state_written = True
        print(f"MIR-05 is ready at http://{HOST}:{WEB_PORT}", flush=True)
        while not STOP.exists() and all(child.poll() is None for child in children):
            time.sleep(0.5)
    finally:
        errors = []
        for child in reversed(children):
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    errors.append(f"Child {child.pid} did not exit in 10 seconds; not force-terminated.")
        if own_db and fixture_postmaster_running():
            try:
                stop_database(env)
            except Exception as exc:
                errors.append(str(exc))
        if not errors:
            try:
                for port in (API_PORT, WEB_PORT, DB_PORT):
                    wait_for_release(port)
            except Exception as exc:
                errors.append(str(exc))
        if state_written and not errors:
            STATE.unlink(missing_ok=True)
        STOP.unlink(missing_ok=True)
        if not errors:
            LOCK.unlink(missing_ok=True)
        if errors:
            raise RuntimeError("; ".join(errors))


def stale_state_recovery():
    try:
        state = json.loads(STATE.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise RuntimeError("Runtime state is unreadable; refusing recovery.") from exc
    if Path(state.get("root", "")).resolve() != ROOT.resolve():
        raise RuntimeError("Runtime state belongs to another workspace.")
    pids = [state.get(key) for key in ("supervisor", "backend", "frontend", "postgres")]
    if any(not isinstance(pid, int) for pid in pids):
        raise RuntimeError("Runtime state PID set is incomplete; refusing automatic recovery.")
    if any(process_exists(pid) for pid in pids):
        raise RuntimeError("A recorded PID exists or is inaccessible; verify ownership and stop normally.")
    if any(is_listening(p) for p in (DB_PORT, API_PORT, WEB_PORT)) or fixture_postmaster_running():
        raise RuntimeError("Mirror resources remain active despite stale state; refusing recovery.")
    if LOCK.exists():
        try:
            lock = json.loads(LOCK.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise RuntimeError("Runtime lock is unreadable; refusing recovery.") from exc
        if not isinstance(lock.get("pid"), int) or process_exists(lock["pid"]):
            raise RuntimeError("Runtime lock owner is live or inaccessible; refusing recovery.")
        LOCK.unlink()
    STATE.unlink()
    STOP.unlink(missing_ok=True)
    print("Recovered confirmed stale state: recorded PIDs absent, mirror ports free, fixture postmaster absent.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["prepare", "start", "stop", "accounts", "status"])
    args = parser.parse_args()
    if args.command == "accounts":
        settings = json.loads(SETTINGS.read_text(encoding="utf-8"))
        print("Synthetic MIR-05 accounts only:")
        for role in ("admin", "entitled", "unentitled"):
            print(f"{role}@mirror.example.org")
        print(f"Fixture password: {settings['fixture_password']}")
        return
    if args.command == "status":
        print({"PostgreSQL": is_listening(DB_PORT), "fixture_postmaster": fixture_postmaster_running(),
               "API": is_listening(API_PORT), "Frontend": is_listening(WEB_PORT),
               "state": STATE.exists(), "lock": LOCK.exists()})
        return
    if args.command == "stop":
        if not STATE.exists():
            raise RuntimeError("No runtime state to signal; inspect any remaining lock or processes manually.")
        try:
            state = json.loads(STATE.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise RuntimeError("Runtime state unreadable; refusing shutdown request.") from exc
        if Path(state.get("root", "")).resolve() != ROOT.resolve():
            raise RuntimeError("Runtime state root mismatch; refusing shutdown request.")
        pid = state.get("supervisor")
        if not isinstance(pid, int) or not process_exists(pid):
            raise RuntimeError("Supervisor PID absent or inaccessible; inspect all PIDs and ports before recovery.")
        STOP.touch()
        print(f"Requested graceful shutdown from MIR-05 supervisor PID {pid}.")
        return
    env = build_environment()
    if args.command == "prepare":
        prepare_database(env)
    else:
        if STATE.exists():
            stale_state_recovery()
        if LOCK.exists():
            raise RuntimeError("Lifecycle lock exists without recovered state; verify its owner before removal.")
        serve(env)


if __name__ == "__main__":
    main()
