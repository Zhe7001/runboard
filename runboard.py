#!/usr/bin/env python3
"""runboard — страничка статусов прогонов: что идёт, на каком шаге, что прошло и что упало.

    runboard.py run [--project P] [--name N] [--desc D] -- <команда> [аргументы]
    runboard.py serve [--port 8095]
    runboard.py tasks add [путь] [--project P] [--branch develop] [--tasks docs/pipeline/tasks.md]

Прогоны лежат в ~/.runboard (или $RUNBOARD_HOME); формат событий — README.md.
"""
from __future__ import annotations

import argparse
import json
import logging
import os
import re
import secrets
import shutil
import signal
import subprocess
import sys
import threading
import time
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

log = logging.getLogger("runboard")
KEEP = 20
STEP_MARK = "##[step]"
NAME_OK = re.compile(r"^[A-Za-z0-9._-]{1,80}$")
LOG_CHUNK = 64 * 1024
FINISHED = ("pass", "fail", "stopped", "broken")


def home() -> Path:
    return Path(os.environ.get("RUNBOARD_HOME") or Path.home() / ".runboard")


def safe(name: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]", "_", name)[:80].strip(".")
    return cleaned or "_"


def valid(name: str | None) -> bool:
    return bool(name) and bool(NAME_OK.match(name)) and name not in (".", "..")


def now_iso() -> str:
    return datetime.now().astimezone().isoformat(timespec="seconds")


def git(cwd: str, *args: str) -> str:
    try:
        result = subprocess.run(["git", *args], cwd=cwd, capture_output=True, text=True, timeout=5)
    except (OSError, subprocess.TimeoutExpired):
        return ""
    return result.stdout.strip() if result.returncode == 0 else ""


def detect_project(cwd: str) -> str:
    # У worktree общий каталог git — <репозиторий>/.git, поэтому проект называется по репозиторию, а не по worktree.
    common = git(cwd, "rev-parse", "--path-format=absolute", "--git-common-dir")
    if common:
        path = Path(common)
        return safe(path.parent.name if path.name == ".git" else path.name)
    return safe(Path(cwd).resolve().name)


def detect_desc(cwd: str) -> str:
    return " · ".join(x for x in (git(cwd, "rev-parse", "--abbrev-ref", "HEAD"),
                                  git(cwd, "rev-parse", "--short", "HEAD")) if x)


def alive(pid) -> bool:
    if not isinstance(pid, int) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def parse_time(value: str | None) -> float | None:
    try:
        return datetime.fromisoformat(value).timestamp() if value else None
    except ValueError:
        return None


# ---- запись -----------------------------------------------------------------------------------------------

class RunWriter:
    def __init__(self, project: str, name: str, desc: str, jobs: list[str], pid: int):
        root = home() / project
        self.id = f"{time.strftime('%Y%m%d-%H%M%S')}-{secrets.token_hex(2)}"
        self.dir = root / self.id
        (self.dir / "jobs").mkdir(parents=True)
        self.emit("run.start", project=project, name=name, desc=desc, jobs=jobs, pid=pid)
        prune(root)

    def emit(self, ev: str, **fields) -> None:
        line = json.dumps({"t": now_iso(), "ev": ev, **fields}, ensure_ascii=False) + "\n"
        # Строка целиком одним write в O_APPEND: параллельные писатели не перемешивают строки.
        fd = os.open(self.dir / "events.jsonl", os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
        try:
            os.write(fd, line.encode("utf-8"))
        finally:
            os.close(fd)


def prune(root: Path) -> None:
    if not root.is_dir():
        return
    finished = [d for d in sorted(root.iterdir()) if d.is_dir() and load_run(d)["status"] in FINISHED]
    for old in finished[:-KEEP] if len(finished) > KEEP else []:
        shutil.rmtree(old, ignore_errors=True)
        # ANCHOR(runboard.prune): удаление старых прогонов — contracts.md § 2
        log.info("runboard.prune project=%s run=%s", root.name, old.name)


def cmd_run(args) -> int:
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    if not command:
        raise SystemExit("runboard run: нет команды после --")
    cwd = os.getcwd()
    project = safe(args.project or detect_project(cwd))
    job = safe(args.name or Path(command[0]).name)
    if register_project(project, repo_root(cwd), replace=False):
        log.info("runboard.tasks-register project=%s", project)
    run = RunWriter(project, args.name or job, args.desc if args.desc is not None else detect_desc(cwd), [job], os.getpid())
    # ANCHOR(runboard.run-start): обёртка начала прогон — contracts.md § 3
    log.info("runboard.run-start project=%s run=%s job=%s", project, run.id, job)
    started = time.monotonic()
    run.emit("job.start", job=job)
    env = dict(os.environ, RUNBOARD_RUN_DIR=str(run.dir), RUNBOARD_JOB=job, PYTHONUNBUFFERED="1")
    try:
        proc = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=env,
                                start_new_session=True)
    except OSError as exc:
        log.error("runboard.run-spawn project=%s run=%s error=%s", project, run.id, exc)
        run.emit("job.end", job=job, status="fail", seconds=0, exit=127, step="запуск команды")
        run.emit("run.end", status="fail", seconds=0)
        return 127
    stopped = threading.Event()

    def forward(signum, _frame):
        stopped.set()
        try:
            os.killpg(proc.pid, signum)
        except ProcessLookupError:
            pass

    signal.signal(signal.SIGINT, forward)
    signal.signal(signal.SIGTERM, forward)
    step, marked, last_emit = "", False, 0.0
    with open(run.dir / "jobs" / f"{job}.log", "ab") as log_file:
        for raw in iter(proc.stdout.readline, b""):
            sys.stdout.buffer.write(raw)
            sys.stdout.flush()
            log_file.write(raw)
            log_file.flush()
            text = raw.decode("utf-8", "replace").strip()
            if text.startswith(STEP_MARK):
                marked, step = True, text[len(STEP_MARK):].strip()[:200]
                run.emit("job.step", job=job, text=step)
            elif text and not marked:
                step = text[:200]
                # Без маркеров шаг — последняя строка; чаще раза в секунду не пишем, иначе болтливая команда раздувает файл.
                if time.monotonic() - last_emit >= 1:
                    last_emit = time.monotonic()
                    run.emit("job.step", job=job, text=step)
    code = proc.wait()
    seconds = round(time.monotonic() - started)
    status = "stopped" if stopped.is_set() else "pass" if code == 0 else "fail"
    run.emit("job.end", job=job, status=status, seconds=seconds, exit=code, step=step)
    run.emit("run.end", status=status, seconds=seconds)
    # ANCHOR(runboard.run-end): итог прогона обёртки — contracts.md § 3
    log.info("runboard.run-end project=%s run=%s status=%s exit=%s seconds=%s", project, run.id, status, code, seconds)
    return code if code >= 0 else 128 - code


# ---- чтение -----------------------------------------------------------------------------------------------

def load_run(path: Path) -> dict:
    run = {"id": path.name, "project": path.parent.name, "name": path.name, "desc": "", "status": "running",
           "started": None, "seconds": 0, "pid": None, "jobs": {}}
    events = []
    try:
        with open(path / "events.jsonl", encoding="utf-8") as handle:
            for line in handle:
                try:
                    events.append(json.loads(line))
                except ValueError:
                    continue  # недописанная последняя строка
    except OSError:
        pass
    ended = False

    def job_of(name):
        return run["jobs"].setdefault(name, {"job": name, "status": "wait", "step": "", "seconds": None,
                                             "started": None, "exit": None})

    for event in events:
        ev = event.get("ev")
        if ev == "run.start":
            run.update(name=event.get("name") or run["name"], desc=event.get("desc") or "",
                       started=event.get("t"), pid=event.get("pid"))
            for name in event.get("jobs") or []:
                if isinstance(name, str):
                    job_of(name)
        elif ev in ("job.start", "job.step", "job.end") and isinstance(event.get("job"), str):
            job = job_of(event["job"])
            if ev == "job.start":
                job.update(status="running", started=event.get("t"))
            elif ev == "job.step":
                job["step"] = str(event.get("text") or "")[:200]
            else:
                job.update(status=event.get("status") if event.get("status") in FINISHED else "fail",
                           seconds=event.get("seconds"), exit=event.get("exit"))
                if event.get("step"):
                    job["step"] = str(event["step"])[:200]
        elif ev == "run.end":
            ended = True
            run.update(status=event.get("status") if event.get("status") in FINISHED else "fail",
                       seconds=event.get("seconds") or 0)
    now = time.time()
    if not ended:
        start = parse_time(run["started"])
        run["seconds"] = round(now - start) if start else 0
        if not alive(run["pid"]):
            run["status"] = "broken"
    for job in run["jobs"].values():
        if job["status"] == "running":
            if run["status"] == "broken" or ended:
                job["status"] = "broken"
            start = parse_time(job["started"])
            job["seconds"] = round(now - start) if start else 0
        job["log"] = str(path / "jobs" / f"{job['job']}.log")
    run["jobs"] = list(run["jobs"].values())
    counts = {key: 0 for key in ("wait", "running", "pass", "fail", "stopped", "broken")}
    for job in run["jobs"]:
        counts[job["status"]] = counts.get(job["status"], 0) + 1
    run["counts"] = counts
    return run


class Docker:
    """Контейнеры с меткой runboard.run, раз в 5 с; без docker — пусто."""

    def __init__(self):
        self.by_job: dict[tuple, list] = {}
        self.warned = False
        threading.Thread(target=self.loop, daemon=True).start()

    def loop(self):
        while True:
            self.by_job = self.poll()
            time.sleep(5)

    def poll(self) -> dict:
        started = time.monotonic()
        try:
            result = subprocess.run(["docker", "ps", "--filter", "label=runboard.run", "--format", "{{json .}}"],
                                    capture_output=True, text=True, timeout=10)
        except (OSError, subprocess.TimeoutExpired) as exc:
            if not self.warned:
                self.warned = True
                log.warning("runboard.docker available=no error=%s", exc)
            return {}
        if result.returncode:
            if not self.warned:
                self.warned = True
                log.warning("runboard.docker exit=%s error=%s", result.returncode, result.stderr.strip()[:200])
            return {}
        found: dict[tuple, list] = {}
        for line in result.stdout.splitlines():
            try:
                item = json.loads(line)
            except ValueError:
                continue
            labels = dict(pair.split("=", 1) for pair in item.get("Labels", "").split(",") if "=" in pair)
            found.setdefault((labels.get("runboard.run"), labels.get("runboard.job")), []).append(item.get("Names", ""))
        log.debug("runboard.docker containers=%s ms=%s", sum(map(len, found.values())),
                  round((time.monotonic() - started) * 1000))
        return found


def list_runs(project: str | None, docker: Docker) -> dict:
    root = home()
    projects = sorted(p.name for p in root.iterdir() if p.is_dir() and valid(p.name)) if root.is_dir() else []
    runs = []
    for name in projects:
        if project and name != project:
            continue
        for path in (root / name).iterdir():
            if path.is_dir() and valid(path.name):
                run = load_run(path)
                for job in run["jobs"]:
                    job["containers"] = docker.by_job.get((run["id"], job["job"]), [])
                runs.append(run)
    runs.sort(key=lambda r: r["id"], reverse=True)
    return {"projects": projects, "runs": runs}


def read_log(path: Path, offset: str | None) -> dict:
    size = path.stat().st_size if path.is_file() else 0
    with (open(path, "rb") if path.is_file() else open(os.devnull, "rb")) as handle:
        if offset is None:
            start = max(0, size - LOG_CHUNK)
            handle.seek(start)
            data = handle.read()
            lines = data.splitlines(keepends=True)
            if start and lines:
                lines = lines[1:]  # первая строка куска могла начаться с середины
            tail = b"".join(lines[-200:])
            return {"from": size - len(tail), "to": size, "text": tail.decode("utf-8", "replace")}
        start = int(offset)
        if start > size:
            start = 0  # файл начали заново
        handle.seek(start)
        data = handle.read(LOG_CHUNK)
        if len(data) == LOG_CHUNK and b"\n" in data:
            data = data[:data.rindex(b"\n") + 1]  # не резать символ UTF-8 на границе куска
        return {"from": start, "to": start + len(data), "text": data.decode("utf-8", "replace")}


# ---- сервер -----------------------------------------------------------------------------------------------

# ---- задачи из tasks.md (contracts.md § 6) ----------------------------------------------------------------------------

TASK_LINE = re.compile(r"^- \[( |x)\] (T-[0-9][0-9.]*) — (.*)$")
FIELD_LINE = re.compile(r"^([^:`]{2,60}):(?:\s(.*))?$")
LIST_ITEM = re.compile(r"^(- |\d+\. )")
DATED = re.compile(r"^(Начато|Код|Сделано) (\d{4}-\d\d-\d\d)")


def projects_file() -> Path:
    return home() / "projects.json"


def load_projects() -> dict:
    try:
        data = json.loads(projects_file().read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return {k: v for k, v in data.items() if valid(k) and isinstance(v, dict) and v.get("root")} if isinstance(data, dict) else {}


def register_project(project: str, root: str, branch: str = "develop", tasks: str = "docs/pipeline/tasks.md",
                     replace: bool = True) -> bool:
    projects = load_projects()
    if project in projects and not replace:
        return False
    projects[project] = {"root": root, "branch": branch, "tasks": tasks}
    path = projects_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(projects, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    os.replace(tmp, path)
    return True


def repo_root(cwd: str) -> str:
    # Корень основного репозитория (у worktree — тоже он): worktree удаляются, а репозиторий остаётся.
    common = git(cwd, "rev-parse", "--path-format=absolute", "--git-common-dir")
    if common:
        path = Path(common)
        return str(path.parent if path.name == ".git" else path)
    return str(Path(cwd).resolve())


def read_tasks_source(conf: dict):
    """Текст tasks.md и откуда он: worktree с веткой — с диска, иначе из ветки. None — нет."""
    root, branch, rel = conf["root"], conf.get("branch") or "develop", conf.get("tasks") or "docs/pipeline/tasks.md"
    worktree = None
    for block in git(root, "worktree", "list", "--porcelain").split("\n\n"):
        lines = block.splitlines()
        if f"branch refs/heads/{branch}" in lines and lines and lines[0].startswith("worktree "):
            worktree = lines[0][len("worktree "):]
            break
    if worktree:
        path = Path(worktree) / rel
        try:
            return path.read_text(encoding="utf-8"), {"branch": branch, "path": rel, "worktree": worktree,
                                                      "mtime": datetime.fromtimestamp(path.stat().st_mtime).astimezone().isoformat(timespec="seconds")}
        except OSError:
            pass
    text = git(root, "show", f"{branch}:{rel}")
    if not text:
        return None
    return text + "\n", {"branch": branch, "path": rel, "worktree": None,
                         "mtime": git(root, "log", "-1", "--format=%cI", branch, "--", rel) or None}


def parse_tasks(text: str) -> list[dict]:
    tasks, section, task = [], "", None
    for line in text.splitlines():
        if line.startswith("## "):
            section, task = line[3:].strip(), None
            continue
        match = TASK_LINE.match(line)
        if match:
            task = {"id": match[2], "done": match[1] == "x", "title": match[3].strip(), "section": section, "fields": []}
            tasks.append(task)
            continue
        if task is None:
            continue
        if not line.strip() or not line.startswith("  "):
            task = None
            continue
        body = line.strip()
        field = FIELD_LINE.match(body)
        if LIST_ITEM.match(body) and task["fields"]:
            task["fields"][-1][1] += "\n" + body
        elif field:
            task["fields"].append([field[1], field[2] or ""])
        else:
            task["fields"].append(["", body])
    ids = {t["id"] for t in tasks}
    for t in tasks:
        get = lambda key: next((v for k, v in t["fields"] if k == key), "")
        dated = {}
        for key, _ in t["fields"]:
            m = DATED.match(key)
            if m:
                dated.setdefault(m[1], m[2])
        t["executor"], t["deps"] = get("Исполнитель"), get("Зависит от")
        t["code_at"] = dated.get("Код", "") if not t["done"] else ""
        t["done_at"] = (dated.get("Сделано") or dated.get("Код") or "") if t["done"] else ""
        if t["done"]:
            t["col"] = "done"
        elif "владел" in t["executor"].lower():
            t["col"] = "you"
        elif t["code_at"]:
            t["col"] = "code"
        else:
            t["col"] = "queue"
        t["work"] = dated.get("Начато", "") if t["col"] == "queue" else ""
        parent = t["id"].rsplit(".", 1)[0] if "." in t["id"] else None
        t["parent"] = parent if parent in ids else None
    for t in tasks:  # у закрытого родителя без своей даты — дата последней подзадачи
        if t["done"] and not t["done_at"]:
            t["done_at"] = max((k["done_at"] for k in tasks if k["parent"] == t["id"]), default="")
    return tasks


class Handler(BaseHTTPRequestHandler):
    server_version = "runboard"
    docker: Docker
    port: int

    def log_message(self, fmt, *args):
        log.debug("runboard.http %s", fmt % args)

    def send(self, status: int, body, kind="application/json; charset=utf-8"):
        payload = body if isinstance(body, bytes) else json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", kind)
        self.send_header("Content-Length", str(len(payload)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(payload)

    def run_dir(self, project, run) -> Path | None:
        if not (valid(project) and valid(run)):
            return None
        path = home() / project / run
        return path if path.is_dir() else None

    def host_refused(self) -> bool:
        # Чужой Host — признак DNS-rebinding: сайт в браузере перепривязал своё имя на 127.0.0.1 и читает логи.
        if self.headers.get("Host") in (f"localhost:{self.port}", f"127.0.0.1:{self.port}"):
            return False
        log.warning("runboard.host-refused host=%s path=%s", self.headers.get("Host"), urlparse(self.path).path)
        self.send(403, {"error": "host"})
        return True

    def do_GET(self):
        if self.host_refused():
            return
        url = urlparse(self.path)
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        parts = [p for p in url.path.split("/") if p]
        if url.path == "/":
            return self.send(200, PAGE.encode("utf-8"), "text/html; charset=utf-8")
        if url.path == "/api/runs":
            project = query.get("project") or None
            if project and not valid(project):
                return self.send(400, {"error": "bad_name"})
            return self.send(200, list_runs(project, self.docker))
        if url.path == "/api/tasks/projects":
            return self.send(200, {"projects": sorted(load_projects())})
        if url.path == "/api/tasks":
            project = query.get("project")
            conf = load_projects().get(project) if valid(project) else None
            if conf is None:
                return self.send(404, {"error": "unknown_project"})
            found = read_tasks_source(conf)
            if found is None:
                return self.send(404, {"error": "no_tasks"})
            text, source = found
            return self.send(200, {"project": project, "source": source, "tasks": parse_tasks(text)})
        if url.path == "/api/log" or (len(parts) == 4 and parts[0] == "log"):
            project, run, job = (query.get("project"), query.get("run"), query.get("job")) if parts[0] == "api" else parts[1:]
            if not valid(job):
                return self.send(400, {"error": "bad_name"})
            path = self.run_dir(project, run)
            if path is None:
                return self.send(400 if not (valid(project) and valid(run)) else 404, {"error": "not_found"})
            log_path = path / "jobs" / f"{job}.log"
            if parts[0] == "log":
                body = log_path.read_bytes() if log_path.is_file() else b""
                return self.send(200, body, "text/plain; charset=utf-8")
            offset = query.get("from")
            if offset is not None and not offset.isdigit():
                return self.send(400, {"error": "bad_offset"})
            return self.send(200, read_log(log_path, offset))
        return self.send(404, {"error": "not_found"})

    def do_POST(self):
        if self.host_refused():
            return
        parts =[p for p in urlparse(self.path).path.split("/") if p]
        allowed = {f"http://localhost:{self.port}", f"http://127.0.0.1:{self.port}"}
        if self.headers.get("Origin") not in allowed:
            log.warning("runboard.stop-refused reason=origin origin=%s", self.headers.get("Origin"))
            return self.send(403, {"error": "origin"})
        if len(parts) != 5 or parts[:2] != ["api", "runs"] or parts[4] != "stop":
            return self.send(404, {"error": "not_found"})
        if not (valid(parts[2]) and valid(parts[3])):
            return self.send(400, {"error": "bad_name"})
        path = self.run_dir(parts[2], parts[3])
        if path is None:
            return self.send(404, {"error": "not_found"})
        run = load_run(path)
        if run["status"] != "running":
            return self.send(409, {"error": "finished"})
        try:
            os.kill(run["pid"], signal.SIGTERM)
        except (ProcessLookupError, TypeError):
            return self.send(409, {"error": "finished"})
        # ANCHOR(runboard.stop): остановка прогона со странички — contracts.md § 4
        log.info("runboard.stop project=%s run=%s pid=%s", parts[2], parts[3], run["pid"])
        return self.send(202, {"ok": True})


def cmd_serve(args) -> int:
    root = home()
    if root.is_dir():
        for project in root.iterdir():
            prune(project)
    Handler.docker = Docker()
    Handler.port = args.port
    server = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    # ANCHOR(runboard.serve): страничка запущена — contracts.md § 4
    log.info("runboard.serve url=http://localhost:%s home=%s", args.port, root)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


def main() -> int:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"), format="%(levelname)s %(message)s")
    parser = argparse.ArgumentParser(prog="runboard")
    sub = parser.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run", help="записать прогон команды")
    run.add_argument("--project")
    run.add_argument("--name")
    run.add_argument("--desc")
    run.add_argument("command", nargs=argparse.REMAINDER)
    serve = sub.add_parser("serve", help="страничка статусов")
    serve.add_argument("--port", type=int, default=8095)
    tasks = sub.add_parser("tasks", help="задачи проекта на страничке")
    tasks_sub = tasks.add_subparsers(dest="tasks_cmd", required=True)
    add = tasks_sub.add_parser("add", help="показывать tasks.md проекта")
    add.add_argument("path", nargs="?", default=".")
    add.add_argument("--project")
    add.add_argument("--branch", default="develop")
    add.add_argument("--tasks", default="docs/pipeline/tasks.md")
    args = parser.parse_args()
    if args.cmd == "tasks":
        return cmd_tasks_add(args)
    return cmd_run(args) if args.cmd == "run" else cmd_serve(args)


def cmd_tasks_add(args) -> int:
    path = str(Path(args.path).resolve())
    project = safe(args.project or detect_project(path))
    root = repo_root(path)
    register_project(project, root, args.branch, args.tasks)
    # ANCHOR(runboard.tasks-add): проект подключён к доске задач — contracts.md § 6
    log.info("runboard.tasks-add project=%s root=%s branch=%s tasks=%s", project, root, args.branch, args.tasks)
    found = read_tasks_source(load_projects()[project])
    print(f"{project}: {root} · {args.branch} · {args.tasks} — " + (f"задач {len(parse_tasks(found[0]))}" if found else "файл пока не найден"))
    return 0


PAGE = r"""<!DOCTYPE html>
<html lang="ru">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>runboard</title>
<script>
(function () {
  var saved = localStorage.getItem("runboard-theme");
  var dark = saved ? saved === "ink" : matchMedia("(prefers-color-scheme: dark)").matches;
  if (dark) document.documentElement.classList.add("theme-ink");
})();
</script>
<style>
:root {
  --background: 210 43% 97%; --foreground: 214 28% 15%; --card: 0 0% 100%;
  --primary: 206 57% 43%; --primary-foreground: 0 0% 100%;
  --muted: 208 45% 94%; --muted-foreground: 36 16% 37%; --border: 207 37% 88%;
  --ring: 206 57% 43%; --radius: 10px;
  --destructive: 0 84% 60%; --destructive-text: 0 72% 42%; --ok-text: 142 64% 30%;
}
html.theme-ink {
  --background: 215 28% 10%; --foreground: 210 20% 96%; --card: 215 28% 12%;
  --muted: 215 16% 18%; --muted-foreground: 215 14% 70%; --border: 215 16% 20%;
  --primary: 175 55% 60%; --primary-foreground: 210 20% 10%; --ring: 175 55% 60%;
  --destructive-text: 0 90% 72%; --ok-text: 142 55% 62%;
}
* { box-sizing: border-box; }
body { margin: 0; font: 14px/1.45 -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
  background: hsl(var(--background)); color: hsl(var(--foreground)); }
.mono { font-family: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace; }
:where(button, a, [tabindex]):focus-visible { outline: 2px solid hsl(var(--ring)); outline-offset: 2px; }
.top { position: sticky; top: 0; z-index: 5; height: 48px; display: flex; align-items: center; gap: 10px;
  padding: 0 16px; background: hsl(var(--card)); border-bottom: 1px solid hsl(var(--border)); }
.mark { width: 26px; height: 26px; border-radius: 7px; background: hsl(var(--primary)); color: hsl(var(--primary-foreground));
  display: grid; place-items: center; font-weight: 700; }
.brand { font-weight: 600; }
.top-right { margin-left: auto; display: flex; align-items: center; gap: 4px; }
.live { display: inline-flex; align-items: center; gap: 6px; color: hsl(var(--muted-foreground)); font-size: 13px; margin-right: 6px; }
.live-dot { width: 8px; height: 8px; border-radius: 50%; background: hsl(var(--ok-text)); animation: pulse 1.6s infinite; }
.live.is-off .live-dot { background: hsl(var(--muted-foreground)); animation: none; }
@keyframes pulse { 50% { opacity: .3; } }
.container { max-width: 1100px; margin: 24px auto; padding: 0 16px; }
.card { background: hsl(var(--card)); border: 1px solid hsl(var(--border)); border-radius: var(--radius); padding: 20px; }
.card-head { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; margin-bottom: 14px; }
h1 { margin: 0; font-size: 20px; }
.seg { margin-left: auto; display: inline-flex; flex-wrap: wrap; border: 1px solid hsl(var(--border)); border-radius: 8px; overflow: hidden; }
.seg button { border: 0; background: transparent; color: inherit; padding: 6px 12px; font: inherit; cursor: pointer; }
.seg button[aria-pressed="true"] { background: hsl(var(--primary)); color: hsl(var(--primary-foreground)); }
.tools { display: flex; gap: 8px; align-items: center; margin-bottom: 12px; }
.search { width: 0; flex: 1; height: 36px; padding: 0 12px; border: 1px solid hsl(var(--border)); border-radius: 8px;
  background: transparent; color: inherit; font: inherit; }
.icon-btn { width: 36px; height: 36px; flex: none; display: grid; place-items: center; border-radius: 8px; cursor: pointer;
  border: 1px solid hsl(var(--primary)); color: hsl(var(--primary)); background: transparent; text-decoration: none; }
.icon-btn[aria-pressed="true"] { background: hsl(var(--muted)); }
.icon-btn.quiet { border-color: transparent; color: hsl(var(--muted-foreground)); }
.icon-btn.quiet:hover { border-color: hsl(var(--border)); color: hsl(var(--foreground)); }
.icon-btn.quiet.is-danger:hover { color: hsl(var(--destructive-text)); }
.icon-btn.is-ok { color: hsl(var(--ok-text)); } .icon-btn.is-bad { color: hsl(var(--destructive-text)); }
.icon-btn svg { width: 18px; height: 18px; }
[data-tip] { position: relative; }
[data-tip]:hover::after, [data-tip]:focus-visible::after { content: attr(data-tip); position: absolute; right: 0; top: calc(100% + 6px);
  z-index: 22; width: max-content; max-width: min(240px, calc(100vw - 32px)); padding: 6px 8px; border-radius: 6px;
  background: hsl(var(--foreground)); color: hsl(var(--background)); font-size: 12px; pointer-events: none; }
.status-line { color: hsl(var(--muted-foreground)); font-size: 13px; margin: 8px 0; }
.group-title { margin: 18px 0 6px; font-size: 12px; color: hsl(var(--muted-foreground)); text-transform: uppercase; letter-spacing: .04em; }
.run { border-top: 1px solid hsl(var(--border)); }
.group-title + .run { border-top: 0; }
.row { display: grid; grid-template-columns: 28px minmax(0, 1fr) auto; gap: 8px; align-items: start; padding: 10px 0; }
.expand { width: 28px; height: 28px; border: 0; background: transparent; color: hsl(var(--muted-foreground)); cursor: pointer; font-size: 16px; border-radius: 6px; }
.expand:hover { background: hsl(var(--muted)); }
.name { font-weight: 600; cursor: pointer; overflow-wrap: anywhere; }
.desc { color: hsl(var(--muted-foreground)); font-weight: 400; margin-left: 6px; }
.meta { color: hsl(var(--muted-foreground)); font-size: 13px; margin-top: 2px; overflow-wrap: anywhere; }
.st-running { color: hsl(var(--primary)); font-weight: 600; }
.st-pass { color: hsl(var(--ok-text)); font-weight: 600; }
.st-fail { color: hsl(var(--destructive-text)); font-weight: 600; }
.st-wait, .st-stopped, .st-broken { color: hsl(var(--muted-foreground)); font-weight: 600; }
.st-wait { font-weight: 400; }
.row-icons { display: flex; gap: 4px; align-items: center; }
.ask { display: flex; flex-wrap: wrap; gap: 6px; align-items: center; justify-content: flex-end; font-size: 13px; }
.btn { height: 32px; padding: 0 12px; border-radius: 8px; font: inherit; font-size: 13px; cursor: pointer;
  border: 1px solid hsl(var(--border)); background: transparent; color: inherit; }
.btn-danger { background: hsl(var(--destructive)); border-color: hsl(var(--destructive)); color: #fff; }
.ask-error { flex-basis: 100%; text-align: right; color: hsl(var(--destructive-text)); }
.bar { height: 4px; border-radius: 2px; background: hsl(var(--muted)); margin-top: 8px; overflow: hidden; display: flex; }
.bar i { display: block; height: 100%; }
.bar .b-pass { background: hsl(var(--ok-text)); } .bar .b-fail { background: hsl(var(--destructive)); }
.bar .b-running { background: hsl(var(--primary)); opacity: .55; } .bar .b-other { background: hsl(var(--muted-foreground)); opacity: .5; }
.jobs { margin: 0 0 12px 36px; border: 1px solid hsl(var(--border)); border-radius: 8px; background: hsl(var(--background)); }
.job { border-top: 1px solid hsl(var(--border)); }
.job:first-child { border-top: 0; }
.job .row { padding: 8px 10px 8px 4px; }
.job-status { display: inline-block; min-width: 44px; }
.timer { font-variant-numeric: tabular-nums; color: hsl(var(--muted-foreground)); font-size: 13px; white-space: nowrap; padding-top: 4px; }
.log { margin: 0 10px 10px 36px; border: 1px solid hsl(var(--border)); border-radius: 8px; background: hsl(var(--card)); }
.log-head { display: flex; align-items: center; gap: 8px; padding: 4px 4px 4px 10px; border-bottom: 1px solid hsl(var(--border));
  font-size: 12px; color: hsl(var(--muted-foreground)); }
.log-head span { flex: 1; min-width: 0; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
.log pre { margin: 0; padding: 8px 10px; max-height: 260px; overflow: auto; font-size: 12px; line-height: 1.5; white-space: pre-wrap; overflow-wrap: anywhere; }
.log .l-err { color: hsl(var(--destructive-text)); }
.foot { margin-top: 16px; color: hsl(var(--muted-foreground)); font-size: 12px; text-align: center; }
.sr { position: absolute; width: 1px; height: 1px; overflow: hidden; clip: rect(0 0 0 0); }
@media (max-width: 600px) {
  .row-icons { flex-direction: column; }
  .jobs { margin-left: 0; }
  .log { margin-left: 10px; }
  .seg { margin-left: 0; width: 100%; } .seg button { flex: 1; }
}

.nav { display: inline-flex; border: 1px solid hsl(var(--border)); border-radius: 8px; overflow: hidden; margin-left: 12px; }
.nav a { padding: 4px 12px; color: inherit; text-decoration: none; font-size: 13px; }
.nav a[aria-current="page"] { background: hsl(var(--primary)); color: hsl(var(--primary-foreground)); }
body.view-tasks .container { max-width: 1320px; }
[hidden] { display: none !important; }
.t-sumrow { display: flex; align-items: center; gap: 12px; flex-wrap: wrap; margin: 0 0 12px; }
.t-summary { margin: 0; flex: 1; color: hsl(var(--muted-foreground)); font-size: 13px; }
.btn[aria-pressed="true"] { background: hsl(var(--muted)); }
.board { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 12px; align-items: start; }
.board.with-done { grid-template-columns: repeat(4, minmax(0, 1fr)); }
.col { background: hsl(var(--background)); border: 1px solid hsl(var(--border)); border-radius: var(--radius); padding: 10px; min-height: 120px; }
.col-head { display: flex; flex-wrap: wrap; align-items: baseline; gap: 2px 8px; margin: 2px 4px 10px; }
.col-head h2 { margin: 0; font-size: 13px; font-weight: 600; }
.col-head .n { color: hsl(var(--muted-foreground)); font-size: 12px; }
.col-head .hint { flex-basis: 100%; color: hsl(var(--muted-foreground)); font-size: 11px; }
.col.c-you { border-top: 3px solid hsl(var(--primary)); }
.col.c-code { border-top: 3px solid hsl(var(--primary) / .5); }
.col.c-done { border-top: 3px solid hsl(var(--ok-text)); }
.col.c-queue { border-top: 3px solid hsl(var(--muted-foreground) / .5); }
.cardk { display: block; width: 100%; text-align: left; font: inherit; color: inherit; cursor: pointer;
  background: hsl(var(--card)); border: 1px solid hsl(var(--border)); border-radius: 8px; padding: 10px 10px 9px; margin-bottom: 8px; }
.cardk:hover { border-color: hsl(var(--primary) / .6); }
.cardk[aria-expanded="true"] { border-color: hsl(var(--primary)); box-shadow: 0 0 0 1px hsl(var(--primary)); }
.cardk.is-work { border-color: hsl(var(--primary)); background: hsl(var(--primary) / .08); box-shadow: inset 3px 0 0 hsl(var(--primary)); }
.k-top { display: flex; align-items: center; gap: 6px; margin-bottom: 4px; }
.tid { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: 11px; padding: 1px 6px; border-radius: 6px; background: hsl(var(--muted)); font-weight: 600; white-space: nowrap; }
.k-sec { margin-left: auto; font-size: 11px; color: hsl(var(--muted-foreground)); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; max-width: 55%; }
.k-title { font-weight: 600; font-size: 13.5px; line-height: 1.35; overflow-wrap: anywhere; }
.k-meta { margin-top: 6px; font-size: 12px; color: hsl(var(--muted-foreground)); display: flex; flex-wrap: wrap; gap: 4px 8px; }
.k-subs { margin-top: 6px; font-size: 12px; color: hsl(var(--muted-foreground)); }
.k-subs div { white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.k-subs .ok { color: hsl(var(--ok-text)); }
.c-done .cardk { padding: 7px 10px; } .c-done .k-title { font-weight: 500; color: hsl(var(--muted-foreground)); }
.badge { display: inline-block; font-size: 11px; padding: 0 7px; border-radius: 999px; line-height: 18px; white-space: nowrap; border: 1px solid hsl(var(--border)); }
.badge.b-code { background: hsl(var(--primary)); border-color: hsl(var(--primary)); color: hsl(var(--primary-foreground)); }
.badge.b-work { border-color: hsl(var(--primary)); color: hsl(var(--primary)); font-weight: 600; }
#view-tasks code, .drawer code { font-family: ui-monospace, SFMono-Regular, Menlo, monospace; font-size: .9em; background: hsl(var(--muted)); padding: 0 4px; border-radius: 4px; }
.drawer { position: fixed; top: 48px; right: 0; bottom: 0; width: min(520px, 100vw); background: hsl(var(--card)); border-left: 1px solid hsl(var(--border));
  box-shadow: -8px 0 24px hsl(0 0% 0% / .12); overflow: auto; padding: 16px 18px 24px; z-index: 10; }
.d-head { display: flex; align-items: flex-start; gap: 8px; margin-bottom: 4px; }
.d-head h3 { margin: 0; font-size: 16px; flex: 1; }
.d-sub { color: hsl(var(--muted-foreground)); font-size: 13px; margin-bottom: 12px; }
.d-sub a, .f a { color: hsl(var(--primary)); }
.drawer dl { margin: 0; }
.f { padding: 8px 0; border-top: 1px dashed hsl(var(--border)); }
.f dt { color: hsl(var(--muted-foreground)); font-size: 12px; margin-bottom: 2px; }
.f dd { margin: 0; white-space: pre-line; overflow-wrap: anywhere; }
.f.f-dod dd { font-weight: 500; }
@media (max-width: 900px) {
  .board, .board.with-done { display: flex; overflow-x: auto; scroll-snap-type: x mandatory; padding-bottom: 6px; }
  .col { flex: 0 0 min(280px, 84%); scroll-snap-align: start; }
}
@media (max-width: 600px) { .nav { margin-left: 6px; } .brand { display: none; } #live-text { display: none; } .t-summary { flex-basis: 100%; } }
</style>
</head>
<body>
<header class="top">
  <div class="mark" aria-hidden="true">R</div><span class="brand">runboard</span>
  <nav class="nav" aria-label="Разделы"><a href="#" id="nav-runs">Прогоны</a><a href="#tasks" id="nav-tasks">Задачи</a></nav>
  <div class="top-right">
    <span class="live" id="live"><i class="live-dot"></i><span id="live-text">обновляется сама</span></span>
    <button class="icon-btn quiet" id="theme" aria-label="Тёмная тема" data-tip="Тёмная тема">
      <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M21 12.8A9 9 0 1 1 11.2 3a7 7 0 0 0 9.8 9.8z"/></svg>
    </button>
  </div>
</header>
<main class="container">
  <section class="card" id="view-runs">
    <div class="card-head">
      <h1>Прогоны</h1>
      <div class="seg" role="group" aria-label="Проект" id="projects"></div>
    </div>
    <div class="tools">
      <input class="search" id="search" placeholder="Поиск по прогону или задаче" aria-label="Поиск">
      <button class="icon-btn" id="only-fail" aria-label="Только упавшие" data-tip="Только упавшие" aria-pressed="false">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 21V4h12l-2 4 2 4H4"/></svg>
      </button>
    </div>
    <div id="runs"><p class="status-line">Загрузка…</p></div>
    <div class="foot">runboard · события из <span class="mono">~/.runboard</span> · у проекта хранятся последние 20 прогонов</div>
  </section>
  <section class="card" id="view-tasks" hidden>
    <div class="card-head">
      <h1>Задачи</h1>
      <div class="seg" role="group" aria-label="Проект" id="t-projects"></div>
    </div>
    <div class="tools">
      <input class="search" id="t-search" placeholder="Поиск по номеру, названию, файлу" aria-label="Поиск задач">
    </div>
    <div class="t-sumrow"><p class="t-summary" id="t-summary"></p><button class="btn" id="t-toggle-done" aria-pressed="false" hidden></button></div>
    <div class="board" id="board"><p class="status-line">Загрузка…</p></div>
    <div class="foot" id="t-foot"></div>
  </section>
</main>
<aside class="drawer" id="drawer" hidden aria-label="Задача"></aside>
<div class="sr" id="copy-status" aria-live="polite"></div>
<script>
const $ = id => document.getElementById(id);
const S = { data: { projects: [], runs: [] }, project: "", onlyFail: false, query: "", open: {}, openJob: null,
  log: { key: null, to: null, text: "" }, ask: null, askError: "", online: true };
const WORD_RUN = { running: "идёт", pass: "PASS", fail: "FAIL", stopped: "остановлен", broken: "оборван" };
const WORD_JOB = { wait: "ждёт", running: "идёт", pass: "PASS", fail: "FAIL", stopped: "остановлена", broken: "оборвана" };
const ORDER = { running: 0, fail: 1, stopped: 2, broken: 3, pass: 4, wait: 5 };
const esc = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const svg = d => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">${d}</svg>`;
const I_COPY = svg('<rect x="9" y="9" width="12" height="12" rx="2"/><path d="M5 15V5a2 2 0 0 1 2-2h10"/>');
const I_FILE = svg('<path d="M14 3H6v18h12V7z"/><path d="M14 3v4h4"/>');
const I_STOP = svg('<rect x="6" y="6" width="12" height="12" rx="1"/>');
const fmt = s => s == null ? "" : s >= 60 ? `${Math.floor(s / 60)} мин ${String(s % 60).padStart(2, "0")} с` : `${s} с`;
const runKey = r => `${r.project}/${r.id}`;

function when(iso) {
  if (!iso) return "";
  const d = new Date(iso), today = new Date(), y = new Date(); y.setDate(today.getDate() - 1);
  const hm = d.toLocaleTimeString("ru-RU", { hour: "2-digit", minute: "2-digit" });
  if (d.toDateString() === today.toDateString()) return `сегодня ${hm}`;
  if (d.toDateString() === y.toDateString()) return `вчера ${hm}`;
  return `${d.toLocaleDateString("ru-RU", { day: "numeric", month: "long" })} ${hm}`;
}

function matches(r) {
  if (S.onlyFail && !r.counts.fail) return false;
  if (!S.query) return true;
  const q = S.query.toLowerCase();
  return [r.name, r.desc, r.project, ...r.jobs.map(j => j.job)].some(v => String(v).toLowerCase().includes(q));
}

function runRow(r) {
  const key = runKey(r), isOpen = !!S.open[key], c = r.counts, total = r.jobs.length || 1;
  const parts = [`<span class="st-${r.status}">${WORD_RUN[r.status] || r.status}</span>`];
  if (r.jobs.length > 1) {
    parts.push(`${c.pass + c.fail + c.stopped + c.broken} из ${r.jobs.length}`, `${c.pass} PASS`);
    if (c.fail) parts.push(`<span class="st-fail">${c.fail} FAIL</span>`);
    if (r.status === "running") parts.push(`${c.running} ${c.running === 1 ? "идёт" : "идут"}`, `${c.wait} ${c.wait === 1 ? "ждёт" : "ждут"}`);
  } else if (r.status === "running" && r.jobs[0] && r.jobs[0].step) parts.push(esc(r.jobs[0].step));
  parts.push(fmt(r.seconds), r.status === "running" ? `начат ${when(r.started)}` : when(r.started));
  const seg = (n, cls) => n ? `<i class="${cls}" style="width:${n / total * 100}%"></i>` : "";
  const bar = r.status === "running" && r.jobs.length > 1
    ? `<div class="bar" aria-hidden="true">${seg(c.pass, "b-pass")}${seg(c.fail, "b-fail")}${seg(c.stopped + c.broken, "b-other")}${seg(c.running, "b-running")}</div>` : "";
  let icons = "";
  if (r.status === "running") {
    icons = S.ask === key
      ? `<div class="ask" role="group" aria-label="Остановить прогон"><span>Остановить прогон «${esc(r.name)}»?</span>
          <button class="btn btn-danger" data-stop-yes="${esc(key)}">Остановить</button>
          <button class="btn" data-stop-no="${esc(key)}" data-focus="no-${esc(key)}">Отмена</button>
          ${S.askError ? `<span class="ask-error" role="alert">${esc(S.askError)}</span>` : ""}</div>`
      : `<button class="icon-btn quiet is-danger" data-stop="${esc(key)}" data-focus="stop-${esc(key)}" aria-label="Остановить прогон" data-tip="Остановить прогон">${I_STOP}</button>`;
  }
  return `<div class="run"><div class="row">
    <button class="expand" data-run="${esc(key)}" data-focus="run-${esc(key)}" aria-expanded="${isOpen}" aria-label="${isOpen ? "Свернуть" : "Показать задачи"}">${isOpen ? "⌄" : "›"}</button>
    <div><span class="name" data-run="${esc(key)}">${esc(r.name)}</span>${r.desc ? `<span class="desc">${esc(r.desc)}</span>` : ""}
      ${S.project ? "" : `<span class="desc">· ${esc(r.project)}</span>`}
      <div class="meta">${parts.join(" · ")}</div>${bar}</div>
    <div class="row-icons">${icons}</div></div>${isOpen ? jobsBlock(r) : ""}</div>`;
}

function jobsBlock(r) {
  const list = r.jobs.filter(j => !S.onlyFail || j.status === "fail")
    .filter(j => !S.query || j.job.toLowerCase().includes(S.query.toLowerCase()) || r.name.toLowerCase().includes(S.query.toLowerCase()))
    .sort((a, b) => ORDER[a.status] - ORDER[b.status]);
  const waiting = list.filter(j => j.status === "wait"), rest = list.filter(j => j.status !== "wait");
  const w = waiting.length ? `<div class="job"><div class="row"><span></span><div><span class="job-status st-wait">${r.status === "running" ? "ждут" : "не начаты"}</span> ${waiting.length}
      <div class="meta mono">${waiting.map(j => esc(j.job)).join(", ")}</div></div><span></span></div></div>` : "";
  const body = rest.map(j => jobRow(r, j)).join("") + w;
  return `<div class="jobs">${body || `<div class="row"><span></span><span class="meta">${r.jobs.length ? "Ничего не найдено" : "Задач пока нет"}</span></div>`}</div>`;
}

function jobRow(r, j) {
  const key = `${runKey(r)}/${j.job}`, isOpen = S.openJob === key;
  const step = j.status === "fail" || j.status === "stopped" || j.status === "broken"
    ? (j.step ? `${j.status === "fail" ? "упала" : WORD_JOB[j.status]} на шаге «${esc(j.step)}»` : "") : j.status === "running" ? esc(j.step) : "";
  const docker = j.status === "running" && j.containers && j.containers.length
    ? `<div class="meta">Docker: ${j.containers.length === 1 ? "контейнер" : "контейнеры"} <span class="mono">${j.containers.map(esc).join(", ")}</span></div>` : "";
  let logBox = "";
  if (isOpen) {
    const lines = S.log.key === key ? S.log.text.split("\n") : ["Загрузка…"];
    const html = lines.map(l => /error|fail|traceback|exception/i.test(l) && !/^PASS\b|PASS$/.test(l.trim()) ? `<span class="l-err">${esc(l)}</span>` : esc(l)).join("\n");
    const href = `/log/${encodeURIComponent(r.project)}/${encodeURIComponent(r.id)}/${encodeURIComponent(j.job)}`;
    logBox = `<div class="log"><div class="log-head"><span class="mono" title="">${esc(j.log)}</span>
      <button class="icon-btn quiet" data-copy="${esc(j.log)}" data-focus="copy-${esc(key)}" aria-label="Скопировать путь к логу" data-tip="Скопировать путь к логу">${I_COPY}</button>
      <a class="icon-btn quiet" href="${href}" target="_blank" rel="noopener" aria-label="Открыть лог целиком" data-tip="Открыть лог целиком">${I_FILE}</a></div>
      <pre class="mono" id="log-pre">${html}</pre></div>`;
  }
  return `<div class="job"><div class="row">
    <button class="expand" data-job="${esc(key)}" data-focus="job-${esc(key)}" aria-expanded="${isOpen}" aria-label="${isOpen ? "Скрыть лог" : "Показать лог"}">${isOpen ? "⌄" : "›"}</button>
    <div><span class="job-status st-${j.status}">${WORD_JOB[j.status] || esc(j.status)}</span> <span class="name mono" data-job="${esc(key)}">${esc(j.job)}</span>
      ${step ? `<div class="meta">${step}</div>` : ""}${docker}</div>
    <span class="timer">${fmt(j.seconds)}</span></div>${logBox}</div>`;
}

function render() {
  // Перерисовка между нажатием и отпусканием кнопки мыши съедает щелчок — ждём отпускания.
  if (S.pressed) { S.dirty = true; return; }
  const seg = $("projects");
  const segNext = document.createElement("div");
  segNext.innerHTML = ["", ...S.data.projects].map(p => `<button aria-pressed="${p === S.project}" data-project="${esc(p)}" data-focus="p-${esc(p)}">${p ? esc(p) : "Все"}</button>`).join("");
  for (const a of [...seg.attributes]) segNext.setAttribute(a.name, a.value);
  morph(seg, segNext);
  const pre = $("log-pre");
  const stick = !pre || pre.scrollTop + pre.clientHeight >= pre.scrollHeight - 4, keep = pre ? pre.scrollTop : 0;
  const focus = document.activeElement && document.activeElement.dataset ? document.activeElement.dataset.focus : null;
  const runs = S.data.runs.filter(r => (!S.project || r.project === S.project) && matches(r));
  const active = runs.filter(r => r.status === "running"), done = runs.filter(r => r.status !== "running");
  let html = (active.length ? `<div class="group-title">Идут сейчас</div>${active.map(runRow).join("")}` : "") +
    (done.length ? `<div class="group-title">Закончились</div>${done.map(runRow).join("")}` : "");
  if (!html) html = S.data.runs.length ? `<p class="status-line">Ничего не найдено</p>`
    : `<p class="status-line">Прогонов пока нет. Запустите <span class="mono">runboard run -- &lt;команда&gt;</span>.</p>`;
  const next = document.createElement("div");
  next.innerHTML = html;
  for (const a of [...$("runs").attributes]) next.setAttribute(a.name, a.value);
  morph($("runs"), next);
  const p2 = $("log-pre");
  if (p2 && p2 !== pre) p2.scrollTop = stick ? p2.scrollHeight : keep;
  else if (p2 && stick) p2.scrollTop = p2.scrollHeight;
  if (document.activeElement === document.body) refocus(focus);
}

// Целиком innerHTML раз в секунду терял бы щелчки, наведение и фокус: меняем только то, что изменилось.
function morph(from, to) {
  for (const a of [...from.attributes]) if (!to.hasAttribute(a.name)) from.removeAttribute(a.name);
  for (const a of [...to.attributes]) if (from.getAttribute(a.name) !== a.value) from.setAttribute(a.name, a.value);
  const old = [...from.childNodes], fresh = [...to.childNodes];
  fresh.forEach((node, i) => {
    const cur = old[i];
    if (!cur) from.appendChild(node);
    else if (cur.nodeType !== node.nodeType || cur.nodeName !== node.nodeName) from.replaceChild(node, cur);
    else if (cur.nodeType === Node.ELEMENT_NODE) morph(cur, node);
    else if (cur.nodeValue !== node.nodeValue) cur.nodeValue = node.nodeValue;
  });
  for (let i = fresh.length; i < old.length; i++) old[i].remove();
}

function refocus(key) {
  if (!key) return;
  const el = [...document.querySelectorAll("[data-focus]")].find(e => e.dataset.focus === key);
  if (el) el.focus();
}

async function poll() {
  try {
    const res = await fetch(`/api/runs${S.project ? `?project=${encodeURIComponent(S.project)}` : ""}`, { cache: "no-store" });
    if (!res.ok) throw new Error(res.status);
    S.data = await res.json();
    if (S.project && !S.data.projects.includes(S.project)) S.project = "";
    if (!Object.keys(S.open).length && S.data.runs[0] && S.data.runs[0].status === "running") S.open[runKey(S.data.runs[0])] = true;
    await pollLog();
    setOnline(true);
  } catch (e) { setOnline(false); }
  render();
}

async function pollLog() {
  if (!S.openJob) return;
  const [project, run, ...rest] = S.openJob.split("/"), job = rest.join("/");
  if (S.log.key !== S.openJob) S.log = { key: S.openJob, to: null, text: "" };
  const from = S.log.to == null ? "" : `&from=${S.log.to}`;
  const res = await fetch(`/api/log?project=${encodeURIComponent(project)}&run=${encodeURIComponent(run)}&job=${encodeURIComponent(job)}${from}`, { cache: "no-store" });
  if (!res.ok) throw new Error(res.status);
  const chunk = await res.json();
  if (S.log.key !== S.openJob) return;
  if (S.log.to != null && chunk.from < S.log.to) S.log.text = "";
  S.log.text = (S.log.text + chunk.text).split("\n").slice(-2000).join("\n");
  S.log.to = chunk.to;
}

function setOnline(on) {
  S.online = on;
  $("live").classList.toggle("is-off", !on);
  $("live-text").textContent = on ? "обновляется сама" : "нет связи с runboard";
}

async function stop(key) {
  const [project, run] = key.split("/");
  try {
    const res = await fetch(`/api/runs/${encodeURIComponent(project)}/${encodeURIComponent(run)}/stop`, { method: "POST" });
    if (res.status === 202 || res.status === 409) { S.ask = null; S.askError = ""; }
    else S.askError = "Не получилось остановить: ответ " + res.status;
  } catch (e) { S.askError = "Нет связи с runboard"; }
  await poll();
  refocus(`run-${key}`);
}

document.addEventListener("click", e => {
  const t = e.target.closest("button, [data-run], [data-job]");
  if (!t) { if (S.ask) { S.ask = null; S.askError = ""; render(); } return; }
  if (t.dataset.project !== undefined) { S.project = t.dataset.project; poll(); return; }
  if (t.dataset.run) { S.open[t.dataset.run] = !S.open[t.dataset.run]; render(); return; }
  if (t.dataset.job) { S.openJob = S.openJob === t.dataset.job ? null : t.dataset.job; render(); poll(); return; }
  if (t.dataset.stop) { S.ask = t.dataset.stop; S.askError = ""; render(); refocus(`no-${S.ask}`); return; }
  if (t.dataset.stopNo) { const k = S.ask; S.ask = null; S.askError = ""; render(); refocus(`stop-${k}`); return; }
  if (t.dataset.stopYes) { stop(t.dataset.stopYes); return; }
  if (t.dataset.copy !== undefined) {
    const ok = () => { t.classList.add("is-ok"); $("copy-status").textContent = "Скопировано"; setTimeout(() => t.classList.remove("is-ok"), 2000); };
    const bad = () => { t.classList.add("is-bad"); $("copy-status").textContent = "Не скопировано"; setTimeout(() => t.classList.remove("is-bad"), 3000); };
    navigator.clipboard ? navigator.clipboard.writeText(t.dataset.copy).then(ok, bad) : bad();
    return;
  }
  if (t.id === "only-fail") { S.onlyFail = !S.onlyFail; t.setAttribute("aria-pressed", S.onlyFail); render(); return; }
  if (t.id === "theme") {
    const dark = document.documentElement.classList.toggle("theme-ink");
    localStorage.setItem("runboard-theme", dark ? "ink" : "sky");
    themeLabel();
  }
});
document.addEventListener("keydown", e => {
  if (e.key === "Escape" && S.ask) { const k = S.ask; S.ask = null; S.askError = ""; render(); refocus(`stop-${k}`); }
});
document.addEventListener("pointerdown", () => { S.pressed = true; });
document.addEventListener("pointerup", () => { S.pressed = false; if (S.dirty) { S.dirty = false; setTimeout(render); } });
document.addEventListener("pointercancel", () => { S.pressed = false; });
document.addEventListener("visibilitychange", () => { if (!document.hidden) poll(); });
$("search").addEventListener("input", e => { S.query = e.target.value.trim(); render(); });
function themeLabel() {
  const label = document.documentElement.classList.contains("theme-ink") ? "Светлая тема" : "Тёмная тема";
  $("theme").setAttribute("aria-label", label);
  $("theme").dataset.tip = label;
}
themeLabel();
poll();
setInterval(poll, 1000);

// ---- задачи (contracts.md § 6) ----
const T = { view: "runs", projects: null, project: "", data: null, raw: "", sel: null, q: "", showDone: false, error: "" };
const I_X = svg('<path d="M6 6l12 12M18 6L6 18"/>');
const md = s => esc(s).replace(/`([^`]+)`/g, "<code>$1</code>").replace(/\*\*([^*]+)\*\*/g, "<b>$1</b>");
const tday = iso => { const m = /(\d{4})-(\d\d)-(\d\d)/.exec(iso || ""); if (!m) return iso || "";
  return new Date(+m[1], m[2] - 1, +m[3]).toLocaleDateString("ru-RU", { day: "numeric", month: "short" }); };
const COLS = [
  ["queue", "Очередь", "по порядку tasks.md"],
  ["you", "Ждут вас", "нужны вы: решение, доступ, проверка"],
  ["code", "На выкатку", "код готов, ждёт выката и проверки"],
  ["done", "В проде", "закрытые, свежие сверху"],
];
const tasks = () => T.data ? T.data.tasks : [];
const tById = id => tasks().find(t => t.id === id);
const kids = id => tasks().filter(t => t.parent === id);
const thit = t => !T.q || [t.id, t.title, t.section, ...t.fields.flat()].some(v => String(v).toLowerCase().includes(T.q.toLowerCase()));

function setView() {
  T.view = location.hash === "#tasks" ? "tasks" : "runs";
  $("view-runs").hidden = T.view !== "runs";
  $("view-tasks").hidden = T.view !== "tasks";
  document.body.classList.toggle("view-tasks", T.view === "tasks");
  $("nav-runs").setAttribute("aria-current", T.view === "runs" ? "page" : "false");
  $("nav-tasks").setAttribute("aria-current", T.view === "tasks" ? "page" : "false");
  document.title = T.view === "tasks" ? "runboard — задачи" : "runboard — прогоны";
  if (T.view !== "tasks") { T.sel = null; $("drawer").hidden = true; }
  else pollTasks();
}

function card(t) {
  const k = kids(t.id), meta = [];
  if (t.work) meta.push(`<span class="badge b-work">в работе с ${tday(t.work)}</span>`);
  if (t.col === "code") meta.push(`<span class="badge b-code">код ${tday(t.code_at)}</span>`);
  if (t.col === "done" && t.done_at) meta.push(`✓ ${tday(t.done_at)}`);
  if (t.col !== "done" && t.deps && !t.deps.startsWith("—")) meta.push("после " + md(t.deps));
  const subs = k.length && t.col !== "done"
    ? `<div class="k-subs">${k.map(x => `<div class="${x.done ? "ok" : ""}">${x.done ? "✓" : "○"} ${esc(x.id.slice(t.id.length))} ${md(x.title)}</div>`).join("")}</div>`
    : k.length ? `<div class="k-meta">${k.length} подзадачи</div>` : "";
  return `<button class="cardk ${t.work ? "is-work" : ""}" data-t="${esc(t.id)}" aria-expanded="${T.sel === t.id}">
    <div class="k-top"><span class="tid">${esc(t.id)}</span><span class="k-sec" title="${esc(t.section)}">${esc(t.section.replace(/`/g, ""))}</span></div>
    <div class="k-title">${md(t.title)}</div>${meta.length ? `<div class="k-meta">${meta.join("")}</div>` : ""}${subs}</button>`;
}

function renderTasks() {
  const seg = $("t-projects");
  seg.innerHTML = (T.projects || []).length > 1
    ? T.projects.map(p => `<button aria-pressed="${p === T.project}" data-tproject="${esc(p)}">${esc(p)}</button>`).join("")
    : (T.project ? `<button aria-pressed="true">${esc(T.project)}</button>` : "");
  const toggle = $("t-toggle-done");
  if (!T.data) {
    toggle.hidden = true; $("t-summary").textContent = ""; $("t-foot").textContent = "";
    $("board").className = "board";
    $("board").innerHTML = `<p class="status-line">${T.error || "Загрузка…"}</p>`;
    $("drawer").hidden = true;
    return;
  }
  const all = tasks(), top = all.filter(t => !t.parent).filter(t => thit(t) || kids(t.id).some(thit));
  const cnt = c => all.filter(t => t.col === c && !t.parent).length, inWork = all.filter(t => t.work).length;
  $("t-summary").textContent = `В очереди ${cnt("queue")}${inWork ? ` (в работе ${inWork})` : ""} · ждут вас ${cnt("you")} · на выкатку ${cnt("code")}`;
  toggle.hidden = false;
  toggle.textContent = T.showDone ? "Скрыть «В проде»" : `Показать «В проде» · ${cnt("done")}`;
  toggle.setAttribute("aria-pressed", T.showDone);
  $("board").className = "board" + (T.showDone ? " with-done" : "");
  const scroll = $("board").scrollLeft;
  $("board").innerHTML = COLS.filter(([c]) => c !== "done" || T.showDone).map(([c, title, hint]) => {
    const list = top.filter(t => t.col === c);
    if (c === "done") list.sort((a, b) => (b.done_at || "").localeCompare(a.done_at || ""));
    if (c === "queue") list.sort((a, b) => (b.work ? 1 : 0) - (a.work ? 1 : 0));
    return `<section class="col c-${c}" aria-label="${title}"><div class="col-head"><h2>${title}</h2><span class="n">${list.length}</span><span class="hint">${hint}</span></div>
      ${list.map(card).join("") || `<p class="status-line">${T.q ? "Ничего не найдено" : "Пусто"}</p>`}</section>`;
  }).join("");
  $("board").scrollLeft = scroll;
  const src = T.data.source;
  $("t-foot").innerHTML = `из <span class="mono">${esc(src.path)}</span> · ветка ${esc(src.branch)}${src.worktree ? "" : " (последний коммит)"}${src.mtime ? ` · изменён ${when(src.mtime)}` : ""} · только просмотр — правки через Claude`;
  renderDrawer();
}

function renderDrawer() {
  const t = tById(T.sel), d = $("drawer");
  if (!t) { d.hidden = true; T.sel = null; return; }
  const order = f => /^Файлы$/.test(f) ? 1 : /^Делаем/.test(f) ? 2 : /^DoD$/.test(f) ? 3 : /^(Начато|Сделано|Код) /.test(f) ? 4 : /^(Исполнитель|Зависит от|Порядок)$/.test(f) ? 5 : 0;
  const fs = t.fields.map((f, i) => [f, i]).sort((a, b) => order(a[0][0]) - order(b[0][0]) || a[1] - b[1]).map(x => x[0]);
  const k = kids(t.id), col = COLS.find(c => c[0] === t.col)[1];
  const top = d.hidden ? 0 : d.scrollTop;
  d.hidden = false;
  d.innerHTML = `<div class="d-head"><span class="tid">${esc(t.id)}</span><h3>${md(t.title)}</h3>
      <button class="icon-btn quiet" data-copy="${esc(t.id)}" aria-label="Скопировать ${esc(t.id)}" data-tip="Скопировать ${esc(t.id)}">${I_COPY}</button>
      <button class="icon-btn quiet" id="d-close" aria-label="Закрыть" data-tip="Закрыть">${I_X}</button></div>
    <div class="d-sub">${t.work ? `в работе с ${tday(t.work)} · ` : ""}${esc(col)} · ${esc(t.section.replace(/`/g, ""))}${t.parent ? ` · часть <a href="#tasks" data-t="${esc(t.parent)}">${esc(t.parent)}</a>` : ""}</div>
    ${k.length ? `<div class="f"><dt>Подзадачи</dt><dd>${k.map(x => `${x.done ? "✓" : "○"} <a href="#tasks" data-t="${esc(x.id)}">${esc(x.id)}</a> ${md(x.title)}`).join("\n")}</dd></div>` : ""}
    <dl>${fs.map(([key, v]) => `<div class="f ${key === "DoD" ? "f-dod" : ""}"><dt>${esc(key || "Описание")}</dt><dd>${md(v)}</dd></div>`).join("")}</dl>`;
  d.scrollTop = top;
}

async function pollTasks() {
  if (T.view !== "tasks" || document.hidden) return;
  try {
    if (T.projects === null) {
      const res = await fetch("/api/tasks/projects", { cache: "no-store" });
      T.projects = (await res.json()).projects;
      if (!T.project) T.project = T.projects.includes(S.project) ? S.project : (T.projects[0] || "");
    }
    if (!T.project) {
      T.data = null; T.error = `Проектов с задачами нет. Подключите: <span class="mono">runboard.py tasks add &lt;папка проекта&gt;</span>`;
      return renderTasks();
    }
    const res = await fetch(`/api/tasks?project=${encodeURIComponent(T.project)}`, { cache: "no-store" });
    const raw = await res.text();
    if (raw === T.raw) return;
    T.raw = raw;
    if (!res.ok) { T.data = null; T.error = res.status === 404 ? `Файл задач проекта ${esc(T.project)} не найден.` : `Ответ ${res.status}`; }
    else { T.data = JSON.parse(raw); T.error = ""; }
  } catch (e) { T.raw = ""; if (!T.data) T.error = "Нет связи с runboard"; }
  renderTasks();
}

document.addEventListener("click", e => {
  const nav = e.target.closest("#nav-runs, #nav-tasks");
  if (nav) { e.preventDefault(); history.pushState(null, "", nav.id === "nav-tasks" ? "#tasks" : location.pathname); setView(); return; }
  if (T.view !== "tasks") return;
  const t = e.target.closest("[data-t]");
  if (t) { e.preventDefault(); T.sel = T.sel === t.dataset.t && t.classList.contains("cardk") ? null : t.dataset.t; renderTasks(); return; }
  const p = e.target.closest("[data-tproject]");
  if (p) { T.project = p.dataset.tproject; T.raw = ""; T.data = null; T.sel = null; renderTasks(); pollTasks(); return; }
  if (e.target.closest("#d-close")) { const id = T.sel; T.sel = null; renderTasks(); const c = [...document.querySelectorAll(".cardk")].find(x => x.dataset.t === id); if (c) c.focus(); return; }
  if (e.target.closest("#t-toggle-done")) { T.showDone = !T.showDone; renderTasks(); }
});
document.addEventListener("keydown", e => {
  if (e.key === "Escape" && T.view === "tasks" && T.sel) { const id = T.sel; T.sel = null; renderTasks(); const c = [...document.querySelectorAll(".cardk")].find(x => x.dataset.t === id); if (c) c.focus(); }
});
$("t-search").addEventListener("input", e => { T.q = e.target.value.trim(); renderTasks(); });
window.addEventListener("popstate", setView);
document.addEventListener("visibilitychange", () => { if (!document.hidden) pollTasks(); });
setView();
setInterval(pollTasks, 3000);
</script>
</body>
</html>
"""


if __name__ == "__main__":
    sys.exit(main())
