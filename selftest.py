#!/usr/bin/env python3
"""Самопроверка runboard: запускать `python3 -B selftest.py`, всё во временном RUNBOARD_HOME."""
from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
TOOL = [sys.executable, "-B", str(HERE / "runboard.py")]


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def http(port, path, method="GET", origin=None, host=None):
    req = urllib.request.Request(f"http://127.0.0.1:{port}{path}", method=method, data=b"" if method == "POST" else None)
    if origin:
        req.add_header("Origin", origin)
    if host:
        req.add_header("Host", host)
    try:
        with urllib.request.urlopen(req, timeout=5) as res:
            body = res.read()
            return res.status, json.loads(body) if res.headers.get_content_type() == "application/json" else body
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


def wait_for(check, what, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        value = check()
        if value:
            return value
        time.sleep(0.2)
    raise AssertionError(f"не дождались: {what}")


def runs(port, project):
    return http(port, f"/api/runs?project={project}")[1]["runs"]


def write_events(path: Path, events):
    path.mkdir(parents=True, exist_ok=True)
    with open(path / "events.jsonl", "w", encoding="utf-8") as handle:
        for event in events:
            handle.write(json.dumps({"t": "2026-12-07T10:00:00+01:00", **event}, ensure_ascii=False) + "\n")


SAMPLE_TASKS = """# Задачи

## Новое

- [ ] T-10 — Доска задач
      Файлы: `runboard.py`
      Начато 2026-12-10: макет принят
      Делаем: колонки
      - очередь
      1. ждут
      DoD: всё видно
      Исполнитель: главный цикл
      Зависит от: —

- [ ] T-11 — Проверка на проде
      Описание без ключа, с `кодом`: и двоеточием
      Исполнитель: владелец, проверка — главный цикл
      Зависит от: T-10

## Прод

- [ ] T-12 — Исправление
      Код 2026-12-09: готово
      Исполнитель: главный цикл

- [x] T-13 — Большая задача
      Исполнитель: главный цикл

- [x] T-13.1 — Часть один
      Сделано 2026-12-08: да

- [ ] T-13.2 — Часть два
      Начато 2026-12-09: идёт

- [ ] T-14 — Без полей
"""


def git_in(cwd, *args):
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *args], cwd=cwd, check=True, capture_output=True)


def check_tasks(port, home, env):
    repo = home / "repo"
    (repo / "docs" / "pipeline").mkdir(parents=True)
    git_in(repo, "init", "-q", "-b", "main")
    (repo / "README").write_text("x\n")
    git_in(repo, "add", ".")
    git_in(repo, "commit", "-qm", "init")
    git_in(repo, "branch", "develop")
    wt = home / "wt"
    git_in(repo, "worktree", "add", "-q", str(wt), "develop")
    (wt / "docs" / "pipeline" / "tasks.md").parent.mkdir(parents=True, exist_ok=True)
    (wt / "docs" / "pipeline" / "tasks.md").write_text(SAMPLE_TASKS, encoding="utf-8")
    out = subprocess.run([*TOOL, "tasks", "add", str(wt), "--project", "board"], env=env, capture_output=True, text=True, check=True)
    assert "задач 7" in out.stdout, out.stdout
    assert json.loads((home / "projects.json").read_text())["board"]["root"] == str(repo.resolve()), "root — основной репозиторий"
    assert "board" in http(port, "/api/tasks/projects")[1]["projects"]

    status, data = http(port, "/api/tasks?project=board")
    assert status == 200, status
    t = {x["id"]: x for x in data["tasks"]}
    assert data["source"]["worktree"] == str(wt.resolve()) and data["source"]["branch"] == "develop", data["source"]
    assert [x["col"] for x in data["tasks"]] == ["queue", "you", "code", "done", "done", "queue", "queue"], [x["col"] for x in data["tasks"]]
    assert t["T-10"]["work"] == "2026-12-10" and t["T-10"]["section"] == "Новое"
    assert dict(t["T-10"]["fields"])["Делаем"] == "колонки\n- очередь\n1. ждут", t["T-10"]["fields"]
    assert t["T-11"]["fields"][0] == ["", "Описание без ключа, с `кодом`: и двоеточием"], t["T-11"]["fields"]
    assert t["T-11"]["deps"] == "T-10" and t["T-11"]["work"] == ""
    assert t["T-12"]["code_at"] == "2026-12-09" and t["T-12"]["work"] == ""
    assert t["T-13.1"]["parent"] == "T-13" and t["T-13.2"]["parent"] == "T-13" and t["T-13"]["parent"] is None
    assert t["T-13"]["done_at"] == "2026-12-08" and t["T-13.2"]["work"] == "2026-12-09"
    assert t["T-14"]["fields"] == [] and t["T-14"]["col"] == "queue"
    print("Задачи: разбор tasks.md — поля, списки, описание, колонки, «в работе», подзадачи и даты: PASS")

    (wt / "docs" / "pipeline" / "tasks.md").write_text(SAMPLE_TASKS.replace("- [ ] T-12", "- [x] T-12"), encoding="utf-8")
    assert {x["id"]: x["col"] for x in http(port, "/api/tasks?project=board")[1]["tasks"]}["T-12"] == "done"
    git_in(wt, "add", ".")
    git_in(wt, "commit", "-qm", "tasks")
    git_in(repo, "worktree", "remove", "--force", str(wt))
    status, data = http(port, "/api/tasks?project=board")
    assert status == 200 and data["source"]["worktree"] is None and len(data["tasks"]) == 7, (status, data.get("source"))
    print("Задачи: правка в worktree видна сразу; без worktree — из последнего коммита ветки: PASS")

    assert http(port, "/api/tasks?project=nope")[0] == 404
    assert http(port, "/api/tasks?project=..")[0] == 404
    subprocess.run([*TOOL, "tasks", "add", str(repo), "--project", "empty", "--branch", "nobranch"], env=env, capture_output=True, check=True)
    status, body = http(port, "/api/tasks?project=empty")
    assert status == 404 and b"no_tasks" in body, (status, body)
    print("Задачи: неизвестный проект и нет файла — 404: PASS")


def main():
    home = Path(tempfile.mkdtemp(prefix="runboard-selftest-"))
    env = dict(os.environ, RUNBOARD_HOME=str(home))
    port = free_port()
    origin = f"http://localhost:{port}"
    server = None
    try:
        # Хранение: 25 законченных прогонов, при запуске serve остаются 20 новых.
        for i in range(25):
            write_events(home / "keep" / f"20261201-1000{i:02d}-aaaa",
                         [{"ev": "run.start", "name": "old", "jobs": [], "pid": 1}, {"ev": "run.end", "status": "pass", "seconds": 1}])
        dead = subprocess.Popen(["true"]); dead.wait()
        write_events(home / "demo" / "20261207-090000-dead",
                     [{"ev": "run.start", "name": "broken", "jobs": ["a", "b"], "pid": dead.pid},
                      {"ev": "job.start", "job": "a"}, {"ev": "job.step", "job": "a", "text": "шаг"}])

        server = subprocess.Popen([*TOOL, "serve", "--port", str(port)], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        wait_for(lambda: _ok(port), "serve отвечает")
        status, page = http(port, "/")
        assert status == 200 and b"runboard" in page, status
        kept = sorted(p.name for p in (home / "keep").iterdir())
        assert len(kept) == 20 and kept[0].startswith("20261201-100005"), kept[:2]
        print("serve: страница отдаётся; из 25 законченных прогонов остались 20 новых: PASS")

        broken = runs(port, "demo")[0]
        assert broken["status"] == "broken" and [j["status"] for j in broken["jobs"]] == ["broken", "wait"], broken
        print("Оборванный прогон (процесса нет, run.end нет) — «broken», начатая задача тоже: PASS")

        # Прогон из 3 задач, который пишет события сам, как многозадачный раннер.
        project_run = home / "proj" / "20261207-100000-abcd"
        write_events(project_run, [{"ev": "run.start", "name": "run_all", "desc": "develop · abc1234", "jobs": ["one", "two", "three"], "pid": os.getpid()},
                                   {"ev": "job.start", "job": "one"}, {"ev": "job.end", "job": "one", "status": "pass", "seconds": 3, "exit": 0},
                                   {"ev": "job.start", "job": "two"}, {"ev": "job.step", "job": "two", "text": "проверки API"},
                                   {"ev": "job.end", "job": "two", "status": "fail", "seconds": 4, "exit": 1},
                                   {"ev": "job.start", "job": "three"}, {"ev": "job.step", "job": "three", "text": "сборка образа"}])
        run = runs(port, "proj")[0]
        assert run["status"] == "running" and run["counts"]["pass"] == 1 and run["counts"]["fail"] == 1 and run["counts"]["running"] == 1, run
        assert [j["step"] for j in run["jobs"]] == ["", "проверки API", "сборка образа"], run["jobs"]
        print("Прогон проекта по событиям: pass, fail с шагом, идущая задача с шагом: PASS")

        # Обёртка: pass и fail, шаги по маркеру, лог по ходу.
        ok = subprocess.run([*TOOL, "run", "--project", "wrap", "--name", "ok", "--", sys.executable, "-c",
                             "print('##[step] сборка'); print('готово')"], env=env, capture_output=True, text=True)
        assert ok.returncode == 0 and "готово" in ok.stdout, ok
        bad = subprocess.run([*TOOL, "run", "--project", "wrap", "--name", "bad", "--", sys.executable, "-c", "import sys; print('падаю'); sys.exit(3)"],
                             env=env, capture_output=True, text=True)
        assert bad.returncode == 3, bad.returncode
        by_name = {r["name"]: r for r in runs(port, "wrap")}
        assert by_name["ok"]["status"] == "pass" and by_name["ok"]["jobs"][0]["step"] == "сборка", by_name["ok"]
        assert by_name["bad"]["status"] == "fail" and by_name["bad"]["jobs"][0]["exit"] == 3 and by_name["bad"]["jobs"][0]["step"] == "падаю", by_name["bad"]
        print("runboard run: код выхода команды, PASS/FAIL, шаг по ##[step] и по последней строке: PASS")

        # Остановка со странички: идущая команда, лог читается кусками по ходу.
        slow = subprocess.Popen([*TOOL, "run", "--project", "wrap", "--name", "slow", "--", sys.executable, "-u", "-c",
                                 "import time\nfor i in range(600):\n    print('строка', i, flush=True); time.sleep(0.05)"],
                                env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        live = wait_for(lambda: next((r for r in runs(port, "wrap") if r["name"] == "slow" and r["status"] == "running"), None), "slow идёт")
        key = f"/api/runs/wrap/{live['id']}/stop"
        first = wait_for(lambda: (lambda c: c if c["text"] else None)(http(port, f"/api/log?project=wrap&run={live['id']}&job=slow")[1]), "лог пишется")
        time.sleep(0.5)
        more = http(port, f"/api/log?project=wrap&run={live['id']}&job=slow&from={first['to']}")[1]
        assert more["from"] == first["to"] and more["to"] > first["to"] and more["text"].startswith("строка"), more
        print("Лог: хвост, потом кусок с from — пишется во время работы: PASS")

        assert http(port, key, "POST")[0] == 403
        assert http(port, key, "POST", origin="http://evil.example")[0] == 403
        assert http(port, "/api/runs/wrap/../stop", "POST", origin=origin)[0] in (400, 404)
        assert http(port, "/api/log?project=wrap&run=..&job=slow")[0] == 400
        assert http(port, "/log/wrap/../slow")[0] == 400
        print("POST без Origin и с чужим Origin — 403, «..» в пути — 400: PASS")

        log_url = f"/api/log?project=wrap&run={live['id']}&job=slow"
        assert http(port, log_url, host="evil.example")[0] == 403
        assert http(port, log_url, host=f"evil.example:{port}")[0] == 403
        assert http(port, "/", host="evil.example")[0] == 403
        assert http(port, key, "POST", origin=origin, host="evil.example")[0] == 403
        assert http(port, log_url, host=f"localhost:{port}")[0] == 200
        assert http(port, log_url, host=f"127.0.0.1:{port}")[0] == 200
        print("Чужой Host (DNS-rebinding) — 403 на GET и POST, localhost и 127.0.0.1 — 200: PASS")

        assert http(port, key, "POST", origin=origin)[0] == 202
        slow.wait(timeout=15)
        stopped = wait_for(lambda: next((r for r in runs(port, "wrap") if r["id"] == live["id"] and r["status"] != "running"), None), "slow остановлен")
        assert stopped["status"] == "stopped" and stopped["jobs"][0]["status"] == "stopped", stopped
        assert http(port, key, "POST", origin=origin)[0] == 409
        print("Остановка со странички: 202, прогон и задача — stopped, повтор — 409: PASS")

        check_tasks(port, home, env)
    finally:
        if server:
            server.send_signal(signal.SIGINT)
            try:
                server.wait(timeout=5)
            except subprocess.TimeoutExpired:
                server.kill()
        shutil.rmtree(home, ignore_errors=True)
    print("selftest: PASS")


def _ok(port):
    try:
        return http(port, "/api/runs")[0] == 200
    except OSError:
        return False


if __name__ == "__main__":
    main()
