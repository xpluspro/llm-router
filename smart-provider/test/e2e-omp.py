#!/usr/bin/env python3
"""Real omp TUI acceptance test. No node_modules in the installed extension:
    python3 test/e2e-omp.py [CASE ...]
Only loopback upstreams, dummy credentials, a private tmux socket, and a temporary HOME are used.
"""

import argparse
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import threading
import time


ROOT = Path(__file__).resolve().parents[1]


@dataclass
class Reply:
    channel: str
    action: str
    text: str = ""
    retry_after: int | None = None


class Relay(ThreadingHTTPServer):
    def __init__(self):
        super().__init__(("127.0.0.1", 0), Handler)
        self.plan = deque()
        self.seen = []
        self.errors = []
        self.lock = threading.Lock()
        self.handling = threading.Event()
        self.disconnected = threading.Event()

    def check(self):
        with self.lock:
            if self.errors or self.plan:
                raise AssertionError(f"wire errors={self.errors}, missing={list(self.plan)}, seen={self.seen}")


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *_):
        pass

    def do_GET(self):
        # The host also probes unrelated local service discovery endpoints.
        if self.path == "/api/usage/token":
            self.send_response(301)
            self.send_header("Location", "/api/usage/token/")
            self.send_header("Content-Length", "0")
            self.end_headers()
            return
        if self.path != "/api/usage/token/":
            self.send_error(404)
            return
        if (self.headers.get("Accept") != "application/json"
                or self.headers.get("User-Agent") != "omp-smart-provider/0.1"
                or self.headers.get("Authorization") not in self.server.balance_auth):
            self.server.errors.append(f"unexpected balance request: {self.path}")
            self.send_error(400)
            return
        body = json.dumps({"data": {"total_available": 3920000}}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        server = self.server
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        channel = request["model"]
        with server.lock:
            server.seen.append((channel, time.monotonic()))
            reply = server.plan.popleft() if server.plan else None
            issue = None
            if not reply or reply.channel != channel:
                issue = f"expected {reply}, got {server.seen[-1]}; calls={server.seen}"
            elif self.headers.get("Authorization") != "Bearer local-" + ("primary" if channel == "alias" else channel):
                issue = f"wrong credential for {channel}"
            if issue:
                server.errors.append(issue)
        try:
            if issue:
                self.send_error(400, "Unexpected E2E request")
                return
            if reply.action == "disconnect":
                self.close_connection = True
                return  # Drop the socket before sending any HTTP response.
            if reply.action in ("balance", "quota", "rate"):
                code = {"balance": "insufficient_balance", "quota": "quota_exceeded", "rate": "rate_limit_exceeded"}[reply.action]
                body = json.dumps({"error": {"message": "request rejected", "code": code}}).encode()
                self.send_response(429)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                if reply.retry_after is not None:
                    self.send_header("Retry-After", str(reply.retry_after))
                self.end_headers()
                self.wfile.write(body)
                return
            if reply.action == "hold":
                server.handling.set()
                self.connection.settimeout(26)
                try:
                    if self.connection.recv(1) == b"":
                        server.disconnected.set()
                except ConnectionResetError:
                    server.disconnected.set()
                return
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.end_headers()

            def event(payload):
                self.wfile.write(f"data: {json.dumps(payload)}\n\n".encode())
                self.wfile.flush()

            def chunk(delta, finish=None):
                event({"id": "chatcmpl-e2e", "object": "chat.completion.chunk", "created": 1, "model": channel,
                       "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]})

            chunk({"role": "assistant"})
            if reply.text:
                chunk({"content": reply.text})
            if reply.action == "error":
                event({"error": {"message": "E2E upstream stream broke", "type": "server_error"}})
            else:
                chunk({}, "stop")
            self.wfile.write(b"data: [DONE]\n\n")
        except (BrokenPipeError, ConnectionResetError):
            pass  # Cancellation can close the connection.


class TUI:
    def __init__(self, tmp, env, name, server):
        self.tmp, self.env, self.name, self.server = tmp, env, name, server

    def tmux(self, *args, data=None, check=True):
        p = subprocess.run(["tmux", "-S", str(self.tmp / "tmux.sock"), "-f", "/dev/null", *args],
                           input=data, text=True, capture_output=True, env=self.env, check=False, timeout=8)
        if check and p.returncode:
            raise RuntimeError(f"tmux {args[0]}: {p.stderr.strip()}")
        return p.stdout

    def screen(self):
        return self.tmux("capture-pane", "-p", "-J", "-t", self.name, "-S", "-")

    def until(self, predicate, description, timeout=12):
        deadline = time.monotonic() + timeout
        while True:
            text = self.screen()
            if self.server.errors:
                raise AssertionError(f"wire: {self.server.errors}")
            if predicate(text):
                return text
            if time.monotonic() >= deadline:
                raise AssertionError(f"{self.name}: waiting for {description}; wire={self.server.seen}\n{text[-5000:]}")
            time.sleep(0.06)

    def see(self, text, timeout=12):
        return self.until(lambda screen: text in screen, repr(text), timeout)

    def send(self, line):
        # A bracketed paste avoids completion accepting just the command name instead of its arguments.
        self.tmux("load-buffer", "-", data=line)
        self.tmux("paste-buffer", "-p", "-d", "-t", self.name)
        self.tmux("send-keys", "-t", self.name, "Enter")

    def panel(self, pattern, actions=()):
        self.send("/router")
        self.see("· 下次 ")
        for key, expected in actions:
            self.tmux("send-keys", "-t", self.name, *key.split())
            self.see(expected)
        self.until(lambda screen: re.search(pattern, screen), pattern)
        self.tmux("send-keys", "-t", self.name, "Escape")
        self.until(lambda screen: "· 下次 " not in screen and "会话用量" not in screen, "panel closed")

    def turn(self, prompt, marker):
        self.send(prompt)
        self.see(marker)

    def start(self, model):
        command = [shutil.which("omp"), "--model", "router/" + model, "--offline", "--no-session", "--no-title",
                   "--no-skills", "--no-rules", "--no-context-files", "--no-lsp", "--tools", "read", "--motion", "none",
                   "--thinking", "off", "--system-prompt", "Reply briefly. This is a local acceptance test."]
        self.tmux("new-session", "-d", "-s", self.name, "-c", str(self.tmp / "work"), "-x", "220", "-y", "55", *command)
        self.tmux("set-option", "-s", "escape-time", "0")
        self.see("Router · 待出流", timeout=25)


def balance(ui, relay):
    relay.plan.extend([Reply("primary", "balance"), Reply("backup", "ok", "B1-FALLBACK"),
                       Reply("backup", "ok", "B2-STILL-BACKUP")])
    ui.panel(r"1\s+primary\s+就绪", [("BTab", "本会话暂无路由请求"), ("Enter Right Space Down Tab", "下次 primary")])
    ui.panel(r"余额刷新冷却中", [("R", "余额更新完成 · 成功 2 · 失败 0"), ("R", "余额刷新冷却中")])
    ui.panel(r"自动续跑\s+‹ 关闭", [("Tab Down Down Down Down Left", "60 秒"), ("Down Left Left", "关闭")])
    prefs = ui.tmp / "agent/extensions/smart-provider/.router-preferences.json"
    assert json.loads(prefs.read_text()) == {"idleMs": 60000, "resumeLimit": 0}
    ui.panel(r"已停用", [("Enter", "已停用")])
    ui.panel(r"1\s+primary\s+就绪", [("Enter", "下次 primary")])
    ui.panel(r"2\s+primary", [("Right", "下次 alias")])
    ui.panel(r"2\s+primary\s+已停用", [("Down Enter", "已停用"),
        ("Tab Down Down Down Down Down Down Down Enter", "确认重新发现"),
        ("Enter", "已重新加载静态配置"), ("Tab Tab", "输入渠道名筛选")])
    ui.panel(r"2\s+primary\s+就绪", [("Down Enter", "下次 alias")])
    ui.panel(r"1\s+primary", [("Down Left", "下次 primary")])
    ui.turn("First request", "B1-FALLBACK")
    ui.until(lambda s: any("backup $7.84 1次/" in line and "primary 余额不足" in line for line in s.splitlines()), "balance and actual output together in footer")
    ui.panel(r"(?s)请求占比.*?backup / balance\s+请求 1\s+已出流 1", [("Tab", "低速降级"), ("Tab", "请求占比")])
    ui.turn("Try again", "B2-STILL-BACKUP")
    ui.panel(r"1\s+primary\s+就绪", [("Enter", "下次 primary")])
    relay.plan.append(Reply("primary", "ok", "B3-RECOVERED"))
    ui.turn("Try after top up", "B3-RECOVERED")


def limits(ui, relay):
    delay = 3
    relay.plan.extend([Reply("primary", "rate", retry_after=delay), Reply("backup", "quota", retry_after=42)])
    ui.turn("Run until all routes are unavailable", "无可用渠道")
    screen = ui.screen()
    if not re.search(r"primary 限流 [1-3]s 后可重试", screen) or not re.search(r"backup 额度受限 4[0-2]s 后可重试", screen):
        raise AssertionError("missing per-channel reason/deadline: " + screen[-3500:])
    ui.send("Retry during cooldown")
    ui.until(lambda s: s.count("无可用渠道") >= 2, "second exhausted turn without another upstream call")
    time.sleep(max(0, relay.seen[0][1] + delay + .15 - time.monotonic()))
    relay.plan.append(Reply("primary", "ok", "L1-RESTORED"))
    ui.turn("Try after Retry-After", "L1-RESTORED")


def precommit(ui, relay):
    relay.plan.extend([Reply("primary", "empty"), Reply("middle", "error"), Reply("backup", "ok", "P1-SURVIVED")])
    ui.turn("An empty stop then stream error must fail over", "P1-SURVIVED")
    ui.see("backup $7.84 1次/")
    ui.panel(r"(?s)1\s+primary\s+冷却.*?2\s+middle\s+冷却")


def postcommit(ui, relay):
    relay.plan.append(Reply("primary", "error", "C1-PARTIAL"))
    ui.turn("Fail after content", "E2E upstream stream broke")
    ui.see("primary $7.84 1次/")
    ui.panel(r"1\s+primary\s+冷却")


def cancel(ui, relay):
    relay.plan.extend([Reply("primary", "hold"), Reply("primary", "ok", "X1-SAME-CHANNEL")])
    ui.send("Cancel my first request")
    if not relay.handling.wait(6):
        raise AssertionError("initial request never reached relay")
    ui.tmux("send-keys", "-t", ui.name, "Escape")
    if not relay.disconnected.wait(6):
        raise AssertionError("Escape did not cancel the upstream request\n" + ui.screen()[-3500:])
    # Escape restores the cancelled prompt in the editor. Clear it before pasting a command.
    ui.until(lambda s: "Working…" not in s, "idle editor after Escape")
    ui.tmux("send-keys", "-t", ui.name, "C-u")
    ui.panel(r"1\s+primary\s+就绪")
    ui.turn("Continue on the same healthy channel", "X1-SAME-CHANNEL")


def offline(ui, relay):
    relay.plan.extend(Reply(channel, "disconnect") for channel in ("primary", "middle", "backup"))
    relay.plan.append(Reply("primary", "ok", "ONLINE-AGAIN"))
    ui.turn("Network unavailable", "ONLINE-AGAIN")


CASES = {f.__name__: f for f in (balance, limits, precommit, postcommit, cancel, offline)}


@contextmanager
def isolated(case):
    with tempfile.TemporaryDirectory(prefix="router-e2e-") as directory, Relay() as relay:
        tmp = Path(directory)
        home, work, agent = tmp / "home", tmp / "work", tmp / "agent"
        home.mkdir()
        work.mkdir()
        extension = agent / "extensions" / "smart-provider"
        extension.mkdir(parents=True)
        for file in ("index.ts", "package.json"):
            shutil.copy2(ROOT / file, extension / file)
        shutil.copytree(ROOT / "src", extension / "src")
        ids = ["primary", "backup"]
        if case == "balance":
            ids.insert(1, "alias")
        elif case in ("precommit", "offline"):
            ids.insert(1, "middle")
        channels = [{"id": ch, "protocol": "openai", "baseUrl": f"http://127.0.0.1:{relay.server_port}/v1",
                     "apiKeyEnv": "E2E_" + ("primary" if ch == "alias" else ch).upper(), "upstreamModel": ch} for ch in ids]
        model = {"channels": channels, "contextWindow": 200000, "maxTokens": 256}
        (extension / "channels.json").write_text(json.dumps({"models": {case: model}}))
        (agent / "config.yml").write_text(json.dumps({"retry": {"enabled": False, "modelFallback": False}, "autoResume": False,
            "composer": {"predictions": False},
            "modelRoles": {role: f"router/{case}" for role in ("default", "smol", "slow", "plan")}}))
        env = {"PATH": os.environ["PATH"], "HOME": str(home), "PI_CODING_AGENT_DIR": str(agent), "LANG": "C.UTF-8",
               "OMP_SKIP_SETUP": "1",
               "SHELL": "/bin/sh", "TERM": "xterm-256color", "NO_PROXY": "127.0.0.1,localhost",
               "HTTP_PROXY": "http://127.0.0.1:1", "HTTPS_PROXY": "http://127.0.0.1:1"}
        env.update({ch["apiKeyEnv"]: "local-" + ch["apiKeyEnv"][4:].lower() for ch in channels})
        relay.balance_auth = {"Bearer " + env[ch["apiKeyEnv"]] for ch in channels}
        thread = threading.Thread(target=relay.serve_forever, daemon=True)
        thread.start()
        ui = TUI(tmp, env, case, relay)
        try:
            ui.start(case)
            yield ui, relay
            relay.check()
        finally:
            ui.tmux("kill-server", check=False)
            relay.shutdown()
            thread.join()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("cases", metavar="CASE", nargs="*", help=", ".join(CASES))
    args = parser.parse_args()
    if not all(shutil.which(x) for x in ("tmux", "omp")):
        parser.error("requires tmux and omp on PATH")
    for case in args.cases or CASES:
        if case not in CASES:
            parser.error("unknown case: " + case)
        with isolated(case) as (ui, relay):
            CASES[case](ui, relay)
        print(f"PASS {case}", flush=True)


if __name__ == "__main__":
    main()
