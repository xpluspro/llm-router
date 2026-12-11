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
    probe: bool = False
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

    def do_POST(self):
        server = self.server
        request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        channel = request["model"]
        content = next((m["content"] for m in reversed(request["messages"]) if m["role"] == "user"), "")
        last_user = content if isinstance(content, str) else "".join(b.get("text", "") for b in content)
        probe = re.fullmatch(r"Reply OK: [0-9a-f]{4}", last_user) is not None
        with server.lock:
            server.seen.append((channel, probe, time.monotonic(), last_user[:100]))
            reply = server.plan.popleft() if server.plan else None
            issue = None
            if not reply or (reply.channel, reply.probe) != (channel, probe):
                issue = f"expected {reply}, got {server.seen[-1]}; calls={server.seen}"
            elif self.headers.get("Authorization") != "Bearer local-" + ("primary" if channel == "alias" else channel):
                issue = f"wrong credential for {channel}"
            elif probe and (request.get("max_completion_tokens", request.get("max_tokens")) != 5 or request.get("tools")):
                issue = "manual/automatic probe carried the wrong output cap or tools"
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
            if reply.action in ("hold", "stall-headers", "stall-content"):
                if reply.action == "stall-content":
                    self.send_response(200)
                    self.send_header("Content-Type", "text/event-stream")
                    self.end_headers()
                    self.wfile.write(b": connected\n\n")
                    self.wfile.flush()
                server.handling.set()
                self.connection.settimeout(26)
                try:
                    if self.connection.recv(1) == b"":
                        server.disconnected.set()
                except ConnectionResetError:
                    server.disconnected.set()
                return
            if reply.action == "delayed-ok":
                time.sleep(1.5)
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
            pass  # Cancellation and successful early probe termination close the connection.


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

    def command(self, command, pattern):
        count = len(re.findall(pattern, self.screen()))
        self.send(command)
        self.until(lambda screen: len(re.findall(pattern, screen)) > count, f"{command}: {pattern}")

    def turn(self, prompt, marker):
        self.send(prompt)
        self.see(marker)

    def start(self, model):
        command = [shutil.which("omp"), "--model", "router/" + model, "--offline", "--no-session", "--no-title",
                   "--no-skills", "--no-rules", "--no-context-files", "--no-lsp", "--tools", "read", "--motion", "none",
                   "--thinking", "off", "--system-prompt", "Reply briefly. This is a local acceptance test."]
        self.tmux("new-session", "-d", "-s", self.name, "-c", str(self.tmp / "work"), "-x", "220", "-y", "55", *command)
        self.tmux("set-option", "-s", "escape-time", "0")
        self.see("尚未出流", timeout=25)


def balance(ui, relay):
    relay.plan.extend([Reply("primary", "balance"), Reply("backup", "ok", "B1-FALLBACK"),
                       Reply("backup", "ok", "B2-STILL-BACKUP"), Reply("primary", "balance", probe=True),
                       Reply("backup", "ok", "B3-STILL-BACKUP"), Reply("primary", "ok", "OK", probe=True),
                       Reply("primary", "ok", "B4-RECOVERED")])
    # Each slash alias must render the actual per-channel table, not send an LLM prompt.
    for command in ("/router", "/router status", "/router-status"):
        ui.command(command, r"1\s+primary\s+就绪")
    ui.turn("First request", "B1-FALLBACK")
    ui.until(lambda s: any("最近出流 backup" in line and "primary 余额不足" in line for line in s.splitlines()), "balance and actual output together in footer")
    ui.command("/router status", r"2\s+alias\s+余额不足")
    ui.turn("Try again", "B2-STILL-BACKUP")
    ui.command("/router recover primary", "仍暂停：复检未通过")
    ui.turn("Try after failed check", "B3-STILL-BACKUP")
    ui.command("/router recover primary", "余额复检通过，已恢复")
    ui.turn("Try after top up", "B4-RECOVERED")


def limits(ui, relay):
    delay = 3
    relay.plan.extend([Reply("primary", "rate", retry_after=delay), Reply("backup", "quota", retry_after=42),
                       Reply("primary", "ok", "OK", probe=True), Reply("primary", "ok", "L1-RESTORED")])
    ui.turn("Run until all routes are unavailable", "无可用渠道")
    screen = ui.screen()
    if not re.search(r"primary 限流 [1-3]s 后可重试", screen) or not re.search(r"backup 额度受限 4[0-2]s 后可重试", screen):
        raise AssertionError("missing per-channel reason/deadline: " + screen[-3500:])
    ui.send("Retry during cooldown")
    ui.until(lambda s: s.count("无可用渠道") >= 2, "second exhausted turn without another upstream call")
    time.sleep(max(0, relay.seen[0][2] + delay + .15 - time.monotonic()))
    ui.turn("Try after Retry-After", "L1-RESTORED")


def precommit(ui, relay):
    relay.plan.extend([Reply("primary", "empty"), Reply("middle", "error"), Reply("backup", "ok", "P1-SURVIVED")])
    ui.turn("An empty stop then stream error must fail over", "P1-SURVIVED")
    ui.see("最近出流 backup")
    ui.command("/router status", r"2\s+middle\s+就绪")


def postcommit(ui, relay):
    relay.plan.append(Reply("primary", "error", "C1-PARTIAL"))
    ui.turn("Fail after content", "E2E upstream stream broke")
    ui.see("最近出流 primary")
    ui.command("/router status", r"1\s+primary\s+就绪")


def cancel(ui, relay):
    relay.plan.extend([Reply("primary", "hold"), Reply("primary", "ok", "X1-SAME-CHANNEL")])
    ui.send("Cancel my first request")
    if not relay.handling.wait(6):
        raise AssertionError("initial request never reached relay")
    ui.tmux("send-keys", "-t", ui.name, "Escape")
    if not relay.disconnected.wait(6):
        raise AssertionError("Escape did not cancel the upstream request\n" + ui.screen()[-3500:])
    ui.command("/router status", r"1\s+primary\s+就绪")
    ui.turn("Continue on the same healthy channel", "X1-SAME-CHANNEL")


def deadlines(ui, relay):
    relay.plan.extend([Reply("primary", "stall-headers"), Reply("middle", "stall-content"), Reply("backup", "ok", "D1-FINISHED")])
    ui.send("Test independent deadlines")
    ui.see("D1-FINISHED", timeout=38)
    header, content, backup = (call[2] for call in relay.seen)
    assert 9 <= content - header < 14, f"header timeout: {content - header:.1f}s"
    assert 19 <= backup - content < 25, f"first-content timeout: {backup - content:.1f}s"


def sticky(ui, relay):
    relay.plan.extend([Reply("primary", "rate", retry_after=0), Reply("backup", "ok", "S1-BOUND"),
                       Reply("backup", "ok", "S2-STAYED")])
    ui.turn("Acknowledge the following context: " + "routed context " * 2600, "S1-BOUND")
    ui.see("会话绑定 backup")
    ui.turn("Continue on the bound channel", "S2-STAYED")


def offline(ui, relay):
    relay.plan.extend(Reply(channel, "disconnect") for channel in ("primary", "middle", "backup"))
    relay.plan.append(Reply("primary", "ok", "ONLINE-AGAIN"))
    ui.turn("Network unavailable", "未熔断")
    ui.command("/router status", r"3\s+backup\s+就绪")
    ui.turn("Network restored", "ONLINE-AGAIN")


def adaptive(ui, relay):
    relay.plan.extend([Reply("primary", "stall-headers"), Reply("primary", "delayed-ok", "LONGER-DEADLINE-WORKED")])
    ui.turn("Wait for my only channel", "LONGER-DEADLINE-WORKED")
    ui.command("/router status", r"1\s+primary\s+就绪")


CASES = {f.__name__: f for f in (balance, limits, precommit, postcommit, cancel, sticky, deadlines, offline, adaptive)}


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
        elif case in ("precommit", "deadlines", "offline"):
            ids.insert(1, "middle")
        channels = [{"id": ch, "protocol": "openai", "baseUrl": f"http://127.0.0.1:{relay.server_port}/v1",
                     "apiKeyEnv": "E2E_" + ("primary" if ch == "alias" else ch).upper(), "upstreamModel": ch} for ch in ids]
        if case == "adaptive":
            channels = [dict(channels[0], headerTimeoutMs=1000)]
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
