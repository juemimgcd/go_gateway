"""Exercise the installed SDKs over loopback against the gateway executable."""
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
from threading import Event, Thread
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.request import Request, urlopen
from urllib.error import HTTPError
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
CHAT = "/v1/chat/completions"
RESPONSES = "/v1/responses"
MESSAGES = "/v1/messages"


class Upstream(BaseHTTPRequestHandler):
    calls = []
    failures = []
    cancelled = Event()

    def log_message(self, *args):
        pass

    def do_POST(self):
        try:
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert body["model"].startswith("REPLACE_WITH_VERIFIED_"), body["model"]
            assert self.headers["Content-Encoding"] is None
            assert self.headers["Accept-Encoding"] == "identity"
            if self.path == MESSAGES:
                assert self.headers["x-api-key"] == "mock-anthropic"
                assert self.headers["anthropic-version"] == "2023-06-01"
                assert self.headers["Authorization"] is None
            else:
                assert self.headers["Authorization"] == "Bearer mock-openai"
            streamed = body.get("stream", False)
            self.calls.append((self.path, streamed))
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream" if streamed else "application/json")
            self.end_headers()
            if self.path == CHAT:
                self.chat(body, streamed)
            elif self.path == RESPONSES:
                self.response_api(body, streamed)
            elif self.path == MESSAGES:
                self.messages(body, streamed)
            else:
                raise ValueError(self.path)
        except Exception as error:
            self.failures.append(repr(error))
            raise

    def emit(self, value, streamed=False, name=None):
        payload = json.dumps(value)
        if streamed:
            prefix = f"event: {name}\n" if name else ""
            payload = f"{prefix}data: {payload}\n\n"
        self.wfile.write(payload.encode())
        self.wfile.flush()

    def chat(self, body, stream):
        history = body["messages"]
        if history[0].get("content") == "cancel-stream":
            chunk = {"id":"cancel","object":"chat.completion.chunk","created":1,"model":body["model"],
                     "choices":[{"index":0,"delta":{"content":"x" * 1024},"finish_reason":None}]}
            try:
                for _ in range(100):
                    self.emit(chunk, True)
                    time.sleep(0.02)
            except (BrokenPipeError, ConnectionResetError):
                self.cancelled.set()
            return
        use_tool = isinstance(body.get("tool_choice"), dict)
        if len(history) > 1:
            assert history[-1]["tool_call_id"] == "chat-call" and history[-1]["content"] == "example"
        message = {"role": "assistant", "content": None if use_tool else "hello"}
        if use_tool:
            message["tool_calls"] = [{"id": "chat-call", "type": "function",
                                      "function": {"name": "get_label", "arguments": "{}"}}]
        finish = "tool_calls" if use_tool else "stop"
        base = {"id": "chat-id", "created": 1, "model": body["model"],
                "object": "chat.completion.chunk" if stream else "chat.completion"}
        if not stream:
            self.emit({**base, "choices": [{"index": 0, "message": message, "finish_reason": finish}]})
            return
        if use_tool:
            message["tool_calls"][0]["index"] = 0
        self.emit({**base, "choices": [{"index": 0, "delta": message, "finish_reason": None}]}, True)
        self.emit({**base, "choices": [{"index": 0, "delta": {}, "finish_reason": finish}]}, True)
        self.wfile.write(b"data: [DONE]\n\n")

    def response_api(self, body, stream):
        assert body["store"] is False
        if isinstance(body.get("tool_choice"), dict):
            reasoning = {"type": "reasoning", "id": "rs-id", "summary": []}
            if "reasoning.encrypted_content" in body.get("include", []):
                reasoning["encrypted_content"] = "mock-signed-history"
            output = [reasoning,
                      {"type": "function_call", "id": "item-id", "call_id": "rsp-call",
                       "name": "get_label", "arguments": "{}", "status": "completed"}]
        else:
            if isinstance(body["input"], list) and len(body["input"]) > 1:
                assert body["input"][-3]["encrypted_content"] == "mock-signed-history"
                assert body["input"][-2]["id"] == "item-id"
                assert body["input"][-1]["call_id"] == "rsp-call" and body["input"][-1]["output"] == "example"
            output = [{"type": "message", "id": "msg-id", "role": "assistant", "status": "completed",
                       "content": [{"type": "output_text", "text": "hello", "annotations": []}]}]
        final = {"id": "response-id", "object": "response", "created_at": 1, "status": "completed",
                 "model": body["model"], "output": output, "usage": {"input_tokens": 4, "output_tokens": 2}}
        if stream:
            event = "response.completed"
            self.emit({"type": event, "sequence_number": 1, "response": final}, True, event)
        else:
            self.emit(final)

    def messages(self, body, stream):
        use_tools = body.get("tool_choice", {}).get("type") == "any"
        if len(body["messages"]) > 1:
            results = body["messages"][-1]["content"]
            assert [(b["tool_use_id"], b["content"]) for b in results] == [("t0", "example"), ("t1", "blue")]
        content = ([{"type": "tool_use", "id": f"t{i}", "name": t["name"], "input": {}}
                    for i, t in enumerate(body["tools"])] if use_tools else [{"type": "text", "text": "hello"}])
        stop = "tool_use" if use_tools else "end_turn"
        usage = {"input_tokens": 4, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 2,
                 "output_tokens": 3}
        message = {"id": "msg-id", "type": "message", "role": "assistant", "model": body["model"],
                   "content": content, "stop_reason": stop, "stop_sequence": None, "usage": usage}
        if not stream:
            self.emit(message)
            return

        def event(kind, **data):
            self.emit({"type": kind, **data}, True, kind)

        event("message_start", message={**message, "content": [], "stop_reason": None,
                                         "usage": {**usage, "output_tokens": 0}})
        for i, block in enumerate(content):
            event("content_block_start", index=i, content_block=block)
            if block["type"] == "tool_use":
                for fragment in ["{", "}"]:
                    event("content_block_delta", index=i, delta={"type": "input_json_delta", "partial_json": fragment})
            event("content_block_stop", index=i)
        event("message_delta", delta={"stop_reason": stop, "stop_sequence": None}, usage={"output_tokens": 3})
        event("message_stop")


def main():
    binary = Path(sys.argv[1]).resolve()
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), Upstream)
    Thread(target=upstream.serve_forever, daemon=True).start()
    with tempfile.TemporaryDirectory() as tmp, socket.socket() as port:
        port.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{port.getsockname()[1]}"
        port.close()
        origin = "http://" + address
        provider = f"http://127.0.0.1:{upstream.server_port}"
        cfg = (ROOT / "config.example.yaml").read_text().replace("127.0.0.1:8080", address)
        prefix, responses = cfg.split("  - model: general-response", 1)
        responses, suffix = responses.split("  - model: claude-text", 1)
        responses = responses.replace("streaming, function_calling]", "streaming, function_calling, reasoning_passthrough]")
        cfg = prefix + "  - model: general-response" + responses + "  - model: claude-text" + suffix
        cfg = cfg.replace("gateway_keys:", """  - id: test-other
    allowed_models: [general-response]
    limits: {max_active_handlers: 2, max_inflight: 1, requests_per_minute: 30}
gateway_keys:
  - id: test-second-key
    application_id: test-other
    secret_env: TEST_SECOND_GATEWAY_KEY
    enabled: true
    scopes: ["inference:invoke", "usage:read"]
""")
        cfg = cfg.replace('base_url: "https://api.openai.com/v1"', f'allow_local_http: true\n    base_url: "{provider}/v1"')
        cfg = cfg.replace('base_url: "https://api.anthropic.com"', f'allow_local_http: true\n    base_url: "{provider}"')
        config = Path(tmp, "config.yaml")
        config.write_text(cfg)
        env = {**os.environ, "GATEWAY_DATABASE_URL": os.environ["TEST_DATABASE_URL"],
               "DEMO_GATEWAY_KEY": "mock-app", "GATEWAY_ADMIN_READ_KEY": "mock-admin",
               "OPENAI_UPSTREAM_KEY": "mock-openai", "ANTHROPIC_UPSTREAM_KEY": "mock-anthropic",
               "GATEWAY_ORIGIN": origin, "RESPONSES_REASONING": "1", "TEST_SECOND_GATEWAY_KEY": "mock-second"}
        subprocess.run([binary, "migrate", "-config", config], env=env, check=True)
        process = subprocess.Popen([binary, "serve", "-config", config], env=env)
        try:
            for _ in range(100):
                try:
                    with urlopen(origin + "/healthz", timeout=1):
                        break
                except OSError:
                    if process.poll() is not None:
                        raise RuntimeError("gateway exited during startup")
                    time.sleep(0.05)
            for script in ["openai_client.py", "messages_client.py"]:
                subprocess.run([sys.executable, ROOT / "examples/python" / script], env=env, check=True, timeout=30)
            subprocess.run(["npm", "start", "--silent"], cwd=ROOT / "examples/typescript",
                           env=env, check=True, timeout=30)
            subprocess.run(["sh", ROOT / "examples/http.sh"], env=env, check=True, timeout=15)
            assert not Upstream.failures, Upstream.failures
            assert len(Upstream.calls) == 17, Upstream.calls
            for path in (CHAT, RESPONSES, MESSAGES):
                assert (path, True) in Upstream.calls and (path, False) in Upstream.calls
            subprocess.run(["npm", "start", "--silent", "--", "--cancel"],
                           cwd=ROOT / "examples/typescript", env=env, check=True, timeout=15)
            assert Upstream.cancelled.wait(3), "SDK abort did not reach the upstream socket"
            run_id = str(uuid4())

            def query(path, key, body=None):
                raw = json.dumps(body).encode() if body is not None else None
                req = Request(origin + path, data=raw, headers={"Authorization": "Bearer " + key,
                              "X-Run-ID": run_id, "X-Application-ID": "test-other",
                              "Content-Type": "application/json"})
                try:
                    result = urlopen(req, timeout=3)
                except HTTPError as error:
                    result = error
                with result:
                    return result.status, json.load(result), result.headers.get("X-Request-ID")

            keys = ["mock-app", "mock-second"]
            ids = [query(RESPONSES, key, {"input": "hello", "model": "general-response"})[2] for key in keys]
            for i, key in enumerate(keys):
                run_path = "/gateway/v1/runs/" + run_id + "/usage?application_id=test-other"
                for _ in range(60):
                    status, summary, _ = query(run_path, key)
                    if status == 200:
                        break
                    time.sleep(.05)
                assert summary["requests"] == summary["attempts"] == 1, summary
                assert query("/gateway/v1/requests/" + ids[1-i], key)[0] == 404
                _, detail, _ = query("/gateway/v1/requests/" + ids[i], key)
                assert detail["application_id"] == ["demo-app", "test-other"][i]
                assert "pricing_snapshot" not in detail["attempts"][0]
            assert query("/internal/runs/" + run_id + "/usage", "mock-admin")[0] == 400
            assert len(Upstream.calls) == 20 and not Upstream.failures, Upstream.calls
            print("PASS: 20 loopback generations, SDK cancel, three protocols, two SQL-isolated applications.")
        finally:
            process.terminate()
            process.wait(timeout=40)
            upstream.shutdown()
            upstream.server_close()


if __name__ == "__main__":
    main()
