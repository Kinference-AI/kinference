"""A minimal chat client for an Anthropic-style or OpenAI-style endpoint.

The client authenticates with a GitHub Actions OIDC token. The token
expires within minutes, so the client fetches it lazily and fetches a
new one when the endpoint answers 401.

The conversation is kept in a neutral form and converted per route:
`{"role": "user", "text"}`, `{"role": "assistant", "text", "calls"}` and
`{"role": "tool", "results", "text"}`, where a call is `{"id", "name",
"input"}` and a result is `{"id", "content", "is_error"}`.
"""

import json
import time
import urllib.error
import urllib.parse
import urllib.request

ROUTES = {"anthropic": "/v1/messages", "openai": "/v1/chat/completions"}
TIMEOUT = 600
RETRIES = 2


class ApiError(Exception):
    def __init__(self, status):
        super().__init__(f"model API returned {status}")
        self.status = status


class Unreachable(Exception):
    pass


class TokenError(Exception):
    pass


def github_oidc_token(env, audience):
    """Requests an OIDC token from the runner. The job needs `id-token: write`."""
    url, bearer = env.get("ACTIONS_ID_TOKEN_REQUEST_URL"), env.get("ACTIONS_ID_TOKEN_REQUEST_TOKEN")
    if not url or not bearer:
        raise TokenError("no OIDC token request URL; the job needs the id-token: write permission")
    req = urllib.request.Request(
        f"{url}&audience={urllib.parse.quote(audience, safe='')}",
        headers={"Authorization": f"Bearer {bearer}"},
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.load(resp)["value"]
    except (urllib.error.URLError, OSError, KeyError, ValueError) as err:
        raise TokenError(f"OIDC token request failed: {err}") from None


def _post(url, headers, body):
    """Returns (status, parsed JSON or None)."""
    req = urllib.request.Request(url, data=json.dumps(body).encode(), headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT) as resp:
            return resp.status, json.load(resp)
    except urllib.error.HTTPError as err:
        return err.code, None
    except (urllib.error.URLError, OSError, ValueError) as err:
        raise Unreachable(str(err)) from None


class Reply:
    def __init__(self, text, calls, stop, usage):
        self.text = text
        self.calls = calls
        # One of "end", "tool_use", "max_tokens", "refusal" or "pause".
        self.stop = stop
        # Keys "uncached", "cache_write", "cache_read" and "output".
        self.usage = usage


def _anthropic_body(model, max_tokens, system, messages, tools, no_tools):
    out = []
    for m in messages:
        if m["role"] == "user":
            out.append({"role": "user", "content": m["text"]})
        elif m["role"] == "assistant":
            blocks = [{"type": "text", "text": m["text"]}] if m["text"] else []
            blocks += [{"type": "tool_use", "id": c["id"], "name": c["name"], "input": c["input"]} for c in m["calls"]]
            out.append({"role": "assistant", "content": blocks})
        else:
            blocks = [
                {"type": "tool_result", "tool_use_id": r["id"], "content": r["content"], "is_error": r["is_error"]}
                for r in m["results"]
            ]
            if m.get("text"):
                blocks.append({"type": "text", "text": m["text"]})
            out.append({"role": "user", "content": blocks})
    body = {
        "model": model,
        "max_tokens": max_tokens,
        "system": system,
        "messages": out,
        "tools": [{k: t[k] for k in ("name", "description", "input_schema")} for t in tools],
    }
    if no_tools:
        body["tool_choice"] = {"type": "none"}
    return body


def _anthropic_reply(data):
    content = data.get("content") or []
    text = "".join(b.get("text", "") for b in content if b.get("type") == "text")
    calls = [{"id": b["id"], "name": b["name"], "input": b.get("input") or {}} for b in content if b.get("type") == "tool_use"]
    stop = {"max_tokens": "max_tokens", "refusal": "refusal", "pause_turn": "pause"}.get(data.get("stop_reason"))
    u = data.get("usage") or {}
    usage = {
        "uncached": u.get("input_tokens") or 0,
        "cache_write": u.get("cache_creation_input_tokens") or 0,
        "cache_read": u.get("cache_read_input_tokens") or 0,
        "output": u.get("output_tokens") or 0,
    }
    return Reply(text, calls, stop or ("tool_use" if calls else "end"), usage)


def _openai_body(model, max_tokens, system, messages, tools, no_tools):
    out = [{"role": "system", "content": system}]
    for m in messages:
        if m["role"] == "user":
            out.append({"role": "user", "content": m["text"]})
        elif m["role"] == "assistant":
            msg = {"role": "assistant", "content": m["text"] or None}
            if m["calls"]:
                msg["tool_calls"] = [
                    {"id": c["id"], "type": "function", "function": {"name": c["name"], "arguments": json.dumps(c["input"])}}
                    for c in m["calls"]
                ]
            out.append(msg)
        else:
            out += [{"role": "tool", "tool_call_id": r["id"], "content": r["content"]} for r in m["results"]]
            if m.get("text"):
                out.append({"role": "user", "content": m["text"]})
    body = {
        "model": model,
        "max_completion_tokens": max_tokens,
        "messages": out,
        "tools": [
            {"type": "function", "function": {"name": t["name"], "description": t["description"], "parameters": t["input_schema"]}}
            for t in tools
        ],
    }
    if no_tools:
        body["tool_choice"] = "none"
    return body


def _openai_reply(data):
    choice = (data.get("choices") or [{}])[0]
    msg = choice.get("message") or {}
    calls = []
    for c in msg.get("tool_calls") or []:
        fn = c.get("function") or {}
        try:
            args = json.loads(fn.get("arguments") or "{}")
        except ValueError:
            # The tool runner reports a non-dict input back to the model as an error.
            args = fn.get("arguments")
        calls.append({"id": c.get("id"), "name": fn.get("name"), "input": args})
    stop = {"length": "max_tokens", "content_filter": "refusal"}.get(choice.get("finish_reason"))
    u = data.get("usage") or {}
    cached = (u.get("prompt_tokens_details") or {}).get("cached_tokens") or 0
    usage = {
        "uncached": (u.get("prompt_tokens") or 0) - cached,
        "cache_write": 0,
        "cache_read": cached,
        "output": u.get("completion_tokens") or 0,
    }
    return Reply(msg.get("content") or "", calls, stop or ("tool_use" if calls else "end"), usage)


class Client:
    def __init__(self, url, api, model, token, post=_post, sleep=time.sleep):
        """`token` is a function that returns a fresh bearer token."""
        if api not in ROUTES:
            raise ValueError(f"route style must be one of {', '.join(ROUTES)}, not {api!r}")
        self.url = url.rstrip("/") + ROUTES[api]
        self.api = api
        self.model = model
        self._token = token
        self._bearer = None
        self._post = post
        self._sleep = sleep

    def _headers(self):
        h = {"Content-Type": "application/json", "Authorization": f"Bearer {self._bearer}"}
        if self.api == "anthropic":
            h["anthropic-version"] = "2023-06-01"
        return h

    def _send(self, body):
        refreshed = False
        attempt = 0
        while True:
            try:
                if self._bearer is None:
                    self._bearer = self._token()
                status, data = self._post(self.url, self._headers(), body)
            except (Unreachable, TokenError):
                if attempt >= RETRIES:
                    raise
                status, data = None, None
            if status == 401 and not refreshed:
                self._bearer, refreshed = None, True
                continue
            if status is not None and status < 300:
                if data is None:
                    raise ApiError(status)
                return data
            if (status is not None and status != 429 and status < 500) or attempt >= RETRIES:
                raise ApiError(status)
            attempt += 1
            self._sleep(2**attempt)

    def chat(self, system, messages, tools, max_tokens, no_tools=False):
        build, parse = (_anthropic_body, _anthropic_reply) if self.api == "anthropic" else (_openai_body, _openai_reply)
        return parse(self._send(build(self.model, max_tokens, system, messages, tools, no_tools)))
