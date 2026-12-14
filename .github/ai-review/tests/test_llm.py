import unittest

from aireview import llm
from aireview.tools import DEFINITIONS


class FakeEndpoint:
    def __init__(self, replies):
        self.replies = list(replies)
        self.requests = []

    def __call__(self, url, headers, body):
        self.requests.append((url, headers, body))
        reply = self.replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        return reply


class Tokens:
    def __init__(self):
        self.issued = 0

    def __call__(self):
        self.issued += 1
        return f"t{self.issued}"


ANTHROPIC_OK = (200, {"content": [{"type": "text", "text": "{}"}], "stop_reason": "end_turn", "usage": {"input_tokens": 3, "output_tokens": 1}})
OPENAI_OK = (200, {"choices": [{"message": {"content": "{}"}, "finish_reason": "stop"}], "usage": {"prompt_tokens": 3, "completion_tokens": 1}})


def client(api, replies, tokens=None):
    post = FakeEndpoint(replies)
    c = llm.Client("https://model.test/", api, "m", tokens or Tokens(), post=post, sleep=lambda _: None)
    return c, post


class ClientTest(unittest.TestCase):
    def test_fetches_the_token_lazily_and_reuses_it(self):
        tokens = Tokens()
        c, post = client("anthropic", [ANTHROPIC_OK, ANTHROPIC_OK], tokens)
        self.assertEqual(tokens.issued, 0)
        c.chat("s", [{"role": "user", "text": "hi"}], DEFINITIONS, 10)
        c.chat("s", [{"role": "user", "text": "hi"}], DEFINITIONS, 10)
        self.assertEqual(tokens.issued, 1)
        self.assertEqual(post.requests[0][0], "https://model.test/v1/messages")
        self.assertEqual(post.requests[1][1]["Authorization"], "Bearer t1")

    def test_fetches_a_new_token_after_a_401(self):
        tokens = Tokens()
        c, post = client("openai", [(401, None), OPENAI_OK], tokens)
        reply = c.chat("s", [{"role": "user", "text": "hi"}], DEFINITIONS, 10)
        self.assertEqual(reply.text, "{}")
        self.assertEqual([r[1]["Authorization"] for r in post.requests], ["Bearer t1", "Bearer t2"])

    def test_gives_up_after_a_second_401(self):
        c, _ = client("openai", [(401, None), (401, None)])
        with self.assertRaises(llm.ApiError) as ctx:
            c.chat("s", [{"role": "user", "text": "hi"}], DEFINITIONS, 10)
        self.assertEqual(ctx.exception.status, 401)

    def test_retries_overload_but_not_a_bad_request(self):
        c, post = client("anthropic", [(529, None), llm.Unreachable("reset"), ANTHROPIC_OK])
        c.chat("s", [{"role": "user", "text": "hi"}], DEFINITIONS, 10)
        self.assertEqual(len(post.requests), 3)
        c, post = client("anthropic", [(400, None)])
        with self.assertRaises(llm.ApiError):
            c.chat("s", [{"role": "user", "text": "hi"}], DEFINITIONS, 10)
        self.assertEqual(len(post.requests), 1)

    def test_retries_a_failed_token_request(self):
        issued = []

        def flaky():
            issued.append(None)
            if len(issued) == 1:
                raise llm.TokenError("OIDC token request failed: reset")
            return "t"

        c, post = client("anthropic", [ANTHROPIC_OK], flaky)
        c.chat("s", [{"role": "user", "text": "hi"}], DEFINITIONS, 10)
        self.assertEqual(len(issued), 2)
        self.assertEqual(post.requests[0][1]["Authorization"], "Bearer t")

    def test_raises_a_token_error_when_the_token_never_comes(self):
        def broken():
            raise llm.TokenError("no OIDC token request URL")

        c, post = client("openai", [], broken)
        with self.assertRaises(llm.TokenError):
            c.chat("s", [{"role": "user", "text": "hi"}], DEFINITIONS, 10)
        self.assertEqual(post.requests, [])

    def test_oidc_token_needs_the_request_url(self):
        with self.assertRaises(llm.TokenError):
            llm.github_oidc_token({}, "aud")

    def test_rejects_an_unknown_route_style(self):
        with self.assertRaises(ValueError):
            llm.Client("https://model.test", "gemini", "m", Tokens())


HISTORY = [
    {"role": "user", "text": "review"},
    {"role": "assistant", "text": "", "calls": [{"id": "c1", "name": "list_dir", "input": {"path": "."}}]},
    {"role": "tool", "results": [{"id": "c1", "content": "src/", "is_error": False}], "text": "budget spent"},
]


class AnthropicTest(unittest.TestCase):
    def test_converts_the_history(self):
        c, post = client("anthropic", [ANTHROPIC_OK])
        c.chat("sys", HISTORY, DEFINITIONS, 10, no_tools=True)
        body = post.requests[0][2]
        self.assertEqual(body["system"], "sys")
        self.assertEqual(body["tool_choice"], {"type": "none"})
        self.assertEqual(body["messages"][1]["content"], [{"type": "tool_use", "id": "c1", "name": "list_dir", "input": {"path": "."}}])
        self.assertEqual(body["messages"][2]["content"][0]["tool_use_id"], "c1")
        self.assertEqual(body["messages"][2]["content"][1], {"type": "text", "text": "budget spent"})
        self.assertNotIn("strict", body["tools"][0])

    def test_parses_tool_calls_and_usage(self):
        data = {
            "content": [{"type": "text", "text": "look"}, {"type": "tool_use", "id": "c1", "name": "grep", "input": {"pattern": "x"}}],
            "stop_reason": "tool_use",
            "usage": {"input_tokens": 5, "cache_read_input_tokens": 7, "output_tokens": 2},
        }
        c, _ = client("anthropic", [(200, data)])
        reply = c.chat("s", HISTORY[:1], DEFINITIONS, 10)
        self.assertEqual(reply.stop, "tool_use")
        self.assertEqual(reply.calls, [{"id": "c1", "name": "grep", "input": {"pattern": "x"}}])
        self.assertEqual(reply.usage, {"uncached": 5, "cache_write": 0, "cache_read": 7, "output": 2})


class OpenAITest(unittest.TestCase):
    def test_converts_the_history(self):
        c, post = client("openai", [OPENAI_OK])
        c.chat("sys", HISTORY, DEFINITIONS, 10, no_tools=True)
        url, _, body = post.requests[0]
        self.assertEqual(url, "https://model.test/v1/chat/completions")
        self.assertEqual(body["tool_choice"], "none")
        self.assertEqual(body["messages"][0], {"role": "system", "content": "sys"})
        self.assertEqual(body["messages"][2]["tool_calls"][0]["function"], {"name": "list_dir", "arguments": '{"path": "."}'})
        self.assertEqual(body["messages"][3], {"role": "tool", "tool_call_id": "c1", "content": "src/"})
        self.assertEqual(body["messages"][4], {"role": "user", "content": "budget spent"})
        self.assertEqual(body["tools"][0]["function"]["name"], "read_file")

    def test_parses_tool_calls_and_usage(self):
        data = {
            "choices": [
                {
                    "message": {"content": None, "tool_calls": [{"id": "c1", "function": {"name": "grep", "arguments": '{"pattern": "x"}'}}]},
                    "finish_reason": "tool_calls",
                }
            ],
            "usage": {"prompt_tokens": 10, "completion_tokens": 2, "prompt_tokens_details": {"cached_tokens": 4}},
        }
        c, _ = client("openai", [(200, data)])
        reply = c.chat("s", HISTORY[:1], DEFINITIONS, 10)
        self.assertEqual(reply.stop, "tool_use")
        self.assertEqual(reply.calls, [{"id": "c1", "name": "grep", "input": {"pattern": "x"}}])
        self.assertEqual(reply.usage, {"uncached": 6, "cache_write": 0, "cache_read": 4, "output": 2})

    def test_maps_length_to_max_tokens(self):
        c, _ = client("openai", [(200, {"choices": [{"message": {"content": "{"}, "finish_reason": "length"}]})])
        self.assertEqual(c.chat("s", HISTORY[:1], DEFINITIONS, 10).stop, "max_tokens")


if __name__ == "__main__":
    unittest.main()
