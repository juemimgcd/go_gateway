"""Run against a configured gateway with DEMO_GATEWAY_KEY and GATEWAY_ORIGIN."""
import json
import os
from uuid import uuid4

from openai import OpenAI

client = OpenAI(base_url=os.environ["GATEWAY_ORIGIN"] + "/v1",
                api_key=os.environ["DEMO_GATEWAY_KEY"], timeout=200, max_retries=0)
schema = {"type": "object", "properties": {}, "additionalProperties": False}
function = {"name": "get_label", "description": "Read a local example label", "parameters": schema}


def tool_result(name, arguments):
    if name != "get_label" or json.loads(arguments) != {}:
        raise ValueError("unexpected tool or parameters")
    return "example"


def chat(stream):
    headers = {"X-Run-ID": str(uuid4())}
    alias = os.getenv("CHAT_MODEL", "general-chat")
    history = [{"role": "user", "content": "Call get_label, then tell me its result."}]
    request = dict(model=alias, messages=history, tools=[{"type": "function", "function": function}],
                   extra_headers=headers)
    choice = {"type": "function", "function": {"name": "get_label"}}
    if stream:
        with client.chat.completions.stream(**request, tool_choice=choice) as events:
            events.until_done()
            first = events.get_final_completion()
    else:
        first = client.chat.completions.create(**request, tool_choice=choice)
    message = first.choices[0].message
    if first.choices[0].finish_reason != "tool_calls" or not message.tool_calls:
        raise ValueError("expected complete client tool calls")
    history.append(message.model_dump(include={"role", "content", "refusal", "tool_calls"}, exclude_none=True))
    for call in message.tool_calls:
        history.append({"role": "tool", "tool_call_id": call.id,
                        "content": tool_result(call.function.name, call.function.arguments)})
    final = client.chat.completions.create(**request, tool_choice="none")
    print(final.choices[0].message.content)


def responses(stream):
    headers = {"X-Run-ID": str(uuid4())}
    history = [{"role": "user", "content": "Call get_label, then tell me its result."}]
    request = dict(model=os.getenv("RESPONSES_MODEL", "general-response"), input=history,
                   tools=[{"type": "function", **function}], extra_headers=headers, store=False)
    if os.getenv("RESPONSES_REASONING") == "1":
        request["include"] = ["reasoning.encrypted_content"]
    first = client.responses.create(**request, stream=stream,
                                    tool_choice={"type": "function", "name": "get_label"})
    if stream:
        with first as events:
            for event in events:
                if event.type == "response.cancelled":
                    raise ValueError("Tool response was cancelled by the provider")
                if event.type in ("response.completed", "response.failed", "response.incomplete"):
                    first = event.response
                    break
                if event.type == "error":
                    raise ValueError(f"Responses stream error: {event.code}: {event.message}")
            else:
                raise ValueError("Responses stream ended before a terminal event")
    if first.status != "completed":
        detail = first.error or first.incomplete_details
        raise ValueError(f"Tool response ended with {first.status}: {detail}")
    history.extend(item.model_dump(exclude_none=True) for item in first.output)
    calls = [item for item in first.output if item.type == "function_call"]
    if not calls:
        raise ValueError("expected a function call")
    for call in calls:
        history.append({"type": "function_call_output", "call_id": call.call_id,
                        "output": tool_result(call.name, call.arguments)})
    print(client.responses.create(**request, tool_choice="none").output_text)


if __name__ == "__main__":
    for streaming in (False, True):
        chat(streaming)
        responses(streaming)
