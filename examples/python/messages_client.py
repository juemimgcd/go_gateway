"""Two client-side tools and full inline Messages history."""
import os
from uuid import uuid4

from anthropic import Anthropic

client = Anthropic(base_url=os.environ["GATEWAY_ORIGIN"], api_key=os.environ["DEMO_GATEWAY_KEY"],
                   max_retries=0, timeout=200, default_headers={"anthropic-version": "2023-06-01"})
values = {"get_label": "example", "get_color": "blue"}
tools = [{"name": name, "description": "Read the local " + name[4:],
          "input_schema": {"type": "object", "properties": {}, "additionalProperties": False}} for name in values]


def messages(stream):
    history = [{"role": "user", "content": "Use both tools, then report their values."}]
    request = dict(model=os.getenv("MESSAGES_MODEL", "claude-text"), max_tokens=256,
                   messages=history, tools=tools, extra_headers={"X-Run-ID": str(uuid4())})
    if stream:
        with client.messages.stream(**request, tool_choice={"type": "any"}) as events:
            first = events.get_final_message()
    else:
        first = client.messages.create(**request, tool_choice={"type": "any"})
    if first.stop_reason != "tool_use":
        raise ValueError("expected a complete tool request")
    history.append({"role": "assistant", "content": [b.model_dump(exclude_none=True) for b in first.content]})
    results = []
    for block in first.content:
        if block.type != "tool_use":
            continue
        if block.name not in values or block.input != {}:
            raise ValueError(f"Unsupported tool or arguments for call {block.id} ({block.name})")
        results.append({"type": "tool_result", "tool_use_id": block.id, "content": values[block.name]})
    if not results:
        raise ValueError("no supported tool call")
    history.append({"role": "user", "content": results})
    final = client.messages.create(**request, tool_choice={"type": "none"})
    print(final.content, final.usage)


if __name__ == "__main__":
    messages(False)
    messages(True)
