#!/usr/bin/env python3
"""Retire the former Game subscription without deleting its queue or messages."""
import base64
import json
import os
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import Request, urlopen


def main():
    base = os.environ.get("MGMT_URL", "http://127.0.0.1:" + os.environ.get("MGMT_PORT", "15672"))
    user = os.environ.get("RABBITMQ_USER", "demo")
    password = os.environ.get("RABBITMQ_PASS", "demo")
    auth = base64.b64encode(f"{user}:{password}".encode()).decode()

    def request(path, method="GET"):
        req = Request(base + path, method=method, headers={"Authorization": "Basic " + auth})
        with urlopen(req, timeout=10) as response:
            return response.read()

    try:
        bindings = json.loads(request("/api/exchanges/%2F/academic.events/bindings/source"))
    except HTTPError as error:
        if error.code == 404:
            return
        raise
    for binding in bindings:
        if binding.get("destination") == "game.events" and binding.get("destination_type") == "queue":
            key = quote(binding["properties_key"], safe="")
            request("/api/bindings/%2F/e/academic.events/q/game.events/" + key, "DELETE")
            print("Đã ngừng binding Game cũ; giữ nguyên queue và thông điệp lịch sử.")


if __name__ == "__main__":
    main()
