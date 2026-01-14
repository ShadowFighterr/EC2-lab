#!/usr/bin/env python3
"""
Lab 2 Client — PUT / GET / STATUS
"""

from urllib import request, parse
import argparse
import json
import sys

def post(url, payload):
    data = json.dumps(payload).encode()
    req = request.Request(
        url, data=data,
        headers={"Content-Type": "application/json"},
        method="POST"
    )
    with request.urlopen(req, timeout=2) as r:
        return r.status, json.loads(r.read())

def get(url):
    with request.urlopen(url, timeout=2) as r:
        return r.status, json.loads(r.read())

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--node", required=True)
    ap.add_argument("cmd", choices=["put", "get", "status"])
    ap.add_argument("key", nargs="?")
    ap.add_argument("value", nargs="?")
    args = ap.parse_args()

    base = args.node.rstrip("/")

    if args.cmd == "put":
        if not args.key or args.value is None:
            sys.exit("put requires key and value")
        code, res = post(base + "/put", {
            "key": args.key,
            "value": args.value
        })
        print(code, json.dumps(res, indent=2))

    elif args.cmd == "get":
        if not args.key:
            sys.exit("get requires key")
        qs = parse.urlencode({"key": args.key})
        code, res = get(base + "/get?" + qs)
        print(code, json.dumps(res, indent=2))

    elif args.cmd == "status":
        code, res = get(base + "/status")
        print(code, json.dumps(res, indent=2))

if __name__ == "__main__":
    main()
