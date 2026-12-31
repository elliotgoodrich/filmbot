# dev_server.py
#
# Description
# ===========
#
# Runs FilmBot locally so that changes can be tried out in Discord without
# deploying to AWS.  Interactions are passed to the same `lambda_handler` that
# is used in production, with DynamoDB replaced by an in-memory `moto` mock.
# All data is lost when the server stops.
#
# See CONTRIBUTING.md for how to connect this to Discord.
#
# Requirements
# ============
#
# The environment variable `FILMBOT_PUBLIC_KEY` must be set to the public key
# of your own Discord Application.  These are optional:
#   - `TMDB_TOKEN` is needed for `/nominate` to autocomplete
#   - `DISCORD_BOT_TOKEN` is needed for `/watch` to find who is in the voice
#     channel
#
# These can also be set in a `.env` file at the root of the repository.
#
# Usage
# =====
#
# $ python dev_server.py --port 8000

import argparse
import json
import os
import sys
import traceback
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import boto3
from dotenv import load_dotenv
from moto import mock_dynamodb

from filmbot import TABLE_NAME

AWS_REGION = "eu-west-2"


class Server(ThreadingHTTPServer):
    # On Windows this option lets two servers share a port without an error
    allow_reuse_address = os.name != "nt"


def create_table():
    boto3.client("dynamodb", region_name=AWS_REGION).create_table(
        TableName=TABLE_NAME,
        KeySchema=[
            {"AttributeName": "PK", "KeyType": "HASH"},
            {"AttributeName": "SK", "KeyType": "RANGE"},
        ],
        AttributeDefinitions=[
            {"AttributeName": "PK", "AttributeType": "S"},
            {"AttributeName": "SK", "AttributeType": "S"},
        ],
        BillingMode="PAY_PER_REQUEST",
    )


def create_server(port):
    """
    Return an HTTP server that forwards requests to `lambda_handler`.  This
    must be called, and the server run, while `mock_dynamodb` is active.
    """
    # `lambda_function` creates its DynamoDB client when it is imported
    os.environ["AWS_REGION"] = AWS_REGION
    from lambda_function import lambda_handler

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            try:
                length = int(self.headers.get("Content-Length", 0))
                raw_body = self.rfile.read(length).decode()
                # Match the event that API Gateway creates in production
                event = {
                    "params": {
                        "header": {
                            k.lower(): v for k, v in self.headers.items()
                        }
                    },
                    "rawBody": raw_body,
                    "body-json": json.loads(raw_body),
                }
                self.respond(200, lambda_handler(event, None))
            except Exception as e:
                # Discord sends invalid signatures to check that we reject
                # them, and won't accept our URL unless we respond with a 401
                if "[UNAUTHORIZED]" in str(e):
                    self.respond(401, {"error": "Invalid request signature"})
                else:
                    traceback.print_exc()
                    self.respond(500, {"error": "Internal server error"})

        def respond(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

    return Server(("127.0.0.1", port), Handler)


def main():
    parser = argparse.ArgumentParser(description="Run FilmBot locally")
    parser.add_argument("--port", type=int, default=8000)
    args = parser.parse_args()

    load_dotenv(Path(__file__).parents[1] / ".env")

    if not os.environ.get("FILMBOT_PUBLIC_KEY"):
        sys.exit("FILMBOT_PUBLIC_KEY must be set, see CONTRIBUTING.md")
    for name in ("TMDB_TOKEN", "DISCORD_BOT_TOKEN"):
        if not os.environ.get(name):
            print(f"Warning: {name} is not set, some features won't work")

    with mock_dynamodb():
        create_table()
        try:
            server = create_server(args.port)
        except OSError as e:
            sys.exit(
                f"Unable to listen on port {args.port}, is it already in use? "
                f"Choose another with --port.\n{e}"
            )
        with server:
            print(f"Listening on http://localhost:{args.port}", flush=True)
            try:
                server.serve_forever()
            except KeyboardInterrupt:
                pass


if __name__ == "__main__":
    main()
