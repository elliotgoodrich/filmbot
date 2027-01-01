from contextlib import redirect_stdout
import io
import json
import os
import threading
import unittest
from unittest.mock import patch

import requests
from moto import mock_dynamodb
from nacl.signing import SigningKey

from dev_server import create_server, create_table
from discord_handler import DiscordRequest, DiscordResponse


class TestDevServer(unittest.TestCase):
    def setUp(self):
        self.signing_key = SigningKey.generate()
        env = patch.dict(
            os.environ,
            FILMBOT_PUBLIC_KEY=self.signing_key.verify_key.encode().hex(),
        )
        env.start()
        self.addCleanup(env.stop)

        dynamodb = mock_dynamodb()
        dynamodb.start()
        self.addCleanup(dynamodb.stop)
        create_table()

        server = create_server(port=0)
        self.addCleanup(server.server_close)
        self.url = f"http://127.0.0.1:{server.server_port}"
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.shutdown)

    def post(self, body, signing_key=None):
        raw_body = json.dumps(body)
        timestamp = "1700000000"
        signature = (signing_key or self.signing_key).sign(
            (timestamp + raw_body).encode()
        )
        return requests.post(
            self.url,
            data=raw_body,
            headers={
                "X-Signature-Ed25519": signature.signature.hex(),
                "X-Signature-Timestamp": timestamp,
            },
            timeout=10,
        )

    def command(self, name, **options):
        response = self.post(
            {
                "type": DiscordRequest.APPLICATION_COMMAND,
                "guild_id": "123",
                "member": {"user": {"id": "456"}},
                "data": {
                    "name": name,
                    "options": [
                        {"name": k, "value": v} for k, v in options.items()
                    ],
                },
            }
        )
        self.assertEqual(response.status_code, 200)
        return response.json()["data"]["content"]

    def test_ping(self):
        response = self.post({"type": DiscordRequest.PING})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.json(), {"type": DiscordResponse.PONG})

    def test_invalid_signature(self):
        response = self.post(
            {"type": DiscordRequest.PING}, signing_key=SigningKey.generate()
        )
        self.assertEqual(response.status_code, 401)

    def test_data_is_kept_between_commands(self):
        self.command("nominate", film="Arrival (2016)")
        self.assertIn("Arrival (2016)", self.command("peek"))

    def test_interaction_token_is_not_logged(self):
        output = io.StringIO()
        with redirect_stdout(output):
            response = self.post(
                {"type": DiscordRequest.PING, "token": "secret-token"}
            )
        self.assertEqual(response.status_code, 200)
        self.assertIn('"type": 1', output.getvalue())
        self.assertNotIn("secret-token", output.getvalue())
