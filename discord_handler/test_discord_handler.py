from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
import io
import os
import re
import threading
import time
import unittest
from unittest.mock import patch, MagicMock, NonCallableMagicMock
import boto3
import requests
from moto import mock_dynamodb
from discord_handler import (
    handle_discord,
    DiscordRequest,
    DiscordResponse,
    DiscordFlag,
    DiscordStyle,
    DiscordMessageComponent,
    MessageComponentID,
)
from filmbot import FilmBot, TABLE_NAME, key_map

AWS_REGION = "eu-west-2"

SHAME_COMPONENT = {
    "type": DiscordMessageComponent.ACTION_ROW,
    "components": [
        {
            "type": DiscordMessageComponent.BUTTON,
            "label": "Publicly Shame",
            "style": DiscordStyle.DANGER,
            "custom_id": MessageComponentID.SHAME,
        }
    ],
}


def discord_response(status, body=None, headers=None):
    response = NonCallableMagicMock()
    response.status_code = status
    response.ok = status < 400
    response.json.return_value = body if body is not None else {}
    response.headers = headers or {}
    return response


def in_channel(channel_id):
    return discord_response(200, {"channel_id": channel_id})


def rate_limited(retry_after):
    return discord_response(
        429,
        {"retry_after": retry_after},
        {
            "Retry-After": str(retry_after),
            "X-RateLimit-Limit": "5",
            "X-RateLimit-Bucket": "voice-bucket",
        },
    )


NOT_IN_VOICE = discord_response(
    404, {"message": "Unknown Voice State", "code": 10065}
)


def set_db(client, data):
    try:
        client.delete_table(TableName=TABLE_NAME)
    except Exception:
        pass

    client.create_table(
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

    if not data:
        return

    # Add data
    items = []
    for guild_id in data:
        for record in data[guild_id]:
            keyed = key_map(record)
            keyed["PK"] = {"S": guild_id}
            items.append(
                {
                    "Put": {
                        "TableName": TABLE_NAME,
                        "Item": keyed,
                    }
                }
            )

    client.transact_write_items(TransactItems=items)


class TestDiscordHandler(unittest.TestCase):
    mock_dynamodb = mock_dynamodb()

    def setUp(self):
        """
        Mock `dynamodb2` and create the tables we expect.
        """

        # Set unlimited length for assertEqual diff lengths
        self.maxDiff = None

        self.mock_dynamodb.start()
        boto3.setup_default_session()
        self.dynamodb = boto3.resource("dynamodb", region_name=AWS_REGION)
        self.dynamodb_client = boto3.client("dynamodb", region_name=AWS_REGION)

        set_db(self.dynamodb_client, {})

        # Check all tables have been created
        self.assertEqual(
            self.dynamodb_client.list_tables()["TableNames"],
            [TABLE_NAME],
        )
        pass

    def tearDown(self):
        """
        Unmock `dynamodb2`.
        """
        self.mock_dynamodb.stop()
        pass

    def test_invalid_message(self):
        self.assertRaises(
            Exception,
            lambda: handle_discord({"body-json": {"type": -1}}, None),
        )

    def test_ping(self):
        self.assertEqual(
            handle_discord({"body-json": {"type": DiscordRequest.PING}}, None),
            {"type": DiscordResponse.PONG},
        )

    def test_maintenance_mode(self):
        maintenance_message = {
            "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
            "data": {
                "content": "The bot is currently under maintenance. Please try again later.",
                "flags": DiscordFlag.EPHEMERAL_FLAG,
            },
        }

        with patch.dict(os.environ, {"MAINTENANCE_MODE": "1"}):
            # PING still responds normally
            self.assertEqual(
                handle_discord(
                    {"body-json": {"type": DiscordRequest.PING}}, None
                ),
                {"type": DiscordResponse.PONG},
            )
            # APPLICATION_COMMAND returns maintenance message
            self.assertEqual(
                handle_discord(
                    {
                        "body-json": {
                            "type": DiscordRequest.APPLICATION_COMMAND,
                            "data": {"name": "peek"},
                            "guild_id": "123",
                            "member": {"user": {"id": "abc"}},
                        }
                    },
                    None,
                ),
                maintenance_message,
            )
            # MESSAGE_COMPONENT returns maintenance message
            self.assertEqual(
                handle_discord(
                    {
                        "body-json": {
                            "type": DiscordRequest.MESSAGE_COMPONENT,
                            "data": {
                                "component_type": DiscordMessageComponent.BUTTON,
                                "custom_id": MessageComponentID.SHAME,
                            },
                            "guild_id": "123",
                        }
                    },
                    None,
                ),
                maintenance_message,
            )
            # APPLICATION_COMMAND_AUTOCOMPLETE returns empty choices
            self.assertEqual(
                handle_discord(
                    {
                        "body-json": {
                            "type": DiscordRequest.APPLICATION_COMMAND_AUTOCOMPLETE,
                            "data": {"name": "vote"},
                            "guild_id": "123",
                            "member": {"user": {"id": "abc"}},
                        }
                    },
                    None,
                ),
                {
                    "type": DiscordResponse.APPLICATION_COMMAND_AUTOCOMPLETE_RESULT,
                    "data": {"choices": []},
                },
            )

        # Empty string does not trigger maintenance mode
        with patch.dict(os.environ, {"MAINTENANCE_MODE": ""}, clear=False):
            self.assertEqual(
                handle_discord(
                    {
                        "body-json": {
                            "type": DiscordRequest.APPLICATION_COMMAND,
                            "data": {"name": "peek"},
                            "guild_id": "123",
                            "member": {"user": {"id": "abc"}},
                        }
                    },
                    self.dynamodb_client,
                ),
                {
                    "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                    "data": {
                        "content": "There are no current nominations. Each user can nominate with the `/nominate` command.",
                        "flags": DiscordFlag.EPHEMERAL_FLAG,
                    },
                },
            )

    def test_workflow(self):
        # 1. Check /peek and /history with an empty DB
        # 2. Check /nominate
        # 3. Check /vote
        # 4. Check /watch
        # 5. Check shame button
        # 6. Check /here (TODO: Also check the application command)

        # 1. Check /peek and /history with an empty DB
        # /peek
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "peek",
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "There are no current nominations. Each user can nominate with the `/nominate` command.",
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )
        # /history
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "history",
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "No films have yet been watched.",
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )

        # 2. Check /nominate
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "nominate",
                            "options": [{"value": "My Film Name"}],
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "<@abc> has successfully nominated My Film Name.\n"
                    + "\n"
                    + "The current list of nominations are:\n"
                    + "1. <@abc> My Film Name (0 votes)",
                },
            },
        )

        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "nominate",
                            "options": [{"value": "My Film Name 2"}],
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "Unable to nominate a film as you have already nominated one",
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )

        mock_response = MagicMock()
        mock_response.json.return_value = {"imdb_id": "tt012345"}
        with patch("discord_handler.requests.get", return_value=mock_response):
            self.assertEqual(
                handle_discord(
                    {
                        "body-json": {
                            "type": DiscordRequest.APPLICATION_COMMAND,
                            "data": {
                                "name": "nominate",
                                "options": [
                                    {"value": "TMDB:123456:My Other Film"}
                                ],
                            },
                            "guild_id": "123",
                            "member": {
                                "user": {
                                    "id": "def",
                                },
                            },
                        }
                    },
                    self.dynamodb_client,
                ),
                {
                    "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                    "data": {
                        "content": "<@def> has successfully nominated My Other Film.\n"
                        + "\n"
                        + "The current list of nominations are:\n"
                        + "1. <@abc> My Film Name (0 votes)\n"
                        + "2. <@def> My Other Film (0 votes) [IMDB](<https://imdb.com/title/tt012345>)",
                    },
                },
            )

        # /peek
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "peek",
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "The current list of nominations are:\n"
                    + "1. My Film Name (0 🗳) <@abc>\n"
                    + "2. [My Other Film](<https://imdb.com/title/tt012345>) (0 🗳) <@def>\n\n"
                    + "and these users need to vote:\n"
                    + "- <@abc>\n"
                    + "- <@def>",
                    "components": [SHAME_COMPONENT],
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )
        # /history
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "history",
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "No films have yet been watched.",
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )

        # 3. Check /vote
        # Get autocomplete
        actual = handle_discord(
            {
                "body-json": {
                    "type": DiscordRequest.APPLICATION_COMMAND_AUTOCOMPLETE,
                    "data": {
                        "name": "vote",
                    },
                    "guild_id": "123",
                    "member": {
                        "user": {
                            "id": "def",
                        },
                    },
                }
            },
            self.dynamodb_client,
        )
        filmguid = actual["data"]["choices"][0]["value"]
        self.assertEqual(
            actual,
            {
                "type": DiscordResponse.APPLICATION_COMMAND_AUTOCOMPLETE_RESULT,
                "data": {
                    "choices": [{"name": "My Film Name", "value": filmguid}],
                },
            },
        )

        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "vote",
                            "options": [
                                {"value": filmguid},
                            ],
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "def",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "<@def> has voted for My Film Name",
                },
            },
        )
        # /peek
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "peek",
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "The current list of nominations are:\n"
                    + "1. My Film Name (1 🗳) <@abc>\n"
                    + "2. [My Other Film](<https://imdb.com/title/tt012345>) (0 🗳) <@def>\n\n"
                    + "and these users need to vote:\n"
                    + "- <@abc>",
                    "components": [SHAME_COMPONENT],
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )
        # /history
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "history",
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "No films have yet been watched.",
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )

        # 4. Check /watch
        with patch(
            "discord_handler.requests.request",
            return_value=discord_response(500),
        ):
            watch_response = handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "watch",
                            "options": [
                                {"value": filmguid},
                            ],
                        },
                        "id": "interaction",
                        "token": "token",
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "def",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            )
        self.assertEqual(
            watch_response,
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "Started watching My Film Name!\n\n"
                    + "Recorded attendance for: <@def>\n\n"
                    + "Anyone else should record their attendance below or using `/here`.\n\n"
                    + "<@abc> can now nominated their next suggestion with `/nominate`.\n",
                    "components": [
                        {
                            "type": DiscordMessageComponent.ACTION_ROW,
                            "components": [
                                {
                                    "type": DiscordMessageComponent.BUTTON,
                                    "label": "Register Attendance",
                                    "style": DiscordStyle.PRIMARY,
                                    "custom_id": MessageComponentID.ATTENDANCE,
                                }
                            ],
                        },
                    ],
                },
            },
        )
        # /peek
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "peek",
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "The current list of nominations are:\n"
                    + "1. [My Other Film](<https://imdb.com/title/tt012345>) (1 🗳) <@def>\n"
                    + "2. [No nomination] <@abc>\n\n"
                    + "and these users need to vote:\n"
                    + "- <@def>\n"
                    + "- <@abc>",
                    "components": [SHAME_COMPONENT],
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )
        # /history
        actual = handle_discord(
            {
                "body-json": {
                    "type": DiscordRequest.APPLICATION_COMMAND,
                    "data": {
                        "name": "history",
                    },
                    "guild_id": "123",
                    "member": {
                        "user": {
                            "id": "abc",
                        },
                    },
                }
            },
            self.dynamodb_client,
        )
        self.assertEqual(
            actual,
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": actual["data"]["content"],
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )
        self.assertRegex(actual["data"]["content"], "My Film Name")
        self.assertRegex(actual["data"]["content"], "<@abc>")

        # 5. Check shame button
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.MESSAGE_COMPONENT,
                        "data": {
                            "component_type": DiscordMessageComponent.BUTTON,
                            "custom_id": MessageComponentID.SHAME,
                        },
                        "guild_id": "123",
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "These users need to nominate:\n- <@abc>\n\n"
                    + "These users need to vote:\n- <@abc>\n- <@def>"
                },
            },
        )

        # 6. Check /here
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "here",
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "<@abc> has attended",
                },
            },
        )
        self.assertEqual(
            handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "data": {
                            "name": "peek",
                        },
                        "guild_id": "123",
                        "member": {
                            "user": {
                                "id": "abc",
                            },
                        },
                    }
                },
                self.dynamodb_client,
            ),
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": "The current list of nominations are:\n"
                    + "1. [My Other Film](<https://imdb.com/title/tt012345>) (1 🗳) <@def>\n"
                    + "2. [No nomination] <@abc>\n\n"
                    + "and these users need to vote:\n"
                    + "- <@def>\n"
                    + "- <@abc>",
                    "components": [SHAME_COMPONENT],
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )

    def test_retire_user(self):
        from datetime import datetime, timedelta
        from filmbot import key_map

        guild_id = "retire-guild"
        user_id = "user-to-retire"
        other_user_id = "other-user"
        film_id = "film-abc"

        d = datetime(2024, 6, 1, 12, 0, 0)

        original_db = {
            guild_id: [
                {
                    "SK": f"DISCORDUSER#{user_id}",
                    "NominatedFilmID": film_id,
                    "VoteID": None,
                    "AttendanceVoteID": None,
                },
                {
                    "SK": f"DISCORDUSER#{other_user_id}",
                    "NominatedFilmID": None,
                    "VoteID": None,
                    "AttendanceVoteID": None,
                },
                {
                    "SK": f"FILM#NOMINATED#{film_id}",
                    "FilmName": "Film To Retire",
                    "IMDbID": None,
                    "DiscordUserID": user_id,
                    "CastVotes": 0,
                    "AttendanceVotes": 0,
                    "UsersAttended": None,
                    "DateNominated": d.isoformat(),
                },
                {
                    "SK": f"FILM#WATCHED#{(d - timedelta(days=5)).isoformat()}#old-film",
                    "FilmName": "Old Film",
                    "IMDbID": None,
                    "DiscordUserID": other_user_id,
                    "CastVotes": 0,
                    "AttendanceVotes": 0,
                    "UsersAttended": {other_user_id},
                    "DateNominated": (d - timedelta(days=6)).isoformat(),
                },
            ]
        }
        set_db(self.dynamodb_client, original_db)

        # /retire when the user attended a recent film should return an informative ephemeral message
        set_db(
            self.dynamodb_client,
            {
                guild_id: [
                    {
                        "SK": f"DISCORDUSER#{user_id}",
                        "NominatedFilmID": None,
                        "VoteID": None,
                        "AttendanceVoteID": None,
                    },
                    {
                        "SK": f"DISCORDUSER#{other_user_id}",
                        "NominatedFilmID": None,
                        "VoteID": None,
                        "AttendanceVoteID": None,
                    },
                    {
                        "SK": f"FILM#WATCHED#{(d - timedelta(days=1)).isoformat()}#recent-film",
                        "FilmName": "Recent Film",
                        "IMDbID": None,
                        "DiscordUserID": other_user_id,
                        "CastVotes": 0,
                        "AttendanceVotes": 0,
                        "UsersAttended": {user_id},
                        "DateNominated": (d - timedelta(days=2)).isoformat(),
                    },
                ]
            },
        )
        result = handle_discord(
            {
                "body-json": {
                    "type": DiscordRequest.APPLICATION_COMMAND,
                    "data": {
                        "name": "retire",
                        "options": [{"value": user_id}],
                    },
                    "guild_id": guild_id,
                    "member": {"user": {"id": other_user_id}},
                }
            },
            self.dynamodb_client,
        )
        self.assertEqual(
            result,
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": f"<@{user_id}> cannot be retired as they attended one of the last 5 films",
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            },
        )

        # Reset to the original eligible DB state
        set_db(self.dynamodb_client, original_db)

        # /retire prompts for confirmation
        result = handle_discord(
            {
                "body-json": {
                    "type": DiscordRequest.APPLICATION_COMMAND,
                    "data": {
                        "name": "retire",
                        "options": [{"value": user_id}],
                    },
                    "guild_id": guild_id,
                    "member": {"user": {"id": other_user_id}},
                }
            },
            self.dynamodb_client,
        )
        self.assertEqual(
            result,
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": (
                        f"Please confirm whether you would like to retire <@{user_id}>.\n"
                        f"The following checks have passed:\n"
                        f"- <@{user_id}> has not cast a preference vote\n"
                        f"- No other user is currently voting for their nominated film\n"
                        f"- <@{user_id}> has not attended any of the last 5 films"
                    ),
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                    "components": [
                        {
                            "type": DiscordMessageComponent.ACTION_ROW,
                            "components": [
                                {
                                    "type": DiscordMessageComponent.BUTTON,
                                    "label": "Confirm",
                                    "style": DiscordStyle.DANGER,
                                    "custom_id": MessageComponentID.CONFIRM_RETIRE
                                    + user_id,
                                }
                            ],
                        }
                    ],
                },
            },
        )

        # User should still be in the DB
        from filmbot import FilmBot

        still_registered = FilmBot(
            DynamoDBClient=self.dynamodb_client, GuildID=guild_id
        ).get_users()
        self.assertIn(user_id, still_registered)

        # Pressing the Confirm button should actually retire the user
        result = handle_discord(
            {
                "body-json": {
                    "type": DiscordRequest.MESSAGE_COMPONENT,
                    "data": {
                        "component_type": DiscordMessageComponent.BUTTON,
                        "custom_id": MessageComponentID.CONFIRM_RETIRE
                        + user_id,
                    },
                    "guild_id": guild_id,
                    "member": {"user": {"id": other_user_id}},
                }
            },
            self.dynamodb_client,
        )
        self.assertEqual(
            result,
            {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": f"<@{user_id}> has been retired.",
                },
            },
        )

        # User should now be gone
        after_retire = FilmBot(
            DynamoDBClient=self.dynamodb_client, GuildID=guild_id
        ).get_users()
        self.assertNotIn(user_id, after_retire)

        # Pressing Confirm again (e.g. double-click) should give an ephemeral error
        result = handle_discord(
            {
                "body-json": {
                    "type": DiscordRequest.MESSAGE_COMPONENT,
                    "data": {
                        "component_type": DiscordMessageComponent.BUTTON,
                        "custom_id": MessageComponentID.CONFIRM_RETIRE
                        + user_id,
                    },
                    "guild_id": guild_id,
                    "member": {"user": {"id": other_user_id}},
                }
            },
            self.dynamodb_client,
        )
        self.assertEqual(
            result["type"], DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE
        )
        self.assertEqual(result["data"]["flags"], DiscordFlag.EPHEMERAL_FLAG)

    def watch(
        self,
        voice,
        *,
        user_id="caller",
        registered=("caller", "u1", "u2", "u3"),
        callback=discord_response(204),
        edit=discord_response(200),
    ):
        """
        Run `/watch` as `user_id` with `voice` mapping each user ID to a list of
        results for successive lookups.  `callback` and `edit` are the results of
        sending and editing the response.  Each result is a response, an exception
        to raise, or a function to call.

        Return the attendees that were recorded and everything that was logged.
        Sets `self.requests` to the requests made to Discord in order,
        `self.messages` to the content of each message that Discord accepted, and
        `self.returned` to the value returned to Discord.
        """
        guild_id = "voice-guild"
        set_db(
            self.dynamodb_client,
            {
                guild_id: [
                    {
                        "SK": f"DISCORDUSER#{uid}",
                        "VoteID": None,
                        "AttendanceVoteID": None,
                    }
                    for uid in registered
                ]
            },
        )
        self.filmbot = FilmBot(
            DynamoDBClient=self.dynamodb_client, GuildID=guild_id
        )
        self.filmbot.nominate_film(
            DiscordUserID="u1",
            FilmName="My Film",
            NewFilmID="film",
            IMDbID=None,
            DateTime=datetime(2024, 6, 1),
        )

        self.requests = []
        self.messages = []
        remaining = {uid: list(results) for uid, results in voice.items()}
        api = "https://discord.com/api/v10"

        def resolve(result):
            if isinstance(result, Exception):
                raise result
            return result() if callable(result) else result

        def get(url, *, headers, timeout):
            prefix = f"{api}/guilds/{guild_id}/voice-states/"
            self.assertTrue(url.startswith(prefix), url)
            uid = url[len(prefix) :]
            self.requests.append(uid)
            self.assertEqual(headers["Authorization"], "Bot secret-token")
            self.assertGreater(timeout, 0)
            self.assertLessEqual(timeout, 2)
            return resolve(remaining[uid].pop(0))

        def request(method, url, *, json, timeout):
            self.assertLessEqual(timeout, 2)
            self.requests.append(method)
            if method == "POST":
                self.assertEqual(
                    url, f"{api}/interactions/int-id/int-token/callback"
                )
                self.assertEqual(
                    json["type"], DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE
                )
                # The film must have started before we say that it has
                self.assertEqual(len(self.filmbot.get_watched_films()), 1)
                response, data = resolve(callback), json["data"]
            else:
                self.assertEqual(method, "PATCH")
                self.assertEqual(
                    url,
                    f"{api}/webhooks/app-id/int-token/messages/@original",
                )
                self.assertEqual(json["allowed_mentions"], {"parse": []})
                response, data = resolve(edit), json
            if response.ok:
                self.messages.append(data["content"])
            return response

        output = io.StringIO()
        with (
            patch.dict(os.environ, {"DISCORD_BOT_TOKEN": "secret-token"}),
            patch("discord_handler.requests.Session.get", side_effect=get),
            patch("discord_handler.requests.request", side_effect=request),
            redirect_stdout(output),
            redirect_stderr(output),
        ):
            self.returned = handle_discord(
                {
                    "body-json": {
                        "type": DiscordRequest.APPLICATION_COMMAND,
                        "id": "int-id",
                        "token": "int-token",
                        "application_id": "app-id",
                        "data": {
                            "name": "watch",
                            "options": [{"value": "u1"}],
                        },
                        "guild_id": guild_id,
                        "member": {"user": {"id": user_id}},
                    }
                },
                self.dynamodb_client,
            )

        log = output.getvalue()
        self.assertNotIn("secret-token", log)
        self.assertNotIn("int-token", log)
        # Failed assertions above would otherwise be handled as failed requests
        self.assertNotIn("AssertionError", log)
        attended = self.filmbot.get_watched_films()[0].UsersAttended
        users = self.filmbot.get_users()
        for uid in registered:
            self.assertEqual(
                users[uid].AttendanceVoteID,
                "film" if uid in attended else None,
            )
        return attended, log

    def assertMentions(self, content, user_ids):
        self.assertIn("Started watching My Film!", content)
        line = next(
            line
            for line in content.split("\n")
            if line.startswith("Recorded attendance for:")
        )
        self.assertCountEqual(re.findall("<@(.*?)>", line), user_ids)

    def test_watch_replies_before_looking_up_others(self):
        attended, log = self.watch(
            {
                "caller": [in_channel("a")],
                "u1": [in_channel("a")],
                "u2": [in_channel("b")],
                "u3": [NOT_IN_VOICE],
            }
        )
        self.assertEqual(attended, {"caller", "u1"})
        self.assertEqual(log, "")
        self.assertIsNone(self.returned)
        self.assertEqual(self.requests[:2], ["POST", "caller"])
        self.assertCountEqual(self.requests[2:-1], ["u1", "u2", "u3"])
        self.assertEqual(self.requests[-1], "PATCH")
        self.assertEqual(len(self.messages), 2)
        self.assertMentions(self.messages[0], ["caller"])
        self.assertMentions(self.messages[1], ["caller", "u1"])

    def test_watch_records_everyone_in_channel(self):
        # Use more users than can be looked up at once
        users = ["caller"] + [f"u{i}" for i in range(19)]
        attended, log = self.watch(
            {uid: [in_channel("a")] for uid in users}, registered=users
        )
        self.assertEqual(attended, set(users))
        self.assertMentions(self.messages[-1], users)
        self.assertEqual(log, "")

    def test_watch_caller_not_in_voice(self):
        for response in (NOT_IN_VOICE, in_channel(None)):
            attended, log = self.watch({"caller": [response]})
            self.assertEqual(attended, {"caller"})
            self.assertEqual(self.requests, ["POST", "caller"])
            self.assertEqual(log, "")

    def test_watch_caller_lookup_fails(self):
        # A 404 for any other reason is a failure
        unknown_guild = discord_response(404, {"code": 10004})
        attended, log = self.watch({"caller": [unknown_guild]})
        self.assertEqual(attended, {"caller"})
        self.assertEqual(self.requests, ["POST", "caller"])
        self.assertIn("user caller: status=404 code=10004", log)

    def test_watch_unregistered_caller(self):
        start = FilmBot.start_watching_film

        def start_watching_film(filmbot, **kwargs):
            film, user_ids = start(filmbot, **kwargs)
            # DynamoDB rejects empty sets, but `moto` doesn't
            self.assertNotIn(
                "UsersAttended", film.toDict(GuildID="voice-guild")
            )
            return film, user_ids

        with patch.object(FilmBot, "start_watching_film", start_watching_film):
            attended, _ = self.watch(
                {
                    "guest": [in_channel("a")],
                    "caller": [NOT_IN_VOICE],
                    "u1": [in_channel("a")],
                    "u2": [in_channel("a")],
                    "u3": [NOT_IN_VOICE],
                },
                user_id="guest",
            )
            self.assertEqual(attended, {"u1", "u2"})
            self.assertMentions(self.messages[0], [])
            self.assertMentions(self.messages[1], ["u1", "u2"])

            attended, _ = self.watch(
                {"guest": [NOT_IN_VOICE]}, user_id="guest"
            )
            self.assertEqual(attended, set())

    def test_watch_reply_fails(self):
        for callback in (
            discord_response(500),
            requests.exceptions.ReadTimeout("/int-token/callback"),
        ):
            attended, log = self.watch({}, callback=callback)
            self.assertEqual(attended, {"caller"})
            self.assertEqual(self.requests, ["POST"])
            self.assertMentions(self.returned["data"]["content"], ["caller"])
            self.assertIn("Interaction POST request failed", log)

    def test_watch_edit_fails(self):
        attended, log = self.watch(
            {
                "caller": [in_channel("a")],
                "u1": [in_channel("a")],
                "u2": [NOT_IN_VOICE],
                "u3": [NOT_IN_VOICE],
            },
            edit=requests.exceptions.ConnectionError("/int-token/messages"),
        )
        self.assertEqual(attended, {"caller", "u1"})
        self.assertIsNone(self.returned)
        self.assertIn("PATCH request failed: ConnectionError", log)

    def test_watch_member_lookup_fails(self):
        attended, log = self.watch(
            {
                "caller": [in_channel("a")],
                "u1": [discord_response(403, {"code": 50001})],
                "u2": [requests.exceptions.InvalidHeader("Bot secret-token")],
                "u3": [in_channel("a")],
            }
        )
        self.assertEqual(attended, {"caller", "u3"})
        self.assertIn("user u1: status=403 code=50001", log)
        self.assertIn("user u2: InvalidHeader", log)

    def test_watch_unexpected_failure_after_reply(self):
        with patch(
            "discord_handler._get_others_in_voice_channel",
            side_effect=Exception("DynamoDB failed"),
        ):
            attended, log = self.watch({})
        self.assertEqual(attended, {"caller"})
        self.assertIsNone(self.returned)
        self.assertIn("DynamoDB failed", log)

    def test_watch_rate_limited(self):
        attended, log = self.watch(
            {
                "caller": [rate_limited(0.01), in_channel("a")],
                "u1": [rate_limited(0.01), in_channel("a")],
                "u2": [
                    rate_limited(0.01),
                    rate_limited(0.01),
                    in_channel("a"),
                ],
                "u3": [NOT_IN_VOICE],
            }
        )
        self.assertEqual(attended, {"caller", "u1", "u2"})
        self.assertIn("user u1: status=429", log)
        self.assertIn("'X-RateLimit-Bucket': 'voice-bucket'", log)

    def test_watch_rate_limited_for_too_long(self):
        start = time.monotonic()
        attended, log = self.watch(
            {"caller": [in_channel("a")], "u1": [rate_limited(60)]},
            registered=["caller", "u1"],
        )
        self.assertLess(time.monotonic() - start, 5)
        self.assertEqual(attended, {"caller"})
        self.assertEqual(self.requests, ["POST", "caller", "u1"])
        self.assertIn("user u1: rate limited for too long", log)

    def test_watch_waits_for_rate_limit_to_reset(self):
        times = []

        def last_allowed():
            times.append(time.monotonic())
            return discord_response(
                200,
                {"channel_id": "a"},
                {
                    "X-RateLimit-Remaining": "0",
                    "X-RateLimit-Reset-After": "0.3",
                },
            )

        def after_reset():
            times.append(time.monotonic())
            return in_channel("a")

        attended, log = self.watch(
            {"caller": [last_allowed], "u1": [after_reset]},
            registered=["caller", "u1"],
        )
        self.assertEqual(attended, {"caller", "u1"})
        self.assertGreater(times[1] - times[0], 0.25)
        self.assertEqual(log, "")

    def test_watch_user_registers_during_lookup(self):
        def register():
            self.filmbot.record_attendance_vote(
                DiscordUserID="u1", DateTime=datetime.now()
            )
            return in_channel("a")

        attended, log = self.watch(
            {
                "caller": [in_channel("a")],
                "u1": [register],
                "u2": [NOT_IN_VOICE],
                "u3": [NOT_IN_VOICE],
            }
        )
        self.assertEqual(attended, {"caller", "u1"})
        self.assertMentions(self.messages[-1], ["caller", "u1"])
        self.assertEqual(log, "")

    def test_watch_recording_conflicts(self):
        record = FilmBot.record_attendance_vote
        failures = {"u1": 1, "u2": 2}

        def record_attendance_vote(filmbot, *, DiscordUserID, DateTime):
            if failures.get(DiscordUserID, 0):
                failures[DiscordUserID] -= 1
                raise Exception("TransactionConflict")
            return record(
                filmbot, DiscordUserID=DiscordUserID, DateTime=DateTime
            )

        with patch.object(
            FilmBot, "record_attendance_vote", record_attendance_vote
        ):
            attended, log = self.watch(
                {
                    uid: [in_channel("a")]
                    for uid in ("caller", "u1", "u2", "u3")
                }
            )
        # One failure is retried but the second isn't
        self.assertEqual(attended, {"caller", "u1", "u3"})
        self.assertMentions(self.messages[-1], ["caller", "u1", "u3"])
        self.assertIn("TransactionConflict", log)

    def test_watch_slow_lookups_stay_within_budget(self):
        release = threading.Event()
        self.addCleanup(release.set)

        def slow():
            release.wait(10)
            return in_channel("a")

        for voice, expected, slow_user in (
            (
                {
                    "caller": [in_channel("a")],
                    "u1": [in_channel("a")],
                    "u2": [slow],
                    "u3": [in_channel("a")],
                },
                {"caller", "u1", "u3"},
                "u2",
            ),
            ({"caller": [slow]}, {"caller"}, "caller"),
        ):
            with patch("discord_handler.VOICE_LOOKUP_BUDGET", 0.5):
                start = time.monotonic()
                attended, log = self.watch(voice)
                elapsed = time.monotonic() - start
            # Allow plenty of time for `moto` on a slow machine
            self.assertLess(elapsed, 5)
            self.assertEqual(attended, expected)
            self.assertIn(f"user {slow_user}: out of time", log)


if __name__ == "__main__":
    unittest.main()
