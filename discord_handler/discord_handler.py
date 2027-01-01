from filmbot import FilmBot, VotingStatus, AttendanceStatus, Film
from UserError import UserError
from concurrent.futures import ThreadPoolExecutor, wait
import datetime as dt
import os
import requests
import time
import traceback
from uuid import uuid1

MAX_MESSAGE_SIZE = 2000

# To avoid querying for more data than we can show in a single message for `/history`,
# we limit the query size.  This gives us 2000/80 = 25 bytes per row to show and it's
# unlikely that we have 80 films with small enough titles to fit in 2KB.  In those
# rare occassions it doesn't really matter as we display a button to display the
# next set.  Realistically this should be small enough to fill 2KB but less a multiple
# of the DynamoDB block size (4KB) in order to minimize cost.
HISTORY_LIMIT = 80

DISCORD_API = "https://discord.com/api/v10"

# The timeout in seconds of each request to Discord
DISCORD_REQUEST_TIMEOUT = 2

# The time in seconds to find everyone in a voice channel.  This happens after we
# have responded to Discord, so it's limited by the timeouts of the Lambda function
# and API Gateway (29 seconds by default) instead of Discord's 3 second limit.
VOICE_LOOKUP_BUDGET = 10
VOICE_LOOKUP_CONCURRENCY = 5

# The JSON error code returned with a 404 if the user is not in a voice channel
UNKNOWN_VOICE_STATE = 10065


class DiscordRequest:
    PING = 1
    APPLICATION_COMMAND = 2
    MESSAGE_COMPONENT = 3
    APPLICATION_COMMAND_AUTOCOMPLETE = 4


class DiscordResponse:
    PONG = 1
    CHANNEL_MESSAGE_WITH_SOURCE = 4
    DEFERRED_CHANNEL_MESSAGE_WITH_SOURCE = 5
    DEFERRED_UPDATE_MESSAGE = 6
    UPDATE_MESSAGE = 7
    APPLICATION_COMMAND_AUTOCOMPLETE_RESULT = 8


class DiscordFlag:
    EPHEMERAL_FLAG = 64


class DiscordMessageComponent:
    ACTION_ROW = 1
    BUTTON = 2
    SELECT_MENU = 3


class DiscordStyle:
    PRIMARY = 1
    SECONDARY = 2
    SUCCESS = 3
    DANGER = 4
    LINK = 5


class MessageComponentID:
    ATTENDANCE = "register_attendance"
    SHAME = "shame"
    MORE_HISTORY = "more_history#"
    CONFIRM_RETIRE = "confirm_retire#"


def films_to_choices(films):
    return list(
        map(
            lambda n: {
                "name": n.FilmName,
                "value": n.DiscordUserID,
            },
            films,
        )
    )


def _tmdb_headers():
    return {"Authorization": f"Bearer {os.environ.get('TMDB_TOKEN')}"}


def _discord_headers():
    return {"Authorization": f"Bot {os.environ.get('DISCORD_BOT_TOKEN')}"}


def _log_voice_lookup_failure(user_id, reason):
    print(f"Voice lookup failed for user {user_id}: {reason}")


def _discord_error_code(response):
    try:
        return response.json().get("code")
    except Exception:
        return None


def _seconds(value, default):
    try:
        return max(float(value), 0)
    except (TypeError, ValueError):
        return default


class VoiceLookup:
    """
    Looks up which voice channels users are in.  Discord has no route to list the
    members of a voice channel so each user must be requested separately.

    All lookups must finish within `VOICE_LOOKUP_BUDGET` seconds of creating this
    object.  Failures are logged and never raised.
    """

    def __init__(self, guild_id):
        self.guild_id = guild_id
        self.deadline = time.monotonic() + VOICE_LOOKUP_BUDGET
        # Lookups share a rate limit, so once one is limited they all wait
        self.resume_at = 0
        self.session = requests.Session()
        self.session.mount(
            "https://",
            requests.adapters.HTTPAdapter(
                pool_maxsize=VOICE_LOOKUP_CONCURRENCY
            ),
        )
        self.executor = ThreadPoolExecutor(
            max_workers=VOICE_LOOKUP_CONCURRENCY
        )

    def close(self):
        # Don't wait for outstanding requests, as `requests` timeouts don't limit
        # the total duration of a request
        self.executor.shutdown(wait=False, cancel_futures=True)
        self.session.close()

    def get_channel_ids(self, user_ids):
        """
        Return a dictionary of user ID to the ID of the voice channel they are in,
        or `None` if they are not in one or the lookup failed.
        """
        futures = {
            user_id: self.executor.submit(self._get_channel_id, user_id)
            for user_id in user_ids
        }
        done, _ = wait(
            futures.values(),
            timeout=max(self.deadline - time.monotonic(), 0),
        )
        channel_ids = {}
        for user_id, future in futures.items():
            if future in done:
                channel_ids[user_id] = future.result()
            else:
                channel_ids[user_id] = None
                _log_voice_lookup_failure(user_id, "out of time")
        return channel_ids

    def _get_channel_id(self, user_id):
        try:
            while True:
                delay = self.resume_at - time.monotonic()
                if delay > 0:
                    if self.resume_at >= self.deadline:
                        _log_voice_lookup_failure(
                            user_id, "rate limited for too long"
                        )
                        return None
                    time.sleep(delay)
                    continue

                remaining = max(self.deadline - time.monotonic(), 0.001)
                r = self.session.get(
                    f"{DISCORD_API}/guilds/{self.guild_id}/voice-states/{user_id}",
                    headers=_discord_headers(),
                    timeout=min(DISCORD_REQUEST_TIMEOUT, remaining),
                )
                self._update_rate_limit(r)
                if r.status_code != 429:
                    break

                headers = {
                    name: value
                    for name, value in r.headers.items()
                    if name.lower().startswith("x-ratelimit-")
                    or name.lower() == "retry-after"
                }
                _log_voice_lookup_failure(
                    user_id, f"status=429 headers={headers}"
                )

            if r.status_code == 200:
                return r.json().get("channel_id")

            code = _discord_error_code(r)
            if r.status_code != 404 or code != UNKNOWN_VOICE_STATE:
                _log_voice_lookup_failure(
                    user_id, f"status={r.status_code} code={code}"
                )
        except Exception as e:
            # Log only the type as `requests` includes the value of a malformed
            # header in its message, which would expose the bot token
            _log_voice_lookup_failure(user_id, type(e).__name__)
        return None

    def _update_rate_limit(self, response):
        if response.status_code == 429:
            # Always wait a little so that we can't repeatedly send requests
            delay = max(_seconds(response.headers.get("Retry-After"), 1), 0.1)
        elif response.headers.get("X-RateLimit-Remaining") == "0":
            delay = _seconds(
                response.headers.get("X-RateLimit-Reset-After"), 0
            )
        else:
            return
        self.resume_at = max(self.resume_at, time.monotonic() + delay)


def _get_others_in_voice_channel(filmbot, guild_id, user_id):
    """
    Return the IDs of the other registered users found in the same voice channel as
    `user_id`.
    """
    lookup = VoiceLookup(guild_id)
    try:
        channel_id = lookup.get_channel_ids([user_id])[user_id]
        if channel_id is None:
            return []

        others = [uid for uid in filmbot.get_users() if uid != user_id]
        return [
            uid
            for uid, other_channel_id in lookup.get_channel_ids(others).items()
            if other_channel_id == channel_id
        ]
    finally:
        lookup.close()


def _send_to_discord(method, path, json):
    """
    Send a request to Discord and return whether it succeeded.  `path` contains the
    interaction token so it must not be logged.
    """
    try:
        r = requests.request(
            method,
            f"{DISCORD_API}/{path}",
            json=json,
            timeout=DISCORD_REQUEST_TIMEOUT,
        )
        if r.ok:
            return True
        reason = f"status={r.status_code} code={_discord_error_code(r)}"
    except Exception as e:
        reason = type(e).__name__
    print(f"Interaction {method} request failed: {reason}")
    return False


def _record_attendance(filmbot, user_id, now):
    """Return whether the attendance of `user_id` is recorded."""
    # Try again if it fails as someone may be registering their own attendance at
    # the same time, which conflicts with our update
    for _ in range(2):
        try:
            filmbot.record_attendance_vote(DiscordUserID=user_id, DateTime=now)
            return True
        except Exception as e:
            print(f"Unable to record attendance for user {user_id}: {e!r}")
    return False


def _watch_content(film, attended_user_ids):
    mentions = " ".join(f"<@{uid}>" for uid in attended_user_ids)
    return (
        f"Started watching {film.FilmName}!\n\n"
        + f"Recorded attendance for: {mentions}\n\n"
        + f"Anyone else should record their attendance below or using `/here`.\n\n"
        + f"<@{film.DiscordUserID}> can now nominated their next suggestion with `/nominate`.\n"
    )


def watch(filmbot, body, now):
    """
    Start watching a film and return the response, or `None` if it has already been
    sent.

    There isn't enough time to look up everyone in the voice channel before Discord
    needs a response, so send it with only the user who ran the command and edit it
    once we have found everyone else.
    """
    user_id = body["member"]["user"]["id"]
    film, attended_user_ids = filmbot.start_watching_film(
        NominatorUserID=body["data"]["options"][0]["value"],
        DateTime=now,
        PresentUserIDs=[user_id],
    )
    response = {
        "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
        "data": {
            "content": _watch_content(film, attended_user_ids),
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
                }
            ],
        },
    }
    if not _send_to_discord(
        "POST", f"interactions/{body['id']}/{body['token']}/callback", response
    ):
        return response

    # The film has started and we have responded, so nothing from here on should
    # cause the command to fail
    try:
        others = [
            uid
            for uid in _get_others_in_voice_channel(
                filmbot, body["guild_id"], user_id
            )
            if _record_attendance(filmbot, uid, now)
        ]
        if others:
            _send_to_discord(
                "PATCH",
                f"webhooks/{body['application_id']}/{body['token']}/messages/@original",
                {
                    "content": _watch_content(
                        film, attended_user_ids + others
                    ),
                    "allowed_mentions": {"parse": []},
                },
            )
    except Exception:
        traceback.print_exc()
    return None


def encode_TMDB(tmdb_id, film_name_with_year):
    return f"TMDB:{tmdb_id}:{film_name_with_year}"


def decode_film(film_name_or_id):
    if film_name_or_id.startswith("TMDB:"):
        _, tmdb_id, film_name = film_name_or_id.split(":", 2)
        try:
            r = requests.get(
                f"https://api.themoviedb.org/3/movie/{tmdb_id}/external_ids",
                headers=_tmdb_headers(),
            )
            r.raise_for_status()
            raw_imdb_id = r.json().get("imdb_id")
            imdb_id = raw_imdb_id[2:] if raw_imdb_id else None
        except Exception:
            imdb_id = None
        return film_name, imdb_id
    else:
        return film_name_or_id, None


def display_nomination(nomination):
    position = nomination[0] + 1
    n = nomination[1]
    vote_count = n.CastVotes + n.AttendanceVotes
    s = "" if vote_count == 1 else "s"
    # Surround links with <> to avoid Discord previewing the links
    imdb = (
        f" [IMDB](<https://imdb.com/title/tt{n.IMDbID}>)"
        if n.IMDbID is not None
        else ""
    )
    return f"{position}. <@{n.DiscordUserID}> {n.FilmName} ({vote_count} vote{s}){imdb}"


def display_users_by_nomination(users):
    position = users[0] + 1
    userAndFilm = users[1]
    discordUserID = userAndFilm["User"].DiscordUserID
    if userAndFilm["Film"] is not None:
        film = userAndFilm["Film"]
        vote_count = film.CastVotes + film.AttendanceVotes
        # Surround links with <> to avoid Discord previewing the links
        film = (
            f"[{film.FilmName}](<https://imdb.com/title/tt{film.IMDbID}>)"
            if film.IMDbID is not None
            else film.FilmName
        )
        return f"{position}. {film} ({vote_count} 🗳) <@{discordUserID}>"
    else:
        return f"{position}. [No nomination] <@{discordUserID}>"


def display_watched(f: Film, user):
    film = f"**{f.FilmName}**" if user in f.UsersAttended else f.FilmName
    return f"- <t:{int(f.DateWatched.timestamp())}:d> {film} - <@{f.DiscordUserID}>"


def get_history(filmbot: FilmBot, user, nextKey=None, MessagePrefix=""):
    films, nextKey = filmbot.get_watched_films_after(
        Limit=HISTORY_LIMIT, ExclusiveStartKey=nextKey
    )
    if films:
        message = MessagePrefix

        lastFilmKey = None
        for film in films:
            line = display_watched(film, user) + "\n"
            if len(message) + len(line) > MAX_MESSAGE_SIZE:
                nextKey = lastFilmKey
                break

            lastFilmKey = film.SK
            message += line
    else:
        message = "No films have yet been watched."

    result = {
        "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
        "data": {
            "content": message,
            "flags": DiscordFlag.EPHEMERAL_FLAG,
        },
    }
    if nextKey:
        result["data"]["components"] = [
            {
                "type": DiscordMessageComponent.ACTION_ROW,
                "components": [
                    {
                        "type": DiscordMessageComponent.BUTTON,
                        "label": "More History",
                        "style": DiscordStyle.PRIMARY,
                        "custom_id": MessageComponentID.MORE_HISTORY + nextKey,
                    }
                ],
            }
        ]
    return result


def register_attendance(*, FilmBot, DiscordUserID, DateTime):
    status = FilmBot.record_attendance_vote(
        DiscordUserID=DiscordUserID, DateTime=DateTime
    )
    response = {
        "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
        "data": {
            "content": (
                f"<@{DiscordUserID}> has attended"
                if status == AttendanceStatus.REGISTERED
                else f"Your attendance has already been recorded"
            )
        },
    }
    # Don't allow users to flood the chat with `/here` commands
    if status == AttendanceStatus.ALREADY_REGISTERED:
        response["data"]["flags"] = DiscordFlag.EPHEMERAL_FLAG
    return response


def handle_application_command(event, client):
    """
    Handle the application commands that we support:
      * /nominate [FilmName]
      * /vote [FilmID]
      * /peek
      * /watch [FilmID]
      * /here
      * /retire [user]
    """
    now = dt.datetime.now()
    body = event["body-json"]
    command = body["data"]["name"]
    guild_id = body["guild_id"]
    filmbot = FilmBot(DynamoDBClient=client, GuildID=guild_id)
    user_id = body["member"]["user"]["id"]
    if command == "nominate":
        film_name_or_imdb = body["data"]["options"][0]["value"]
        film_name, imdb_id = decode_film(film_name_or_imdb)

        film_id = str(uuid1())
        filmbot.nominate_film(
            DiscordUserID=user_id,
            FilmName=film_name,
            IMDbID=imdb_id,
            NewFilmID=film_id,
            DateTime=now,
        )
        return {
            "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
            "data": {
                "content": (
                    f"<@{user_id}> has successfully nominated {film_name}.\n\n"
                    + "The current list of nominations are:\n"
                    + "\n".join(
                        map(
                            display_nomination,
                            enumerate(filmbot.get_nominations()),
                        )
                    )
                )
            },
        }
    elif command == "vote":
        nominator_id = body["data"]["options"][0]["value"]
        status, film = filmbot.cast_preference_vote(
            DiscordUserID=user_id, NominatorUserID=nominator_id
        )
        film_name = film.FilmName
        if status == VotingStatus.COMPLETE:
            return {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": (
                        f"<@{user_id}> has voted for {film_name}.\n\n"
                        "This was the final vote and the standings are:\n"
                        + "\n".join(
                            map(
                                display_nomination,
                                enumerate(filmbot.get_nominations()),
                            )
                        )
                    )
                },
            }
        else:
            return {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": f"<@{user_id}> has voted for {film_name}",
                },
            }

    elif command == "peek":
        users = filmbot.get_users_by_nomination()
        content = ""
        components = None
        if not users:
            content += "There are no current nominations. Each user can nominate with the `/nominate` command."
        else:
            content += "The current list of nominations are:\n" + "\n".join(
                map(
                    display_users_by_nomination,
                    enumerate(users),
                )
            )

            toNominate = list(
                filter(lambda u: not u["User"].has_nomination, users)
            )
            toVote = list(filter(lambda u: u["User"].VoteID is None, users))

            if toVote:
                content += "\n\nand these users need to vote:\n"

                def print_user(u):
                    return "- <@" + u["User"].DiscordUserID + ">"

                content += "\n".join(map(print_user, toVote))
            else:
                content += "All users have voted."

            if toNominate or toVote:
                components = [
                    {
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
                ]

        result = {
            "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
            "data": {
                "content": content,
                "flags": DiscordFlag.EPHEMERAL_FLAG,
            },
        }
        if components:
            result["data"]["components"] = components
        return result

    elif command == "watch":
        return watch(filmbot, body, now)
    elif command == "here":
        return register_attendance(
            FilmBot=filmbot, DiscordUserID=user_id, DateTime=now
        )
    elif command == "history":
        return get_history(
            filmbot,
            user_id,
            MessagePrefix="Here are the films that have been watched:\n",
        )
    elif command == "retire":
        target_user_id = body["data"]["options"][0]["value"]
        reason = filmbot.can_retire(DiscordUserID=target_user_id)
        if reason is not None:
            return {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": reason,
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            }
        return {
            "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
            "data": {
                "content": (
                    f"Please confirm whether you would like to retire <@{target_user_id}>.\n"
                    f"The following checks have passed:\n"
                    f"- <@{target_user_id}> has not cast a preference vote\n"
                    f"- No other user is currently voting for their nominated film\n"
                    f"- <@{target_user_id}> has not attended any of the last 5 films"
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
                                + target_user_id,
                            }
                        ],
                    }
                ],
            },
        }
    else:
        raise Exception(f"Unknown application command (/{command})")


def handle_autocomplete(event, client):
    """
    Handle the autocomplete for 3 of the application commands that we support:
      * /nominate [FilmName]
      * /vote [FilmID]
      * /watch [FilmID]
    """
    body = event["body-json"]
    command = body["data"]["name"]
    guild_id = body["guild_id"]
    if command == "nominate":
        partial_film_name = body["data"]["options"][0]["value"]
        MAX_RESULTS = 5
        r = requests.get(
            "https://api.themoviedb.org/3/search/movie",
            headers=_tmdb_headers(),
            params={"query": partial_film_name},
        )
        r.raise_for_status()
        results = r.json()["results"][:MAX_RESULTS]
        title_order = {}
        for m in results:
            title_order.setdefault(m["title"], len(title_order))
        results.sort(
            key=lambda m: (title_order[m["title"]], -m.get("vote_count", 0))
        )
        return {
            "type": DiscordResponse.APPLICATION_COMMAND_AUTOCOMPLETE_RESULT,
            "data": {
                "choices": [
                    {
                        "name": f"{m['title']} ({m.get('release_date', '')[:4]})",
                        "value": encode_TMDB(
                            m["id"],
                            f"{m['title']} ({m.get('release_date', '')[:4]})",
                        ),
                    }
                    for m in results
                ]
            },
        }

    elif command == "vote":
        user_id = body["member"]["user"]["id"]
        filmbot = FilmBot(DynamoDBClient=client, GuildID=guild_id)
        nominations = filmbot.get_nominations()

        # Reorder to have the oldest film show up first and filter out
        # our nomination as we can't vote for it.
        final_nominations = sorted(
            filter(lambda f: f.DiscordUserID != user_id, nominations),
            key=lambda f: f.DateNominated,
            reverse=True,
        )
        return {
            "type": DiscordResponse.APPLICATION_COMMAND_AUTOCOMPLETE_RESULT,
            "data": {
                "choices": films_to_choices(final_nominations),
            },
        }
    elif command == "watch":
        filmbot = FilmBot(DynamoDBClient=client, GuildID=guild_id)

        # Keep the films ordered with the highest nominated film at the top
        # as this is most likely the one we are going to watch
        nominations = filmbot.get_nominations()
        return {
            "type": DiscordResponse.APPLICATION_COMMAND_AUTOCOMPLETE_RESULT,
            "data": {
                "choices": films_to_choices(nominations),
            },
        }
    else:
        raise Exception(f"Autocomplete not supported for /{command}")


def handle_message_component(event, client):
    body = event["body-json"]
    now = dt.datetime.now()
    component_type = body["data"]["component_type"]
    if component_type != DiscordMessageComponent.BUTTON:
        raise Exception(f"Unknown message component ({component_type})!")

    custom_id = body["data"]["custom_id"]
    if custom_id == MessageComponentID.ATTENDANCE:
        filmbot = FilmBot(DynamoDBClient=client, GuildID=body["guild_id"])
        user_id = body["member"]["user"]["id"]
        return register_attendance(
            FilmBot=filmbot, DiscordUserID=user_id, DateTime=now
        )
    elif custom_id == MessageComponentID.SHAME:
        filmbot = FilmBot(DynamoDBClient=client, GuildID=body["guild_id"])
        users = filmbot.get_users().values()
        message = []
        toNominate = list(filter(lambda u: not u.has_nomination, users))
        toVote = list(filter(lambda u: u.VoteID is None, users))

        def display_user(user):
            return f"- <@{user.DiscordUserID}>"

        if toNominate:
            message.append("These users need to nominate:")
            message += map(display_user, toNominate)
            if toVote:
                # Add a separating newline
                message.append("")

        if toVote:
            message.append("These users need to vote:")
            message += map(display_user, toVote)
        elif not toNominate:
            message = ["There are no outstanding tasks."]

        return {
            "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
            "data": {"content": "\n".join(message)},
        }
    elif custom_id.startswith(MessageComponentID.MORE_HISTORY):
        filmbot = FilmBot(DynamoDBClient=client, GuildID=body["guild_id"])
        return get_history(
            filmbot,
            body["member"]["user"]["id"],
            nextKey=custom_id.removeprefix(MessageComponentID.MORE_HISTORY),
        )
    elif custom_id.startswith(MessageComponentID.CONFIRM_RETIRE):
        filmbot = FilmBot(DynamoDBClient=client, GuildID=body["guild_id"])
        target_user_id = custom_id.removeprefix(
            MessageComponentID.CONFIRM_RETIRE
        )
        filmbot.retire_user(DiscordUserID=target_user_id)
        return {
            "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
            "data": {
                "content": f"<@{target_user_id}> has been retired.",
            },
        }
    else:
        raise Exception(
            f"Unknown 'custom_id' for button component ({custom_id})!"
        )


def handle_discord(event, client):
    body = event["body-json"]
    type = body["type"]
    if type == DiscordRequest.PING:
        return {"type": DiscordResponse.PONG}
    if os.environ.get("MAINTENANCE_MODE"):
        if type == DiscordRequest.APPLICATION_COMMAND_AUTOCOMPLETE:
            return {
                "type": DiscordResponse.APPLICATION_COMMAND_AUTOCOMPLETE_RESULT,
                "data": {"choices": []},
            }
        return {
            "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
            "data": {
                "content": "The bot is currently under maintenance. Please try again later.",
                "flags": DiscordFlag.EPHEMERAL_FLAG,
            },
        }
    elif type == DiscordRequest.APPLICATION_COMMAND:
        try:
            return handle_application_command(event, client)
        except UserError as e:
            # If we get a `UserError` it's something we can display to the user
            return {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": str(e),
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            }
    elif type == DiscordRequest.MESSAGE_COMPONENT:
        try:
            return handle_message_component(event, client)
        except UserError as e:
            # If we get a `UserError` it's something we can display to the user
            return {
                "type": DiscordResponse.CHANNEL_MESSAGE_WITH_SOURCE,
                "data": {
                    "content": str(e),
                    "flags": DiscordFlag.EPHEMERAL_FLAG,
                },
            }
    elif type == DiscordRequest.APPLICATION_COMMAND_AUTOCOMPLETE:
        return handle_autocomplete(event, client)
    else:
        raise Exception(f"Unknown type ({type})!")
