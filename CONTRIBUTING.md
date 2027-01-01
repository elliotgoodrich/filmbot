# Contributing

## Building and running tests

  1. `cd discord_handler`
  2. `pip install -r dev_requirements.txt -r requirements.txt`
  3. `python -m unittest discover -v`

## Testing changes in Discord

[`dev_server.py`](discord_handler/dev_server.py) runs FilmBot on your machine
using your own Discord application. It doesn't need an AWS account, as
DynamoDB is replaced by an in-memory mock. All data is lost when the server
stops.

First-time setup:

  1. Create an application in the [Discord Developer Portal](https://discord.com/developers/applications)
  2. Under "Installation", add the `bot` scope next to `applications.commands` for "Guild Install" and select the "View Channels" and "Connect" permissions, which `/watch` needs to find who is in the voice channel. Then use the install link to add it to a Discord server that you use for testing
  3. Create a `.env` file at the root of the repository, which is ignored by Git, containing:

     ```
     DISCORD_APPLICATION_ID=...
     FILMBOT_PUBLIC_KEY=...
     DISCORD_BOT_TOKEN=...
     TMDB_TOKEN=...
     ```

      * `DISCORD_APPLICATION_ID` is the "Application ID" under "General Information"
      * `FILMBOT_PUBLIC_KEY` is the "Public Key" under "General Information"
      * `DISCORD_BOT_TOKEN` is the token under "Bot", and is needed to register commands and for `/watch` to find who is in the voice channel
      * `TMDB_TOKEN` is an "API Read Access Token" from [The Movie Database](https://www.themoviedb.org/settings/api), and is needed for `/nominate` to autocomplete
  4. Install [`cloudflared`](https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/downloads/), or any other tool that can expose a local port over HTTPS

Then, to run your changes:

  1. `cd discord_handler`
  2. `python dev_server.py`
  3. In another terminal, `cloudflared tunnel --url http://localhost:8000`
  4. Set "Interactions Endpoint URL" under "General Information" to the `https://` URL printed by `cloudflared`. This URL changes each time `cloudflared` is restarted

Restart `dev_server.py` to pick up code changes.

The first time, and whenever you change
[`commands.json`](sync_application_commands/commands.json), register the
commands with your application from the root of the repository:

```
python sync_application_commands/sync_application_commands.py --commands sync_application_commands/commands.json
```

Never share your bot token or commit it to the repository.

## Formatting

  1. `python -m black .`

## Deploying

All commits to `main` that pass the unit tests will be deployed automatically.

The timeout of the Lambda function must be at least 20 seconds, as `/watch`
replies to Discord first and then looks up who else is in the voice channel.

## Architecture

  * [`lambda_function.py`](discord_handler/lambda_function.py) is the AWS Lambda entry point, which calls into
  * [`discord_handler.py`](discord_handler/discord_handler.py), which handles the application commands, autocomplete, and button clicks from Discord. This calls into
  * [`filmbot.py`](discord_handler/filmbot.py), where most of the application logic resides

Additionally on deployment,

  * [`sync_application_commands.py`](sync_application_commands/sync_application_commands.py), deploys the Discord applications commands in [`commands.json`](sync_application_commands/commands.json)

## Table Schema

There is one DynamoDB table needed by FilmBot called "filmbot-table".  It has a partition key
called "PK" and a sort key called "SK".

The partition key will be Discord Guild ID.

The sort key will take one of the following forms:
  1. `"DISCORDUSER#" + DiscordUserID`
  2. `"FILM#WATCHED#" + DateTimeStarted + "#" + FilmID`

Where:
  * `DiscordUserID` is the user's Discord ID (supplied by Discord)
  * `FilmID` is a UUID that we generate per film
  * `DateTimeStarted` is an ISO 8601 formatted string of the UTC datetime that
     film was started being watched

For example:
  1. `"DISCORDUSER#16393729388392"`
  2. `"FILM#WATCHED#2022-01-19T21:35:58.000000#76988c8a-a15d-48a9-8805-5c7f1723e298"`

### "DISCORDUSER#*" Record Format

The records with sort key starting with `"DISCORDUSER#"` contain the following fields:
  * `VoteID` is a string matching another user's `DiscordUserID` that represents the user this person has voted for, or `NULL` if this user has not voted yet in this round
  * `AttendanceVoteID` is a string matching a `FilmID` that represents the last film this user recorded attendance for, or `NULL` if this user has not recorded attendance for the latest watched film

When a user has an active nomination, the following additional fields are present:
  * `FilmID` is a UUID identifying the nominated film (also used as part of the `"FILM#WATCHED#"` sort key when the film is later watched)
  * `FilmName` is a string representation of the film's name
  * `IMDbID` is `NULL` or an IMDb ID (e.g. `"0113375"`)
  * `CastVotes` is a non-negative integer representing the number of preference votes cast for this film
  * `AttendanceVotes` is a non-negative integer representing the number of attendance votes accumulated by this user's nominations over time
  * `DateNominated` is an ISO 8601 formatted string of the UTC datetime this film was nominated

### "FILM#WATCHED#*" Record Format

The records with sort key starting with `"FILM#WATCHED#"` contain the following fields:
  * `FilmName` is a string representation of the film's name
  * `DiscordUserID` is the Discord ID of the user who nominated this film
  * `IMDbID` is `NULL` or an IMDb ID (e.g. `"0113375"`)
  * `CastVotes` is a non-negative integer representing the number of preference votes the film received
  * `AttendanceVotes` is a non-negative integer representing the number of attendance votes for the user who nominated this film
  * `UsersAttended` is a non-empty set of Discord user IDs of those who attended, or is missing if no-one has been recorded yet (DynamoDB does not support empty string sets)
  * `DateNominated` is an ISO 8601 formatted string of the UTC datetime this film was nominated