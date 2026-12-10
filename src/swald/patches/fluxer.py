import json as json_mod
from typing import Any

import aiohttp
import fluxer
from fluxer.models.channel import Channel

ANNOUNCEMENT_THREAD = 10
PUBLIC_THREAD = 11
PRIVATE_THREAD = 12
GUILD_FORUM = 15
GUILD_MEDIA = 16

THREAD_TYPES = frozenset({ANNOUNCEMENT_THREAD, PUBLIC_THREAD, PRIVATE_THREAD})
FORUM_TYPES = frozenset({GUILD_FORUM, GUILD_MEDIA})

def _channel_is_thread(self) -> bool:
    return self.type in THREAD_TYPES


def _channel_is_forum(self) -> bool:
    return self.type in FORUM_TYPES

async def get_guild_active_threads(self, guild_id: int | str) -> list[dict[str, Any]]:
    """List the active threads the bot can view in a guild."""
    route = self._route(
        "GET", "/guilds/{guild_id}/threads/active", guild_id=guild_id
    )
    return await self.request(route)


async def start_thread(
    self, channel_id: int | str, payload: dict[str, Any]
) -> dict[str, Any]:
    """Start a thread in a channel, or create a post in a forum channel."""
    route = self._route("POST", "/channels/{channel_id}/threads", channel_id=channel_id)
    return await self.request(route, json=payload)


async def start_thread_from_message(
    self, channel_id: int | str, message_id: int | str, payload: dict[str, Any]
) -> dict[str, Any]:
    """Start a thread from an existing message."""
    route = self._route(
        "POST",
        "/channels/{channel_id}/messages/{message_id}/threads",
        channel_id=channel_id,
        message_id=message_id,
    )
    return await self.request(route, json=payload)

def client_get_channel(self, channel_id: int | str) -> Channel | None:
    """Look a channel up in the cache."""
    return self._channels.get(int(channel_id))


def client_guild_channels(self, guild_id: int | str) -> list[Channel]:
    """All cached channels (including threads) belonging to a guild."""
    gid = int(guild_id)
    return [c for c in self._channels.values() if c.guild_id == gid]


async def execute_webhook(
    self,
    webhook_id: int | str,
    token: str,
    *,
    content: str | None = None,
    embeds: list[dict[str, Any]] | None = None,
    username: str | None = None,
    avatar_url: str | None = None,
    wait: bool = False,
    files: list[dict[str, Any]] | None = None,
    message_reference: dict[str, Any] | None = None,
    thread_id: int | str | None = None,
) -> dict[str, Any] | None:
    route = self._route(
        "POST",
        "/webhooks/{webhook_id}/{token}",
        webhook_id=webhook_id,
        token=token,
    )

    payload: dict[str, Any] = {}

    if content is not None:
        payload["content"] = content
    if embeds is not None:
        payload["embeds"] = embeds
    if username is not None:
        payload["username"] = username
    if avatar_url is not None:
        payload["avatar_url"] = avatar_url
    if message_reference is not None:
        payload["message_reference"] = message_reference

    params: dict[str, str] | None = None
    if wait or thread_id is not None:
        params = {}
        if wait:
            params["wait"] = "true"
        if thread_id is not None:
            params["thread_id"] = str(thread_id)

    if files:
        form = aiohttp.FormData()

        payload["attachments"] = [
            {"id": i, "filename": file["filename"]} for i, file in enumerate(files)
        ]

        form.add_field(
            "payload_json",
            json_mod.dumps(payload),
            content_type="application/json",
        )

        for i, file in enumerate(files):
            form.add_field(
                f"files[{i}]",
                file["data"],
                filename=file["filename"],
            )

        return await self.request(route, data=form, params=params)

    return await self.request(
        route,
        json=payload,
        params=params,
    )


async def webhook_send(
    self,
    content: str | None = None,
    *,
    embeds: list[dict[str, Any]] | None = None,
    username: str | None = None,
    avatar_url: str | None = None,
    file: fluxer.File | None = None,
    files: list[fluxer.File] | None = None,
    wait: bool = False,
    message_reference: dict[str, Any] | None = None,
    thread_id: int | str | None = None,
) -> fluxer.Message | None:
    if not self._http:
        raise RuntimeError("Cannot send with webhook without HTTPClient")

    file_list: list[dict[str, Any]] | None = None

    if file is not None:
        file_list = [file.to_dict()]
    elif files is not None:
        file_list = [f.to_dict() for f in files]

    data = await self._http.execute_webhook(
        self.id,
        self.token,
        content=content,
        embeds=embeds,
        username=username,
        avatar_url=avatar_url,
        wait=wait,
        files=file_list,
        message_reference=message_reference,
        thread_id=thread_id,
    )

    if data is not None:
        return fluxer.Message.from_data(data, self._http)

    return None


async def edit_webhook_message(
    self,
    webhook_id: int | str,
    token: str,
    message_id: int | str,
    *,
    content: str | None = None,
    thread_id: int | str | None = None,
) -> dict[str, Any]:
    route = self._route(
        "PATCH",
        "/webhooks/{webhook_id}/{token}/messages/{message_id}",
        webhook_id=webhook_id,
        token=token,
        message_id=message_id,
    )
    payload: dict[str, Any] = {}
    if content is not None:
        payload["content"] = content
    params = {"thread_id": str(thread_id)} if thread_id is not None else None
    return await self.request(route, json=payload, params=params)


async def webhook_edit_message(
    self,
    message_id: int | str,
    *,
    content: str | None = None,
    thread_id: int | str | None = None,
) -> fluxer.Message | None:
    if not self._http:
        raise RuntimeError("Cannot edit message with webhook without HTTPClient")

    data = await self._http.edit_webhook_message(
        self.id,
        self.token,
        message_id,
        content=content,
        thread_id=thread_id,
    )

    if data is not None:
        return fluxer.Message.from_data(data, self._http)

    return None

def _make_dispatch(original):
    """Wrap Client._dispatch to handle THREAD_* events."""

    async def dispatch(self, event_name: str, data: Any) -> None:
        if event_name in ("THREAD_CREATE", "THREAD_UPDATE"):
            channel = Channel.from_data(data, self._http)
            if channel.guild_id is not None:
                channel._guild = self._guilds.get(channel.guild_id)
            self._channels[channel.id] = channel
            if event_name == "THREAD_CREATE":
                await self._fire(
                    "on_thread_create", channel,
                    bool(data.get("newly_created", False)),
                )
            else:
                await self._fire("on_thread_update", channel)
            return

        if event_name == "THREAD_DELETE":
            self._channels.pop(int(data["id"]), None)
            await self._fire("on_thread_delete", data)
            return

        if event_name == "THREAD_LIST_SYNC":
            guild = self._guilds.get(int(data["guild_id"]))
            for thread_data in data.get("threads", []):
                channel = Channel.from_data(thread_data, self._http)
                channel._guild = guild
                self._channels[channel.id] = channel
            return

        if event_name == "GUILD_CREATE":
            # Let the original handler cache the guild and its channels first, then cache the threads shipped with the guild payload
            await original(self, event_name, data)
            guild = self._guilds.get(int(data["id"]))
            for thread_data in data.get("threads", []):
                channel = Channel.from_data(thread_data, self._http)
                channel._guild = guild
                self._channels[channel.id] = channel
            return

        await original(self, event_name, data)

    return dispatch


def apply():
    Channel.is_thread = property(_channel_is_thread)
    Channel.is_forum = property(_channel_is_forum)

    fluxer.HTTPClient.get_guild_active_threads = get_guild_active_threads
    fluxer.HTTPClient.start_thread = start_thread
    fluxer.HTTPClient.start_thread_from_message = start_thread_from_message

    fluxer.Client.get_channel = client_get_channel
    fluxer.Client.guild_channels = client_guild_channels

    fluxer.HTTPClient.execute_webhook = execute_webhook
    fluxer.HTTPClient.edit_webhook_message = edit_webhook_message
    fluxer.Webhook.send = webhook_send
    fluxer.Webhook.edit_message = webhook_edit_message

    fluxer.Client._dispatch = _make_dispatch(fluxer.Client._dispatch)
