import io
import logging
import re
from multiprocessing import Queue
from typing import Any

import aiohttp
import discord
from discord.utils import MISSING

from swald.ipc import (
    AttachmentPayload,
    ChannelInfo,
    MessageDeleted,
    MessageEdited,
    MessagePayload,
    MessageReceived,
    MessageReferencePayload,
    TypingReceived,
    UserPayload,
    WebhookMessageReceived,
)
from swald.patches.spacebar import SpacebarEndpoints, apply_compat_patch
from swald.protocols.commands import CommandHandler
from swald.recent import RecentIds

logger = logging.getLogger(__name__)

intents = discord.Intents.default()
intents.message_content = True


class SpacebarProtocol(CommandHandler):
    PLATFORM_MAX_ATTACHMENT = 9 * 1024 * 1024 # TODO: this change between instances

    def __init__(self, token: str, connection_id: str, to_bridge: Queue,
                 command_prefix: str = "!bridge ", max_attachment_bridge: int = 100 * 1024 * 1024,
                 api: str | None = None, gateway: str | None = None, cdn: str | None = None):
        self.token = token
        self.connection_id = connection_id
        self.to_bridge = to_bridge
        self.command_prefix = command_prefix
        self.max_attachment_bridge = max_attachment_bridge
        self.api = api or "https://api.rory.server.spacebar.chat"
        self.gateway = gateway or "https://gateway.rory.server.spacebar.chat"
        self.cdn = cdn or "https://cdn.rory.server.spacebar.chat"

        SpacebarEndpoints(api=self.api, cdn=self.cdn, gateway=self.gateway).apply()
        apply_compat_patch()

        self.bot = discord.Client(intents=intents)
        self._webhooks: dict[int, discord.Webhook] = {}
        self._webhook_user_ids: set[int] = set()
        self._sent_message_ids = RecentIds()
        self._perm_warns: dict[int, float] = {}

        self.bot.event(self.on_ready)
        self.bot.event(self.on_message)
        self.bot.event(self.on_raw_message_delete)
        self.bot.event(self.on_raw_message_edit)
        self.bot.event(self.on_typing)
        self.bot.event(self.on_thread_create)
        self.bot.event(self.on_thread_delete)

    async def on_ready(self):
        bot_id = self.bot.user.id
        logger.info("Connected to Spacebar")
        logger.info(
            f"Invite: https://fermo.sbar.fyi/oauth2/authorize"
            f"?instance={self.api}"
            f"&client_id={bot_id}&scope=bot"
            f"&permissions=8831554465295680"
        )

    async def list_channels(self) -> list[ChannelInfo]:
        channels = []
        for guild in self.bot.guilds:
            for channel in guild.text_channels:
                channels.append(ChannelInfo(
                    id=str(channel.id),
                    name=channel.name,
                    category=channel.category.name if channel.category else None,
                    guild=guild.name,
                ))
            # No Spacebar Support yet
        return channels

    async def _room_link_error(self, message) -> str | None:
        channel = message.channel
        if isinstance(channel, discord.Thread):
            return (
                "Threads cannot be bridged: Swald don't support Spacebar yet"
                f"Link a regular channel instead (`{self.command_prefix}create` "
                "in a text channel)."
            )
        return None

    async def _check_admin(self, message) -> bool:
        if not message.guild:
            return False
        return (
            message.author.id == message.guild.owner_id
            or message.author.guild_permissions.administrator
        )

    async def _send_dm(self, user, content: str) -> bool:
        try:
            await user.send(content)
            return True
        except discord.Forbidden:
            return False
        except Exception as e:
            # TODO: Fix spacebar
            logger.warning(
                f"[{self.connection_id}] DM to user {user.id} failed: {e}"
            )
            return False

    def message_parsing(self, content: str) -> str:
        if self.cdn:
            content = re.sub(
                r"<a?:(\w+):(\d+)>",
                lambda match: (
                    f"[{match.group(1)}]({self.cdn}/emojis/{match.group(2)}.webp?size=32)"
                ),
                content,
            )
        return content

    async def on_typing(self, channel, user, when):
        if user.id in self._webhook_user_ids | {self.bot.user.id}:
            return
        self.to_bridge.put(TypingReceived(
            connection_id=self.connection_id,
            room_id=str(channel.id),
        ))

    async def _resolve_channel(self, room_id: int | str):
        """Look up a channel in cache, falling back to the API."""
        channel = self.bot.get_channel(int(room_id))
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(int(room_id))
            except (discord.NotFound, discord.Forbidden):
                return None
        return channel

    async def send_typing(self, room_id):
        channel = await self._resolve_channel(room_id)
        if not channel:
            return
        await channel.trigger_typing()

    async def on_raw_message_edit(self, payload):
        if payload.message_id in self._sent_message_ids:
            return
        channel = await self._resolve_channel(payload.channel_id)
        if not channel:
            return
        try:
            message = await channel.fetch_message(payload.message_id)
        except discord.NotFound:
            return
        self.to_bridge.put(MessageEdited(
            connection_id=self.connection_id,
            message_id=str(message.id),
            content=self.message_parsing(message.content),
        ))

    async def edit_message(self, room_id, message_id, content):
        channel = await self._resolve_channel(room_id)
        if not channel:
            return
        thread = channel if isinstance(channel, discord.Thread) else None
        if thread:
            channel = channel.parent
        if channel is None:
            return
        try:
            webhook = await self._get_webhook(channel)
        except discord.HTTPException as e:
            if getattr(e, "code", None) == 50013 or getattr(e, "status", None) == 403:
                await self._warn_webhook_perm(channel, e)
            raise
        await webhook.edit_message(
            int(message_id), content=content,
            thread=thread if thread is not None else MISSING,
        )

    async def on_raw_message_delete(self, payload):
        self.to_bridge.put(MessageDeleted(
            connection_id=self.connection_id,
            message_id=str(payload.message_id),
        ))

    async def delete_message(self, room_id: str, message_id: str):
        channel = await self._resolve_channel(room_id)
        if not channel:
            return
        message = await channel.fetch_message(int(message_id))
        await message.delete()

    async def on_message(self, message):
        if message.author.bot:
            self._sent_message_ids.add(message.id)
            self.to_bridge.put(WebhookMessageReceived(
                connection_id=self.connection_id,
                message=MessagePayload(
                    id=str(message.id),
                    user=UserPayload(
                        id=str(message.author.id),
                        name=message.author.name,
                        avatar_url=str(message.author.display_avatar.url),
                    ),
                    reference=None,
                    content=self.message_parsing(message.content),
                    attachments=[],
                    room_id=str(message.channel.id),
                    connection_id=self.connection_id,
                ),
            ))
            return

        if (self.is_command(message.content)
                and await self._handle_command(message)):
            return

        reference = None
        if message.reference and message.reference.message_id:
            reference = MessageReferencePayload(
                connection_id=self.connection_id,
                room_id=str(message.channel.id),
                message_id=str(message.reference.message_id),
            )

        self.to_bridge.put(MessageReceived(
            connection_id=self.connection_id,
            message=MessagePayload(
                id=str(message.id),
                user=UserPayload(
                    id=str(message.author.id),
                    name=message.author.name,
                    avatar_url=str(message.author.display_avatar.url),
                ),
                reference=reference,
                content=self.message_parsing(message.content),
                attachments=[
                    AttachmentPayload(
                        id=str(a.id),
                        filename=a.filename,
                        url=a.url,
                        size=a.size,
                    )
                    for a in message.attachments
                ],
                room_id=str(message.channel.id),
                connection_id=self.connection_id,
            ),
        ))

    async def _get_webhook(
        self, channel: discord.TextChannel | discord.ForumChannel
    ) -> discord.Webhook:
        if channel.id in self._webhooks:
            return self._webhooks[channel.id]
        webhooks = await channel.webhooks()
        for wh in webhooks:
            if wh.user == self.bot.user:
                self._webhooks[channel.id] = wh
                self._webhook_user_ids.add(wh.user.id)
                return wh
        wh = await channel.create_webhook(name="swald")
        self._webhooks[channel.id] = wh
        self._webhook_user_ids.add(wh.user.id)
        return wh

    async def _warn_webhook_perm(self, channel, exc: Exception):
        """Tell the channel why messages are not relayed. """
        import time

        now = time.monotonic()
        if now - self._perm_warns.get(channel.id, 0.0) < 600:
            return
        self._perm_warns[channel.id] = now
        logger.warning(
            f"[{self.connection_id}] Missing MANAGE_WEBHOOKS in channel "
            f"{channel.id}: {exc}"
        )
        try:
            await channel.send(
                "!! **swald** cannot relay messages from other platforms here: "
                "I need the **Manage Webhooks** permission in this channel. "
                "Ask a server admin to grant it."
            )
        except Exception:
            pass

    async def send_message(self, room_id: str, message, reply_to: str | None = None) -> str | None:
        channel = await self._resolve_channel(room_id)
        if not channel:
            raise ValueError(f"Channel {room_id} not found")

        thread = None
        if isinstance(channel, discord.Thread):
            thread = channel
            channel = channel.parent
        if channel is None:
            raise ValueError(f"Parent channel of thread {room_id} not found")
        try:
            webhook = await self._get_webhook(channel)
        except discord.HTTPException as e:
            if getattr(e, "code", None) == 50013 or getattr(e, "status", None) == 403:
                await self._warn_webhook_perm(channel, e)
            raise

        files = []
        extra_content_parts = []
        async with aiohttp.ClientSession() as session:
            for attachment in message.attachments:
                if attachment.size > self.max_attachment_bridge:
                    extra_content_parts.append(
                        f"{attachment.url} (File too big for {self.connection_id})"
                    )
                    continue
                if attachment.data is not None:
                    data = attachment.data
                else:
                    logger.info(
                        f"Downloading {attachment.filename} from "
                        f"{message.room_id} on {message.connection_id}"
                    )
                    async with session.get(attachment.url) as resp:
                        data = await resp.read()
                logger.info(
                    f"Uploading {attachment.filename} to "
                    f"{room_id} on {self.connection_id}"
                )
                files.append(
                    discord.File(io.BytesIO(data), filename=attachment.filename)
                )

        content = message.content or None
        if extra_content_parts:
            tail = "\n".join(extra_content_parts)
            content = f"{content}\n{tail}" if content else tail

        message_reference = None
        if reply_to:
            message_reference = {
                "message_id": str(reply_to),
                "channel_id": str(room_id),
            }
            if getattr(channel, "guild", None):
                message_reference["guild_id"] = str(channel.guild.id)

        send_kwargs: dict[str, Any] = {
            "wait": True,
            "username": message.user.name,
            "avatar_url": message.user.avatar_url,
            "files": files if files else None,
            "message_reference": message_reference,
        }
        if thread is not None:
            send_kwargs["thread"] = thread
        if content:
            send_kwargs["content"] = content

        sent_message = await webhook.send(**send_kwargs)
        if sent_message:
            self._sent_message_ids.add(sent_message.id)
            return str(sent_message.id)
        return None

    async def on_thread_create(self, thread):
        # No Spacebar support yet
        pass

    async def on_thread_delete(self, thread):
        pass

    async def create_thread(self, room_id: str, name: str, message):
        # No Spacebar support yet
        return None

    async def start(self):
        await self.bot.start(self.token)
