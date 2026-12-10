import asyncio
import io
import logging
import re
from multiprocessing import Queue
from typing import Any

import aiohttp
import fluxer

from swald.ipc import (
    AttachmentPayload,
    ChannelInfo,
    MessageDeleted,
    MessageEdited,
    MessagePayload,
    MessageReceived,
    MessageReferencePayload,
    ThreadCreated,
    ThreadDeleted,
    TypingReceived,
    UserPayload,
    WebhookMessageReceived,
)
from swald.patches.fluxer import THREAD_TYPES
from swald.patches.fluxer import Channel as FluxerChannel
from swald.protocols.commands import CommandHandler
from swald.recent import RecentIds

logger = logging.getLogger(__name__)


class FluxerProtocol(CommandHandler):
    PLATFORM_MAX_ATTACHMENT = 500 * 1024 * 1024

    def __init__(self, token: str, connection_id: str, to_bridge: Queue,
                 command_prefix: str = "!bridge ", max_attachment_bridge: int = 100 * 1024 * 1024,
                 url: str | None = None):
        self.token = token
        self.connection_id = connection_id
        self.to_bridge = to_bridge
        self.command_prefix = command_prefix
        self.max_attachment_bridge = min(max_attachment_bridge, self.PLATFORM_MAX_ATTACHMENT)

        bot_kwargs = {"command_prefix": "!", "intents": fluxer.Intents.default() | fluxer.Intents.MESSAGE_CONTENT}
        if url:
            bot_kwargs["api_url"] = url
        self.bot = fluxer.Bot(**bot_kwargs)
        self._webhooks: dict[str, fluxer.Webhook] = {}
        self._webhook_user_ids: set[int] = set()
        self._perm_warns: dict[str, float] = {}
        self._sent_message_ids = RecentIds()

        self.bot.event(self.on_ready)
        self.bot.event(self.on_message)
        self.bot.event(self.on_message_delete)
        self.bot.event(self.on_message_edit)
        self.bot.event(self.on_typing_start)
        self.bot.event(self.on_thread_create)
        self.bot.event(self.on_thread_delete)

    async def on_ready(self):
        bot_id = self.bot.user.id
        logger.info("Connected to Fluxer")
        logger.info(
            f"Invite: https://web.canary.fluxer.app/oauth2/authorize"
            f"?client_id={bot_id}&scope=bot&permissions=8831554465295680"
        )

    async def list_channels(self) -> list[ChannelInfo]:
        channels = []
        for guild in self.bot.guilds:
            guild_channels = {
                ch.id: ch for ch in self.bot.guild_channels(guild.id)
            }
            for channel in guild_channels.values():
                if channel.type not in (
                    fluxer.ChannelType.GUILD_TEXT,
                    fluxer.ChannelType.GUILD_ANNOUNCEMENT,
                ) and not channel.is_thread:
                    continue
                category = None
                if channel.parent_id and channel.parent_id in guild_channels:
                    category = guild_channels[channel.parent_id].name
                channels.append(ChannelInfo(
                    id=str(channel.id),
                    name=channel.name,
                    category=category,
                    guild=guild.name,
                ))
        return channels

    async def _check_admin(self, message) -> bool:
        if not hasattr(message, "guild") or not message.guild:
            return False
        if message.author.id == message.guild.owner_id:
            return True
        try:
            member = await message.guild.fetch_member(message.author.id)
            roles = await message.guild.fetch_roles()
            role_perms = 0
            member_role_ids = set(member.roles)
            for role in roles:
                if role.id == message.guild.id or role.id in member_role_ids:
                    role_perms |= role.permissions
            return bool(role_perms & int(fluxer.Permissions.ADMINISTRATOR))
        except (fluxer.NotFound, fluxer.Forbidden):
            return False

    async def _send_dm(self, user, content: str) -> bool:
        try:
            await user.send(content)
            return True
        except (fluxer.Forbidden, fluxer.HTTPException):
            return False

    def message_parsing(self, content: str) -> str:
        content = re.sub(
            r"<a?:(\w+):(\d+)>",
            lambda match: (
                f"[{match.group(1)}](https://fluxerusercontent.com/emojis/{match.group(2)}.webp?size=32)"
            ),
            content,
        )
        return content

    async def on_typing_start(self, data):
        if int(data["user_id"]) in self._webhook_user_ids | {self.bot.user.id}:
            return
        self.to_bridge.put(TypingReceived(
            connection_id=self.connection_id,
            room_id=str(data["channel_id"]),
        ))

    async def send_typing(self, room_id):
        channel = await self.bot.fetch_channel(int(room_id))
        if not channel:
            return
        await channel.trigger_typing()

    async def on_message_edit(self, message):
        if message.id in self._sent_message_ids:
            return
        if message.author.bot or message.author.id in self._webhook_user_ids:
            return
        self.to_bridge.put(MessageEdited(
            connection_id=self.connection_id,
            message_id=str(message.id),
            content=self.message_parsing(message.content),
        ))

    async def on_thread_create(self, channel, newly_created: bool = False):
        logger.info(
            f"[{self.connection_id}] Thread created: "
            f"{channel.name} ({channel.id}) in {channel.parent_id}"
        )
        if not newly_created:
            return
        parent = self.bot.get_channel(int(channel.parent_id or 0))
        if parent is None or not parent.is_forum:
            return
        await asyncio.sleep(1)
        first_message = None
        try:
            messages = await channel.fetch_messages(limit=1)
        except Exception:
            logger.warning(
                f"[{self.connection_id}] Could not fetch first message "
                f"of new forum post {channel.id}"
            )
            messages = []
        if messages:
            msg = messages[0]
            first_message = MessagePayload(
                id=str(msg.id),
                user=UserPayload(
                    id=str(msg.author.id),
                    name=msg.author.username,
                    avatar_url=msg.author.avatar_url,
                ),
                reference=None,
                content=self.message_parsing(msg.content),
                attachments=[
                    AttachmentPayload(
                        id=str(a.id),
                        filename=a.filename,
                        url=a.url,
                        size=a.size,
                    )
                    for a in msg.attachments
                ],
                room_id=str(channel.id),
                connection_id=self.connection_id,
            )
        self.to_bridge.put(ThreadCreated(
            connection_id=self.connection_id,
            thread_id=str(channel.id),
            name=channel.name or "forum post",
            parent_room_id=str(channel.parent_id),
            newly_created=True,
            first_message=first_message,
        ))

    async def on_thread_delete(self, data):
        self.to_bridge.put(ThreadDeleted(
            connection_id=self.connection_id,
            thread_id=str(data["id"]),
        ))

    async def create_thread(self, room_id: str, name: str, message) -> tuple[str, str | None] | None:
        """Create a forum post (or a thread) in a room.

        Returns (thread_id, first_message_id); first_message_id is set when
        the first message was embedded into the post.
        """
        channel = self.bot.get_channel(int(room_id))
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(str(room_id))
            except fluxer.NotFound:
                raise ValueError(f"Channel {room_id} not found")

        content_parts = []
        if message is not None:
            if message.content:
                content_parts.append(message.content)
            for a in message.attachments:
                content_parts.append(f"{a.filename}: {a.url}")
        content = "\n".join(content_parts)

        if channel.is_forum:
            payload = {
                "name": (name or "forum post")[:100],
                "message": {"content": content or name or "forum post"},
            }
            data = await self.bot._http.start_thread(channel.id, payload)
            thread_id = data["id"]
            first_message_id = (data.get("message") or {}).get("id")
            self.bot._channels[int(thread_id)] = FluxerChannel.from_data(
                {**data, "type": 11, "guild_id": str(channel.guild_id),
                 "parent_id": str(channel.id)},
                self.bot._http,
            )
            return thread_id, first_message_id

        if channel.type in (fluxer.ChannelType.GUILD_TEXT,
                            fluxer.ChannelType.GUILD_ANNOUNCEMENT):
            data = await self.bot._http.start_thread(
                channel.id, {"name": (name or "thread")[:100], "type": 11}
            )
            self.bot._channels[int(data["id"])] = FluxerChannel.from_data(
                {**data, "guild_id": str(channel.guild_id),
                 "parent_id": str(channel.id)},
                self.bot._http,
            )
            return data["id"], None

        return None

    async def edit_message(self, room_id, message_id, content):
        try:
            webhook, thread_id = await self._resolve_webhook(room_id)
        except fluxer.Forbidden as e:
            await self._warn_webhook_perm(room_id, e)
            raise
        await webhook.edit_message(
            int(message_id), content=content, thread_id=thread_id
        )

    async def on_message_delete(self, data):
        self.to_bridge.put(MessageDeleted(
            connection_id=self.connection_id,
            message_id=str(data["id"]),
        ))

    async def delete_message(self, room_id: str, message_id: str):
        await self.bot.delete_message(int(room_id), int(message_id))

    async def on_message(self, message):
        if message.author.bot or message.author.id in self._webhook_user_ids:
            self._sent_message_ids.add(message.id)
            self.to_bridge.put(WebhookMessageReceived(
                connection_id=self.connection_id,
                message=MessagePayload(
                    id=str(message.id),
                    user=UserPayload(
                        id=str(message.author.id),
                        name=message.author.username,
                        avatar_url=message.author.avatar_url,
                    ),
                    reference=None,
                    content=self.message_parsing(message.content),
                    attachments=[],
                    room_id=str(message.channel_id),
                    connection_id=self.connection_id,
                ),
            ))
            return

        if (self.is_command(message.content)
                and await self._handle_command(message)):
            return

        reference = None
        if message.referenced_message:
            reference = MessageReferencePayload(
                connection_id=self.connection_id,
                room_id=str(message.channel_id),
                message_id=str(message.referenced_message.id),
            )

        self.to_bridge.put(MessageReceived(
            connection_id=self.connection_id,
            message=MessagePayload(
                id=str(message.id),
                user=UserPayload(
                    id=str(message.author.id),
                    name=message.author.username,
                    avatar_url=message.author.avatar_url,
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
                room_id=str(message.channel_id),
                connection_id=self.connection_id,
            ),
        ))

    async def _get_webhook(self, channel_id: str) -> fluxer.Webhook | None:
        if channel_id in self._webhooks:
            return self._webhooks[channel_id]
        webhooks = await self.bot.fetch_channel_webhooks(channel_id)
        for wh in webhooks:
            if wh.user.id == self.bot.user.id:
                self._webhooks[channel_id] = wh
                self._webhook_user_ids.add(wh.user.id)
                return wh
        wh = await self.bot.create_webhook(channel_id, name="swald")
        self._webhooks[channel_id] = wh
        self._webhook_user_ids.add(wh.user.id)
        return wh

    async def _resolve_webhook(self, room_id: str) -> tuple[fluxer.Webhook, int | str | None]:
        """Return the webhook to use for a room, plus the thread_id to post in. """
        channel = self.bot.get_channel(int(room_id))
        if channel is None:
            try:
                channel = await self.bot.fetch_channel(str(room_id))
            except fluxer.NotFound:
                raise ValueError(f"Channel {room_id} not found")
        if channel.is_thread:
            webhook = await self._get_webhook(str(channel.parent_id))
            return webhook, channel.id
        webhook = await self._get_webhook(str(channel.id))
        return webhook, None

    async def _warn_webhook_perm(self, channel_id: int | str, exc: Exception):
        """Tell the channel why messages are not relayed.  """
        import time

        channel = self.bot.get_channel(int(channel_id))
        now = time.monotonic()
        if channel is None or now - self._perm_warns.get(str(channel_id), 0.0) < 600:
            return
        self._perm_warns[str(channel_id)] = now
        logger.warning(
            f"[{self.connection_id}] Missing permissions for webhooks in "
            f"channel {channel_id}: {exc}"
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
        try:
            webhook, thread_id = await self._resolve_webhook(room_id)
        except fluxer.Forbidden as e:
            await self._warn_webhook_perm(room_id, e)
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
                    fluxer.File(io.BytesIO(data), filename=attachment.filename)
                )

        content = message.content or None
        if extra_content_parts:
            tail = "\n".join(extra_content_parts)
            content = f"{content}\n{tail}" if content else tail

        send_kwargs: dict[str, Any] = {
            "username": message.user.name,
            "avatar_url": message.user.avatar_url,
            "files": files if files else None,
            "message_reference": {
                "message_id": reply_to,
                "channel_id": room_id,
            } if reply_to else None,
            "thread_id": thread_id,
            "wait": True,
        }
        if content:
            send_kwargs["content"] = content

        sent_message = await webhook.send(**send_kwargs)
        if sent_message:
            self._sent_message_ids.add(sent_message.id)
        return str(sent_message.id) if sent_message else None

    async def start(self):
        await self.bot.start(self.token)
