import logging
import re

from swald.protocol_process import send_command

logger = logging.getLogger(__name__)


class CommandHandler:
    async def _cmd_help(self) -> str:
        p = self.command_prefix
        return (
            "**Available commands:**\n"
            f"`{p}ping` - Pong?\n"
            f"`{p}create` - Create a new bridge\n"
            f"`{p}add` - Generate a temporary code (DM)\n"
            f"`{p}join <code>` - Join a bridge with a code\n"
            f"`{p}list` - List bridges for this channel\n"
            f"`{p}leave` - Leave the bridge for this channel\n"
            f"`{p}autolink` - Auto-link channels by name across platforms\n"
            f"`{p}confirm [1-5 9]` - Confirm all or a selection of a pending action\n"
            f"`{p}cancel` - Cancel pending action\n"
            f"`{p}help` - Show this help"
        )

    async def _cmd_list(self, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "list", self.connection_id, room_id
        )

    async def _cmd_create(self, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "create", self.connection_id, room_id
        )

    async def _cmd_add(self, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "add", self.connection_id, room_id
        )

    async def _cmd_join(self, code: str, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "join", self.connection_id, room_id, [code]
        )

    async def _cmd_leave(self, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "leave", self.connection_id, room_id
        )

    async def _cmd_autolink(self, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "autolink", self.connection_id, room_id
        )

    async def _cmd_confirm(self, room_id: str, args: list[str] | None = None) -> str:
        return await send_command(
            self.to_bridge, "confirm", self.connection_id, room_id, args or []
        )

    async def _cmd_cancel(self, room_id: str) -> str:
        return await send_command(
            self.to_bridge, "cancel", self.connection_id, room_id
        )

    def is_command(self, content: str) -> bool:
        stripped = content.strip()
        if stripped == self.command_prefix.rstrip():
            return True
        return content.startswith(self.command_prefix)

    async def _room_link_error(self, message) -> str | None:
        """Return an error message if this room cannot be bridged (None = OK). """
        return None

    async def _send_response(self, message, content: str):
        try:
            await message.channel.send(content)
        except Exception:
            logger.exception(f"[{self.connection_id}] Failed to send response")

    async def _handle_command(self, message) -> bool:
        content = message.content
        if not self.is_command(content):
            return False

        stripped = content.strip()
        bare_prefix = self.command_prefix.rstrip()
        if stripped == bare_prefix:
            await self._send_response(message, await self._cmd_help())
            return True

        args = content[len(self.command_prefix):].strip().split()
        if not args:
            await self._send_response(message, await self._cmd_help())
            return True

        cmd = args[0].lower()
        room_id = str(message.channel.id)

        if cmd in ("create", "join", "autolink"):
            error = await self._room_link_error(message)
            if error:
                await self._send_response(message, error)
                return True

        if cmd == "ping":
            result = await send_command(
                self.to_bridge, "ping", self.connection_id, room_id
            )
            if result:
                await self._send_response(message, result)
            return True

        if cmd == "help":
            await self._send_response(message, await self._cmd_help())
            return True

        if cmd == "list":
            result = await self._cmd_list(room_id)
            if result:
                await self._send_response(message, result)
            return True

        if not await self._check_admin(message):
            await self._send_response(message, self._admin_permission_message)
            return True

        if cmd == "create":
            result = await self._cmd_create(room_id)
            if result:
                await self._send_response(message, result)
            return True

        if cmd == "add":
            result = await self._cmd_add(room_id)
            if result and re.fullmatch(r"[A-Z0-9]{8}", result):
                sent = await self._send_dm(
                    message.author,
                    f"Your bridge code: `{result}`\n"
                    f"Use `{self.command_prefix}join {result}` on the other channel.",
                )
                if sent:
                    await self._send_response(message, "Code sent via DM!")
                else:
                    await self._send_response(
                        message,
                        f"I can't send you a DM. Here's your code: `{result}`"
                    )
            else:
                await self._send_response(message, result)
            return True

        if cmd == "join":
            if len(args) < 2:
                await self._send_response(
                    message,
                    f"Usage: `{self.command_prefix}join <code>`"
                )
                return True
            result = await self._cmd_join(args[1], room_id)
            if result:
                await self._send_response(message, result)
            return True

        if cmd == "leave":
            result = await self._cmd_leave(room_id)
            if result:
                await self._send_response(message, result)
            return True

        if cmd == "autolink":
            await self._respond_with_placeholder(
                message,
                f"{self.command_prefix}autolink: preparing the channel list…",
                self._cmd_autolink(room_id),
            )
            return True

        if cmd == "confirm":
            await self._respond_with_placeholder(
                message,
                f"{self.command_prefix}confirm: linking channels…",
                self._cmd_confirm(room_id, args[1:]),
            )
            return True

        if cmd == "cancel":
            result = await self._cmd_cancel(room_id)
            if result:
                await self._send_response(message, result)
            return True

        return False

    async def _respond_with_placeholder(
        self, message, placeholder_text: str, result_coro
    ) -> None:
        """Send a "working…" message, then edit it with the final result. """
        placeholder = None
        try:
            placeholder = await message.channel.send(placeholder_text)
        except Exception:
            logger.debug(
                f"[{self.connection_id}] Could not send progress placeholder"
            )
        result = await result_coro
        edited = False
        if placeholder is not None and result:
            try:
                await placeholder.edit(content=result)
                edited = True
            except Exception:
                edited = False
        if not edited:
            if result:
                await self._send_response(message, result)
            if placeholder is not None:
                try:
                    await placeholder.delete()
                except Exception:
                    pass

    async def _send_dm(self, user, content: str) -> bool:
        try:
            await user.send(content)
            return True
        except Exception:
            return False

    async def _check_admin(self, message) -> bool:
        raise NotImplementedError

    @property
    def _admin_permission_message(self) -> str:
        return "This command requires **Administrator** permissions."
