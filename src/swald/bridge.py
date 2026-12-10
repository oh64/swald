from __future__ import annotations

import asyncio
import logging
import multiprocessing
import re
import time
import uuid

from swald.database import Database
from swald.ipc import (
    AttachmentPayload,
    ChannelInfo,
    ChannelsList,
    CommandRequest,
    CommandResponse,
    CreateThread,
    CreateThreadResult,
    DeleteMessage,
    EditMessage,
    ListChannels,
    MessageDeleted,
    MessageEdited,
    MessagePayload,
    MessageReceived,
    SendMessage,
    SendMessageResult,
    SendTyping,
    ThreadCreated,
    ThreadDeleted,
    TypingReceived,
    UserPayload,
    WebhookMessageReceived,
)

logger = logging.getLogger(__name__)

CODE_EXPIRY_SECONDS = 300


def _generate_code(length: int = 8) -> str:
    import secrets
    import string
    return "".join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(length))


class Bridge:
    def __init__(self, database: Database, prefix: str = "!bridge "):
        self.database = database
        self.prefix = prefix
        self.protocol_queues: dict[str, multiprocessing.Queue] = {}
        self.protocol_from_queues: dict[str, multiprocessing.Queue] = {}
        self._send_counter = 0
        self._pending_sends: dict[int, asyncio.Future] = {}
        self._pending_creates: dict[int, asyncio.Future] = {}
        self._pending_lists: dict[int, asyncio.Future] = {}
        self._deleted_message_ids: dict[str, float] = {}
        self._DELETED_MAX_SIZE = 10000
        self._DELETED_TTL = 300
        self._pending_autolinks: dict[str, list[tuple[str, str, str, str, str]]] = {}
        self._fuzzy_matches: list[dict] = []
        self._FUZZY_TTL = 100
        self._pending_errors: dict[str, asyncio.TimerHandle] = {}
        self._own_thread_ids: dict[tuple[str, str], float] = {}
        self._OWN_THREAD_TTL = 3600
        self._recent_thread_creates: dict[tuple[str, str, str], float] = {}
        self._RECENT_CREATE_TTL = 120

    def _remember_own_thread(self, connection_id: str, thread_id: str) -> None:
        now = time.monotonic()
        self._own_thread_ids[(connection_id, str(thread_id))] = now
        if len(self._own_thread_ids) > 10000:
            cutoff = now - self._OWN_THREAD_TTL
            self._own_thread_ids = {
                key: ts for key, ts in self._own_thread_ids.items() if ts >= cutoff
            }

    def _is_own_thread(self, connection_id: str, thread_id: str) -> bool:
        created_at = self._own_thread_ids.get((connection_id, str(thread_id)))
        return (
            created_at is not None
            and created_at >= time.monotonic() - self._OWN_THREAD_TTL
        )

    def _is_pending_own_create(
        self, connection_id: str, room_id: str, name: str
    ) -> bool:
        key = (connection_id, room_id, name.casefold())
        deadline = self._recent_thread_creates.get(key)
        if deadline is None:
            return False
        if deadline < time.monotonic():
            self._recent_thread_creates.pop(key, None)
            return False
        return True

    def register_protocol_queue(
        self,
        connection_id: str,
        to_bridge: multiprocessing.Queue,
        from_bridge: multiprocessing.Queue,
    ):
        self.protocol_queues[connection_id] = to_bridge
        self.protocol_from_queues[connection_id] = from_bridge

    def _from_queue(self, connection_id: str) -> multiprocessing.Queue | None:
        return self.protocol_from_queues.get(connection_id)

    async def handle_event(self, event):
        if isinstance(event, SendMessageResult):
            self._resolve_send(event)
        elif isinstance(event, CreateThreadResult):
            self._resolve_create(event)
        elif isinstance(event, ChannelsList):
            self._resolve_list_channels(event)
        elif isinstance(event, ThreadCreated):
            await self._on_thread_created(event)
        elif isinstance(event, ThreadDeleted):
            await self._on_thread_deleted(event)
        elif isinstance(event, WebhookMessageReceived):
            await self._on_webhook_message(event)
        elif isinstance(event, MessageReceived):
            await self._on_message_received(event)
        elif isinstance(event, MessageDeleted):
            await self._on_message_deleted(event)
        elif isinstance(event, MessageEdited):
            await self._on_message_edited(event)
        elif isinstance(event, TypingReceived):
            await self._on_typing_received(event)
        elif isinstance(event, CommandRequest):
            await self._on_command(event)

    def _resolve_create(self, event: CreateThreadResult):
        future = self._pending_creates.pop(event.request_id, None)
        if future and not future.done():
            future.set_result((event.thread_id, event.first_message_id))

    def _resolve_send(self, event: SendMessageResult):
        future = self._pending_sends.pop(event.request_id, None)
        if future and not future.done():
            future.set_result(event.message_id)

    def _resolve_list_channels(self, event: ChannelsList):
        future = self._pending_lists.pop(event.request_id, None)
        if future and not future.done():
            future.set_result(event.channels)

    def _cleanup_deleted_cache(self, now: float):
        if len(self._deleted_message_ids) > self._DELETED_MAX_SIZE:
            expired = [
                k for k, t in self._deleted_message_ids.items()
                if now - t > self._DELETED_TTL
            ]
            for k in expired:
                del self._deleted_message_ids[k]

    async def _try_fuzzy_match(self, msg, connection_id: str):
        now = time.time()
        remaining = []

        for pending in self._fuzzy_matches:
            if now - pending["timestamp"] > self._FUZZY_TTL:
                continue

            if pending["target_connection_id"] != connection_id:
                remaining.append(pending)
                continue

            if pending["target_room_id"] != msg.room_id:
                remaining.append(pending)
                continue

            if pending["content"] != msg.content:
                remaining.append(pending)
                continue

            if pending["user_name"] != msg.user.name:
                remaining.append(pending)
                continue

            logger.info(
                f"[bridge] Fuzzy match: {pending['internal_id']} -> "
                f"{connection_id}:{msg.id}"
            )

            error_key = f"{pending['source_connection_id']}:{pending['source_message_id']}"
            pending_handle = self._pending_errors.pop(error_key, None)
            if pending_handle:
                pending_handle.cancel()

            await self.database.record_bridged_message(
                pending["source_connection_id"],
                pending["source_message_id"],
                pending["bridge_id"],
                pending["target_connection_id"],
                msg.id,
            )
            continue

        self._fuzzy_matches = remaining

    async def _on_webhook_message(self, event: WebhookMessageReceived):
        await self._try_fuzzy_match(event.message, event.connection_id)

    async def _download_attachments(self, attachments: list[AttachmentPayload]):
        import aiohttp

        async with aiohttp.ClientSession() as session:
            for attachment in attachments:
                if attachment.data is not None:
                    continue
                logger.info(
                    f"[bridge] Downloading {attachment.filename} "
                    f"from {attachment.url}"
                )
                try:
                    async with session.get(attachment.url) as resp:
                        attachment.data = await resp.read()
                except Exception:
                    logger.exception(
                        f"[bridge] Failed to download {attachment.filename}"
                    )

    async def _on_thread_created(self, event: ThreadCreated):
        if not event.newly_created:
            return

        if self._is_own_thread(event.connection_id, event.thread_id):
            logger.info(
                f"[{event.connection_id}] Ignoring forum post we created: "
                f"{event.thread_id}"
            )
            return

        if self._is_pending_own_create(
            event.connection_id, event.parent_room_id, event.name
        ):
            self._remember_own_thread(event.connection_id, event.thread_id)
            logger.info(
                f"[{event.connection_id}] Ignoring echo of in-flight forum "
                f"post we are creating: {event.name} ({event.thread_id})"
            )
            return

        if await self.database.get_thread_links(
            event.connection_id, event.thread_id
        ):
            logger.info(
                f"[{event.connection_id}] Forum post {event.thread_id} is "
                "already linked, ignoring"
            )
            return

        logger.info(
            f"[{event.connection_id}] New forum post: {event.name} "
            f"({event.thread_id}) in {event.parent_room_id}"
        )

        if event.first_message and event.first_message.attachments:
            await self._download_attachments(event.first_message.attachments)

        matching_bridges = await self.database.get_matching_bridges(
            event.connection_id, event.parent_room_id
        )

        for bridge_id in matching_bridges:
            connections = await self.database.get_bridge_connections(bridge_id)

            for target_conn_id, target_room_id in connections.items():
                if target_conn_id == event.connection_id:
                    continue

                queue = self._from_queue(target_conn_id)
                if not queue:
                    logger.warning(
                        f"[bridge] No from_queue for connection_id={target_conn_id}"
                    )
                    continue

                self._send_counter += 1
                request_id = self._send_counter
                internal_id = uuid.uuid4().hex[:8]
                loop = asyncio.get_event_loop()
                future = loop.create_future()
                self._pending_creates[request_id] = future

                create_key = (
                    target_conn_id, target_room_id, event.name.casefold()
                )
                self._recent_thread_creates[create_key] = (
                    time.monotonic() + self._RECENT_CREATE_TTL
                )
                if len(self._recent_thread_creates) > 1000:
                    now = time.monotonic()
                    self._recent_thread_creates = {
                        key: deadline
                        for key, deadline in self._recent_thread_creates.items()
                        if deadline >= now
                    }

                queue.put(CreateThread(
                    request_id=request_id,
                    internal_id=internal_id,
                    room_id=target_room_id,
                    name=event.name,
                    message=event.first_message,
                ))

                try:
                    thread_id, first_message_id = await asyncio.wait_for(
                        future, timeout=20
                    )
                except TimeoutError:
                    self._pending_creates.pop(request_id, None)
                    self._recent_thread_creates.pop(create_key, None)
                    logger.warning(
                        f"[bridge] CreateThread {internal_id} "
                        f"{event.connection_id}:{event.parent_room_id} -> "
                        f"{target_conn_id}:{target_room_id}, Timeout"
                    )
                    continue

                if not thread_id:
                    self._recent_thread_creates.pop(create_key, None)
                    logger.info(
                        f"[bridge] CreateThread {internal_id} not supported "
                        f"for {target_conn_id}:{target_room_id}"
                    )
                    continue

                self._remember_own_thread(target_conn_id, thread_id)

                logger.info(
                    f"[bridge] Linked forum post {internal_id} "
                    f"{event.connection_id}:{event.thread_id} <-> "
                    f"{target_conn_id}:{thread_id}"
                )

                await self.database.add_thread_link(
                    event.connection_id, event.thread_id, bridge_id,
                    target_conn_id, thread_id,
                )
                await self.database.add_thread_link(
                    target_conn_id, thread_id, bridge_id,
                    event.connection_id, event.thread_id,
                )

                # When the first message was embedded into the created post, link it and mark it traversed so it is not forwarded again
                if event.first_message and first_message_id:
                    await self.database.record_bridged_message(
                        event.connection_id,
                        event.first_message.id,
                        bridge_id,
                        target_conn_id,
                        first_message_id,
                    )

    async def _on_thread_deleted(self, event: ThreadDeleted):
        logger.info(
            f"[{event.connection_id}] Thread deleted: {event.thread_id}"
        )
        await self.database.remove_thread_links(
            event.connection_id, event.thread_id
        )

    async def _on_message_received(self, event: MessageReceived):
        msg = event.message

        await self._try_fuzzy_match(msg, event.connection_id)

        logger.info(
            f"[{event.connection_id}] {msg.id} by "
            f"{msg.user.name} in {msg.room_id}"
        )

        if not msg.content and not msg.attachments:
            logger.warning(
                f"[{event.connection_id}] Ignoring empty message "
                f"in room {msg.room_id}"
            )
            return

        if msg.attachments:
            await self._download_attachments(msg.attachments)

        # Messages in a linked thread route through then thread links instead of the bridge rooms
        thread_links = await self.database.get_thread_links(
            event.connection_id, msg.room_id
        )
        if thread_links:
            for link in thread_links:
                if await self.database.has_been_traversed(
                    event.connection_id, msg.id, link["bridge_id"]
                ):
                    continue

                queue = self._from_queue(link["linked_connection_id"])
                if not queue:
                    logger.warning(
                        f"[bridge] No from_queue for connection_id="
                        f"{link['linked_connection_id']}"
                    )
                    continue

                reply_to = None
                if msg.reference:
                    ref_links = await self.database.get_message_links(
                        msg.reference.connection_id,
                        msg.reference.message_id,
                    )
                    for ref_link in ref_links:
                        if (
                            ref_link["linked_connection_id"]
                            == link["linked_connection_id"]
                        ):
                            reply_to = ref_link["linked_message_id"]
                            break

                self._send_counter += 1
                request_id = self._send_counter
                internal_id = uuid.uuid4().hex[:8]
                loop = asyncio.get_event_loop()
                future = loop.create_future()
                self._pending_sends[request_id] = future

                queue.put(SendMessage(
                    request_id=request_id,
                    internal_id=internal_id,
                    room_id=link["linked_thread_id"],
                    message=msg,
                    reply_to=reply_to,
                ))

                try:
                    sent_message_id = await asyncio.wait_for(
                        future, timeout=15
                    )
                except TimeoutError:
                    self._pending_sends.pop(request_id, None)
                    logger.warning(
                        f"[bridge] Queue {internal_id} thread link "
                        f"{event.connection_id}:{msg.room_id} -> "
                        f"{link['linked_connection_id']}:"
                        f"{link['linked_thread_id']} - Timeout"
                    )
                    sent_message_id = None

                if sent_message_id:
                    logger.info(
                        f"[bridge] Queue {internal_id} thread link "
                        f"{event.connection_id}:{msg.room_id} -> "
                        f"{link['linked_connection_id']}:"
                        f"{link['linked_thread_id']}"
                    )
                    await self.database.record_bridged_message(
                        event.connection_id,
                        msg.id,
                        link["bridge_id"],
                        link["linked_connection_id"],
                        sent_message_id,
                    )
            return

        matching_bridges = await self.database.get_matching_bridges(
            event.connection_id, msg.room_id
        )

        for bridge_id in matching_bridges:
            if await self.database.has_been_traversed(
                event.connection_id, msg.id, bridge_id
            ):
                continue

            connections = await self.database.get_bridge_connections(bridge_id)

            for target_conn_id, target_room_id in connections.items():
                if target_conn_id == event.connection_id:
                    continue

                queue = self._from_queue(target_conn_id)
                if not queue:
                    logger.warning(
                        f"[bridge] No from_queue for connection_id={target_conn_id}"
                    )
                    continue

                reply_to = None
                if msg.reference:
                    ref_links = await self.database.get_message_links(
                        msg.reference.connection_id,
                        msg.reference.message_id,
                    )
                    for link in ref_links:
                        if (
                            link["bridge_id"] == bridge_id
                            and link["linked_connection_id"] == target_conn_id
                        ):
                            reply_to = link["linked_message_id"]
                            break

                self._send_counter += 1
                request_id = self._send_counter
                internal_id = uuid.uuid4().hex[:8]
                loop = asyncio.get_event_loop()
                future = loop.create_future()
                self._pending_sends[request_id] = future

                queue.put(SendMessage(
                    request_id=request_id,
                    internal_id=internal_id,
                    room_id=target_room_id,
                    message=msg,
                    reply_to=reply_to,
                ))

                try:
                    sent_message_id = await asyncio.wait_for(
                        future, timeout=15
                    )
                except TimeoutError:
                    self._pending_sends.pop(request_id, None)
                    logger.warning(
                        f"[bridge] Queue {internal_id} "
                        f"{event.connection_id}:{msg.room_id} -> "
                        f"{target_conn_id}:{target_room_id} - Timeout"
                    )
                    sent_message_id = None

                if not sent_message_id:
                    self._fuzzy_matches.append({
                        "source_connection_id": event.connection_id,
                        "source_message_id": msg.id,
                        "bridge_id": bridge_id,
                        "target_connection_id": target_conn_id,
                        "target_room_id": target_room_id,
                        "internal_id": internal_id,
                        "content": msg.content,
                        "user_name": msg.user.name,
                        "timestamp": time.time(),
                    })

                    source_queue = self._from_queue(event.connection_id)
                    error_key = f"{event.connection_id}:{msg.id}"
                    if source_queue and error_key not in self._pending_errors:
                        def _send_error(q, m, tc):
                            error_msg = f"Your message wasn't delivered on {tc} because of an error"
                            q.put(SendMessage(
                                request_id=0,
                                internal_id="error",
                                room_id=m.room_id,
                                message=MessagePayload(
                                    id="",
                                    user=UserPayload(id="", name="swald"),
                                    reference=None,
                                    content=error_msg,
                                    attachments=[],
                                    room_id=m.room_id,
                                    connection_id=m.connection_id,
                                ),
                            ))

                        loop = asyncio.get_event_loop()
                        handle = loop.call_later(
                            self._FUZZY_TTL,
                            lambda q=source_queue, m=msg, tc=target_conn_id: _send_error(q, m, tc),
                        )
                        self._pending_errors[error_key] = handle
                    continue

                logger.info(
                    f"[bridge] Queue {internal_id} "
                    f"{event.connection_id}:{msg.room_id} -> "
                    f"{target_conn_id}:{target_room_id}"
                )

                await self.database.record_bridged_message(
                    event.connection_id,
                    msg.id,
                    bridge_id,
                    target_conn_id,
                    sent_message_id,
                )

    async def _on_message_deleted(self, event: MessageDeleted):
        msg_key = f"{event.connection_id}:{event.message_id}"
        now = time.time()

        self._cleanup_deleted_cache(now)

        if msg_key in self._deleted_message_ids:
            return

        logger.info(
            f"[{event.connection_id}] Message deleted: {event.message_id}"
        )

        links = await self.database.delete_bridged_message(
            event.connection_id, event.message_id
        )

        if not links:
            logger.debug(
                f"[bridge] No links found for delete "
                f"{event.connection_id}:{event.message_id}"
            )
            return

        self._deleted_message_ids[msg_key] = now

        for link in links:
            queue = self._from_queue(link["linked_connection_id"])
            if not queue:
                logger.warning(
                    f"[bridge] No queue for "
                    f"{link['linked_connection_id']}"
                )
                continue
            room_id = await self.database.get_room_id(
                link["bridge_id"], link["linked_connection_id"]
            )
            if room_id:
                logger.info(
                    f"[bridge] Propagating delete to "
                    f"{link['linked_connection_id']}:{room_id} "
                    f"message {link['linked_message_id']}"
                )
                queue.put(DeleteMessage(
                    room_id=room_id,
                    message_id=link["linked_message_id"],
                ))

    async def _on_message_edited(self, event: MessageEdited):
        logger.info(
            f"[{event.connection_id}] Message edited: {event.message_id}"
        )
        links = await self.database.get_message_links(
            event.connection_id, event.message_id
        )
        if not links:
            return

        for link in links:
            queue = self._from_queue(link["linked_connection_id"])
            if not queue:
                continue
            room_id = await self.database.get_room_id(
                link["bridge_id"], link["linked_connection_id"]
            )
            if room_id:
                logger.info(
                    f"[bridge] Propagating edit to "
                    f"{link['linked_connection_id']}:{room_id} "
                    f"message {link['linked_message_id']}"
                )
                queue.put(EditMessage(
                    room_id=room_id,
                    message_id=link["linked_message_id"],
                    content=event.content,
                ))

    async def _on_typing_received(self, event: TypingReceived):
        matching_bridges = await self.database.get_matching_bridges(
            event.connection_id, event.room_id
        )
        for bridge_id in matching_bridges:
            connections = await self.database.get_bridge_connections(bridge_id)
            for target_conn_id, target_room_id in connections.items():
                if target_conn_id == event.connection_id:
                    continue
                queue = self._from_queue(target_conn_id)
                if queue:
                    queue.put(SendTyping(room_id=target_room_id))

    async def _request_list_channels(
        self, connection_id: str
    ) -> list[ChannelInfo]:
        queue = self._from_queue(connection_id)
        if not queue:
            return []

        self._send_counter += 1
        request_id = self._send_counter
        loop = asyncio.get_event_loop()
        future = loop.create_future()
        self._pending_lists[request_id] = future

        queue.put(ListChannels(request_id=request_id))

        try:
            return await asyncio.wait_for(future, timeout=10)
        except TimeoutError:
            self._pending_lists.pop(request_id, None)
            logger.warning(
                f"[bridge] Timeout listing channels on {connection_id}"
            )
            return []

    async def _room_labels(
        self, conn_ids: list[str]
    ) -> dict[str, dict[str, str]]:
        """connection_id -> room_id -> readable label (`#name`) """
        async def fetch(conn_id: str):
            return conn_id, await self._request_list_channels(conn_id)

        fetched = await asyncio.gather(*(fetch(c) for c in conn_ids))
        labels: dict[str, dict[str, str]] = {}
        for conn_id, channels in fetched:
            by_name: dict[str, int] = {}
            for ch in channels:
                key = ch.name.casefold()
                by_name[key] = by_name.get(key, 0) + 1
            mapping: dict[str, str] = {}
            for ch in channels:
                label = f"`#{ch.name}`"
                if by_name[ch.name.casefold()] > 1:
                    label += f" (`…{ch.id[-4:]}`)"
                mapping[ch.id] = label
            labels[conn_id] = mapping
        return labels

    def _fmt_room(
        self, conn_id: str, room_id: str, labels: dict[str, dict[str, str]]
    ) -> str:
        label = labels.get(conn_id, {}).get(room_id)
        if label:
            return f"{conn_id}: {label}"
        return f"`{conn_id}:{room_id}`"

    async def _autolink(self, conn_id: str, bridge_id: str) -> str:
        connections = await self.database.get_bridge_connections(bridge_id)

        all_channels: dict[str, list[ChannelInfo]] = {}
        for conn_id_in_bridge in connections:
            channels = await self._request_list_channels(conn_id_in_bridge)
            all_channels[conn_id_in_bridge] = channels

        allowed_guilds: dict[str, set[str]] = {}
        for conn_id_in_bridge, room_id in connections.items():
            ch = next(
                (c for c in all_channels[conn_id_in_bridge] if c.id == room_id),
                None,
            )
            if ch and ch.guild:
                allowed_guilds.setdefault(conn_id_in_bridge, set()).add(ch.guild)

        def guild_ok(conn: str, ch: ChannelInfo) -> bool:
            allowed = allowed_guilds.get(conn)
            return not allowed or not ch.guild or ch.guild in allowed

        proposed: list[tuple[str, str, str, str, str]] = []
        conn_ids = list(all_channels.keys())

        parent: dict[tuple[str, str], tuple[str, str]] = {}
        root_conns: dict[tuple[str, str], set[str]] = {}

        def find(x: tuple[str, str]) -> tuple[str, str]:
            parent.setdefault(x, x)
            while parent[x] != x:
                parent[x] = parent[parent[x]]
                x = parent[x]
            return x

        def try_link(
            node_a: tuple[str, str], conn_a: str,
            node_b: tuple[str, str], conn_b: str,
        ) -> bool:
            ra, rb = find(node_a), find(node_b)
            if ra == rb:
                return False
            conns_a = root_conns.get(ra, {conn_a})
            conns_b = root_conns.get(rb, {conn_b})
            if conns_a & conns_b:
                return False
            parent[rb] = ra
            root_conns[ra] = conns_a | conns_b
            root_conns.pop(rb, None)
            return True

        for i, conn_a in enumerate(conn_ids):
            for conn_b in conn_ids[i + 1:]:
                channels_a = all_channels[conn_a]
                channels_b = all_channels[conn_b]

                for ch_a in channels_a:
                    if not guild_ok(conn_a, ch_a):
                        continue
                    for ch_b in channels_b:
                        if not guild_ok(conn_b, ch_b):
                            continue
                        if ch_a.name.casefold() != ch_b.name.casefold():
                            continue
                        if (
                            ch_a.category
                            and ch_b.category
                            and ch_a.category.casefold() != ch_b.category.casefold()
                        ):
                            continue

                        existing = await self.database.get_matching_bridges(
                            conn_a, ch_a.id
                        )
                        already_linked = False
                        for eid in existing:
                            econnections = await self.database.get_bridge_connections(
                                eid
                            )
                            if conn_b in econnections and econnections[conn_b] == ch_b.id:
                                already_linked = True
                                break
                        if already_linked:
                            continue

                        if not try_link(
                            (conn_a, ch_a.id), conn_a,
                            (conn_b, ch_b.id), conn_b,
                        ):
                            continue

                        proposed.append((
                            bridge_id, conn_a, ch_a.id, conn_b, ch_b.id
                        ))

        if not proposed:
            return "No new channels to link found."

        self._pending_autolinks[bridge_id] = proposed

        conn_ids = sorted({c for _, ca, ra, cb, rb in proposed for c in (ca, cb)})
        labels = await self._room_labels(conn_ids)

        groups: dict[tuple[str, str], list[int]] = {}
        for idx, (_, ca, ra, cb, rb) in enumerate(proposed):
            groups.setdefault(find((ca, ra)), []).append(idx)

        components = [
            [proposed[i] for i in groups[root]]
            for root in sorted(groups, key=lambda r: min(groups[r]))
        ]
        self._pending_autolinks[bridge_id] = components

        adjacency: dict[tuple[str, str], list[tuple[str, str]]] = {}
        for _, ca, ra, cb, rb in proposed:
            adjacency.setdefault((ca, ra), []).append((cb, rb))
            adjacency.setdefault((cb, rb), []).append((ca, ra))

        lines = []
        for bridge_no, comp in enumerate(components, start=1):
            lines.append(f"\n**Bridge #{bridge_no}**")

            nodes = sorted(
                {(ca, ra) for _, ca, ra, cb, rb in comp}
                | {(cb, rb) for _, ca, ra, cb, rb in comp}
            )
            visited: set[tuple[str, str]] = set()
            while len(visited) < len(nodes):
                unvisited_nodes = [n for n in nodes if n not in visited]
                current = min(
                    unvisited_nodes,
                    key=lambda n: len(
                        [x for x in adjacency.get(n, []) if x not in visited]
                    ),
                )
                chain = [current]
                visited.add(current)
                while True:
                    nxt = next(
                        (x for x in adjacency.get(current, []) if x not in visited),
                        None,
                    )
                    if nxt is None:
                        break
                    chain.append(nxt)
                    visited.add(nxt)
                    current = nxt
                lines.append(
                    "  "
                    + " <-> ".join(
                        self._fmt_room(c, r, labels) for c, r in chain
                    )
                )

        return (
            f"**{len(components)} bridge(s) to link** "
            f"({len(proposed)} channel pair(s)):\n"
            + "\n".join(lines)
            + "\n\nRun"
            + f" `{self.prefix}confirm` to link all,"
            + f" `{self.prefix}confirm 1-3 5` to link bridges by number,"
            + f" or `{self.prefix}cancel` to abort."
        )

    async def _confirm_autolink(
        self, bridge_id: str, selection: str | None = None
    ) -> str:
        pending = self._pending_autolinks.get(bridge_id)
        if not pending:
            return "No pending autolink to confirm."

        if selection:
            n = len(pending)
            selected: set[int] = set()
            for token in selection.split():
                m = re.fullmatch(r"(\d+)-(\d+)", token)
                if m:
                    lo, hi = int(m.group(1)), int(m.group(2))
                    if lo > hi:
                        lo, hi = hi, lo
                    if lo < 1 or hi > n:
                        return f"Invalid selection `{token}`: pick bridge numbers between 1 and {n}."
                    selected.update(range(lo - 1, hi))
                elif token.isdigit():
                    i = int(token)
                    if not 1 <= i <= n:
                        return f"Invalid selection `{token}`: pick bridge numbers between 1 and {n}."
                    selected.add(i - 1)
                else:
                    return f"Invalid selection token `{token}`: use numbers or ranges like `1-3`."
            if not selected:
                return "Nothing selected."
            proposed = [
                pair
                for i, component in enumerate(pending)
                if i in selected
                for pair in component
            ]
        else:
            proposed = [pair for component in pending for pair in component]

        self._pending_autolinks.pop(bridge_id, None)

        created = 0
        skipped = 0
        async with self.database.transaction():
            for bid, conn_a, room_a, conn_b, room_b in proposed:
                existing_a = await self.database.get_matching_bridges(conn_a, room_a)
                existing_b = await self.database.get_matching_bridges(conn_b, room_b)

                if existing_a and existing_b:
                    skipped += 1
                    continue

                target_bridge = existing_a[0] if existing_a else (
                    existing_b[0] if existing_b else None
                )

                room_a_added = False
                if not target_bridge:
                    target_bridge = str(uuid.uuid4())[:8]
                    await self.database.create_bridge_with_room(
                        target_bridge, conn_a, room_a
                    )
                    room_a_added = True

                if not existing_a:
                    current = await self.database.get_room_id(target_bridge, conn_a)
                    if current is not None and current != room_a:
                        skipped += 1
                        continue
                if not existing_b:
                    current = await self.database.get_room_id(target_bridge, conn_b)
                    if current is not None and current != room_b:
                        skipped += 1
                        continue

                if not existing_a and not room_a_added:
                    await self.database.add_room_to_bridge(target_bridge, conn_a, room_a)
                if not existing_b:
                    await self.database.add_room_to_bridge(target_bridge, conn_b, room_b)
                created += 1

        result = f"Linked {created} channel pair(s)."
        if skipped:
            result += (
                f" Skipped {skipped} pair(s): the target bridge already has"
                " a different room for that connection."
            )
        return result

    async def _on_command(self, event: CommandRequest):
        cmd = event.command
        conn_id = event.connection_id
        room_id = event.room_id
        result = ""

        if cmd == "ping":
            import resource
            mem = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
            mem_mib = mem / 1024
            try:
                await self.database.backend.fetchone("SELECT 1")
                db_status = "OK"
            except Exception as e:
                db_status = f"Error: {e}"
            result = f"Pong!\nDB: {db_status}\nMemory: {mem_mib:.1f} MiB"

        elif cmd == "list":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = "This channel is not in any bridge."
            else:
                all_connections: dict[str, str] = {}
                for bridge_id in bridges:
                    connections = await self.database.get_bridge_connections(bridge_id)
                    for cid, rid in connections.items():
                        all_connections[cid] = rid
                labels = await self._room_labels(list(all_connections.keys()))

                lines = []
                for bridge_id in bridges:
                    connections = await self.database.get_bridge_connections(bridge_id)
                    members = "\n".join(
                        f"  - {self._fmt_room(cid, rid, labels)}"
                        for cid, rid in connections.items()
                    )
                    lines.append(f"**{bridge_id}**:\n{members}")
                result = "\n".join(lines)

        elif cmd == "create":
            existing = await self.database.get_matching_bridges(conn_id, room_id)
            if existing:
                result = f"This channel is already in bridge `{existing[0]}`"
            else:
                bridge_id = str(uuid.uuid4())[:8]
                await self.database.create_bridge(bridge_id, conn_id, room_id)
                logger.info(f"[{conn_id}] Bridge created: {bridge_id}")
                result = (
                    f"Bridge `{bridge_id}` created!\n"
                    f"Use `{self.prefix}add` to generate a code, then `{self.prefix}join <code>` on the other channel."
                )

        elif cmd == "add":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = f"This channel is not in any bridge. Use `{self.prefix}create` first."
            else:
                now = time.time()
                await self.database.cleanup_expired_codes(now)
                code = _generate_code()
                while await self.database.get_temporary_code(code):
                    code = _generate_code()
                await self.database.add_temporary_code(
                    code, bridges[0], conn_id, room_id, now + CODE_EXPIRY_SECONDS
                )
                logger.info(f"[{conn_id}] Temporary code: {code} for bridge {bridges[0]}")
                result = code

        elif cmd == "join":
            if not event.args:
                result = f"Usage: `{self.prefix}join <code>`"
            else:
                code = event.args[0]
                code_data = await self.database.get_temporary_code(code)
                if not code_data:
                    result = "Invalid or expired code."
                elif time.time() > code_data["expires_at"]:
                    await self.database.remove_temporary_code(code)
                    result = f"Code expired. Request a new one with `{self.prefix}add` on the already bridged channel."
                else:
                    bridge_id = code_data["bridge_id"]
                    existing = await self.database.get_matching_bridges(conn_id, room_id)
                    if existing:
                        result = f"This channel is already in bridge `{existing[0]}`"
                    else:
                        await self.database.join_bridge(
                            bridge_id, code, conn_id, room_id
                        )
                        logger.info(f"[{conn_id}] Joined bridge {bridge_id}")
                        result = f"Joined bridge `{bridge_id}`!"

        elif cmd == "leave":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = "This channel is not in any bridge."
            else:
                bridge_id = bridges[0]
                deleted = await self.database.leave_bridge(
                    bridge_id, conn_id, room_id
                )
                if deleted:
                    logger.info(f"[{conn_id}] Bridge deleted: {bridge_id}")
                else:
                    logger.info(f"[{conn_id}] Left bridge {bridge_id}")
                result = f"Left bridge `{bridge_id}`."

        elif cmd == "autolink":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = "This channel is not in any bridge. Create or join one first."
            else:
                bridge_id = bridges[0]
                result = await self._autolink(conn_id, bridge_id)

        elif cmd == "confirm":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = "This channel is not in any bridge."
            else:
                bridge_id = bridges[0]
                selection = " ".join(event.args) if event.args else None
                result = await self._confirm_autolink(bridge_id, selection)

        elif cmd == "cancel":
            bridges = await self.database.get_matching_bridges(conn_id, room_id)
            if not bridges:
                result = "This channel is not in any bridge."
            else:
                bridge_id = bridges[0]
                if self._pending_autolinks.pop(bridge_id, None) is not None:
                    result = "Autolink cancelled."
                else:
                    result = "No pending autolink to cancel."

        queue = self._from_queue(conn_id)
        if queue and result:
            queue.put(CommandResponse(
                request_id=event.request_id,
                result=result,
            ))
