import asyncio
import json
import logging
import math
import re
import time
import unicodedata
import uuid
from collections import deque

from channels.consumer import get_handler_name
from channels.generic.websocket import AsyncJsonWebsocketConsumer

from .network import (
    MAX_PENDING_CONNECTIONS,
    MAX_PLAYERS,
    MAX_ROOMS,
    MAX_RECONNECT_RESERVATIONS,
    OutboundBuffer,
    PlayerState,
    RECONNECT_GRACE_SECONDS,
    RoomState,
    TOY_GOAL_RADIUS,
    TOY_SPAWN_X,
    TOY_SPAWN_Y,
    get_persistence_worker,
    get_state_lock,
    pending_connections,
    reconnect_reservations,
    rooms,
    user_sessions,
)

logger = logging.getLogger(__name__)

MAX_ROOM_ID_LENGTH = 32
MAX_DISPLAY_NAME_LENGTH = 32
MAX_INBOUND_BYTES = 4096
JOIN_TIMEOUT_SECONDS = 10
HEARTBEAT_INTERVAL_SECONDS = 2
PLAYER_TIMEOUT_SECONDS = 15
MOVE_INTERVAL_SECONDS = 0.05
MOVE_SPEED_UNITS_PER_SECOND = 20.0
MAX_MOVE_DELTA_SECONDS = 0.1
MAX_CHAT_LENGTH = 300
MAX_CHAT_MESSAGES_PER_WINDOW = 5
CHAT_RATE_WINDOW_SECONDS = 10
MESSAGE_RATE_LIMIT = 40
MESSAGE_RATE_WINDOW_SECONDS = 1
MAX_SEQUENCE_GAP = 10_000
ALLOWED_AVATARS = frozenset({'classic', 'golden', 'forest', 'shadow'})
ROOM_ID_PATTERN = re.compile(r'^[A-Za-z0-9_-]{1,32}$')
TOY_TICK_SECONDS = 0.05
TOY_FRICTION_PER_SECOND = 0.8
TOY_BOUNCE_FACTOR = 0.9
TOY_STOP_SPEED = 0.5
TOY_MAX_SPEED = 45.0
TOY_PUSH_IMPULSE = 9.0
TOY_COLLISION_RADIUS = 4.0
PLAYER_COLLISION_HALF_WIDTH = 3.2
PLAYER_COLLISION_HALF_HEIGHT = 5.8
TOY_COLLISION_HALF_WIDTH = 3.0
TOY_COLLISION_HALF_HEIGHT = 4.3


def _strict_json_constant(value):
    raise ValueError(f'Invalid JSON constant: {value}')


def _strict_json_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f'Duplicate JSON field: {key}')
        result[key] = value
    return result


def _valid_display_name(value, fallback):
    if not isinstance(value, str):
        return None
    value = value.strip()
    if not value:
        value = fallback
    if not value or len(value) > MAX_DISPLAY_NAME_LENGTH:
        return None
    if any(unicodedata.category(character).startswith('C') for character in value):
        return None
    return value


def _spawn_position(room):
    occupied = {(player.x, player.y) for player in room.players.values()}
    occupied.update(
        (reservation['player'].x, reservation['player'].y)
        for reservation in reconnect_reservations.values()
        if reservation['player'].room_id == room.room_id
    )
    # A 10 by 10 grid keeps all initial positions within the room bounds.
    for row in range(10):
        for column in range(10):
            position = (5.0 + column * 10, 5.0 + row * 10)
            if position not in occupied:
                return position
    return None


def _advance_toy(room, delta_seconds):
    """Advance the shared toy using server-owned friction and wall bounces."""
    radius = TOY_COLLISION_RADIUS
    room.toy_x += room.toy_vx * delta_seconds
    room.toy_y += room.toy_vy * delta_seconds

    if room.toy_x < radius:
        room.toy_x = radius
        room.toy_vx = abs(room.toy_vx) * TOY_BOUNCE_FACTOR
    elif room.toy_x > 100 - radius:
        room.toy_x = 100 - radius
        room.toy_vx = -abs(room.toy_vx) * TOY_BOUNCE_FACTOR

    if room.toy_y < radius:
        room.toy_y = radius
        room.toy_vy = abs(room.toy_vy) * TOY_BOUNCE_FACTOR
    elif room.toy_y > 100 - radius:
        room.toy_y = 100 - radius
        room.toy_vy = -abs(room.toy_vy) * TOY_BOUNCE_FACTOR

    friction = math.exp(-TOY_FRICTION_PER_SECOND * delta_seconds)
    room.toy_vx *= friction
    room.toy_vy *= friction
    if math.hypot(room.toy_vx, room.toy_vy) < TOY_STOP_SPEED:
        room.toy_vx = 0.0
        room.toy_vy = 0.0


class GameRoomConsumer(AsyncJsonWebsocketConsumer):
    async def dispatch(self, message):
        # This consumer performs no ORM work. Avoid Channels' per-frame
        # synchronous connection cleanup on the high-frequency socket path.
        handler = getattr(self, get_handler_name(message), None)
        if handler is None:
            raise ValueError(f"No handler for message type {message['type']}")
        await handler(message)

    async def connect(self):
        self.user = self.scope.get('user')
        self.joined = False
        self.cleaned = False
        self.superseded = False
        self.pending_reserved = False
        self.room = None
        self.player = None
        self.session_id = None
        self.outbound = OutboundBuffer()
        self.send_lock = asyncio.Lock()
        self.sender_task = None
        self.join_timeout_task = None
        self.heartbeat_task = None
        self.message_times = deque()
        self.chat_times = deque()
        self.last_avatar_at = None
        self.last_rate_error_at = 0.0
        self.close_scheduled = False
        self.graceful_leave = False

        if not self.user or not self.user.is_authenticated:
            await self.close(code=4401)
            return

        rejected = False
        async with get_state_lock():
            active_count = sum(len(room.players) for room in rooms.values())
            if len(pending_connections) + active_count >= MAX_PENDING_CONNECTIONS:
                rejected = True
            else:
                pending_connections.add(self.channel_name)
                self.pending_reserved = True
        if rejected:
            await self.close(code=4429)
            return

        await self.accept()
        self.sender_task = asyncio.create_task(self._send_loop())
        self.join_timeout_task = asyncio.create_task(self._join_timeout())

    async def receive(self, text_data=None, bytes_data=None):
        if bytes_data is not None:
            if len(bytes_data) > MAX_INBOUND_BYTES:
                await self.close(code=1009)
                return
            if not self._allow_message():
                return
            await self._send_error('Binary messages are not supported.')
            return
        if text_data is None or len(text_data.encode('utf-8')) > MAX_INBOUND_BYTES:
            await self.close(code=1009)
            return
        if not self._allow_message():
            return
        try:
            content = json.loads(
                text_data,
                parse_constant=_strict_json_constant,
                object_pairs_hook=_strict_json_object,
            )
        except (json.JSONDecodeError, ValueError, TypeError, RecursionError):
            await self._send_error('Message must be valid JSON.')
            return
        await self.receive_json(content)

    async def receive_json(self, content, **kwargs):
        if not isinstance(content, dict) or not isinstance(content.get('type'), str):
            await self._send_error('Expected a JSON object with a message type.')
            return

        if not self.joined:
            if content.get('type') != 'join':
                await self._send_error('Join the room before sending other messages.')
                return
            await self._join(content)
            return

        message_type = content['type']
        expected_keys = {
            'heartbeat': {'type'},
            'move': {'type', 'dx', 'dy', 'sequence'},
            'chat': {'type', 'message'},
            'avatar': {'type', 'avatar'},
            'leave': {'type'},
        }.get(message_type)
        if expected_keys is None:
            await self._send_error('Unsupported message type.')
            return
        if set(content) != expected_keys:
            await self._send_error('Message fields do not match the message type.')
            return

        if message_type == 'heartbeat':
            await self._heartbeat()
        elif message_type == 'move':
            await self._move(content)
        elif message_type == 'chat':
            await self._chat(content)
        elif message_type == 'avatar':
            await self._change_avatar(content)
        else:
            await self._leave()

    async def _join(self, content):
        if set(content) != {'type', 'room_id', 'display_name'}:
            await self._send_error('Join requires a room ID and display name.')
            return
        room_id = content.get('room_id')
        if (
            not isinstance(room_id, str)
            or len(room_id) > MAX_ROOM_ID_LENGTH
            or not ROOM_ID_PATTERN.fullmatch(room_id)
        ):
            await self._send_error('Invalid room ID.')
            return
        name = _valid_display_name(content.get('display_name'), self.user.get_username())
        if name is None:
            await self._send_error('Display names must be 1 to 32 printable characters.')
            return

        old_consumer = None
        rejection = None
        async with get_state_lock():
            user_id = str(self.user.pk)
            previous = user_sessions.get(user_id)
            now = time.monotonic()
            for reserved_user, cached in list(reconnect_reservations.items()):
                if cached['expires_at'] <= now:
                    reconnect_reservations.pop(reserved_user, None)
            reservation = reconnect_reservations.get(user_id)
            previous_player = (
                previous['player'] if previous
                else reservation['player'] if reservation
                else None
            )
            active_count = sum(len(room.players) for room in rooms.values())
            reserved_count = sum(
                1 for cached in reconnect_reservations.values()
                if cached['player'].user_id not in user_sessions
            )
            room_reserved_count = sum(
                1 for cached in reconnect_reservations.values()
                if cached['player'].room_id == room_id
                and cached['player'].user_id not in user_sessions
            )
            target_room = rooms.get(room_id)
            if target_room is None and len(rooms) >= MAX_ROOMS:
                rejection = 'The server is at its room capacity.'
            elif previous is None and reservation is None and active_count + reserved_count >= MAX_PLAYERS:
                rejection = 'The server is at its player capacity.'
            elif (
                (len(target_room.players) if target_room else 0) + room_reserved_count >= MAX_PLAYERS
                and not (previous and previous['room'] is target_room)
                and not (reservation and reservation['player'].room_id == room_id)
            ):
                rejection = 'The room is full.'
            else:
                if target_room is None:
                    target_room = RoomState(room_id)
                    rooms[room_id] = target_room

                if previous:
                    previous_room = previous['room']
                    old_consumer = previous['consumer']
                    old_consumer.superseded = True
                    old_consumer.joined = False
                    if previous_room.connections.get(old_consumer.channel_name) is old_consumer:
                        previous_room.connections.pop(old_consumer.channel_name, None)
                    if previous_room is not target_room:
                        previous_room.players.pop(previous_player.player_id, None)
                        previous_room.sequence += 1
                        self._broadcast_locked(previous_room, {
                            'type': 'player_left',
                            'player_id': previous_player.player_id,
                            'sequence': previous_room.sequence,
                            'server_time_ms': int(time.time() * 1000),
                        })
                        if not previous_room.players:
                            rooms.pop(previous_room.room_id, None)

                generation = (
                    previous_player.session_generation + 1
                    if previous_player else 1
                )
                player_id = previous_player.player_id if previous_player else uuid.uuid4().hex
                session_id = uuid.uuid4().hex
                if previous_player and previous_player.room_id == room_id:
                    x, y = previous_player.x, previous_player.y
                    avatar = previous_player.avatar
                else:
                    spawn = _spawn_position(target_room)
                    if spawn is None:
                        rejection = 'The room is full.'
                        player_id = None
                    else:
                        x, y = spawn
                        avatar = 'classic'

                if rejection is None:
                    if self.pending_reserved:
                        pending_connections.discard(self.channel_name)
                        self.pending_reserved = False
                    self.player = PlayerState(
                        player_id=player_id,
                        session_id=session_id,
                        session_generation=generation,
                        user_id=user_id,
                        room_id=room_id,
                        name=name,
                        avatar=avatar,
                        x=x,
                        y=y,
                    )
                    self.session_id = session_id
                    self.room = target_room
                    self.joined = True
                    self.cleaned = False
                    target_room.players[player_id] = self.player
                    target_room.connections[self.channel_name] = self
                    user_sessions[user_id] = {
                        'player': self.player,
                        'room': target_room,
                        'consumer': self,
                    }
                    reconnect_reservations.pop(user_id, None)

                    target_room.sequence += 1
                    snapshot = {
                        'type': 'joined',
                        'room_id': room_id,
                        'self_id': player_id,
                        'session_id': session_id,
                        'sequence': target_room.sequence,
                        'server_time_ms': int(time.time() * 1000),
                        'players': [player.public() for player in target_room.players.values()],
                        'toy': target_room.toy_public(),
                        'goal': target_room.goal_public(),
                    }
                    self.enqueue(snapshot)
                    if previous and previous['room'] is target_room:
                        event_type = 'player_updated'
                    else:
                        event_type = 'player_joined'
                    self._broadcast_locked(target_room, {
                        'type': event_type,
                        'player': self.player.public(),
                        'sequence': target_room.sequence,
                        'server_time_ms': int(time.time() * 1000),
                    }, exclude=self)
                    worker = get_persistence_worker()
                    if worker:
                        worker.enqueue_state(self.player)

        if old_consumer:
            asyncio.create_task(old_consumer.close(code=4001))
        if rejection:
            if rejection in ('The server is at its player capacity.', 'The room is full.'):
                await self.close(code=4429)
            else:
                await self._send_error(rejection)
            return
        if self.join_timeout_task:
            self.join_timeout_task.cancel()
        self.heartbeat_task = asyncio.create_task(self._watch_heartbeat())

    async def _move(self, content):
        dx, dy, sequence = content.get('dx'), content.get('dy'), content.get('sequence')
        if (
            type(dx) is not int or type(dy) is not int
            or dx not in (-1, 0, 1) or dy not in (-1, 0, 1)
            or (dx == 0 and dy == 0)
            or type(sequence) is not int or sequence < 1
        ):
            await self._send_error('Movement input or sequence is invalid.')
            return

        now = time.monotonic()
        async with get_state_lock():
            player = self._active_player_locked()
            if not player:
                return
            if sequence <= player.last_input_sequence:
                await self._send_error('Movement sequence is stale.')
                return
            if sequence - player.last_input_sequence > MAX_SEQUENCE_GAP:
                await self._send_error('Movement sequence is outside the allowed range.')
                return
            player.last_activity = now
            if player.last_move_at is not None and now - player.last_move_at < MOVE_INTERVAL_SECONDS:
                await self._rate_limit_error('Movement updates are arriving too quickly.')
                return

            delta = (
                MOVE_INTERVAL_SECONDS if player.last_move_at is None
                else min(max(now - player.last_move_at, 0.0), MAX_MOVE_DELTA_SECONDS)
            )
            magnitude = math.hypot(dx, dy)
            distance = MOVE_SPEED_UNITS_PER_SECOND * delta
            previous_x, previous_y = player.x, player.y
            player.x = round(max(0.0, min(100.0, player.x + dx / magnitude * distance)), 3)
            player.y = round(max(0.0, min(100.0, player.y + dy / magnitude * distance)), 3)
            player.last_move_at = now
            player.last_input_sequence = sequence
            player.state_version += 1
            self.room.sequence += 1
            event = {
                'type': 'player_moved',
                'player': player.public(),
                'sequence': self.room.sequence,
                'input_sequence': sequence,
                'server_time_ms': int(time.time() * 1000),
            }
            self._broadcast_locked(self.room, event)
            if self._try_push_toy_locked(
                player,
                previous_x,
                previous_y,
                dx / magnitude,
                dy / magnitude,
                distance,
            ):
                if not self._reset_toy_if_goal_locked(self.room):
                    self._emit_toy_locked(self.room)
                    if not self.room.toy_task or self.room.toy_task.done():
                        self.room.toy_task = asyncio.create_task(self._animate_toy(self.room))
            worker = get_persistence_worker()
            if worker:
                worker.enqueue_state(player)

    def _try_push_toy_locked(
        self,
        player,
        previous_x,
        previous_y,
        direction_x,
        direction_y,
        player_distance,
    ):
        room = self.room
        offset_x = player.x - room.toy_x
        offset_y = player.y - room.toy_y
        overlap_x = (
            PLAYER_COLLISION_HALF_WIDTH + TOY_COLLISION_HALF_WIDTH - abs(offset_x)
        )
        overlap_y = (
            PLAYER_COLLISION_HALF_HEIGHT + TOY_COLLISION_HALF_HEIGHT - abs(offset_y)
        )
        toward_toy = (
            (room.toy_x - previous_x) * direction_x
            + (room.toy_y - previous_y) * direction_y
        ) > 0
        if overlap_x < 0 or overlap_y < 0 or not toward_toy:
            return False

        clear_distance = []
        if direction_x:
            clear_distance.append(overlap_x / abs(direction_x))
        if direction_y:
            clear_distance.append(overlap_y / abs(direction_y))
        push_distance = min(player_distance, *clear_distance)
        room.toy_x = max(
            TOY_COLLISION_RADIUS,
            min(100 - TOY_COLLISION_RADIUS, room.toy_x + direction_x * push_distance),
        )
        room.toy_y = max(
            TOY_COLLISION_RADIUS,
            min(100 - TOY_COLLISION_RADIUS, room.toy_y + direction_y * push_distance),
        )

        room.toy_vx += direction_x * TOY_PUSH_IMPULSE
        room.toy_vy += direction_y * TOY_PUSH_IMPULSE
        speed = math.hypot(room.toy_vx, room.toy_vy)
        if speed > TOY_MAX_SPEED:
            scale = TOY_MAX_SPEED / speed
            room.toy_vx *= scale
            room.toy_vy *= scale
        room.toy_last_touch = {
            'player_id': player.player_id,
            'name': player.name,
        }
        return True

    def _emit_toy_locked(self, room):
        room.sequence += 1
        self._broadcast_locked(room, {
            'type': 'toy_moved',
            'toy': room.toy_public(),
            'sequence': room.sequence,
            'server_time_ms': int(time.time() * 1000),
        })

    def _reset_toy_if_goal_locked(self, room):
        goal_distance = math.hypot(room.toy_x - room.goal_x, room.toy_y - room.goal_y)
        if goal_distance > TOY_GOAL_RADIUS + TOY_COLLISION_RADIUS:
            return False

        last_touch = room.toy_last_touch
        room.toy_x = TOY_SPAWN_X
        room.toy_y = TOY_SPAWN_Y
        room.toy_vx = 0.0
        room.toy_vy = 0.0
        room.toy_last_touch = None
        task = room.toy_task
        room.toy_task = None
        if task and task is not asyncio.current_task():
            task.cancel()

        if last_touch:
            room.sequence += 1
            self._broadcast_locked(room, {
                'type': 'chat',
                'player_id': 'server',
                'name': 'Server',
                'message': f"{last_touch['name']} scored a goal!",
                'sequence': room.sequence,
                'server_time_ms': int(time.time() * 1000),
            })

        room.sequence += 1
        self._broadcast_locked(room, {
            'type': 'toy_reset',
            'toy': room.toy_public(),
            'sequence': room.sequence,
            'server_time_ms': int(time.time() * 1000),
        })
        return True

    async def _animate_toy(self, room):
        try:
            while True:
                await asyncio.sleep(TOY_TICK_SECONDS)
                async with get_state_lock():
                    if rooms.get(room.room_id) is not room or not room.players:
                        return
                    _advance_toy(room, TOY_TICK_SECONDS)
                    if self._reset_toy_if_goal_locked(room):
                        return
                    self._emit_toy_locked(room)
                    if room.toy_vx == 0 and room.toy_vy == 0:
                        return
        except asyncio.CancelledError:
            raise
        finally:
            if room.toy_task is asyncio.current_task():
                room.toy_task = None

    async def _change_avatar(self, content):
        avatar = content.get('avatar')
        if not isinstance(avatar, str) or avatar not in ALLOWED_AVATARS:
            await self._send_error('Invalid avatar selection.')
            return
        now = time.monotonic()
        async with get_state_lock():
            player = self._active_player_locked()
            if not player:
                return
            if self.last_avatar_at is not None and now - self.last_avatar_at < 0.25:
                await self._rate_limit_error('Avatar updates are arriving too quickly.')
                return
            player.last_activity = now
            self.last_avatar_at = now
            if player.avatar == avatar:
                return
            player.avatar = avatar
            player.state_version += 1
            self.room.sequence += 1
            self._broadcast_locked(self.room, {
                'type': 'player_updated',
                'player': player.public(),
                'sequence': self.room.sequence,
                'server_time_ms': int(time.time() * 1000),
            })
            worker = get_persistence_worker()
            if worker:
                worker.enqueue_state(player)

    async def _chat(self, content):
        message = content.get('message')
        if not isinstance(message, str):
            await self._send_error('Chat message must be text.')
            return
        message = message.strip()
        if not message or len(message) > MAX_CHAT_LENGTH:
            await self._send_error(f'Chat messages must be 1 to {MAX_CHAT_LENGTH} characters.')
            return

        now = time.monotonic()
        while self.chat_times and now - self.chat_times[0] >= CHAT_RATE_WINDOW_SECONDS:
            self.chat_times.popleft()
        if len(self.chat_times) >= MAX_CHAT_MESSAGES_PER_WINDOW:
            await self._rate_limit_error('Chat rate limit reached. Please wait before sending another message.')
            return

        async with get_state_lock():
            player = self._active_player_locked()
            if not player:
                return
            player.last_activity = now
            self.chat_times.append(now)
            self.room.sequence += 1
            self._broadcast_locked(self.room, {
                'type': 'chat',
                'player_id': player.player_id,
                'name': player.name,
                'message': message,
                'sequence': self.room.sequence,
                'server_time_ms': int(time.time() * 1000),
            })

    async def _heartbeat(self):
        now = time.monotonic()
        async with get_state_lock():
            player = self._active_player_locked()
            if not player:
                return
            player.last_activity = now
            worker = get_persistence_worker()
            if worker:
                worker.enqueue_state(player)

    async def _watch_heartbeat(self):
        try:
            while self.joined:
                await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
                player = self.player
                if player and time.monotonic() - player.last_activity >= PLAYER_TIMEOUT_SECONDS:
                    await self._cleanup(preserve_for_reconnect=True)
                    await self.close(code=4000)
                    return
        except asyncio.CancelledError:
            raise

    async def _leave(self):
        async with get_state_lock():
            if not self._active_player_locked():
                return
        # Serialize the acknowledgement with the normal outbound writer.
        async with self.send_lock:
            await self.send_json({'type': 'leave_ack', 'session_id': self.session_id})
        self.graceful_leave = True
        await self._cleanup()
        await self.close(code=1000)

    async def _cleanup(self, preserve_for_reconnect=False):
        async with get_state_lock():
            if self.cleaned:
                return
            self.cleaned = True
            if self.pending_reserved:
                pending_connections.discard(self.channel_name)
                self.pending_reserved = False

            if not self.joined or not self.room or not self.player:
                return

            room = self.room
            player = room.players.get(self.player.player_id)
            room.connections.pop(self.channel_name, None)
            self.joined = False
            if not player or player.session_id != self.session_id:
                return

            room.players.pop(player.player_id, None)
            current_session = user_sessions.get(player.user_id)
            if current_session and current_session['player'].session_id == self.session_id:
                user_sessions.pop(player.user_id, None)
            room.sequence += 1
            self._broadcast_locked(room, {
                'type': 'player_left',
                'player_id': player.player_id,
                'sequence': room.sequence,
                'server_time_ms': int(time.time() * 1000),
            })
            worker = get_persistence_worker()
            if worker:
                worker.enqueue_delete(player)
            if preserve_for_reconnect:
                now = time.monotonic()
                for user_id, reservation in list(reconnect_reservations.items()):
                    if reservation['expires_at'] <= now:
                        reconnect_reservations.pop(user_id, None)
                reconnect_reservations[player.user_id] = {
                    'player': player,
                    'expires_at': now + RECONNECT_GRACE_SECONDS,
                }
                if len(reconnect_reservations) > MAX_RECONNECT_RESERVATIONS:
                    oldest_user_id = next(iter(reconnect_reservations))
                    if oldest_user_id != player.user_id:
                        reconnect_reservations.pop(oldest_user_id, None)
            if not room.players:
                rooms.pop(room.room_id, None)

    async def disconnect(self, close_code):
        for task in (self.join_timeout_task, self.heartbeat_task):
            if task and task is not asyncio.current_task():
                task.cancel()
        await self._cleanup(preserve_for_reconnect=not self.graceful_leave)
        if self.sender_task and self.sender_task is not asyncio.current_task():
            self.sender_task.cancel()

    async def _join_timeout(self):
        try:
            await asyncio.sleep(JOIN_TIMEOUT_SECONDS)
            if not self.joined:
                await self._send_error('Join request timed out.')
                await self.close(code=4400)
        except asyncio.CancelledError:
            raise

    async def _send_loop(self):
        try:
            while True:
                message = await self.outbound.get()
                async with self.send_lock:
                    await self.send_json(message)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.debug('WebSocket sender stopped after a connection error.', exc_info=True)
            if not self.close_scheduled:
                self.close_scheduled = True
                asyncio.create_task(self.close(code=1011))

    def enqueue(self, message):
        if not self.outbound.put(message):
            if not self.close_scheduled:
                self.close_scheduled = True
                from . import network
                network.slow_client_count += 1
                asyncio.create_task(self.close(code=1013))

    @staticmethod
    def _broadcast_locked(room, message, exclude=None):
        for consumer in tuple(room.connections.values()):
            if consumer is not exclude:
                consumer.enqueue(message)

    def _active_player_locked(self):
        if not self.joined or not self.room or not self.player:
            return None
        current = self.room.players.get(self.player.player_id)
        if current is None or current.session_id != self.session_id:
            return None
        return current

    async def _send_error(self, message):
        self.enqueue({'type': 'error', 'message': message})

    async def _rate_limit_error(self, message):
        now = time.monotonic()
        if now - self.last_rate_error_at >= 1:
            self.last_rate_error_at = now
            await self._send_error(message)

    def _allow_message(self):
        now = time.monotonic()
        while self.message_times and now - self.message_times[0] >= MESSAGE_RATE_WINDOW_SECONDS:
            self.message_times.popleft()
        if len(self.message_times) >= MESSAGE_RATE_LIMIT:
            asyncio.create_task(self._rate_limit_error('Too many messages. Slow down.'))
            return False
        self.message_times.append(now)
        return True
