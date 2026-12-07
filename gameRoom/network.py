"""In-process authoritative room state and bounded Redis persistence."""

import asyncio
import json
import logging
import os
import time
import uuid
from collections import deque
from dataclasses import dataclass, field

from django.conf import settings
from redis.asyncio import Redis

logger = logging.getLogger(__name__)

MAX_PLAYERS = 100
MAX_PENDING_CONNECTIONS = 120
MAX_ROOMS = 20
MAX_OUTBOUND_MESSAGES = 128
MAX_PENDING_PERSISTENCE = 1024
MAX_RECONNECT_RESERVATIONS = 500
RECONNECT_GRACE_SECONDS = 30
REDIS_PRESENCE_TTL_SECONDS = 20
PERSISTENCE_FLUSH_INTERVAL_SECONDS = 1.0
TOY_SPAWN_X = 50.0
TOY_SPAWN_Y = 50.0
TOY_GOAL_X = 85.0
TOY_GOAL_Y = 85.0
TOY_GOAL_RADIUS = 7.5

SERVER_ID = os.environ.get('SERVER_ID') or uuid.uuid4().hex
REDIS_KEY_PREFIX = 'club-squirrel:player:'

UPSERT_PLAYER_SCRIPT = """
local current = redis.call('GET', KEYS[1])
if current then
    local ok, existing = pcall(cjson.decode, current)
    if ok then
        local old_generation = tonumber(existing.session_generation) or 0
        local new_generation = tonumber(ARGV[1])
        if old_generation > new_generation then
            return 0
        end
        if old_generation == new_generation then
            if existing.session_id ~= ARGV[2] then
                return 0
            end
            if existing.deleted then
                return 0
            end
            local old_version = tonumber(existing.state_version) or 0
            if old_version > tonumber(ARGV[3]) then
                return 0
            end
        end
    end
end
redis.call('SET', KEYS[1], ARGV[4], 'EX', ARGV[5])
return 1
"""

DELETE_PLAYER_SCRIPT = """
local current = redis.call('GET', KEYS[1])
if not current then
    return 0
end
local ok, existing = pcall(cjson.decode, current)
if not ok then
    return 0
end
if existing.session_id == ARGV[1]
    and tonumber(existing.session_generation) == tonumber(ARGV[2]) then
    local tombstone = cjson.encode({
        session_id = ARGV[1],
        session_generation = tonumber(ARGV[2]),
        state_version = tonumber(ARGV[3]),
        deleted = true
    })
    redis.call('SET', KEYS[1], tombstone, 'EX', ARGV[4])
    return 1
end
return 0
"""


@dataclass
class PlayerState:
    player_id: str
    session_id: str
    session_generation: int
    user_id: str
    room_id: str
    name: str
    avatar: str
    x: float
    y: float
    state_version: int = 1
    last_activity: float = field(default_factory=time.monotonic)
    last_move_at: float | None = None
    last_input_sequence: int = 0

    def public(self):
        return {
            'id': self.player_id,
            'name': self.name,
            'avatar': self.avatar,
            'x': self.x,
            'y': self.y,
        }

    def persisted(self):
        return {
            'player_id': self.player_id,
            'session_id': self.session_id,
            'session_generation': self.session_generation,
            'room_id': self.room_id,
            'server_id': SERVER_ID,
            'position': {'x': self.x, 'y': self.y},
            'state_version': self.state_version,
            'last_updated': time.time(),
        }


@dataclass
class RoomState:
    room_id: str
    players: dict = field(default_factory=dict)
    connections: dict = field(default_factory=dict)
    sequence: int = 0
    toy_x: float = TOY_SPAWN_X
    toy_y: float = TOY_SPAWN_Y
    toy_vx: float = 0.0
    toy_vy: float = 0.0
    goal_x: float = TOY_GOAL_X
    goal_y: float = TOY_GOAL_Y
    toy_last_touch: dict | None = None
    toy_task: asyncio.Task | None = field(default=None, repr=False)

    def toy_public(self):
        return {
            'x': self.toy_x,
            'y': self.toy_y,
            'vx': self.toy_vx,
            'vy': self.toy_vy,
        }

    def goal_public(self):
        return {
            'x': self.goal_x,
            'y': self.goal_y,
            'radius': TOY_GOAL_RADIUS,
        }


rooms = {}
user_sessions = {}
reconnect_reservations = {}
pending_connections = set()
state_lock = None
state_loop = None
_persistence_worker = None
_redis_client = None
slow_client_count = 0


def get_state_lock():
    """Use a lock belonging to the active ASGI loop (also supports async tests)."""
    global state_lock, state_loop
    loop = asyncio.get_running_loop()
    if state_loop is not loop:
        state_loop = loop
        state_lock = asyncio.Lock()
    return state_lock


class OutboundBuffer:
    """Bounded per-socket output; pending movement for one player is coalesced."""

    def __init__(self, capacity=MAX_OUTBOUND_MESSAGES):
        self.capacity = capacity
        self.items = deque()
        self.ready = asyncio.Event()

    def put(self, message):
        coalesce_key = self._coalesce_key(message)
        if coalesce_key is not None:
            for index in range(len(self.items) - 1, -1, -1):
                if self._coalesce_key(self.items[index]) == coalesce_key:
                    del self.items[index]
                    break

        if len(self.items) >= self.capacity:
            movement_index = next((
                index for index, queued in enumerate(self.items)
                if self._coalesce_key(queued) is not None
            ), None)
            if movement_index is None:
                return False
            del self.items[movement_index]

        self.items.append(message)
        self.ready.set()
        return True

    @staticmethod
    def _coalesce_key(message):
        message_type = message.get('type')
        if message_type == 'player_moved':
            player_id = message.get('player', {}).get('id')
            return ('player', player_id) if player_id else None
        if message_type == 'toy_moved':
            return ('toy', 'acorn')
        return None

    async def get(self):
        while True:
            if self.items:
                message = self.items.popleft()
                if not self.items:
                    self.ready.clear()
                return message
            self.ready.clear()
            await self.ready.wait()


class StatePersistence:
    """Coalesces state by player and retries Redis work outside the game loop."""

    def __init__(self, loop):
        self.loop = loop
        self.pending = {}
        self.ready = asyncio.Event()
        self.task = None
        self.dropped_updates = 0
        self.last_success_at = None
        self.consecutive_failures = 0

    def enqueue_state(self, player):
        item = {
            'operation': 'upsert',
            'player_id': player.player_id,
            'session_id': player.session_id,
            'session_generation': player.session_generation,
            'state_version': player.state_version,
            'payload': json.dumps(player.persisted(), separators=(',', ':')),
        }
        self._enqueue(item)

    def enqueue_delete(self, player):
        self._enqueue({
            'operation': 'delete',
            'player_id': player.player_id,
            'session_id': player.session_id,
            'session_generation': player.session_generation,
            # Give the tombstone a newer version than every state update from
            # the session being removed. A failed in-flight upsert must not
            # replace this queued deletion during retry restoration.
            'state_version': player.state_version + 1,
        })

    def _enqueue(self, item):
        player_id = item['player_id']
        existing = self.pending.get(player_id)
        if existing and (
            existing['session_generation'] > item['session_generation']
            or (
                existing['session_generation'] == item['session_generation']
                and (
                    existing['state_version'] > item['state_version']
                    or (
                        existing['state_version'] == item['state_version']
                        and existing['operation'] == 'delete'
                        and item['operation'] == 'upsert'
                    )
                )
            )
        ):
            return
        if existing is None and len(self.pending) >= MAX_PENDING_PERSISTENCE:
            self.dropped_updates += 1
            logger.error('Redis state queue is full; update was dropped.')
            return
        self.pending[player_id] = item
        self.ready.set()
        if self.task is None or self.task.done():
            self.task = self.loop.create_task(self._run())

    async def _redis(self):
        global _redis_client
        if _redis_client is None:
            _redis_client = Redis.from_url(
                settings.REDIS_URL,
                decode_responses=True,
                socket_connect_timeout=2,
                socket_timeout=2,
                health_check_interval=30,
            )
        return _redis_client

    async def _flush(self, batch):
        client = await self._redis()
        pipeline = client.pipeline(transaction=False)
        for item in batch:
            key = f"{REDIS_KEY_PREFIX}{item['player_id']}"
            if item['operation'] == 'delete':
                pipeline.eval(
                    DELETE_PLAYER_SCRIPT,
                    1,
                    key,
                    item['session_id'],
                    item['session_generation'],
                    item['state_version'],
                    REDIS_PRESENCE_TTL_SECONDS,
                )
            else:
                pipeline.eval(
                    UPSERT_PLAYER_SCRIPT,
                    1,
                    key,
                    item['session_generation'],
                    item['session_id'],
                    item['state_version'],
                    item['payload'],
                    REDIS_PRESENCE_TTL_SECONDS,
                )
        results = await pipeline.execute(raise_on_error=False)
        errors = [result for result in results if isinstance(result, Exception)]
        if errors:
            raise errors[0]

    async def _run(self):
        retry_delay = 0.25
        while True:
            if not self.pending:
                self.ready.clear()
                await self.ready.wait()
            await asyncio.sleep(PERSISTENCE_FLUSH_INTERVAL_SECONDS)
            batch = list(self.pending.values())
            self.pending.clear()
            if not batch:
                continue
            try:
                await self._flush(batch)
                self.last_success_at = time.time()
                self.consecutive_failures = 0
                retry_delay = 0.25
            except asyncio.CancelledError:
                for item in batch:
                    self._restore(item)
                raise
            except Exception:
                self.consecutive_failures += 1
                logger.exception('Redis state synchronization failed; gameplay continues.')
                for item in batch:
                    self._restore(item)
                await asyncio.sleep(retry_delay)
                retry_delay = min(retry_delay * 2, 15.0)

    def _restore(self, item):
        player_id = item['player_id']
        current = self.pending.get(player_id)
        if current and (
            current['session_generation'] > item['session_generation']
            or (
                current['session_generation'] == item['session_generation']
                and (
                    current['state_version'] > item['state_version']
                    or (
                        current['state_version'] == item['state_version']
                        and current['operation'] == 'delete'
                        and item['operation'] == 'upsert'
                    )
                )
            )
        ):
            return
        if current is None and len(self.pending) >= MAX_PENDING_PERSISTENCE:
            self.dropped_updates += 1
            logger.error('Redis state retry queue is full; an update was dropped.')
            return
        self.pending[player_id] = item


def get_persistence_worker():
    global _persistence_worker
    if not settings.REDIS_URL:
        return None
    loop = asyncio.get_running_loop()
    if _persistence_worker is None or _persistence_worker.loop is not loop:
        _persistence_worker = StatePersistence(loop)
    return _persistence_worker


def reset_state_for_tests():
    """Reset process-local state between websocket tests."""
    global _persistence_worker, _redis_client, state_lock, state_loop
    rooms.clear()
    user_sessions.clear()
    reconnect_reservations.clear()
    pending_connections.clear()
    _persistence_worker = None
    _redis_client = None
    state_lock = None
    state_loop = None
