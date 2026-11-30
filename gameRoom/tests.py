import asyncio
import time
from types import SimpleNamespace
from unittest.mock import patch

from channels.testing import WebsocketCommunicator
from django.contrib.auth.models import AnonymousUser
from django.test import SimpleTestCase, override_settings
from django.test import RequestFactory

from .consumers import (
    MAX_PLAYERS,
    ROOM_GROUP,
    GameRoomConsumer,
    _admit_local_player,
    _local_players,
    _local_players_lock,
)
from .views import play


def authenticated_room_app(username):
    consumer = GameRoomConsumer.as_asgi()

    async def app(scope, receive, send):
        scope['user'] = SimpleNamespace(
            is_authenticated=True,
            get_username=lambda: username,
        )
        await consumer(scope, receive, send)

    return app


@override_settings(REDIS_URL=None)
class RoomCapacityTests(SimpleTestCase):
    async def _reset_local_players(self):
        with _local_players_lock:
            _local_players.pop(ROOM_GROUP, None)

    async def test_room_rejects_players_over_limit(self):
        await self._reset_local_players()
        for player_number in range(MAX_PLAYERS):
            player = {'id': str(player_number), 'name': f'player-{player_number}'}
            admitted, _, _ = await _admit_local_player(player['id'], player)
            self.assertTrue(admitted)

        admitted, _, _ = await _admit_local_player('sixth-player', {
            'id': 'sixth-player',
            'name': 'player-6',
        })

        self.assertFalse(admitted)

    async def test_sixth_connection_is_rejected(self):
        await self._reset_local_players()
        communicators = []
        try:
            for player_number in range(MAX_PLAYERS):
                communicator = WebsocketCommunicator(
                    authenticated_room_app(f'player-{player_number}'),
                    '/ws/room/',
                )
                connected, _ = await communicator.connect()
                self.assertTrue(connected)
                await communicator.receive_json_from()
                communicators.append(communicator)

            sixth = WebsocketCommunicator(
                authenticated_room_app('player-6'),
                '/ws/room/',
            )
            connected, close_code = await sixth.connect()
            self.assertFalse(connected)
            self.assertEqual(close_code, 4429)
        finally:
            for communicator in communicators:
                await communicator.disconnect()


@override_settings(REDIS_URL=None)
class RoomMessageTests(SimpleTestCase):
    async def _reset_local_players(self):
        with _local_players_lock:
            _local_players.pop(ROOM_GROUP, None)

    async def test_players_receive_movement_and_chat(self):
        await self._reset_local_players()
        first = WebsocketCommunicator(
            authenticated_room_app('first'),
            '/ws/room/',
        )
        second = WebsocketCommunicator(
            authenticated_room_app('second'),
            '/ws/room/',
        )
        try:
            self.assertTrue((await first.connect())[0])
            first_initial = await first.receive_json_from()
            self.assertTrue((await second.connect())[0])
            second_initial = await second.receive_json_from()
            first_join = await first.receive_json_from()
            self.assertEqual(first_initial['self_id'], first_initial['players'][-1]['id'])
            self.assertEqual(second_initial['self_id'], second_initial['players'][-1]['id'])
            self.assertEqual(first_join['type'], 'player_joined')

            await first.send_json_to({'type': 'move', 'x': 25, 'y': 70})
            movement = await second.receive_json_from()
            self.assertEqual(movement['type'], 'player_moved')
            self.assertEqual((movement['player']['x'], movement['player']['y']), (25, 70))

            await first.send_json_to({'type': 'chat', 'message': 'Hello!'})
            self.assertEqual((await first.receive_json_from())['type'], 'chat')
            chat = await second.receive_json_from()
            self.assertEqual(chat['type'], 'chat')
            self.assertEqual(chat['message'], 'Hello!')

            await first.disconnect()
            departure = await second.receive_json_from()
            self.assertEqual(departure, {
                'type': 'player_left',
                'player_id': first_initial['self_id'],
            })
        finally:
            await second.disconnect()

    async def test_rapid_movement_updates_are_rate_limited(self):
        await self._reset_local_players()
        first = WebsocketCommunicator(
            authenticated_room_app('first'),
            '/ws/room/',
        )
        second = WebsocketCommunicator(
            authenticated_room_app('second'),
            '/ws/room/',
        )
        try:
            self.assertTrue((await first.connect())[0])
            first_initial = await first.receive_json_from()
            self.assertTrue((await second.connect())[0])
            await second.receive_json_from()
            await first.receive_json_from()

            with patch('gameRoom.consumers.MOVE_INTERVAL_SECONDS', 10):
                await first.send_json_to({'type': 'move', 'x': 52, 'y': 50})
                movement = await second.receive_json_from()
                self.assertEqual(movement['type'], 'player_moved')

                await first.send_json_to({'type': 'move', 'x': 54, 'y': 50})
                with _local_players_lock:
                    player = _local_players[ROOM_GROUP][first_initial['self_id']][1]
                self.assertEqual(player['x'], 52)
        finally:
            await first.disconnect()
            await second.disconnect()

    @override_settings(
        REDIS_URL='redis://localhost:6379',
        CHANNEL_LAYERS={
            'default': {'BACKEND': 'channels.layers.InMemoryChannelLayer'},
        },
    )
    async def test_redis_movement_lease_uses_epoch_milliseconds(self):
        class FakeRedis:
            def __init__(self):
                self.calls = []

            async def eval(self, *args):
                self.calls.append(args)
                if len(self.calls) <= 2:
                    return [1, [], []]
                return 1

        fake_redis = FakeRedis()

        async def get_fake_redis():
            return fake_redis

        first = WebsocketCommunicator(
            authenticated_room_app('first'),
            '/ws/room/',
        )
        second = WebsocketCommunicator(
            authenticated_room_app('second'),
            '/ws/room/',
        )
        with patch('gameRoom.consumers._redis', get_fake_redis):
            try:
                self.assertTrue((await first.connect())[0])
                await first.receive_json_from()
                self.assertTrue((await second.connect())[0])
                await second.receive_json_from()
                await first.receive_json_from()
                await first.send_json_to({'type': 'move', 'x': 52, 'y': 50})
                self.assertEqual(
                    (await second.receive_json_from())['type'],
                    'player_moved',
                )

                movement_expiry = fake_redis.calls[2][-1]
                expected_expiry = int(time.time() * 1000) + 90_000
                self.assertGreaterEqual(movement_expiry, expected_expiry - 1_000)
                self.assertLessEqual(movement_expiry, expected_expiry + 1_000)
            finally:
                await first.disconnect()
                await second.disconnect()


@override_settings(REDIS_URL=None)
class RoomPresenceTests(SimpleTestCase):
    async def _reset_local_players(self):
        with _local_players_lock:
            _local_players.pop(ROOM_GROUP, None)

    async def test_expired_player_is_removed_from_other_clients(self):
        await self._reset_local_players()
        first = WebsocketCommunicator(
            authenticated_room_app('first'),
            '/ws/room/',
        )
        second = WebsocketCommunicator(
            authenticated_room_app('second'),
            '/ws/room/',
        )
        third = WebsocketCommunicator(
            authenticated_room_app('third'),
            '/ws/room/',
        )
        communicators = (first, second, third)
        try:
            self.assertTrue((await first.connect())[0])
            first_initial = await first.receive_json_from()
            self.assertTrue((await second.connect())[0])
            await second.receive_json_from()
            await first.receive_json_from()

            with _local_players_lock:
                _local_players[ROOM_GROUP][first_initial['self_id']] = (
                    time.monotonic() - 1,
                    {'id': first_initial['self_id'], 'name': 'first'},
                )

            self.assertTrue((await third.connect())[0])
            await third.receive_json_from()
            departure = await second.receive_json_from()
            self.assertEqual(departure, {
                'type': 'player_left',
                'player_id': first_initial['self_id'],
            })
        finally:
            for communicator in communicators:
                await communicator.disconnect()

    async def test_disconnected_client_is_removed_after_heartbeats_stop(self):
        await self._reset_local_players()
        first = WebsocketCommunicator(
            authenticated_room_app('first'),
            '/ws/room/',
        )
        second = WebsocketCommunicator(
            authenticated_room_app('second'),
            '/ws/room/',
        )
        heartbeat_task = None
        try:
            with (
                patch('gameRoom.consumers.HEARTBEAT_SECONDS', 0.01),
                patch('gameRoom.consumers.CLIENT_HEARTBEAT_TIMEOUT_SECONDS', 0.05),
            ):
                self.assertTrue((await first.connect())[0])
                first_initial = await first.receive_json_from()
                self.assertTrue((await second.connect())[0])
                await second.receive_json_from()
                await first.receive_json_from()

                async def keep_second_alive():
                    while True:
                        await second.send_json_to({'type': 'heartbeat'})
                        await asyncio.sleep(0.01)

                heartbeat_task = asyncio.create_task(keep_second_alive())
                departure = await second.receive_json_from(timeout=0.5)
                self.assertEqual(departure, {
                    'type': 'player_left',
                    'player_id': first_initial['self_id'],
                })
        finally:
            if heartbeat_task:
                heartbeat_task.cancel()
                try:
                    await heartbeat_task
                except asyncio.CancelledError:
                    pass
            await first.disconnect()
            await second.disconnect()


class GameRoomViewTests(SimpleTestCase):
    def test_room_redirects_anonymous_users_to_login(self):
        request = RequestFactory().get('/play/')
        request.user = AnonymousUser()

        response = play(request)

        self.assertEqual(response.status_code, 302)
        self.assertIn('/login/', response.url)
