import asyncio
from types import SimpleNamespace
from unittest.mock import patch

from channels.testing import WebsocketCommunicator
from django.test import SimpleTestCase, override_settings

from . import network
from .consumers import GameRoomConsumer, _advance_toy


def authenticated_room_app(username, user_id):
    consumer = GameRoomConsumer.as_asgi()

    async def app(scope, receive, send):
        scope['user'] = SimpleNamespace(
            pk=user_id,
            is_authenticated=True,
            get_username=lambda: username,
        )
        await consumer(scope, receive, send)

    return app


@override_settings(REDIS_URL=None)
class GameRoomNetworkTests(SimpleTestCase):
    def setUp(self):
        network.reset_state_for_tests()

    async def _connect_and_join(self, username='player', user_id='1', room_id='forest', name=None):
        communicator = WebsocketCommunicator(
            authenticated_room_app(username, user_id),
            '/ws/room/',
        )
        connected, _ = await communicator.connect()
        self.assertTrue(connected)
        await communicator.send_json_to({
            'type': 'join',
            'room_id': room_id,
            'display_name': name or username,
        })
        joined = await communicator.receive_json_from()
        self.assertEqual(joined['type'], 'joined')
        return communicator, joined

    async def test_join_assigns_identity_spawn_and_versioned_snapshot(self):
        communicator, joined = await self._connect_and_join(name='Forest Fox')
        try:
            self.assertTrue(joined['self_id'])
            self.assertTrue(joined['session_id'])
            self.assertEqual(joined['room_id'], 'forest')
            self.assertEqual(joined['sequence'], 1)
            self.assertEqual(joined['toy'], {'x': 50.0, 'y': 50.0, 'vx': 0.0, 'vy': 0.0})
            self.assertEqual(joined['goal'], {'x': 85.0, 'y': 85.0, 'radius': 7.5})
            self.assertEqual(joined['players'], [{
                'id': joined['self_id'],
                'name': 'Forest Fox',
                'avatar': 'classic',
                'x': 5.0,
                'y': 5.0,
            }])
        finally:
            await communicator.disconnect()

    async def test_one_hundred_concurrent_joins_get_unique_state(self):
        communicators = []

        async def connect_player(player_number):
            communicator = WebsocketCommunicator(
                authenticated_room_app(f'player-{player_number}', str(player_number)),
                '/ws/room/',
            )
            communicators.append(communicator)
            self.assertTrue((await communicator.connect())[0])
            await communicator.send_json_to({
                'type': 'join',
                'room_id': 'forest',
                'display_name': f'player-{player_number}',
            })
            return await communicator.receive_json_from()

        try:
            snapshots = await asyncio.gather(*(
                connect_player(player_number) for player_number in range(100)
            ))
            self.assertTrue(all(snapshot['type'] == 'joined' for snapshot in snapshots))
            room = network.rooms['forest']
            self.assertEqual(len(room.players), 100)
            self.assertEqual(len({player.player_id for player in room.players.values()}), 100)
            self.assertEqual(len({(player.x, player.y) for player in room.players.values()}), 100)

            overflow = WebsocketCommunicator(
                authenticated_room_app('overflow', 'overflow'),
                '/ws/room/',
            )
            communicators.append(overflow)
            self.assertTrue((await overflow.connect())[0])
            await overflow.send_json_to({
                'type': 'join',
                'room_id': 'forest',
                'display_name': 'overflow',
            })
            rejected = await overflow.receive_output()
            self.assertEqual(rejected['type'], 'websocket.close')
            self.assertEqual(rejected['code'], 4429)
        finally:
            await asyncio.gather(*(
                communicator.disconnect()
                for communicator in communicators
                if not communicator.future.done()
            ), return_exceptions=True)

    async def test_client_cannot_submit_identity_or_position_in_join(self):
        communicator = WebsocketCommunicator(
            authenticated_room_app('player', '1'),
            '/ws/room/',
        )
        try:
            self.assertTrue((await communicator.connect())[0])
            await communicator.send_json_to({
                'type': 'join',
                'room_id': 'forest',
                'display_name': 'player',
                'player_id': 'forged',
                'x': 100,
                'y': 100,
            })
            error = await communicator.receive_json_from()
            self.assertEqual(error['type'], 'error')
            self.assertEqual(network.rooms, {})
        finally:
            await communicator.disconnect()

    async def test_movement_uses_server_calculated_coordinates_and_sequence(self):
        communicator, joined = await self._connect_and_join()
        try:
            await communicator.send_json_to({
                'type': 'move', 'dx': 1, 'dy': 0, 'sequence': 1,
            })
            update = await communicator.receive_json_from()
            self.assertEqual(update['type'], 'player_moved')
            self.assertEqual(update['player']['x'], 6.0)
            self.assertEqual(update['player']['y'], 5.0)
            self.assertEqual(update['input_sequence'], 1)
            self.assertGreater(update['sequence'], joined['sequence'])

            await communicator.send_json_to({
                'type': 'move', 'dx': 1, 'dy': 0, 'sequence': 1,
            })
            error = await communicator.receive_json_from()
            self.assertEqual(error['type'], 'error')
            self.assertIn('stale', error['message'])
        finally:
            await communicator.disconnect()

    async def test_client_supplied_coordinates_are_rejected(self):
        communicator, _ = await self._connect_and_join()
        try:
            await communicator.send_json_to({
                'type': 'move', 'x': 100, 'y': 100, 'sequence': 1,
            })
            error = await communicator.receive_json_from()
            self.assertEqual(error['type'], 'error')
            self.assertIn('fields', error['message'])
            player = network.rooms['forest'].players[next(iter(network.rooms['forest'].players))]
            self.assertEqual((player.x, player.y), (5.0, 5.0))
        finally:
            await communicator.disconnect()

    async def test_room_membership_is_isolated_and_events_are_sequenced(self):
        first, first_joined = await self._connect_and_join('first', '1', 'forest')
        second, second_joined = await self._connect_and_join('second', '2', 'oak')
        try:
            self.assertNotEqual(first_joined['room_id'], second_joined['room_id'])
            self.assertEqual(len(first_joined['players']), 1)
            self.assertEqual(len(second_joined['players']), 1)

            await first.send_json_to({'type': 'chat', 'message': 'hello'})
            chat = await first.receive_json_from()
            self.assertEqual(chat['type'], 'chat')
            self.assertEqual(chat['player_id'], first_joined['self_id'])
            self.assertEqual(chat['name'], 'first')
            self.assertGreater(chat['sequence'], first_joined['sequence'])
        finally:
            await first.disconnect()
            await second.disconnect()

    async def test_reconnect_replaces_session_and_old_disconnect_is_harmless(self):
        old, old_joined = await self._connect_and_join('same-user', 'account-1')
        peer, _ = await self._connect_and_join('peer', 'account-2')
        initial_join_event = await old.receive_json_from()
        new, new_joined = await self._connect_and_join('same-user', 'account-1')
        try:
            update = await peer.receive_json_from()
            self.assertEqual(old_joined['self_id'], new_joined['self_id'])
            self.assertNotEqual(old_joined['session_id'], new_joined['session_id'])
            self.assertEqual(len(new_joined['players']), 2)
            self.assertEqual(initial_join_event['type'], 'player_joined')
            self.assertEqual(update['type'], 'player_updated')
            self.assertEqual(update['player']['id'], new_joined['self_id'])

            # The peer sees only the new player session; an old disconnect
            # cannot remove the replacement session.
            await old.disconnect()
            self.assertIn(new_joined['self_id'], network.rooms['forest'].players)
            self.assertEqual(
                network.rooms['forest'].players[new_joined['self_id']].session_id,
                new_joined['session_id'],
            )
        finally:
            if not old.future.done():
                await old.disconnect()
            await new.disconnect()
            await peer.disconnect()

    async def test_recent_disconnect_reconnect_restores_position_with_new_session(self):
        old, old_joined = await self._connect_and_join('same-user', 'account-1')
        try:
            await old.send_json_to({'type': 'move', 'dx': 1, 'dy': 0, 'sequence': 1})
            movement = await old.receive_json_from()
            self.assertEqual(movement['type'], 'player_moved')
            original_position = (movement['player']['x'], movement['player']['y'])
            await old.disconnect()

            new, new_joined = await self._connect_and_join('same-user', 'account-1')
            try:
                restored = next(
                    player for player in new_joined['players']
                    if player['id'] == old_joined['self_id']
                )
                self.assertEqual(new_joined['self_id'], old_joined['self_id'])
                self.assertNotEqual(new_joined['session_id'], old_joined['session_id'])
                self.assertEqual((restored['x'], restored['y']), original_position)
            finally:
                await new.disconnect()
        finally:
            # The old communicator may already have completed its disconnect.
            if not old.future.done():
                await old.disconnect()

    async def test_chat_rate_limit_and_payload_identity_validation(self):
        communicator, joined = await self._connect_and_join('trusted-name', '1')
        try:
            await communicator.send_json_to({
                'type': 'chat', 'message': 'hello', 'name': 'impersonator',
            })
            error = await communicator.receive_json_from()
            self.assertEqual(error['type'], 'error')

            for message_number in range(5):
                await communicator.send_json_to({
                    'type': 'chat', 'message': f'message {message_number}',
                })
                event = await communicator.receive_json_from()
                self.assertEqual(event['type'], 'chat')
                self.assertEqual(event['name'], 'trusted-name')
                self.assertEqual(event['player_id'], joined['self_id'])

            await communicator.send_json_to({'type': 'chat', 'message': 'sixth'})
            error = await communicator.receive_json_from()
            self.assertEqual(error['type'], 'error')
            self.assertIn('rate limit', error['message'])
        finally:
            await communicator.disconnect()

    async def test_graceful_leave_is_acknowledged_and_removes_membership(self):
        leaving, joined = await self._connect_and_join('leaving', '1')
        peer, _ = await self._connect_and_join('peer', '2')
        try:
            await leaving.receive_json_from()  # player_joined
            await leaving.send_json_to({'type': 'leave'})
            ack = await leaving.receive_json_from()
            departure = await peer.receive_json_from()
            self.assertEqual(ack['type'], 'leave_ack')
            self.assertEqual(ack['session_id'], joined['session_id'])
            self.assertEqual(departure['type'], 'player_left')
            self.assertEqual(departure['player_id'], joined['self_id'])
            self.assertNotIn(joined['self_id'], network.rooms['forest'].players)
        finally:
            await leaving.disconnect()
            await peer.disconnect()

    async def test_heartbeat_timeout_removes_session(self):
        keepalive = None
        with (
            patch('gameRoom.consumers.HEARTBEAT_INTERVAL_SECONDS', 0.01),
            patch('gameRoom.consumers.PLAYER_TIMEOUT_SECONDS', 0.05),
        ):
            first, first_joined = await self._connect_and_join('first', '1')
            second, _ = await self._connect_and_join('second', '2')
            try:
                await first.receive_json_from()  # second player's join event

                async def keep_second_alive():
                    while True:
                        await second.send_json_to({'type': 'heartbeat'})
                        await asyncio.sleep(0.03)

                keepalive = asyncio.create_task(keep_second_alive())
                departure = await second.receive_json_from(timeout=0.5)
                self.assertEqual(departure['type'], 'player_left')
                self.assertEqual(departure['player_id'], first_joined['self_id'])
            finally:
                if keepalive:
                    keepalive.cancel()
                    await asyncio.gather(keepalive, return_exceptions=True)
                if not first.future.done():
                    await first.disconnect()
                if not second.future.done():
                    await second.disconnect()

    async def test_outbound_buffer_coalesces_movement_and_keeps_chat(self):
        buffer = network.OutboundBuffer(capacity=2)
        buffer.put({'type': 'player_moved', 'player': {'id': 'p1', 'x': 1}, 'sequence': 1})
        buffer.put({'type': 'chat', 'message': 'important', 'sequence': 2})
        buffer.put({'type': 'player_moved', 'player': {'id': 'p1', 'x': 3}, 'sequence': 3})

        self.assertEqual(len(buffer.items), 2)
        self.assertEqual(buffer.items[0]['type'], 'chat')
        self.assertEqual(buffer.items[1]['player']['x'], 3)
        self.assertEqual(buffer.items[1]['sequence'], 3)

    async def test_outbound_buffer_coalesces_toy_updates_without_dropping_chat(self):
        buffer = network.OutboundBuffer(capacity=2)
        buffer.put({'type': 'chat', 'message': 'important', 'sequence': 1})
        buffer.put({'type': 'toy_moved', 'toy': {'x': 10}, 'sequence': 2})
        buffer.put({'type': 'toy_moved', 'toy': {'x': 12}, 'sequence': 3})

        self.assertEqual(len(buffer.items), 2)
        self.assertEqual(buffer.items[0]['type'], 'chat')
        self.assertEqual(buffer.items[1]['toy']['x'], 12)

    async def test_players_can_push_and_observe_the_shared_toy(self):
        first, _ = await self._connect_and_join('first', '1')
        second, _ = await self._connect_and_join('second', '2')
        try:
            self.assertEqual((await first.receive_json_from())['type'], 'player_joined')
            room = network.rooms['forest']
            async with network.get_state_lock():
                room.toy_x = 12.1
                room.toy_y = 5.0

            await first.send_json_to({
                'type': 'move', 'dx': 1, 'dy': 0, 'sequence': 1,
            })

            first_movement = await first.receive_json_from()
            first_toy_update = await first.receive_json_from()
            second_movement = await second.receive_json_from()
            second_toy_update = await second.receive_json_from()
            self.assertEqual(first_movement['type'], 'player_moved')
            self.assertEqual(first_toy_update['type'], 'toy_moved')
            self.assertEqual(second_movement['type'], 'player_moved')
            self.assertEqual(second_toy_update, first_toy_update)
            self.assertGreater(first_toy_update['toy']['vx'], 0)
            self.assertEqual(first_toy_update['sequence'], first_movement['sequence'] + 1)

            rolling_update = await first.receive_json_from(timeout=0.2)
            self.assertEqual(rolling_update['type'], 'toy_moved')
            self.assertGreater(rolling_update['toy']['x'], first_toy_update['toy']['x'])
            self.assertLess(rolling_update['toy']['vx'], first_toy_update['toy']['vx'])
        finally:
            await first.disconnect()
            await second.disconnect()

    async def test_toy_does_not_move_before_the_squirrel_picture_touches_it(self):
        communicator, _ = await self._connect_and_join()
        try:
            room = network.rooms['forest']
            async with network.get_state_lock():
                room.toy_x = 14.0
                room.toy_y = 5.0

            await communicator.send_json_to({
                'type': 'move', 'dx': 1, 'dy': 0, 'sequence': 1,
            })
            update = await communicator.receive_json_from()

            self.assertEqual(update['type'], 'player_moved')
            self.assertEqual((room.toy_vx, room.toy_vy), (0.0, 0.0))
            self.assertEqual((room.toy_x, room.toy_y), (14.0, 5.0))
        finally:
            await communicator.disconnect()

    async def test_toy_resets_to_spawn_when_it_touches_the_goal(self):
        communicator, _ = await self._connect_and_join()
        peer, _ = await self._connect_and_join('peer', '2')
        try:
            self.assertEqual((await communicator.receive_json_from())['type'], 'player_joined')
            room = network.rooms['forest']
            async with network.get_state_lock():
                room.goal_x = 20.0
                room.goal_y = 5.0
                room.toy_x = 12.1
                room.toy_y = 5.0

            await communicator.send_json_to({
                'type': 'move', 'dx': 1, 'dy': 0, 'sequence': 1,
            })
            movement = await communicator.receive_json_from()
            announcement = await communicator.receive_json_from()
            reset = await communicator.receive_json_from()
            peer_movement = await peer.receive_json_from()
            peer_announcement = await peer.receive_json_from()
            peer_reset = await peer.receive_json_from()

            self.assertEqual(movement['type'], 'player_moved')
            self.assertEqual(announcement['type'], 'chat')
            self.assertEqual(announcement['player_id'], 'server')
            self.assertEqual(announcement['name'], 'Server')
            self.assertEqual(announcement['message'], 'player scored a goal!')
            self.assertEqual(peer_movement, movement)
            self.assertEqual(peer_announcement, announcement)
            self.assertEqual(peer_reset, reset)
            self.assertEqual(reset['type'], 'toy_reset')
            self.assertEqual(reset['sequence'], movement['sequence'] + 2)
            self.assertEqual(reset['toy'], {'x': 50.0, 'y': 50.0, 'vx': 0.0, 'vy': 0.0})
            self.assertEqual((room.toy_x, room.toy_y), (50.0, 50.0))
        finally:
            await communicator.disconnect()
            await peer.disconnect()

    async def test_toy_bounces_inside_the_play_area(self):
        room = network.RoomState('forest')
        room.toy_x = 95.9
        room.toy_y = 50
        room.toy_vx = 20

        _advance_toy(room, 0.05)

        self.assertEqual(room.toy_x, 96.0)
        self.assertLess(room.toy_vx, 0)

    async def test_persistence_retry_cannot_replace_delete_with_old_upsert(self):
        worker = network.StatePersistence(asyncio.get_running_loop())
        worker.pending['player-1'] = {
            'operation': 'delete',
            'player_id': 'player-1',
            'session_id': 'session-1',
            'session_generation': 1,
            'state_version': 2,
        }

        worker._restore({
            'operation': 'upsert',
            'player_id': 'player-1',
            'session_id': 'session-1',
            'session_generation': 1,
            'state_version': 1,
            'payload': '{}',
        })

        self.assertEqual(worker.pending['player-1']['operation'], 'delete')

    async def test_persistence_delete_uses_a_newer_tombstone_version(self):
        worker = network.StatePersistence(asyncio.get_running_loop())
        player = network.PlayerState(
            player_id='player-1',
            session_id='session-1',
            session_generation=3,
            user_id='user-1',
            room_id='forest',
            name='player',
            avatar='classic',
            x=5,
            y=5,
            state_version=8,
        )

        worker.enqueue_delete(player)

        self.assertEqual(worker.pending['player-1']['state_version'], 9)
        if worker.task:
            worker.task.cancel()
            await asyncio.gather(worker.task, return_exceptions=True)
