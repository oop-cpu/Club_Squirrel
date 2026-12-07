from django.contrib.auth.decorators import login_required
from django.http import JsonResponse
from django.shortcuts import render

from . import network


@login_required(login_url='login:index')
def play(request):
    return render(request, 'gameRoom/gameR.html', {})


async def health(request):
    """Liveness endpoint; Redis outages are reported but do not fail liveness."""
    async with network.get_state_lock():
        worker = network._persistence_worker
        active_players = sum(len(room.players) for room in network.rooms.values())
        outbound_lengths = [
            len(connection.outbound.items)
            for room in network.rooms.values()
            for connection in room.connections.values()
        ]
        active_websockets = sum(
            len(room.connections) for room in network.rooms.values()
        ) + len(network.pending_connections)
        room_count = len(network.rooms)
        pending_updates = len(worker.pending) if worker else 0
        dropped_updates = worker.dropped_updates if worker else 0
        redis_failures = worker.consecutive_failures if worker else 0
        slow_client_disconnects = network.slow_client_count
    return JsonResponse({
        'status': 'ok' if redis_failures == 0 else 'degraded',
        'active_players': active_players,
        'active_websockets': active_websockets,
        'rooms': room_count,
        'outbound_queue_messages': sum(outbound_lengths),
        'largest_outbound_queue': max(outbound_lengths, default=0),
        'pending_persistence_updates': pending_updates,
        'dropped_persistence_updates': dropped_updates,
        'redis_failures': redis_failures,
        'slow_client_disconnects': slow_client_disconnects,
    })
