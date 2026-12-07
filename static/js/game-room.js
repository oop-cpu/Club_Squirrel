(() => {
    const status = document.getElementById('connection-status');
    const loadingScreen = document.getElementById('loading-screen');
    const roomMessage = document.getElementById('room-message');
    const playArea = document.getElementById('play-area');
    const goalElement = document.getElementById('toy-goal');
    const toyElement = document.getElementById('room-toy');
    const playersElement = document.getElementById('players');
    const chatMessages = document.getElementById('chat-messages');
    const chatForm = document.getElementById('chat-form');
    const chatInput = document.getElementById('chat-input');
    const chatSend = document.getElementById('chat-send');
    const touchControls = document.querySelector('.touch-controls');
    const username = JSON.parse(document.getElementById('room-username').textContent);
    const avatarSource = playersElement.dataset.avatarSrc;
    const players = new Map();
    const remoteSamples = new Map();
    const toySamples = [];
    const allowedAvatars = ['classic', 'golden', 'forest', 'shadow'];
    const interpolationDelay = 100;
    const maximumExtrapolation = 100;
    const minimumMoveInterval = 50;

    let ownPlayerId = null;
    let sessionId = null;
    let socketReady = false;
    let lastRoomSequence = 0;
    let serverClockOffset = null;
    let x = 50;
    let y = 50;
    let nextInputSequence = 0;
    let lastMoveSentAt = -Infinity;
    let pendingDirection = null;
    let moveSendTimer = null;
    let heldMoveTimer = null;
    let clientHeartbeatTimer = null;
    let leaveResolver = null;
    let leaving = false;
    let selectedAvatar = 'classic';

    function readStoredSettings() {
        try {
            const value = JSON.parse(localStorage.getItem('clubSquirrelSettings') || '{}');
            return value && typeof value === 'object' && !Array.isArray(value) ? value : {};
        } catch {
            return {};
        }
    }

    function writeStoredSettings(settings) {
        try {
            localStorage.setItem('clubSquirrelSettings', JSON.stringify(settings));
        } catch {
            // The room remains playable when browser storage is unavailable.
        }
    }

    function readStorage(key) {
        try {
            return localStorage.getItem(key);
        } catch {
            return null;
        }
    }

    function writeStorage(key, value) {
        try {
            localStorage.setItem(key, value);
        } catch {
            // Per-browser preferences are optional.
        }
    }

    function readSessionValue(key) {
        try {
            return sessionStorage.getItem(key);
        } catch {
            return null;
        }
    }

    function writeSessionValue(key, value) {
        try {
            sessionStorage.setItem(key, value);
        } catch {
            // Audio position restoration is optional.
        }
    }

    function send(message) {
        if (socket.readyState === WebSocket.OPEN) {
            socket.send(JSON.stringify(message));
            return true;
        }
        return false;
    }

    function hideLoadingScreen() {
        const elapsed = Date.now() - loadingStartedAt;
        window.setTimeout(() => loadingScreen.classList.add('hidden'), Math.max(0, 1200 - elapsed));
    }

    const loadingStartedAt = Date.now();
    window.setTimeout(hideLoadingScreen, 60000);

    // Audio preferences are shared with the website settings page.
    const forestAudio = document.getElementById('forest-audio');
    const toggleAudio = document.getElementById('toggle-audio');
    const audioSettings = readStoredSettings();
    const musicVolume = Number(audioSettings.musicVolume ?? 50);
    forestAudio.volume = Number.isFinite(musicVolume)
        ? Math.max(0, Math.min(1, musicVolume / 100))
        : 0.5;
    forestAudio.muted = audioSettings.muteAudio === true;

    forestAudio.addEventListener('loadedmetadata', () => {
        const position = Number(readSessionValue('forestAudioPosition') || 0);
        if (Number.isFinite(position) && position >= 0 && position < forestAudio.duration) {
            forestAudio.currentTime = position;
        }
    });

    async function startForestAudio() {
        if (forestAudio.muted) return;
        try {
            await forestAudio.play();
            toggleAudio.textContent = 'Mute Audio';
            document.removeEventListener('click', startForestAudio);
            document.removeEventListener('keydown', startForestAudio);
        } catch {
            // Browsers may wait for a user gesture before playing audio.
        }
    }

    startForestAudio();
    document.addEventListener('click', startForestAudio);
    document.addEventListener('keydown', startForestAudio);

    toggleAudio.addEventListener('click', async () => {
        if (forestAudio.paused || forestAudio.muted) {
            forestAudio.muted = false;
            try {
                await forestAudio.play();
                toggleAudio.textContent = 'Mute Audio';
            } catch {
                toggleAudio.textContent = 'Retry Audio';
                return;
            }
        } else {
            forestAudio.muted = true;
            toggleAudio.textContent = 'Enable Audio';
        }
        audioSettings.muteAudio = forestAudio.muted;
        writeStoredSettings(audioSettings);
    });

    const gameMenu = document.getElementById('game-menu');
    const gameSettings = document.getElementById('game-settings');
    const musicSlider = document.getElementById('game-music-volume');
    const soundSlider = document.getElementById('game-sound-volume');
    const muteCheckbox = document.getElementById('game-mute-audio');

    function updateGameAudioSettings() {
        audioSettings.musicVolume = musicSlider.value;
        audioSettings.soundVolume = soundSlider.value;
        audioSettings.muteAudio = muteCheckbox.checked;
        forestAudio.volume = Number(musicSlider.value) / 100;
        forestAudio.muted = muteCheckbox.checked;
        document.getElementById('game-music-value').textContent = `${musicSlider.value}%`;
        document.getElementById('game-sound-value').textContent = `${soundSlider.value}%`;
        toggleAudio.textContent = forestAudio.muted || forestAudio.paused ? 'Enable Audio' : 'Mute Audio';
        writeStoredSettings(audioSettings);
    }

    document.getElementById('open-game-settings').addEventListener('click', () => {
        musicSlider.value = audioSettings.musicVolume ?? 50;
        soundSlider.value = audioSettings.soundVolume ?? 50;
        muteCheckbox.checked = forestAudio.muted;
        document.getElementById('game-music-value').textContent = `${musicSlider.value}%`;
        document.getElementById('game-sound-value').textContent = `${soundSlider.value}%`;
        gameSettings.showModal();
    });
    document.getElementById('close-game-settings').addEventListener('click', () => gameSettings.close());
    musicSlider.addEventListener('input', updateGameAudioSettings);
    soundSlider.addEventListener('input', updateGameAudioSettings);
    muteCheckbox.addEventListener('change', updateGameAudioSettings);

    document.getElementById('open-game-menu').addEventListener('click', () => {
        stopHeldMove();
        gameMenu.showModal();
    });
    document.getElementById('resume-game').addEventListener('click', () => gameMenu.close());
    gameMenu.addEventListener('close', () => playArea.focus());

    const avatarSelect = document.getElementById('avatar-select');
    const storedAvatar = readStorage('squirrelAvatar');
    selectedAvatar = allowedAvatars.includes(storedAvatar) ? storedAvatar : 'classic';
    avatarSelect.value = selectedAvatar;

    function clientTimeForServerTimestamp(serverTimestamp) {
        const receivedAt = performance.now();
        if (!Number.isFinite(serverTimestamp)) return receivedAt;
        const observedOffset = receivedAt - serverTimestamp;
        if (serverClockOffset === null) serverClockOffset = observedOffset;
        else serverClockOffset += (observedOffset - serverClockOffset) * 0.1;
        return serverTimestamp + serverClockOffset;
    }

    function renderPlayer(player, immediate = false, serverTimestamp = null) {
        let element = players.get(player.id);
        if (!element) {
            element = document.createElement('div');
            element.className = 'player-name';
            element.dataset.playerId = player.id;
            const avatar = document.createElement('img');
            avatar.src = avatarSource;
            avatar.className = 'player-avatar';
            avatar.alt = '';
            const name = document.createElement('span');
            element.append(avatar, name);
            playersElement.appendChild(element);
            players.set(player.id, element);
        }

        const avatar = player.id === ownPlayerId ? selectedAvatar : player.avatar;
        const image = element.querySelector('.player-avatar');
        image.dataset.avatar = allowedAvatars.includes(avatar) ? avatar : 'classic';
        element.querySelector('span').textContent = player.id === ownPlayerId
            ? `${player.name} (you)`
            : player.name;
        element.classList.toggle('is-self', player.id === ownPlayerId);
        element.setAttribute('aria-label', `${player.name}${player.id === ownPlayerId ? ', you' : ''}`);

        if (player.id === ownPlayerId) {
            x = player.x;
            y = player.y;
            element.style.left = `${x}%`;
            element.style.top = `${y}%`;
            return;
        }

        const now = clientTimeForServerTimestamp(serverTimestamp);
        let samples = remoteSamples.get(player.id) || [];
        if (immediate) {
            samples = [
                {time: now - interpolationDelay, x: player.x, y: player.y},
                {time: now, x: player.x, y: player.y},
            ];
        } else {
            samples.push({time: now, x: player.x, y: player.y});
            if (samples.length > 8) samples = samples.slice(-8);
        }
        remoteSamples.set(player.id, samples);
        if (immediate) {
            element.style.left = `${player.x}%`;
            element.style.top = `${player.y}%`;
        }
    }

    function renderInterpolatedPlayers() {
        const renderTime = performance.now() - interpolationDelay;
        for (const [playerId, samples] of remoteSamples) {
            const element = players.get(playerId);
            if (!element || !samples.length) continue;

            let left = samples[0];
            let right = null;
            for (let index = 1; index < samples.length; index++) {
                if (samples[index].time >= renderTime) {
                    right = samples[index];
                    left = samples[index - 1];
                    break;
                }
            }

            let nextX = left.x;
            let nextY = left.y;
            if (right && right.time > left.time) {
                const amount = Math.max(0, Math.min(1, (renderTime - left.time) / (right.time - left.time)));
                nextX = left.x + (right.x - left.x) * amount;
                nextY = left.y + (right.y - left.y) * amount;
            } else if (renderTime > samples[samples.length - 1].time && samples.length > 1) {
                const latest = samples[samples.length - 1];
                const previous = samples[samples.length - 2];
                const interval = latest.time - previous.time;
                const extrapolation = Math.min(maximumExtrapolation, renderTime - latest.time);
                if (interval > 0) {
                    nextX = latest.x + (latest.x - previous.x) * extrapolation / interval;
                    nextY = latest.y + (latest.y - previous.y) * extrapolation / interval;
                }
            }
            element.style.left = `${Math.max(0, Math.min(100, nextX))}%`;
            element.style.top = `${Math.max(0, Math.min(100, nextY))}%`;
            while (samples.length > 2 && samples[1].time < renderTime - maximumExtrapolation) {
                samples.shift();
            }
        }
        renderInterpolatedToy(renderTime);
        window.requestAnimationFrame(renderInterpolatedPlayers);
    }

    function renderToy(toy, immediate = false, serverTimestamp = null) {
        if (!toy || ![toy.x, toy.y, toy.vx, toy.vy].every(Number.isFinite)) return;
        const now = clientTimeForServerTimestamp(serverTimestamp);
        if (immediate) {
            const priorTime = now - interpolationDelay;
            const priorSeconds = interpolationDelay / 1000;
            toySamples.splice(0, toySamples.length,
                {
                    time: priorTime,
                    x: Math.max(4, Math.min(96, toy.x - toy.vx * priorSeconds)),
                    y: Math.max(4, Math.min(96, toy.y - toy.vy * priorSeconds)),
                    vx: toy.vx,
                    vy: toy.vy,
                },
                {time: now, x: toy.x, y: toy.y, vx: toy.vx, vy: toy.vy},
            );
            toyElement.style.left = `${toy.x}%`;
            toyElement.style.top = `${toy.y}%`;
            return;
        }

        toySamples.push({
            time: now,
            x: toy.x,
            y: toy.y,
            vx: toy.vx,
            vy: toy.vy,
        });
        if (toySamples.length > 8) toySamples.splice(0, toySamples.length - 8);
    }

    function renderGoal(goal) {
        if (!goal || ![goal.x, goal.y, goal.radius].every(Number.isFinite)) return;
        goalElement.style.left = `${goal.x}%`;
        goalElement.style.top = `${goal.y}%`;
        goalElement.style.width = `${goal.radius * 2}%`;
        goalElement.style.height = `${goal.radius * 2}%`;
    }

    function renderInterpolatedToy(renderTime) {
        if (!toySamples.length) return;
        let left = toySamples[0];
        let right = null;
        for (let index = 1; index < toySamples.length; index++) {
            if (toySamples[index].time >= renderTime) {
                right = toySamples[index];
                left = toySamples[index - 1];
                break;
            }
        }

        let nextX = left.x;
        let nextY = left.y;
        if (right && right.time > left.time) {
            const amount = Math.max(0, Math.min(1, (renderTime - left.time) / (right.time - left.time)));
            nextX = left.x + (right.x - left.x) * amount;
            nextY = left.y + (right.y - left.y) * amount;
        } else if (renderTime > toySamples[toySamples.length - 1].time) {
            const latest = toySamples[toySamples.length - 1];
            const elapsed = Math.min(maximumExtrapolation, renderTime - latest.time) / 1000;
            const friction = 0.8;
            const distanceFactor = (1 - Math.exp(-friction * elapsed)) / friction;
            nextX = latest.x + latest.vx * distanceFactor;
            nextY = latest.y + latest.vy * distanceFactor;
        }

        toyElement.style.left = `${Math.max(4, Math.min(96, nextX))}%`;
        toyElement.style.top = `${Math.max(4, Math.min(96, nextY))}%`;
        while (toySamples.length > 2 && toySamples[1].time < renderTime - maximumExtrapolation) {
            toySamples.shift();
        }
    }
    window.requestAnimationFrame(renderInterpolatedPlayers);

    function removePlayer(playerId) {
        const element = players.get(playerId);
        if (element) element.remove();
        players.delete(playerId);
        remoteSamples.delete(playerId);
    }

    function addChatMessage(name, message) {
        const item = document.createElement('li');
        const sender = document.createElement('strong');
        sender.textContent = `${name}: `;
        item.append(sender, document.createTextNode(message));
        chatMessages.appendChild(item);
        while (chatMessages.children.length > 100) chatMessages.firstElementChild.remove();
        chatMessages.scrollTop = chatMessages.scrollHeight;
    }

    function acceptSequence(message) {
        if (!Number.isSafeInteger(message.sequence) || message.sequence <= lastRoomSequence) return false;
        lastRoomSequence = message.sequence;
        return true;
    }

    const socketScheme = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    const socket = new WebSocket(`${socketScheme}//${window.location.host}/ws/room/`);

    socket.addEventListener('open', () => {
        status.textContent = 'Joining room...';
        const storedName = readStoredSettings().playerName;
        send({
            type: 'join',
            room_id: 'forest',
            display_name: typeof storedName === 'string' && storedName.trim() ? storedName.trim() : username,
        });
    });

    socket.addEventListener('message', (event) => {
        let message;
        try {
            message = JSON.parse(event.data);
        } catch {
            roomMessage.textContent = 'Received an invalid room update.';
            return;
        }

        if (message.type === 'error') {
            roomMessage.textContent = message.message;
            return;
        }
        if (message.type === 'leave_ack') {
            if (leaveResolver) leaveResolver();
            return;
        }
        if (message.type === 'joined') {
            ownPlayerId = message.self_id;
            sessionId = message.session_id;
            lastRoomSequence = message.sequence;
            players.clear();
            remoteSamples.clear();
            toySamples.length = 0;
            playersElement.replaceChildren();
            message.players.forEach((player) => renderPlayer(player, true, message.server_time_ms));
            renderToy(message.toy, true, message.server_time_ms);
            renderGoal(message.goal);
            socketReady = true;
            chatSend.disabled = false;
            status.textContent = `Connected to ${message.room_id}`;
            roomMessage.textContent = '';
            clientHeartbeatTimer = window.setInterval(() => send({type: 'heartbeat'}), 2000);
            playArea.focus();
            send({type: 'avatar', avatar: selectedAvatar});
            hideLoadingScreen();
            return;
        }

        if (!acceptSequence(message)) return;
        if (message.type === 'player_joined' || message.type === 'player_updated') {
            renderPlayer(message.player, false, message.server_time_ms);
        } else if (message.type === 'player_moved') {
            renderPlayer(message.player, false, message.server_time_ms);
        } else if (message.type === 'player_left') {
            removePlayer(message.player_id);
        } else if (message.type === 'toy_moved') {
            renderToy(message.toy, false, message.server_time_ms);
        } else if (message.type === 'toy_reset') {
            renderToy(message.toy, true, message.server_time_ms);
        } else if (message.type === 'chat') {
            addChatMessage(message.name, message.message);
            if (message.player_id !== ownPlayerId) playSquirrelSound('chat');
        }
    });

    socket.addEventListener('close', (event) => {
        socketReady = false;
        chatSend.disabled = true;
        if (clientHeartbeatTimer !== null) {
            clearInterval(clientHeartbeatTimer);
            clientHeartbeatTimer = null;
        }
        if (event.code === 4401) status.textContent = 'Log in to join the room.';
        else if (event.code === 4429) status.textContent = 'Room or server is full.';
        else if (event.code === 4000) status.textContent = 'Connection timed out. Rejoin the room.';
        else if (event.code === 4001) status.textContent = 'This account connected in another session.';
        else if (event.code === 1013) status.textContent = 'Connection closed because this client could not keep up.';
        else if (!leaving) status.textContent = 'Disconnected from the room.';
        hideLoadingScreen();
    });

    socket.addEventListener('error', () => {
        status.textContent = 'Could not connect to the room.';
        hideLoadingScreen();
    });

    async function leaveAndNavigate(url) {
        if (!socketReady || socket.readyState !== WebSocket.OPEN) {
            window.location.assign(url);
            return;
        }
        leaving = true;
        send({type: 'leave'});
        await Promise.race([
            new Promise((resolve) => { leaveResolver = resolve; }),
            new Promise((resolve) => window.setTimeout(resolve, 500)),
        ]);
        leaveResolver = null;
        window.location.assign(url);
    }

    document.querySelectorAll('.leave-room-link').forEach((link) => {
        link.addEventListener('click', (event) => {
            event.preventDefault();
            leaveAndNavigate(link.href);
        });
    });

    window.addEventListener('pagehide', () => {
        writeSessionValue('forestAudioPosition', forestAudio.currentTime);
    });

    function stopHeldMove() {
        if (heldMoveTimer !== null) {
            clearInterval(heldMoveTimer);
            heldMoveTimer = null;
        }
    }

    function flushMove() {
        moveSendTimer = null;
        if (!socketReady || !pendingDirection || gameMenu.open || gameSettings.open) return;
        const direction = pendingDirection;
        pendingDirection = null;
        const now = performance.now();
        const elapsed = lastMoveSentAt === -Infinity
            ? 0.05
            : Math.min(Math.max((now - lastMoveSentAt) / 1000, 0), 0.1);
        lastMoveSentAt = now;
        nextInputSequence += 1;
        if (!send({type: 'move', dx: direction[0], dy: direction[1], sequence: nextInputSequence})) return;
        const magnitude = Math.hypot(direction[0], direction[1]) || 1;
        const distance = 20 * elapsed;
        x = Math.max(0, Math.min(100, x + direction[0] / magnitude * distance));
        y = Math.max(0, Math.min(100, y + direction[1] / magnitude * distance));
        const ownElement = players.get(ownPlayerId);
        const ownName = ownElement?.querySelector('span')?.textContent.replace(/ \(you\)$/, '') || username;
        renderPlayer({id: ownPlayerId, name: ownName, x, y, avatar: selectedAvatar});
        playSquirrelSound('move');
    }

    function movePlayer(dx, dy) {
        if (!socketReady || ownPlayerId === null || gameMenu.open || gameSettings.open) return;
        pendingDirection = [Math.sign(dx), Math.sign(dy)];
        if (moveSendTimer !== null) return;
        const delay = Math.max(0, minimumMoveInterval - (performance.now() - lastMoveSentAt));
        if (delay === 0) flushMove();
        else moveSendTimer = window.setTimeout(flushMove, delay);
    }

    avatarSelect.addEventListener('change', () => {
        selectedAvatar = allowedAvatars.includes(avatarSelect.value) ? avatarSelect.value : 'classic';
        writeStorage('squirrelAvatar', selectedAvatar);
        if (socketReady) send({type: 'avatar', avatar: selectedAvatar});
        if (ownPlayerId !== null) {
            const element = players.get(ownPlayerId);
            if (element) element.querySelector('.player-avatar').dataset.avatar = selectedAvatar;
        }
    });

    playArea.addEventListener('click', () => playArea.focus());
    touchControls.addEventListener('pointerdown', (event) => {
        const button = event.target.closest('[data-direction]');
        if (!button) return;
        const directions = {up: [0, -1], down: [0, 1], left: [-1, 0], right: [1, 0]};
        const direction = directions[button.dataset.direction];
        if (!direction) return;
        event.preventDefault();
        stopHeldMove();
        button.setPointerCapture(event.pointerId);
        movePlayer(...direction);
        heldMoveTimer = window.setInterval(() => movePlayer(...direction), 100);
    });
    touchControls.addEventListener('pointerup', stopHeldMove);
    touchControls.addEventListener('pointercancel', stopHeldMove);
    touchControls.addEventListener('lostpointercapture', stopHeldMove);
    window.addEventListener('blur', stopHeldMove);
    touchControls.addEventListener('click', (event) => {
        if (event.detail !== 0) return;
        const button = event.target.closest('[data-direction]');
        if (!button) return;
        const directions = {up: [0, -1], down: [0, 1], left: [-1, 0], right: [1, 0]};
        if (directions[button.dataset.direction]) movePlayer(...directions[button.dataset.direction]);
    });

    playArea.addEventListener('keydown', (event) => {
        const directions = {
            ArrowUp: [0, -1], w: [0, -1], W: [0, -1],
            ArrowDown: [0, 1], s: [0, 1], S: [0, 1],
            ArrowLeft: [-1, 0], a: [-1, 0], A: [-1, 0],
            ArrowRight: [1, 0], d: [1, 0], D: [1, 0],
        };
        const direction = directions[event.key];
        if (!direction || !socketReady) return;
        event.preventDefault();
        movePlayer(...direction);
    });

    chatForm.addEventListener('submit', (event) => {
        event.preventDefault();
        const message = chatInput.value.trim();
        if (!message || !socketReady || message.length > 300) return;
        if (send({type: 'chat', message})) {
            chatInput.value = '';
            roomMessage.textContent = '';
        }
    });

    document.addEventListener('click', (event) => {
        if (event.target.closest('button, a, select')) playSquirrelSound('click');
    });
})();
