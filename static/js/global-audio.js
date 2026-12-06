// Club Squirrel global background audio
document.addEventListener('DOMContentLoaded', () => {
    // Avoid duplicate audio in the game room
    if (document.getElementById('forest-audio')) return;

    function getSettings() {
        try {
            return JSON.parse(
                localStorage.getItem('clubSquirrelSettings') || '{}'
            ) || {};
        } catch {
            return {};
        }
    }

    const audio = new Audio('/static/audio/forest-ambience.wav');
    audio.loop = true;
    audio.preload = 'auto';

    // Apply saved audio settings
    function applySettings() {
        const settings = getSettings();
        const volume = Number(settings.musicVolume ?? 50);

        audio.volume = Number.isFinite(volume)
            ? Math.max(0, Math.min(1, volume / 100))
            : 0.5;

        audio.muted = settings.muteAudio === true;
    }

    applySettings();

    // Restore playback position
    audio.addEventListener('loadedmetadata', () => {
        const position = Number(
            sessionStorage.getItem('forestAudioPosition') || 0
        );

        if (Number.isFinite(position) &&
            position >= 0 && position < audio.duration) {
            audio.currentTime = position;
        }
    });

    // Automatically start background audio
    async function startAudio() {
        applySettings();

        if (audio.muted) return;

        try {
            await audio.play();
        } catch {
            // Browser requires player interaction
        }
    }

    startAudio();

    document.addEventListener('click', startAudio);
    document.addEventListener('keydown', startAudio);

    // Save playback position before leaving
    window.addEventListener('pagehide', () => {
        sessionStorage.setItem(
            'forestAudioPosition', audio.currentTime
        );
    });

    // Update volume and mute preferences
    setInterval(applySettings, 500);
});
// Website-wide button sound effects
document.addEventListener('click', (event) => {
    if (document.getElementById('forest-audio')) return;

    if (event.target.closest('button, a, select')) {
        if (typeof playSquirrelSound === 'function') {
            playSquirrelSound('click');
        }
    }
});