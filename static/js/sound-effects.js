// Club Squirrel sound effects
let squirrelAudioContext;
let lastRustle = 0;

// Read saved audio preferences
function getSoundSettings() {
    try {
        return JSON.parse(
            localStorage.getItem('clubSquirrelSettings') || '{}'
        ) || {};
    } catch {
        return {};
    }
}

// Generate sound effects
async function playSquirrelSound(type) {
    const settings = getSoundSettings();

    if (settings.muteAudio) return;

    const volume = Math.max(0, Math.min(1,
        Number(settings.soundVolume ?? 50) / 100
    ));

    if (!volume) return;

    // Limit movement sounds
    if (type === 'move') {
        const now = Date.now();

        if (now - lastRustle < 350) return;

        lastRustle = now;
    }

    try {
        if (!squirrelAudioContext) {
            const AudioContext = window.AudioContext ||
                window.webkitAudioContext;

            squirrelAudioContext = new AudioContext();
        }

        const ctx = squirrelAudioContext;

        if (ctx.state === 'suspended') {
            await ctx.resume();
        }

        const gain = ctx.createGain();
        gain.connect(ctx.destination);

        const now = ctx.currentTime;

        // Soft wooden button click
        if (type === 'click') {
            const tone = ctx.createOscillator();

            tone.type = 'triangle';
            tone.frequency.setValueAtTime(450, now);
            tone.frequency.exponentialRampToValueAtTime(
                180, now + 0.08
            );

            gain.gain.setValueAtTime(volume * 0.15, now);
            gain.gain.exponentialRampToValueAtTime(
                0.001, now + 0.08
            );

            tone.connect(gain);
            tone.start(now);
            tone.stop(now + 0.09);
        }

        // Leaf rustling
        if (type === 'move') {
            const length = Math.floor(ctx.sampleRate * 0.12);
            const buffer = ctx.createBuffer(
                1, length, ctx.sampleRate
            );

            const data = buffer.getChannelData(0);

            for (let i = 0; i < length; i++) {
                data[i] = Math.random() * 2 - 1;
            }

            const noise = ctx.createBufferSource();
            noise.buffer = buffer;

            const filter = ctx.createBiquadFilter();
            filter.type = 'bandpass';
            filter.frequency.value = 1200;

            gain.gain.setValueAtTime(volume * 0.08, now);
            gain.gain.exponentialRampToValueAtTime(
                0.001, now + 0.12
            );

            noise.connect(filter);
            filter.connect(gain);
            noise.start(now);
        }

        // Chat notification chime
        if (type === 'chat') {
            const tone = ctx.createOscillator();

            tone.type = 'sine';
            tone.frequency.setValueAtTime(660, now);
            tone.frequency.setValueAtTime(880, now + 0.1);

            gain.gain.setValueAtTime(volume * 0.12, now);
            gain.gain.exponentialRampToValueAtTime(
                0.001, now + 0.25
            );

            tone.connect(gain);
            tone.start(now);
            tone.stop(now + 0.25);
        }
    } catch {
        // Keep the game working if audio is unavailable
    }
}