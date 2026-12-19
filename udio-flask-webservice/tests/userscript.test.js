// Run from the repository root with node --test udio-flask-webservice/tests/userscript.test.js
const { test } = require('node:test');
const assert = require('node:assert/strict');
const {
    route, pageRecords, sunoSong, sunoSongs, recordSongs, recorderStatus, udioSong, flowSong, flowPlaylist, riffusionYear
} = require('../udio-download_ext-button.user.js');

const clip = {
    id: 'song-id', title: 'This - Song', created_at: '2026-03-15', display_name: 'Artist',
    audio_url: 'https://studio-api.prod.suno.com/api/forbidden',
    media_urls: [{ url: 'https://cdn.example/file.m4a', delivery: 'progressive' }],
    image_large_url: 'https://cdn.example/cover.jpg',
    albums: [{ name: 'Album' }], metadata: { prompt: '$ae', tags: 'Piano' }
};

function script(text) {
    return { textContent: 'self.__next_f.push(' + JSON.stringify([1, text]) + ')' };
}

test('routes identify songs and collections without matching the play bar on other pages', () => {
    assert.equal(route(new URL('https://suno.com/song/abc/?q=1')).canonical, 'https://suno.com/song/abc');
    assert.equal(route(new URL('https://www.udio.com/songs/abc')).id, 'abc');
    assert.equal(route(new URL('https://www.flowmusic.app/song/abc')).site, 'flowmusic.app');
    assert.equal(route(new URL('https://flowmusic.app/playlist/abc')).kind, 'playlist');
    assert.equal(route(new URL('https://www.riffusion.com/song/abc')).site, 'riffusion.com');
    assert.equal(route(new URL('https://suno.com/playlist/list')).kind, 'playlist');
    assert.equal(route(new URL('https://suno.com/album/list')).kind, 'album');
    assert.equal(route(new URL('https://suno.com/discover')), null);
    assert.equal(route(new URL('https://suno.com/song/abc/edit')), null);
});

test('long Next.js text references count UTF-8 bytes and can cross script boundaries', () => {
    const lyrics = 'Verse\n"mañana" 🌵\n42:[fake]';
    const row = { queries: [
        { queryKey: [{ clipId: 'other' }], state: { data: clip } },
        { queryKey: [{ clipId: clip.id }], state: { data: clip } }
    ] };
    const text = 'ae:T' + Buffer.byteLength(lyrics).toString(16) + ',' + lyrics +
        'a1:' + JSON.stringify(row) + '\n';
    const tracks = pageRecords([script(text.slice(0, 9)), script(text.slice(9))]);
    assert.equal(tracks.length, 1);
    const song = sunoSong(tracks[0], { name: 'Album' });
    assert.equal(song.lyrics, lyrics);
    assert.equal(song.album, 'Album');
    assert.equal(song.artist, 'Artist');
    assert.equal(song.image_url, clip.image_large_url);
    assert.equal(song.year, '2026');
    assert.equal(song.canonical, 'https://suno.com/song/song-id');
});

const mine = { actions: [{ action_type: 'like_song' }, { action_type: 'delete_song' }] };
const page = clips => pageRecords([script('1:' + JSON.stringify({
    queries: clips.map(data => ({ queryKey: [{ clipId: data.id }], state: { data } }))
}) + '\n')]);

test('an album lists only your own songs, with their position on the album', async () => {
    const albums = [{ id: 'other', name: 'Other' }, { id: 'album', name: 'Mine', image_url: 'https://cdn.example/album.jpeg' }];
    const pages = { '/album/album': page([
        { ...clip, id: 'a', albums, action_config: mine },
        { ...clip, id: 'b', albums },
        { ...clip, id: 'c', albums, action_config: mine }
    ]) };
    const songs = await sunoSongs({ kind: 'album', id: 'album' }, async path => pages[path]);
    assert.deepEqual([...songs.keys()], ['a', 'c']);
    const { album, track_number, track_total, image_url, album_image_url } = songs.get('c');
    assert.deepEqual([album, track_number, track_total], ['Mine', 3, 3]);
    assert.deepEqual([image_url, album_image_url], [clip.image_large_url, 'https://cdn.example/album.jpeg']);
    assert.ok(!JSON.stringify([...songs.values()]).includes('.m4a'));
});

test('a playlist is the album of the songs that have none', async () => {
    const own = { id: 'real', name: 'Real album', image_url: 'https://cdn.example/real.jpeg' };
    const songs = ['a', 'b', 'c'].map(id => ({ ...clip, id, albums: [], action_config: mine }));
    songs[1].albums = [own];
    const pages = {
        '/playlist/list': Object.assign(page(songs), { cover: 'https://cdn.example/list.jpeg' }),
        '/album/real': page([{ ...clip, id: 'x' }, { ...clip, id: 'y' }, songs[1], { ...clip, id: 'z' }])
    };
    const details = song => [song.album, song.track_number, song.track_total, song.album_image_url];
    const found = await sunoSongs({ kind: 'playlist', id: 'list', name: 'Mix' }, async path => pages[path]);
    assert.deepEqual(details(found.get('a')), ['Mix', 1, 3, 'https://cdn.example/list.jpeg']);
    assert.deepEqual(details(found.get('b')), ['Real album', 3, 4, own.image_url]);
    assert.deepEqual(details(found.get('c')), ['Mix', 3, 3, 'https://cdn.example/list.jpeg']);

    const unnamed = await sunoSongs({ kind: 'playlist', id: 'list' }, async path => pages[path]);
    assert.deepEqual(details(unnamed.get('a')), ['Suno', undefined, undefined, '']);
});

test('a single song finds its album, and still works without one', async () => {
    const song = { ...clip, albums: [{ id: 'album', name: 'Mine' }], action_config: mine };
    const load = async path => {
        if (path === '/song/song-id') return page([{ ...song, id: 'related' }, song]);
        if (path === '/album/album') return page([{ ...song, id: 'first' }, song]);
        throw new Error(path);
    };
    const songs = await sunoSongs({ kind: 'song', id: 'song-id' }, load);
    assert.deepEqual([...songs.keys()], ['song-id']);
    assert.equal(songs.get('song-id').track_number, 2);

    const alone = await sunoSongs({ kind: 'song', id: 'song-id' }, async path => {
        if (path.startsWith('/album/')) throw new Error('HTTP 500');
        return page([song]);
    });
    const { album, track_number, track_total } = alone.get('song-id');
    assert.deepEqual([album, track_number, track_total], ['Mine', undefined, undefined]);
});

// A stand-in for the page's audio element and for MediaRecorder.
function player() {
    const audio = Object.assign(new EventTarget(), { currentTime: 0, volume: 0.5, muted: false, ended: false });
    const state = { time: 0, id: 'a', log: [], saved: [], told: [] };
    const stop = recordSongs(audio, {
        now: () => state.time * 1000,
        songId: () => state.id,
        wanted: id => id !== 'foreign',
        tail: 0,
        start: () => {
            state.log.push('start');
            return {
                pause: () => state.log.push('pause'), resume: () => state.log.push('resume'),
                stop: async () => { state.log.push('stop'); return 'blob'; }
            };
        },
        save: take => state.saved.push(take),
        tell: (...news) => state.told.push(news)
    });
    const fire = (type, values = {}) => {
        Object.assign(audio, values);
        audio.dispatchEvent(new Event(type));
    };
    const finish = async at => {
        fire('pause', { ended: true, currentTime: at });
        fire('ended');
        await new Promise(resolve => setTimeout(resolve, 5));
    };
    return { state, fire, finish, stop };
}

test('a song played from start to end is saved once with its trim points and volume', async () => {
    const { state, fire, finish } = player();
    fire('play');
    state.time = 0.4;
    fire('playing');
    fire('timeupdate', { currentTime: 2 });
    await finish(180);
    assert.deepEqual(state.saved, [{ id: 'a', blob: 'blob', lead: 0.4, duration: 180, volume: 0.5 }]);
    assert.deepEqual(state.log, ['start', 'stop']);
});

test('pauses and stalls are left out of the recording', async () => {
    const { state, fire, finish } = player();
    fire('play');
    fire('playing');
    fire('timeupdate', { currentTime: 5 });
    fire('waiting');
    fire('playing');
    fire('pause');
    fire('play');
    fire('playing');
    await finish(180);
    assert.deepEqual(state.log, ['start', 'pause', 'resume', 'pause', 'resume', 'stop']);
    assert.equal(state.saved.length, 1);
});

test('skipped, seeked, re-levelled and other people\'s songs are never saved', async () => {
    const spoil = {
        skipped: ({ fire }) => fire('emptied'),
        seeked: ({ fire }) => fire('seeking', { currentTime: 90 }),
        quieter: ({ fire }) => fire('volumechange', { volume: 0.1 }),
        foreign: ({ fire, state }) => { state.id = 'foreign'; fire('timeupdate', { currentTime: 3 }); }
    };
    for (const [name, change] of Object.entries(spoil)) {
        const p = player();
        p.fire('play');
        p.fire('playing');
        p.fire('timeupdate', { currentTime: 2 });
        change(p);
        await p.finish(180);
        assert.equal(p.state.saved.length, 0, name);
        assert.equal(p.state.log.filter(x => x === 'start').length, p.state.log.filter(x => x === 'stop').length, name);
    }
});

test('the recorder reports what it is doing and why a song is dropped', async () => {
    const whole = player();
    whole.fire('play');
    whole.fire('playing');
    whole.fire('timeupdate', { currentTime: 2 });
    whole.fire('timeupdate', { currentTime: 3 });
    whole.fire('pause');
    whole.fire('play');
    whole.fire('playing');
    await whole.finish(180);
    assert.deepEqual(whole.state.told, [['recording', 'a'], ['paused', 'a'], ['recording', 'a'], ['saving', 'a']]);

    const reasons = {
        'it was skipped': p => p.fire('emptied'),
        'you moved to another position': p => p.fire('seeking', { currentTime: 90 }),
        'the player volume changed': p => p.fire('volumechange', { volume: 0.1 })
    };
    for (const [reason, change] of Object.entries(reasons)) {
        const p = player();
        p.fire('play');
        p.fire('playing');
        p.fire('timeupdate', { currentTime: 2 });
        change(p);
        assert.deepEqual(p.state.told.at(-1), ['dropped', 'a', reason]);
    }

    const other = player();
    other.state.id = 'foreign';
    other.fire('play');
    other.fire('playing');
    other.fire('timeupdate', { currentTime: 2 });
    assert.deepEqual(other.state.told, [['ignored', 'foreign']]);

    const late = player();
    late.fire('playing', { currentTime: 60 });
    assert.deepEqual(late.state.told, [['late', 'a']]);
});

test('the status sums up progress, time left and the current song', () => {
    const rows = new Map([
        ['a', { title: 'One', length: 60, state: 'saved' }],
        ['b', { title: 'Two', length: 200, state: 'recording' }],
        ['c', { title: 'Three', length: 100, state: 'waiting' }],
        ['d', { title: 'Four', length: 90, state: 'failed', note: 'No disk' }]
    ]);
    const base = { rows, step: 3, at: 80, length: 200, quiet: false };
    const live = recorderStatus({ ...base, news: ['recording', 'b'] });
    assert.equal(live.headline, 'Recording “Two”');
    assert.equal(live.progress, '1 of 4 saved, 1 failed · about 6 min of music left');
    assert.deepEqual([live.done, live.clock, live.warn], [0.25, '1:20 / 3:20', false]);

    const quiet = recorderStatus({ ...base, quiet: true, news: ['recording', 'b'] });
    assert.ok(quiet.warn);
    assert.match(quiet.headline, /No sound/);

    const dropped = recorderStatus({ ...base, news: ['dropped', 'b', 'it was skipped'] });
    assert.ok(dropped.warn);
    assert.equal(dropped.headline, '“Two” will not be saved because it was skipped. Play it again from the start.');

    assert.match(recorderStatus({ ...base, news: null }).headline, /Play your songs, in any order/);
    assert.match(recorderStatus({ ...base, news: ['ignored', 'a'] }).headline, /“One” is already saved/);
    assert.match(recorderStatus({ ...base, news: ['ignored', 'x'] }).headline, /not one of the songs/);
    assert.match(recorderStatus({ ...base, news: ['late', 'c'] }).headline, /from the start/);

    rows.get('b').state = 'saved';
    assert.equal(recorderStatus({ ...base, news: ['saving', 'b'] }).headline, '“Two” is saved. Waiting for the next song.');
    assert.equal(recorderStatus({ ...base, news: ['saving', 'd'] }).headline, '“Four” could not be saved: No disk');

    for (const row of rows.values()) row.state = 'saved';
    const all = recorderStatus({ ...base, news: ['saving', 'd'] });
    assert.deepEqual([all.headline, all.progress, all.done], ['All 4 songs are saved.', '4 of 4 saved', 1]);
});

test('the length survives a player that rewinds before its ended event', async () => {
    const { state, fire } = player();
    fire('play');
    fire('playing');
    fire('timeupdate', { currentTime: 2 });
    fire('timeupdate', { currentTime: 180, ended: true });
    fire('pause');
    fire('ended', { currentTime: 0 });
    await new Promise(resolve => setTimeout(resolve, 5));
    assert.equal(state.saved[0].duration, 180);
});

test('the reason for a dropped song stays until the next song starts', () => {
    const { state, fire } = player();
    fire('play');
    fire('playing');
    fire('timeupdate', { currentTime: 2 });
    fire('seeking', { currentTime: 90 });
    fire('playing');
    assert.deepEqual(state.told.at(-1), ['dropped', 'a', 'you moved to another position']);
    fire('play', { currentTime: 0 });
    fire('playing');
    fire('timeupdate', { currentTime: 2 });
    assert.deepEqual(state.told.at(-1), ['recording', 'a']);
});

test('the panel always names the next step and offers it as a button', () => {
    const rows = new Map();
    const at = session => {
        const { headline, action, warn } = recorderStatus({ rows, news: null, ...session });
        return [headline, action, warn];
    };
    const [first, none] = at({ step: 1 });
    assert.match(first, /^Step 1 of 3/);
    assert.equal(none, '');
    assert.equal(recorderStatus({ rows, news: null, step: 1 }).progress, 'Loading the songs…');

    rows.set('a', { title: 'One', length: 60, state: 'waiting' });
    assert.match(at({ step: 2 })[0], /^Step 2 of 3/);
    assert.equal(at({ step: 2 })[1], 'Share sound');
    assert.match(at({ step: 3 })[0], /^Step 3 of 3/);
    assert.equal(at({ step: 3 })[1], '');
    assert.deepEqual(at({ step: 1, error: 'No answer.' }), ['No answer.', 'Try again', true]);
    assert.equal(at({ step: 3, news: ['late', 'a'], restart: true })[1], 'Restart this song');
    assert.equal(at({ step: 3, news: ['late', 'a'], restart: false })[1], '');
});

test('songs are recorded in whatever order they play', async () => {
    const { state, fire, finish } = player();
    for (const id of ['c', 'a', 'b']) {
        state.id = id;
        fire('emptied', { currentTime: 0, ended: false });
        fire('play');
        fire('playing');
        fire('timeupdate', { currentTime: 2 });
        await finish(100);
    }
    assert.deepEqual(state.saved.map(take => take.id), ['c', 'a', 'b']);
});

test('a song that is already playing is recorded after it rewinds to the start', async () => {
    for (const events of [['playing'], []]) {   // some seeks resume without a playing event
        const { state, fire, finish } = player();
        fire('seeking', { currentTime: 0, paused: false });
        events.forEach(name => fire(name));
        state.time = 0.5;
        fire('timeupdate', { currentTime: 0.3 });
        fire('timeupdate', { currentTime: 2 });
        await finish(180);
        assert.equal(state.saved.length, 1);
        assert.equal(state.saved[0].lead, events.length ? 0 : 0.2);
    }
    // Rewinding a paused song records nothing until it plays.
    const { state, fire } = player();
    fire('seeking', { currentTime: 0, paused: true });
    assert.deepEqual(state.log, []);
    fire('play', { paused: false });
    assert.deepEqual(state.log, ['start']);
});

test('restarting a song from zero gives a clean take, and joining halfway gives none', async () => {
    const again = player();
    again.fire('play');
    again.fire('playing');
    again.fire('seeking', { currentTime: 0 });
    again.fire('playing');
    again.fire('timeupdate', { currentTime: 2 });
    await again.finish(180);
    assert.equal(again.state.saved.length, 1);

    const late = player();
    late.fire('play', { currentTime: 60 });
    late.fire('playing');
    await late.finish(180);
    assert.equal(late.state.saved.length, 0);

    const off = player();
    off.fire('play');
    off.fire('playing');
    off.stop();
    await off.finish(180);
    assert.deepEqual([off.state.saved.length, off.state.log], [0, ['start', 'stop']]);
});

test('Udio selects the matching track even when its audio path has a different ID', () => {
    const track = {
        artist: 'Someone', title: 'Part A - Part B', id: 'internal-id',
        song_path: 'https://media.example/samples/The%2520Untitled.mp3',
        lyrics: 'One\nTwo', prompt: 'A "quoted" prompt'
    };
    const records = pageRecords([script('1:' + JSON.stringify([
        { track: { ...track, title: 'Related', song_path: 'https://media.example/wrong.mp3' } },
        { track }
    ]) + '\n')]);
    const doc = {
        querySelector: key => key.includes('og:title') ? { content: 'Someone - Part A - Part B | Udio' } : null,
        querySelectorAll: () => ['other', 'internal-id'].map(id => ({
            src: 'https://audio.example/' + id + '.mp3', closest: () => ({ dataset: {} })
        }))
    };
    const song = udioSong(doc, records, 'https://www.udio.com/songs/short-id');
    assert.equal(song.mp3_url, 'https://audio.example/internal-id.mp3');
    assert.deepEqual(song.alternate_audio_urls, [track.song_path]);
    assert.equal(song.title, track.title);
    assert.equal(song.lyrics, track.lyrics);
    assert.equal(song.description, track.prompt);
    assert.equal(song.year, '');
});

test('Udio keeps an embedded audio URL even without the legacy storage field', () => {
    const track = { title: 'Title', artist: 'Singer', audio_url: 'https://cdn.example/track.mp3' };
    const records = pageRecords([script('1:' + JSON.stringify({ track }) + '\n')]);
    const doc = { querySelector: () => null, querySelectorAll: () => [] };
    const song = udioSong(doc, records, 'https://www.udio.com/songs/short-id');
    assert.equal(song.mp3_url, track.audio_url);
    assert.equal(song.artist, track.artist);
});

test('Riffusion retains its Open Graph metadata and recognizes a relative date across years', () => {
    const tags = { 'og:title': 'Title by Artist', 'og:audio': 'https://cdn.example/track.mp3' };
    const doc = {
        querySelector(key) {
            const content = tags[key.split('"')[1]];
            return content && { content };
        },
        querySelectorAll: selector => selector.includes('time') ? [{ textContent: '3 months ago' }] : []
    };
    const song = flowSong(doc, route(new URL('https://www.riffusion.com/song/abc')));
    assert.equal(song.title, 'Title');
    assert.equal(song.artist, 'Artist');
    assert.equal(song.album, 'Riffusion');
    assert.equal(song.mp3_url, tags['og:audio']);
    assert.equal(riffusionYear(doc, new Date(2026, 0, 31)), '2025');
});

test('Flow Music retains its video cover fallback and lyrics', () => {
    const data = { ...clip, audio_url: 'https://cdn.example/audio.mp3',
        author: { username: 'Flow' }, video_url: 'https://cdn.example/video.mp4', lyrics: { value: { text: 'Verse' } } };
    const queries = [{ queryKey: ['clip'], state: { data } }];
    const next = { props: { sdc: { queryClient: { queries } } } };
    const doc = { querySelector: q => q === '#__NEXT_DATA__' ? { textContent: JSON.stringify(next) } : null,
        querySelectorAll: () => [] };
    const song = flowSong(doc, { canonical: 'https://www.flowmusic.app/song/song-id', id: clip.id });
    assert.equal(song.artist, 'Flow');
    assert.equal(song.video_url, data.video_url);
    assert.equal(song.lyrics, 'Verse');
});

test('Flow playlists restore sort_index and join separately returned artists by user ID', async () => {
    const playlist = { id: 'list', name: 'Mix', num_songs: 2 };
    const queries = [{ queryKey: ['playlist', 'list'], state: { data: playlist } }];
    const doc = { querySelector: () => ({ textContent: JSON.stringify({ props: { sdc: { queryClient: { queries } } } }) }) };
    const replies = {
        '/__api/playlists/list': { clips: [
            { playlist_id: 'list', clip_id: 'a', sort_index: 1 },
            { playlist_id: 'list', clip_id: 'b', sort_index: 0 }
        ] },
        '/__api/clips': { clips: { a: { id: 'a', author_id: '1' }, b: { id: 'b', author_id: '2' } } },
        '/__api/usernames/get': { data: [{ user_id: '1', username: 'First' }, { user_id: '2', username: 'Second' }] }
    };
    const current = route(new URL('https://www.flowmusic.app/playlist/list'));
    const result = await flowPlaylist(doc, current, async url => ({ ok: true, json: async () => replies[url] }));
    const songs = JSON.parse(result.tracks);
    assert.equal(songs[0].canonical, 'https://www.flowmusic.app/song/b');
    assert.deepEqual(songs.map(t => [t.artist, t.album]), [['Second', 'Mix'], ['First', 'Mix']]);

    delete replies['/__api/clips'].clips.b;
    const partial = await flowPlaylist(doc, current, async url => ({ ok: true, json: async () => replies[url] }));
    const partialSongs = JSON.parse(partial.tracks);
    assert.equal(partialSongs[0].mp3_url, '');
    assert.equal(partialSongs[0].canonical, 'https://www.flowmusic.app/song/b');
    assert.deepEqual(partialSongs[1], songs[1]);
});
