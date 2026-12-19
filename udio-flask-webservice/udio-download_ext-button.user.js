// ==UserScript==
// @name         Add Download Button to Udio and Flow Music Song Pages
// @namespace    http://tampermonkey.net/
// @version      0.19.0
// @description  Download and tag Udio, Riffusion and Flow Music songs and Flow Music playlists, and record and tag your own Suno songs while they play.
// @match        https://suno.com/*
// @match        https://www.suno.com/*
// @match        https://udio.com/*
// @match        https://www.udio.com/*
// @match        https://www.riffusion.com/*
// @match        https://riffusion.com/*
// @match        https://flowmusic.app/*
// @match        https://www.flowmusic.app/*
// @icon         https://udio.com/favicon.ico
// @run-at       document-idle
// @noframes
// @grant        none
// ==/UserScript==

(function() {
    'use strict';

    const HELPER = 'http://localhost:5001';
    const ENDPOINT = HELPER + '/api/download_ext';
    const BUTTON = '[data-download-ext-button="true"]';

    const FLOW_SITES = ['flowmusic.app', 'riffusion.com'];

    function route(url) {
        const site = url.hostname.replace(/^www\./, '');
        const match = url.pathname.match(/^\/(songs?|album|playlist)\/([\w-]+)\/?$/);
        if (!match || !['suno.com', 'udio.com', ...FLOW_SITES].includes(site)) return null;
        const kind = match[1] === 'songs' ? 'song' : match[1];
        if (kind === 'album' && site !== 'suno.com') return null;
        if (kind === 'playlist' && site === 'udio.com') return null;
        return { site, kind, id: match[2], canonical: url.origin + url.pathname.replace(/\/$/, '') };
    }

    function meta(doc, key) {
        return doc.querySelector(`meta[property="${key}"], meta[name="${key}"]`)?.content || '';
    }

    // Next.js splits a record across inline scripts and can put long lyrics in
    // separate T records. Their lengths count UTF-8 bytes, not JS characters.
    function pageRecords(scripts) {
        const chunks = [];
        for (const script of scripts) {
            const match = script.textContent.trim().match(/^self\.__next_f\.push\((\[1,.*\])\);?$/s);
            if (!match) continue;
            try {
                chunks.push(JSON.parse(match[1])[1]);
            } catch { /* Ignore incomplete scripts. Never execute page code. */ }
        }
        const bytes = new TextEncoder().encode(chunks.join(''));
        const decoder = new TextDecoder();
        const read = (start, end) => decoder.decode(bytes.subarray(start, end));
        const strings = new Map();
        const records = [];
        let pos = 0;
        while (pos < bytes.length) {
            const colon = bytes.indexOf(58, pos);
            if (colon < 0) break;
            const key = read(pos, colon);
            pos = colon + 1;
            if (bytes[pos] === 84) { // T<hex byte length>,<text>
                const comma = bytes.indexOf(44, pos);
                if (comma < 0) break;
                const length = parseInt(read(pos + 1, comma), 16);
                pos = comma + 1;
                if (!Number.isFinite(length) || length < 0 || pos + length > bytes.length) break;
                strings.set('$' + key, read(pos, pos + length));
                pos += length;
            } else {
                const end = bytes.indexOf(10, pos);
                const row = read(pos, end < 0 ? bytes.length : end);
                if (/^[\[{]/.test(row) && /"track"|"queries"/.test(row)) records.push(row);
                if (end < 0) break;
                pos = end + 1;
            }
        }

        const tracks = [];
        for (const row of records) {
            try {
                JSON.parse(row, (key, value) => {
                    if (key === 'track' && value?.title) tracks.push(value);
                    if (key === 'queries' && Array.isArray(value)) {
                        for (const query of value) {
                            const clip = query?.state?.data;
                            if (clip?.id && query.queryKey?.[0]?.clipId === clip.id) tracks.push(clip);
                        }
                    }
                    if (value === '$undefined') return undefined;
                    if (typeof value === 'string' && value.startsWith('$$')) return value.slice(1);
                    return strings.get(value) ?? value;
                });
            } catch { /* Other component rows may use non-JSON encodings. */ }
        }
        return tracks;
    }

    function audioFiles(...candidates) {
        // Only URLs supplied by the track itself. The helper checks file contents
        // because a media URL can be extensionless or return a non-audio response.
        const files = [...new Set(candidates)].filter(value => {
            if (typeof value !== 'string' || !URL.canParse(value)) return false;
            const url = new URL(value);
            return url.protocol === 'https:' && !url.username && !url.password &&
                !/\/(?:forbidden|sil-100\.mp3)\/?$|\.(?:m3u8|mpd|mp4|webm|jpg|html)$/i.test(url.pathname);
        });
        return { mp3_url: files[0] || '', alternate_audio_urls: files.slice(1) };
    }

    function mediaFiles(track) {
        const media = track?.media_urls || track?.mediaUrls || [];
        if (!Array.isArray(media)) return [];
        return media.filter(item => item && !item.drm && !item.encrypted &&
            (!item.delivery || item.delivery === 'progressive') &&
            !/^video/i.test(item.content_type || item.contentType || ''))
            .map(item => typeof item === 'string' ? item : item.url);
    }

    function pageAudio(doc, ...ids) {
        const urls = ['og:audio:secure_url', 'og:audio', 'og:audio:url'].map(key => meta(doc, key));
        // A persistent player can belong to a different song after navigation.
        // A fresh document loaded after client-side navigation has no live player.
        const playerDoc = globalThis.document || doc;
        for (const element of playerDoc.querySelectorAll('audio, audio source')) {
            const audio = element.closest('audio');
            if (audio?.mediaKeys || audio?.id === 'silent-audio') continue;
            const src = element.currentSrc || element.src;
            if (!src || !URL.canParse(src)) continue;
            const parts = new URL(src).pathname.split('/').map(s => s.replace(/\.(mp3|m4a)$/i, ''));
            if (ids.some(id => id && (parts.includes(id) || audio?.dataset.songId === id ||
                audio?.dataset.clipId === id))) urls.push(src);
        }
        return urls;
    }

    // Suno offers no readable audio file in its page data, so its songs are
    // recorded while they play. Only the owner of a song can delete it.
    function isOwnSong(clip) {
        return Boolean(clip.action_config?.actions?.some(a => a.action_type === 'delete_song'));
    }

    function sunoSong(clip, album, number, total) {
        return {
            image_url: clip.image_large_url || clip.image_url || '',
            artist: clip.display_name || clip.handle || '',
            title: clip.title || 'Untitled',
            album: album?.name || 'Suno',
            album_image_url: album?.image_url || '',
            track_number: number || undefined,
            track_total: number ? total : undefined,
            length: clip.metadata?.duration || 0,
            year: clip.created_at?.slice(0, 4) || '',
            canonical: 'https://suno.com/song/' + clip.id,
            description: clip.metadata?.tags || '',
            lyrics: clip.metadata?.prompt || ''
        };
    }

    // load(path) returns the songs embedded in a Suno page, in page order, and the
    // page's cover. Songs without an album belong to the playlist they are played from.
    async function sunoSongs({ kind, id, name }, load) {
        const clips = await load(`/${kind}/${id}`);
        const playlist = kind === 'playlist' && name ? { id, name, image_url: clips.cover } : undefined;
        const orders = new Map();
        const songs = new Map();
        for (const clip of clips) {
            if (!isOwnSong(clip) || (kind === 'song' && clip.id !== id)) continue;
            const album = clip.albums?.find(a => a.id === id) || clip.albums?.[0] || playlist;
            if (album && !orders.has(album.id)) {
                // The track number is optional, so an unreadable album is not an error.
                const tracks = album.id === id ? clips : await load('/album/' + album.id).catch(() => []);
                orders.set(album.id, tracks.map(t => t.id));
            }
            const order = orders.get(album?.id) || [];
            songs.set(clip.id, sunoSong(clip, album, order.indexOf(clip.id) + 1, order.length));
        }
        return songs;
    }

    // Make one recording per song, following the events of the page's player.
    // Recording starts just before the sound and stops just after it. The helper
    // trims both ends, using the time between the start and the first sound (lead).
    // tell(news, song, reason) reports each change for the status panel.
    function recordSongs(audio, { start, save, songId, wanted, tell = () => {}, now = () => performance.now(), tail = 300 }) {
        let take = null;
        let explained = false;
        const cancel = () => {
            take?.recorder.stop();
            take = null;
        };
        const drop = reason => {
            if (take?.id) {
                explained = true;
                tell('dropped', take.id, reason);
            }
            cancel();
        };
        const begin = () => {
            cancel();
            explained = false;
            take = { recorder: start(), at: now(), end: 0 };
        };
        const started = () => take?.lead !== undefined;
        const sounds = () => {
            take.lead = Math.max(0, (now() - take.at) / 1000 - audio.currentTime);
            take.volume = audio.volume;
        };
        const hold = () => {
            if (!started()) return;
            take.end = Math.max(take.end, audio.currentTime);
            if (audio.ended) return;
            take.recorder.pause();
            if (take.id) tell('paused', take.id);
        };
        const events = {
            play: () => audio.currentTime < 0.05 && begin(),
            playing() {
                if (!take) return explained || tell('late', songId());
                if (started()) {
                    take.recorder.resume();
                    if (take.id) tell('recording', take.id);
                    return;
                }
                sounds();
            },
            // The play bar can lag behind the audio, so read the song a little later.
            timeupdate() {
                // A rewind can resume without a playing event.
                if (take && !started() && !audio.seeking && audio.currentTime > 0.05) sounds();
                if (!started() || audio.currentTime <= 1) return;
                take.end = Math.max(take.end, audio.currentTime);
                const id = songId();
                if (audio.muted) return drop('the player is muted');
                if (!wanted(id)) {
                    explained = true;
                    tell('ignored', id);
                    return cancel();
                }
                if (take.id !== id) tell('recording', id);
                take.id = id;
            },
            pause: hold,
            waiting: hold,
            seeking() {
                if (audio.currentTime >= 0.05) return started() && drop('you moved to another position');
                if (audio.paused) cancel();
                else begin();
            },
            // The level is part of the recording, so it has to stay the same.
            volumechange: () => started() && (audio.muted || audio.volume !== take.volume) && drop('the player volume changed'),
            emptied: () => drop('it was skipped'),
            ended() {
                const done = take;
                take = null;
                if (!done?.id) return done?.recorder.stop();
                // The player may already have moved on, so don't read its position here.
                const { id, lead, volume, end: duration } = done;
                tell('saving', id);
                setTimeout(async () => save({ id, blob: await done.recorder.stop(), lead, duration, volume }), tail);
            }
        };
        for (const [name, handler] of Object.entries(events)) audio.addEventListener(name, handler);
        return () => {
            for (const [name, handler] of Object.entries(events)) audio.removeEventListener(name, handler);
            cancel();
        };
    }

    function clock(seconds) {
        const whole = Math.max(0, Math.floor(seconds || 0));
        return Math.floor(whole / 60) + ':' + String(whole % 60).padStart(2, '0');
    }

    // Everything the panel says, from the state of each song and the latest news.
    function recorderStatus({ rows, step, news, error, at, length, quiet, restart }) {
        const all = [...rows.values()];
        const count = state => all.filter(row => row.state === state).length;
        const saved = count('saved'), failed = count('failed');
        const [kind, id, reason] = news || [];
        const row = rows.get(id);
        const name = `“${row?.title || 'This song'}”`;
        const live = kind === 'recording' || kind === 'paused';
        let left = all.filter(r => r.state !== 'saved' && r.state !== 'saving').reduce((sum, r) => sum + (r.length || 0), 0);
        if (live) left -= at || 0;

        let headline = 'Step 3 of 3: Play your songs, in any order. Each one is saved when it ends.';
        let action = '';
        let warn = false;
        if (error) [headline, action, warn] = [error, 'Try again', true];
        else if (all.length && saved === all.length) headline = saved === 1 ? 'The song is saved.' : `All ${saved} songs are saved.`;
        else if (step === 1) headline = 'Step 1 of 3: Opening the helper window. Keep it open while you record.';
        else if (step === 2) {
            headline = 'Step 2 of 3: Click “Share sound”. In Chrome’s prompt, turn on “Also share tab audio” and choose Share.';
            action = 'Share sound';
        } else if (kind === 'recording') {
            warn = Boolean(quiet);
            headline = quiet ? `No sound is coming from ${name}. Check that you shared the tab with its audio.` : 'Recording ' + name;
        } else if (kind === 'paused') headline = `Paused ${name}. Press play in Suno to continue.`;
        else if (kind === 'saving') {
            warn = row?.state === 'failed';
            headline = warn ? `${name} could not be saved: ${row.note}`
                : row?.state === 'saved' ? `${name} is saved. Waiting for the next song.`
                : `Saving ${name}. Waiting for the next song.`;
        } else if (kind === 'ignored') {
            headline = row ? `${name} is already saved. Waiting for the next song.`
                : 'Not recording: this is not one of the songs on the list.';
        } else if (kind === 'dropped' || kind === 'late') {
            warn = true;
            headline = kind === 'late' ? `${name} is not being recorded. It has to play from the start.`
                : `${name} will not be saved because ${reason}. Play it again from the start.`;
            if (restart) action = 'Restart this song';
        }
        return {
            headline, action, warn, done: all.length ? saved / all.length : 0,
            clock: live ? `${clock(at)} / ${clock(length)}` : '',
            progress: !all.length ? 'Loading the songs…' : `${saved} of ${all.length} saved` + (failed ? `, ${failed} failed` : '') +
                (saved < all.length ? ` · about ${Math.max(1, Math.ceil(left / 60))} min of music left` : '')
        };
    }

    function udioSong(doc, tracks, canonical) {
        // Udio uses a short page ID, a track UUID and an unrelated storage path.
        const heading = meta(doc, 'og:title').replace(/ \| Udio$/, '');
        const candidates = tracks.filter(t => 'song_path' in t || t.artist);
        const track = candidates.find(t => t.artist + ' - ' + t.title === heading)
            || (candidates.length === 1 && (!heading || heading.endsWith(candidates[0].title)) ? candidates[0] : null);
        const [artist, ...title] = heading.split(' - ');
        const audio = audioFiles(track?.download_url, track?.audio_url, ...mediaFiles(track),
            ...pageAudio(doc, track?.id, canonical.split('/').pop()), track?.song_path);
        if (!track && !audio.mp3_url) throw new Error('Could not identify this Udio track.');
        return {
            ...audio,
            image_url: track?.image_path || meta(doc, 'og:image'),
            video_url: '',
            artist: track?.artist || artist,
            title: track?.title || title.join(' - '),
            album: 'Udio',
            year: track?.created_at?.slice(0, 4) || '',
            canonical,
            description: track?.prompt || meta(doc, 'og:description'),
            lyrics: track?.lyrics || ''
        };
    }

    function flowQueries(doc) {
        const next = doc.querySelector('#__NEXT_DATA__')?.textContent;
        const data = next ? JSON.parse(next) : doc.defaultView?.__NEXT_DATA__;
        return data?.props?.sdc?.queryClient?.queries || [];
    }

    function riffusionYear(doc, today = new Date()) {
        for (const el of doc.querySelectorAll('time[datetime], .text-secondary.text-sm')) {
            const text = el.dateTime || el.textContent.trim();
            const year = text.match(/\b(?:19|20)\d{2}\b/);
            if (year) return year[0];
            const ago = text.match(/(\d+)\s+(year|month|week|day|hour|minute)s? ago/i);
            if (!ago) continue;
            const date = new Date(today);
            const unit = ago[2].toLowerCase();
            const n = Number(ago[1]);
            if (unit === 'year') date.setFullYear(date.getFullYear() - n);
            else if (unit === 'month') date.setMonth(date.getMonth() - n, 1);
            else if (unit === 'week' || unit === 'day') date.setDate(date.getDate() - n * (unit === 'week' ? 7 : 1));
            else date.setMinutes(date.getMinutes() - n * (unit === 'hour' ? 60 : 1));
            return String(date.getFullYear());
        }
        return '';
    }

    function flowLyrics(doc) {
        const view = doc.querySelector('[data-sentry-component="LyricsView"]')
            || Array.from(doc.querySelectorAll('div')).find(el => el.textContent.trim() === 'Lyrics')?.parentElement;
        if (!view) return '';
        const copy = view.cloneNode(true);
        for (const node of copy.querySelectorAll('br, p, div')) node.after('\n');
        return copy.textContent.replace(/^Lyrics\s*/, '').replace(/\n{3,}/g, '\n\n').trim();
    }

    function flowTrack(clip, artist, album, canonical, pageUrls = []) {
        return {
            ...audioFiles(clip.download_url, clip.audio_url, ...mediaFiles(clip), ...pageUrls),
            image_url: clip.image_url || '',
            video_url: clip.video_url || '',
            artist: clip.author?.username || artist || '',
            title: clip.title || '',
            album,
            year: clip.created_at?.slice(0, 4) || '',
            canonical,
            description: clip.operation?.sound_prompt || clip.short_description || '',
            lyrics: clip.lyrics?.value?.text || ''
        };
    }

    function flowSong(doc, { canonical, id, site }) {
        const queries = flowQueries(doc);
        const clip = queries.find(q => q.queryKey?.[0] === 'clip' &&
            String(q.state?.data?.id || q.queryKey[1]) === id)?.state?.data || {};
        const author = queries.find(q => q.queryKey?.[0] === 'username' &&
            q.state?.data?.user_id === clip.author_id)?.state?.data;
        const heading = meta(doc, 'og:title');
        const parts = heading.match(/^(.*) by (.+)$/);
        const artist = author?.username || author?.fallback_name || meta(doc, 'music:musician') || parts?.[2];
        const song = flowTrack(clip, artist, site === 'riffusion.com' ? 'Riffusion' : 'Flow Music',
            canonical, pageAudio(doc, id));
        song.title ||= parts?.[1] || heading;
        song.image_url ||= meta(doc, 'og:image');
        song.video_url ||= meta(doc, 'og:video');
        song.description ||= meta(doc, 'og:description');
        song.lyrics ||= flowLyrics(doc);
        song.year ||= riffusionYear(doc);
        if (!song.title && !song.mp3_url) throw new Error('Could not identify this song.');
        return song;
    }

    async function flowPlaylist(doc, { id, canonical }, request = fetch) {
        const playlist = flowQueries(doc).find(q => q.queryKey?.[0] === 'playlist' &&
            q.state?.data?.id === id)?.state?.data;
        const collection = playlist?.name || meta(doc, 'og:title').replace(/ by .+$/, '');
        const origin = new URL(canonical).origin;
        async function query(path, body) {
            const response = await request('/__api/' + path, body && {
                method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body)
            });
            if (!response.ok) throw new Error(`Could not load the playlist (HTTP ${response.status}).`);
            return response.json();
        }
        const { clips: entries } = await query('playlists/' + id);
        if (!collection || !entries?.length || entries.some(e => e.playlist_id !== id) ||
            (playlist?.num_songs != null && playlist.num_songs !== entries.length)) {
            throw new Error('Flow Music did not return this entire playlist. Reload and try again.');
        }
        // The clips endpoint returns an unordered lookup, not the playlist order.
        entries.sort((a, b) => a.sort_index - b.sort_index);
        const tracks = [];
        for (let i = 0; i < entries.length; i += 25) {
            const ids = entries.slice(i, i + 25).map(e => e.clip_id);
            const { clips } = await query('clips', { clip_ids: ids });
            if (!clips || ids.some(key => clips[key] && clips[key].id !== key)) {
                throw new Error('Flow Music returned songs that do not match this playlist.');
            }
            const authors = [...new Set(ids.map(key => clips[key]?.author_id).filter(Boolean))];
            const names = new Map();
            if (authors.length) {
                const { data } = await query('usernames/get', { user_ids: authors });
                for (const user of data) names.set(user.user_id, user.username || user.fallback_name);
            }
            for (const key of ids) {
                // Retain unavailable entries so the helper reports them and preserves numbering.
                const clip = clips[key] || { title: 'Unavailable song ' + key };
                tracks.push(flowTrack(clip, names.get(clip.author_id), collection, origin + '/song/' + key));
            }
        }
        return { collection, tracks: JSON.stringify(tracks) };
    }

    if (typeof module !== 'undefined' && module.exports && typeof document === 'undefined') {
        module.exports = { route, pageRecords, sunoSong, sunoSongs, recordSongs, recorderStatus, udioSong, flowSong, flowPlaylist, riffusionYear };
        return;
    }

    const initialUrl = route(location)?.canonical;
    let debug = false;
    const setDebug = enabled => (debug = Boolean(enabled));
    window.downloadExtDebug = {
        enable: () => setDebug(true), disable: () => setDebug(false),
        isEnabled: () => debug, setEnabled: setDebug
    };

    async function readFields(current) {
        // Client-side navigation updates the DOM but leaves the initial scripts in place.
        let doc = document;
        if (initialUrl !== current.canonical) {
            const response = await fetch(current.canonical);
            if (!response.ok) throw new Error(`Could not load the song (HTTP ${response.status}).`);
            doc = new DOMParser().parseFromString(await response.text(), 'text/html');
        }
        const canonical = doc.querySelector('link[rel="canonical"]')?.href || meta(doc, 'og:url');
        if (canonical && route(new URL(canonical, location.href))?.id !== current.id) {
            throw new Error('The song changed while loading. Reload the page and try again.');
        }
        if (FLOW_SITES.includes(current.site)) {
            return current.kind === 'playlist' ? flowPlaylist(doc, current) : flowSong(doc, current);
        }
        return udioSong(doc, pageRecords(doc.scripts), current.canonical);
    }

    const suno = { session: null, stop: null, message: '', helper: null, ready: false, replies: new Map() };

    function sunoLabel(kind) {
        return suno.message || (kind === 'song' ? 'Record' : 'Record ' + kind);
    }

    function showSuno(message) {
        suno.message = message;
        const button = document.querySelector(BUTTON);
        if (button) button.textContent = sunoLabel(route(location)?.kind);
    }

    async function sunoPage(path) {
        const response = await fetch(path);
        if (!response.ok) throw new Error(`Could not load the song details (HTTP ${response.status}).`);
        const doc = new DOMParser().parseFromString(await response.text(), 'text/html');
        return Object.assign(pageRecords(doc.scripts), { cover: meta(doc, 'og:image') });
    }

    function openRecorder(stream) {
        const recorder = new MediaRecorder(stream, { mimeType: 'audio/webm;codecs=pcm' });
        const chunks = [];
        const stopped = new Promise(resolve => recorder.addEventListener('stop', resolve));
        recorder.addEventListener('dataavailable', event => chunks.push(event.data));
        recorder.start();
        return {
            pause: () => recorder.state === 'recording' && recorder.pause(),
            resume: () => recorder.state === 'paused' && recorder.resume(),
            async stop() {
                if (recorder.state !== 'inactive') recorder.stop();
                await stopped;
                return new Blob(chunks, { type: 'audio/webm' });
            }
        };
    }

    // Ad blockers stop web pages from calling a local program, so a small window
    // that belongs to the helper receives the recordings instead.
    function connectSuno() {
        const { session } = suno;
        const fail = error => {
            Object.assign(session, { error });
            showSuno('Try again');
            session.update();
        };
        Object.assign(session, { step: 1, error: '' });
        suno.ready = false;
        suno.helper = window.open(HELPER + '/suno', 'download-ext-suno', 'popup,width=680,height=760');
        if (!suno.helper) return fail('Chrome blocked the helper window. Allow popups for Suno.');
        showSuno('Opening helper…');
        session.update();
        setTimeout(() => {
            if (suno.ready || suno.session !== session) return;
            fail('The helper window did not answer. Start the helper with "python -m udio-flask-webservice", ' +
                'or restart it after an update.');
        }, 8000);
    }

    function receiveSuno({ origin, source, data }) {
        if (origin !== HELPER || !suno.helper || source !== suno.helper) return;
        if (data?.downloadExt === 'ready') {
            suno.ready = true;
            if (!suno.session) return;
            introduce(suno.session);
            if (suno.stop) return;
            Object.assign(suno.session, { step: 2, error: '' });
            showSuno('Share sound');
            suno.session.update();
            return;
        }
        if (data?.downloadExt === 'folders') {
            if (!suno.session || !data.folders.length) return;
            suno.session.folder = data.folders.join('\n');
            suno.session.update();
            return;
        }
        suno.replies.get(data?.downloadExt)?.(data);
        suno.replies.delete(data?.downloadExt);
    }

    // Needs both the song list and the helper window, which can be ready in either order.
    function introduce({ tracks }) {
        if (!tracks?.length || !suno.ready || suno.helper.closed) return;
        suno.helper.postMessage({ songs: tracks }, HELPER);
        if (suno.stop) suno.helper.postMessage({ recording: true }, HELPER);
    }

    function saveSuno(track, audio) {
        return new Promise((resolve, reject) => {
            if (suno.helper.closed) return reject(new Error('The helper window was closed.'));
            const id = crypto.randomUUID();
            suno.replies.set(id, ({ error, saved }) => error ? reject(new Error(error)) : resolve(saved));
            suno.helper.postMessage({ id, track, audio }, HELPER);
        });
    }

    const PANEL_CSS = `
        :host { position: fixed; right: 16px; bottom: 112px; z-index: 2147483000; }
        section { width: 340px; max-width: calc(100vw - 32px); box-sizing: border-box; padding: 14px 16px;
            background: #18181b; color: #f4f4f5; border: 1px solid #3f3f46; border-radius: 12px;
            box-shadow: 0 8px 30px rgb(0 0 0 / .5); font: 14px/1.45 system-ui, sans-serif; }
        header { display: flex; gap: 8px; align-items: center; }
        h2 { flex: 1; margin: 0; font-size: 14px; font-weight: 600; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
        button { font: inherit; color: inherit; background: #3f3f46; border: 0; border-radius: 6px; padding: 3px 10px; cursor: pointer; }
        button:hover { background: #52525b; }
        .action { display: block; width: 100%; margin: 10px 0 4px; padding: 8px; background: #f4f4f5; color: #18181b; font-weight: 600; }
        .action:hover { background: #d4d4d8; }
        [hidden] { display: none !important; }
        button:focus-visible { outline: 2px solid #f4f4f5; outline-offset: 2px; }
        p { margin: 10px 0 4px; overflow-wrap: anywhere; }
        .warn { color: #fbbf24; }
        .line { display: flex; gap: 10px; align-items: center; min-height: 20px; font-variant-numeric: tabular-nums; color: #d4d4d8; }
        .line span:empty { display: none; }
        .bar { height: 6px; border-radius: 3px; background: #3f3f46; overflow: hidden; }
        .bar i { display: block; height: 100%; width: 0; background: #4ade80; }
        .level { flex: 1; }
        .level i { background: #60a5fa; }
        ol { list-style: none; margin: 10px 0 0; padding: 0; max-height: min(38vh, 300px); overflow-y: auto; }
        li { display: flex; gap: 8px; padding: 3px 0; color: #a1a1aa; }
        li[data-state=recording], li[data-state=paused], li[data-state=saving] { color: #f4f4f5; }
        li[data-state=saved] b { color: #4ade80; }
        li[data-state=failed] b, li[data-state=dropped] b { color: #fbbf24; }
        li span { flex: 1; min-width: 0; overflow-wrap: anywhere; }
        li b { font-weight: 500; white-space: nowrap; }
        small { white-space: pre-line; display: block; margin-top: 8px; color: #a1a1aa; overflow-wrap: anywhere; }`;
    const STATES = {
        waiting: 'Waiting', recording: 'Recording', paused: 'Paused', saving: 'Saving…',
        saved: 'Saved', failed: 'Failed', dropped: 'Play again'
    };

    function sunoPanel(title, session, { close, act }) {
        document.querySelector('[data-download-ext-panel]')?.remove();
        const host = document.createElement('div');
        host.dataset.downloadExtPanel = 'true';
        const root = host.attachShadow({ mode: 'open' });
        const add = (parent, tag, className = '', text = '') => {
            const element = document.createElement(tag);
            element.className = className;
            element.textContent = text;
            return parent.appendChild(element);
        };
        add(root, 'style', '', PANEL_CSS);
        const box = add(root, 'section');
        box.setAttribute('aria-label', 'Recording status');
        const header = add(box, 'header');
        add(header, 'h2', '', title).title = title;
        const button = add(header, 'button', '', 'Stop');
        button.type = 'button';
        button.addEventListener('click', () => {
            if (session.over || session.step < 3) host.remove();
            if (!session.over) close();
        });
        const headline = add(box, 'p');
        headline.setAttribute('role', 'status');
        const action = add(box, 'button', 'action');
        action.type = 'button';
        action.addEventListener('click', act);
        const line = add(box, 'div', 'line');
        const time = add(line, 'span');
        add(line, 'span', '', 'Sound');
        const level = add(add(line, 'div', 'bar level'), 'i');
        level.parentElement.title = 'Sound level of the recording';
        const progress = add(box, 'p');
        const done = add(add(box, 'div', 'bar'), 'i');
        const list = add(box, 'ol');
        const items = new Map();
        const folder = add(box, 'small');
        document.body.appendChild(host);

        // Only touch what changed, so screen readers announce real news only.
        const set = (element, text) => {
            if (element.textContent !== text) element.textContent = text;
        };
        return function update() {
            const status = recorderStatus(session);
            const stopped = session.over && status.done < 1;
            set(headline, stopped ? 'Recording stopped.' : status.headline);
            headline.classList.toggle('warn', status.warn && !session.over);
            set(time, session.over ? '' : status.clock);
            line.hidden = session.over || session.step < 3;
            action.hidden = session.over || !status.action;
            set(action, status.action);
            level.style.width = Math.round(Math.min(1, session.level) * 100) + '%';
            set(progress, session.over ? status.progress.split(' · ')[0] : status.progress);
            done.style.width = status.done * 100 + '%';
            set(button, session.over ? 'Close' : session.step < 3 ? 'Cancel' : 'Stop recording');
            set(folder, session.folder ? 'Saving to: ' + session.folder : '');
            for (const [id, row] of session.rows) {
                if (!items.has(id)) {
                    const added = add(list, 'li');
                    items.set(id, { item: added, name: add(added, 'span'), state: add(added, 'b') });
                }
                const { item, name, state } = items.get(id);
                if (item.dataset.state !== row.state) {
                    item.dataset.state = row.state;
                    if (row.state === 'recording') item.scrollIntoView({ block: 'nearest' });
                }
                set(name, row.title + (row.note ? ': ' + row.note : ''));
                set(state, row.state === 'waiting' ? clock(row.length) : STATES[row.state]);
            }
        };
    }

    // Peak level of the captured sound, from 0 to 1.
    function levelMeter(sound) {
        const context = new AudioContext();
        const analyser = context.createAnalyser();
        analyser.fftSize = 2048;
        context.createMediaStreamSource(new MediaStream([sound])).connect(analyser);
        const samples = new Float32Array(analyser.fftSize);
        return {
            read() {
                analyser.getFloatTimeDomainData(samples);
                return samples.reduce((peak, value) => Math.max(peak, Math.abs(value)), 0);
            },
            close: () => context.close()
        };
    }

    // The panel opens on the first click, so it can explain each step.
    function openSuno(current) {
        const session = {
            rows: new Map(), step: 1, news: null, error: '', at: 0, length: 0, level: 0,
            quiet: false, restart: false, over: false, folder: ''
        };
        const name = document.querySelector('main h1')?.textContent.trim();
        session.update = sunoPanel(name || 'Suno', session, {
            close() {
                if (suno.stop) return suno.stop();
                session.over = true;
                suno.session = null;
                showSuno('');
            },
            act: () => session.restart ? session.replay() : toggleSuno(current)
        });
        session.songs = sunoSongs({ ...current, name }, sunoPage).then(songs => {
            for (const [id, { title, length }] of songs) session.rows.set(id, { title, length, state: 'waiting' });
            session.tracks = [...songs.values()];
            introduce(session);
            session.update();
            return songs;
        });
        session.songs.catch(() => { /* Reported once the sound is shared. */ });
        suno.session = session;
    }

    async function startSuno(session) {
        // Ask first: Chrome only shows this prompt directly after a click.
        const stream = await navigator.mediaDevices.getDisplayMedia({
            video: true, preferCurrentTab: true,
            audio: { echoCancellation: false, noiseSuppression: false, autoGainControl: false, channelCount: 2 }
        });
        const [sound] = stream.getAudioTracks();
        const end = () => stream.getTracks().forEach(track => track.stop());
        try {
            if (!sound) throw new Error('Chrome did not share the sound. Turn on “Also share tab audio” in its prompt.');
            const audio = document.querySelector('#active-audio-play');
            if (!audio) throw new Error('Could not find the Suno player.');
            const songs = await session.songs;
            if (!songs.size) throw new Error('None of the songs on this page are yours.');
            if (session.over) return end();

            const { rows, update } = session;
            const songId = () => document.querySelector('a[aria-label^="Playbar: Title"]')?.pathname.split('/').pop();
            const meter = levelMeter(sound);
            let heard = performance.now();
            const tick = () => {
                session.level = meter.read();
                session.at = audio.currentTime;
                session.length = audio.duration;
                // A quiet passage is normal, ten seconds without any sound is not.
                if (session.level > 0.0001 || session.news?.[0] !== 'recording') heard = performance.now();
                session.quiet = performance.now() - heard > 10000;
                session.restart = ['late', 'dropped'].includes(session.news?.[0]) && songs.has(songId());
                update();
            };
            const timer = setInterval(tick, 250);
            const stopTakes = recordSongs(audio, {
                start: () => openRecorder(new MediaStream([sound])),
                songId,
                wanted: id => songs.has(id),
                tell(...news) {
                    session.news = news;
                    suno.helper.postMessage({ song: songs.get(news[1])?.canonical, state: news[0] }, HELPER);
                    const row = rows.get(news[1]);
                    if (row && ['recording', 'paused', 'saving', 'dropped'].includes(news[0])) {
                        row.state = news[0];
                        row.note = news[2] || '';
                    }
                    update();
                },
                async save({ id, blob, ...take }) {
                    const song = songs.get(id);
                    if (!song) return;
                    songs.delete(id);
                    const row = rows.get(id);
                    try {
                        const path = await saveSuno({ ...song, ...take }, blob);
                        session.folder ||= path.replace(/[\\/][^\\/]*$/, '');
                        Object.assign(row, { state: 'saved', note: '' });
                    } catch (error) {
                        // No alert here, because it would also stop the next song.
                        console.error('[download-ext]', song.title, error);
                        songs.set(id, song);
                        Object.assign(row, { state: 'failed', note: error.message });
                    }
                    update();
                    if ([...rows.values()].every(r => r.state === 'saved')) suno.stop?.();
                }
            });
            suno.stop = () => {
                suno.stop = suno.session = null;
                suno.helper.postMessage({ recording: false }, HELPER);
                stopTakes();
                clearInterval(timer);
                meter.close();
                end();
                session.over = true;
                for (const row of rows.values()) {
                    if (row.state === 'recording' || row.state === 'paused') row.state = 'waiting';
                }
                showSuno('');
                update();
            };
            sound.addEventListener('ended', () => suno.stop?.());
            session.replay = () => {
                session.restart = false;
                audio.currentTime = 0;
                audio.play();
            };
            Object.assign(session, { step: 3, error: '' });
            showSuno('Stop recording');
            suno.helper.postMessage({ recording: true }, HELPER);
            update();
            // Take a song that is already on from the top, so all of it is recorded.
            if (audio.currentTime > 0) audio.currentTime = 0;
        } catch (error) {
            end();
            throw error;
        }
    }

    async function toggleSuno(current) {
        if (suno.stop) return suno.stop();
        if (!suno.session) openSuno(current);
        const { session } = suno;
        if (!suno.ready || suno.helper?.closed !== false) return connectSuno();
        Object.assign(session, { step: 2, error: '' });
        showSuno('Share sound');
        session.update();
        try {
            await startSuno(session);
        } catch (error) {
            // Closing Chrome's prompt is not an error. The panel still shows the step.
            if (error.name !== 'NotAllowedError') session.error = error.message;
            session.update();
        }
    }

    function submit(current, fields) {
        // Udio uses link navigation. A fragment keeps lyrics out of request logs.
        if (current.site === 'udio.com') {
            const landing = new URL('/import', ENDPOINT);
            landing.hash = encodeURIComponent(JSON.stringify([fields]));
            window.open(landing, '_blank', 'noopener,noreferrer');
            return;
        }
        // Keep long lyrics and collection manifests out of URLs.
        const form = document.createElement('form');
        form.method = 'POST';
        form.action = ENDPOINT;
        form.target = '_blank';
        form.rel = 'noopener noreferrer';
        const payload = fields.tracks ? fields : { tracks: JSON.stringify([fields]) };
        for (const [name, value] of Object.entries({ ...payload, interactive: '1' })) {
            const field = document.createElement('input');
            field.type = 'hidden';
            field.name = name;
            field.value = value;
            form.appendChild(field);
        }
        document.body.appendChild(form);
        form.submit();
        form.remove();
    }

    function visibleButton(selector) {
        return Array.from(document.querySelectorAll(selector)).find(button =>
            !button.closest('[aria-hidden="true"]') && button.getClientRects().length);
    }

    function actionButton(current) {
        if (current.site === 'suno.com') {
            if (current.kind === 'song') {
                return document.querySelector('[data-testid="song-page-action-bar"] button[aria-label="Share"], header button[aria-label="Share"]');
            }
            // The sticky header has a second set of controls hidden above the viewport.
            return visibleButton(`main button[aria-label="Share ${current.kind}"]`);
        }
        if (FLOW_SITES.includes(current.site)) {
            if (current.kind === 'playlist') return visibleButton('button[aria-label^="Copy link to playlist"]');
            return visibleButton('[data-sentry-component="VibeUseButton"]') ||
                visibleButton('button[aria-label="Share"], header button[aria-label^="Share "]');
        }
        return Array.from(document.querySelectorAll('main button')).find(button =>
            (button.textContent.trim() === 'Share' || button.ariaLabel?.startsWith('Share ')) &&
            button.getClientRects().length);
    }

    function syncButton() {
        const current = route(location);
        const existing = document.querySelector(BUTTON);
        const anchor = current && actionButton(current);
        const legacy = anchor?.matches('[data-sentry-component="VibeUseButton"]');
        const wrapped = current?.site === 'suno.com' ? current.kind !== 'song'
            : FLOW_SITES.includes(current?.site) && anchor?.ariaLabel === 'Share';
        const container = wrapped ? anchor?.parentElement.parentElement : anchor?.parentElement;
        if (existing && existing.parentElement === container && existing.dataset.downloadExtUrl === current.canonical) return;
        existing?.remove();
        if (!container) return;

        const button = document.createElement('button');
        button.type = 'button';
        button.dataset.downloadExtButton = 'true';
        button.dataset.downloadExtUrl = current.canonical;
        button.className = legacy ? 'h-full rounded-full bg-secondary text-primary hover:bg-secondary-hover' : anchor.className;
        button.classList.remove('hxc-btn-icon-only', 'hxc-btn-square', 'aspect-square');
        button.style.cssText = 'width:auto;min-width:3rem;padding-inline:1rem;white-space:nowrap';
        if (FLOW_SITES.includes(current.site)) button.style.fontSize = '0.95rem';
        const label = current.kind === 'song' ? 'Download' : 'Download ' + current.kind;
        const isSuno = current.site === 'suno.com';
        button.textContent = isSuno ? sunoLabel(current.kind) : label;
        button.title = isSuno
            ? 'Record your own songs from this page while they play, and save them with tags and cover art'
            : 'Download audio with embedded tags and cover art';
        if (isSuno) button.addEventListener('click', () => toggleSuno(current));
        else button.addEventListener('click', async () => {
            if (route(location)?.canonical !== current.canonical) return;
            button.disabled = true;
            button.textContent = 'Loading…';
            try {
                const fields = await readFields(current);
                if (route(location)?.canonical !== current.canonical) return;
                if (debug) console.debug('[download-ext]', current, fields);
                submit(current, fields);
            } catch (error) {
                window.alert(error.message);
            } finally {
                button.textContent = label;
                button.disabled = false;
            }
        });
        if (current.kind !== 'song' && current.site === 'suno.com') container.style.flexWrap = 'wrap';
        if (current.site === 'udio.com' || legacy) anchor.after(button);
        else container.appendChild(button);
    }

    let pending = false;
    function scheduleSync() {
        if (pending) return;
        pending = true;
        requestAnimationFrame(() => {
            pending = false;
            syncButton();
        });
    }

    function start() {
        new MutationObserver(scheduleSync).observe(document.body, { childList: true, subtree: true });
        window.addEventListener('popstate', scheduleSync);
        window.addEventListener('resize', scheduleSync);
        window.navigation?.addEventListener('currententrychange', scheduleSync);
        scheduleSync();
    }

    window.addEventListener('message', receiveSuno);

    // Let React replace the server-rendered controls before inserting a child
    // it doesn't own. Flow initially renders both desktop and mobile layouts.
    const onReady = () => setTimeout(start, 750);
    if (document.readyState === 'complete') onReady();
    else window.addEventListener('load', onReady, { once: true });
})();
