# Music downloader and metadata helper

[`udio-download_ext-button.user.js`](udio-download_ext-button.user.js) adds a download button to the following pages. The table shows where the userscript can read track information. Audio availability varies by track.

| Site | Songs | Albums | Playlists |
| --- | --- | --- | --- |
| Suno | Records your own songs, see [Suno](#suno) | Same | Same |
| Udio | Yes | | |
| Flow Music (`flowmusic.app` and `www.flowmusic.app`) | Yes | | Yes |
| Riffusion | Yes | | Follow redirects to Flow Music |

## Setup

1. Install the helper's existing Python requirements from the repository root with `python -m pip install -r udio-flask-webservice/requirements.txt`.
2. Run `python -m udio-flask-webservice` from the repository root. The helper listens on [localhost port 5001](http://localhost:5001/) so the YouTube downloader can use port 5000.
3. [Install or update the combined userscript](http://localhost:5001/udio-download_ext-button.user.js) in Tampermonkey. Its original Udio and Flow Music name is preserved for upgrades. Disable the old standalone Riffusion script if you have it installed.
4. Reload any open song or collection pages. Click **Download** or **Download playlist** (on Suno, **Record**). Allow the local helper to open in a new tab if prompted.

## What gets saved

The button reads the track's embedded page data, media URLs and metadata. It works independently of the site's download menu. The local helper tries the supplied files in order, checks the audio format and automatically tags each MP3 or M4A with the available title, artist, album, year, description, lyrics, source URL and artwork.

A collection downloads as one ZIP with numbered filenames and embedded track numbers in the original order. Playlist entries retain their individual artists. If some audio is unavailable, `Skipped tracks.txt` lists the missing tracks and reasons. If no audio is available, the helper displays an error.

Some Udio URLs return HTTP 403. The helper does not decode protected streams.

FFmpeg and FFprobe are used for video cover fallback. Genre detection for remote audio uses the optional [music classifier](../common/music_style_classifier.py) when available. Model startup and processing large playlists can take time.

## Suno

Suno's page data holds no readable audio file: its links are placeholders or scrambled streams, which this tool does not decode. Instead, the script records the sound of the tab while your songs play, using Chrome's own tab sharing. It only records songs that you made.

1. Click **Record**, **Record album** or **Record playlist**. A panel opens in the corner of the page and guides you through the steps. A small helper window opens too. It shows the folder your songs will be saved in, the album, and the details of each song that end up in its tags. Allow popups for Suno if Chrome blocks it, and keep the window open.
2. Click **Share sound** in the panel or on the page, then share the tab with **Also share tab audio** turned on.
3. Play your songs in any order, or let Suno play the next one. A song that is already playing starts again from the top, so that all of it is recorded.
Recording stops after the last one.

While recording, the panel shows what is happening: the current song and position, the sound level, each song's state, the number of songs saved, the time left and the folder. If a song won't be saved, it says why and offers to restart it. **Stop recording** ends the session and discards the song that is playing.

Songs are saved as MP3 in `Music/Suno/<album>` in your home folder, with track number and total, album, year, genre, description, lyrics and the song's own artwork. The album cover is saved next to them as `folder.jpg`, for players that show one picture per album. An existing file is never replaced; a second take gets a number.

When you record a playlist, songs that are on an album are saved with that album. Songs without one are saved as if the playlist were their album, with its name, cover and order.

- Recording runs in real time. You can use other tabs meanwhile.
- A song is only saved if it plays from start to end. Skipping, seeking or changing the volume in Suno's player discards it. Play it again to record it. Pausing is fine, and so is changing the system volume.
- The result is a new MP3 of what you hear, not Suno's original file.
- Suno's [terms](https://suno.com/terms) allow commercial use only for songs downloaded through Suno. Treat recordings as personal copies.

## API

`GET` or `POST /api/download_ext` accepts query parameters, form data or a JSON body. Existing single-song callers can supply `audio_url` or `mp3_url`. Song objects may include an ordered `alternate_audio_urls` array. Optional fields include `image_url`, `video_url`, `title`, `artist`, `album`, `genre`, `year`, `canonical`, `description` and `lyrics`.

For collections, POST `collection` and an ordered `tracks` array of song objects. Send the array as JSON text when using a form. Set `interactive=1` to display an HTML page on download failure. API clients receive a JSON error by default.

## Tests

Run from the repository root. The audio round-trip test uses FFmpeg when installed.

```sh
node --test udio-flask-webservice/tests/userscript.test.js
python -m unittest discover -s udio-flask-webservice/tests
```
