import json
import logging
import math
import re
import shutil
import subprocess
import sys
import tempfile
from io import BytesIO
from pathlib import Path
from urllib.parse import urlsplit
from zipfile import ZipFile

import magic
import requests
from flask import Flask, jsonify, render_template, render_template_string, request, send_file
from mutagen import MutagenError
from mutagen.mp3 import MP3
from mutagen.mp4 import MP4
from PIL import Image

try:
    from .audio_metadata import AudioMetadata, get_metadata_writer
except ImportError:
    from audio_metadata import AudioMetadata, get_metadata_writer

logging.basicConfig(level=logging.WARN, format='%(asctime)s - %(levelname)s - %(message)s')
logging.getLogger("eyed3").setLevel(logging.ERROR)

# --- Import the music genre classifier ---
try:
    # common/ lives at repo root (not moved into this tool's folder)
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
    from common.music_style_classifier import get_music_genre
    MUSIC_CLASSIFIER_AVAILABLE = True
    logging.info("Successfully imported common.music_style_classifier.")
except ImportError as e:
    logging.warning(f"Could not import common.music_style_classifier: {e}. Genre auto-detection will be disabled.")
    MUSIC_CLASSIFIER_AVAILABLE = False

app = Flask(__name__, template_folder=str(Path(__file__).with_name('templates')))
# A playlist's JSON field can include hundreds of full lyrics.
app.config['MAX_FORM_MEMORY_SIZE'] = 16 * 1024 * 1024


RECORDINGS = Path.home() / 'Music' / 'Suno'


@app.route('/', methods=['GET'])
def home():
    return render_template_string('''
        <!DOCTYPE html>
        <html>
        <head>
            <title>Audio downloader with external metadata</title>
        </head>
        <body>
            <h1>Audio downloader with external metadata</h1>
            <p><a href="/udio-download_ext-button.user.js">Install the Suno, Udio, Flow Music and Riffusion userscript</a></p>
            <form action="/api/download_ext" method="post">
                <input type="text" name="audio_url" placeholder="Enter Audio URL (MP3 or M4A)" required /><br/>
                <input type="text" name="image_url" placeholder="Enter Cover Image URL" /><br/>
                <input type="text" name="title" placeholder="Enter title" /><br/>
                <input type="text" name="artist" placeholder="Enter artist" /><br/>
                <input type="text" name="album" placeholder="Enter album" /><br/>
                <input type="text" name="genre" placeholder="Enter genre" /><br/>
                <input type="text" name="year" placeholder="Enter year" /><br/>
                <input type="submit" value="Download">
            </form>
        </body>
        </html>
    ''')


@app.get('/udio-download_ext-button.user.js')
def userscript():
    return send_file(Path(__file__).with_name('udio-download_ext-button.user.js'),
                     mimetype='application/javascript', max_age=0)


@app.get('/import')
def import_song():
    """Receive the song in a URL fragment and submit it locally as form data."""
    return render_template_string('''
        <!doctype html>
        <meta charset="utf-8">
        <title>Preparing song</title>
        <form action="/api/download_ext" method="post">
            <input type="hidden" name="interactive" value="1">
            <input type="hidden" name="tracks">
        </form>
        <p>Preparing song… You can close this tab once the download starts.</p>
        <script>
            const form = document.forms[0];
            form.elements.tracks.value = decodeURIComponent(location.hash.slice(1));
            history.replaceState(null, '', location.pathname);
            form.submit();
        </script>
    ''')


def convert_to_jpeg(image_data: bytes) -> bytes:
    """Convert image data to JPEG format."""
    try:
        # Open the image from bytes
        img = Image.open(BytesIO(image_data))
        # Convert to RGB if necessary (e.g., for PNG with transparency)
        if img.mode in ('RGBA', 'LA') or (img.mode == 'P' and 'transparency' in img.info):
            background = Image.new('RGB', img.size, (255, 255, 255))
            background.paste(img, mask=img.convert('RGBA').split()[-1])
            img = background
        elif img.mode != 'RGB':
            img = img.convert('RGB')
        
        # Save as JPEG
        output = BytesIO()
        img.save(output, format='JPEG', quality=95)
        return output.getvalue()
    except Exception as e:
        logging.error(f"Error converting image to JPEG: {e}", exc_info=True)
        return image_data  # Return original data if conversion fails

def crop_cover_to_square_jpeg(image_data: bytes) -> bytes:
    try:
        img = Image.open(BytesIO(image_data))
        if img.mode in ('RGBA', 'LA') or (img.mode == 'P' and 'transparency' in img.info):
            background = Image.new('RGB', img.size, (255, 255, 255))
            background.paste(img, mask=img.convert('RGBA').split()[-1])
            img = background
        elif img.mode != 'RGB':
            img = img.convert('RGB')

        edge = min(img.width, img.height)
        left = (img.width - edge) // 2
        top = (img.height - edge) // 2
        cropped = img.crop((left, top, left + edge, top + edge))

        output = BytesIO()
        cropped.save(output, format='JPEG', quality=95)
        return output.getvalue()
    except Exception as error:
        logging.error(f"Error cropping cover image to square JPEG: {error}", exc_info=True)
        return convert_to_jpeg(image_data)

def build_cover_art_variants(image_data: bytes | None) -> tuple[bytes | None, bytes | None]:
    if not image_data:
        return None, None

    original_cover = convert_to_jpeg(image_data)
    try:
        with Image.open(BytesIO(original_cover)) as image:
            square = image.width == image.height
    except OSError:
        return None, None
    if square:
        return original_cover, None  # A second copy would only add size.
    cropped_cover = crop_cover_to_square_jpeg(original_cover)
    return cropped_cover, original_cover

def get_video_duration_seconds(video_url: str) -> float | None:
    try:
        command = [
            'ffprobe',
            '-v', 'error',
            '-show_entries', 'format=duration',
            '-of', 'json',
            video_url
        ]
        result = subprocess.run(command, capture_output=True, check=True, text=True)
        payload = json.loads(result.stdout)
        duration_value = payload.get('format', {}).get('duration')
        if duration_value is None:
            return None
        duration = float(duration_value)
        return duration if duration > 0 else None
    except Exception as error:
        logging.warning(f"Error probing video duration for cover extraction: {error}")
        return None

def extract_video_frame_to_jpeg(video_url: str) -> bytes | None:
    """Extract a JPEG frame from a video URL using ffmpeg."""
    if not video_url:
        return None

    try:
        duration = get_video_duration_seconds(video_url)
        if duration is None:
            seek_seconds = 0.5
        else:
            seek_seconds = min(max(duration / 2, 0.5), max(duration - 0.25, 0.5))

        command = [
            'ffmpeg',
            '-y',
            '-ss', f'{seek_seconds:.3f}',
            '-i', video_url,
            '-frames:v', '1',
            '-f', 'image2pipe',
            '-vcodec', 'mjpeg',
            'pipe:1'
        ]
        result = subprocess.run(command, capture_output=True, check=True)
        if not result.stdout:
            logging.warning("ffmpeg returned no frame data for video cover extraction.")
            return None
        logging.info(f"Successfully extracted JPEG frame from video URL at {seek_seconds:.3f}s.")
        return result.stdout
    except Exception as error:
        logging.warning(f"Error extracting cover art from video URL: {error}")
        return None


def safe_name(name):
    """Keep downloads valid on Windows and prevent paths inside the ZIP."""
    text = re.sub(r'[\\/:*?"<>|\x00-\x1f]', '-', name or '').strip(' .')
    text = text[:160].rstrip(' .') or 'Untitled'
    if re.fullmatch(r'CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9]', text.split('.')[0], re.I):
        return '_' + text
    return text


def song_name(track):
    return safe_name(' - '.join(filter(None, (track.get('artist'), track.get('title')))))


def get_cover(track):
    url = track.get('image_url')
    if url:
        try:
            response = requests.get(url, timeout=30)
            response.raise_for_status()
            if magic.from_buffer(response.content, mime=True).startswith('image/'):
                return response.content
        except (requests.RequestException, magic.MagicException) as error:
            logging.warning("Cover unavailable: %s", error)
    video = track.get('video_url')
    if video and video.startswith(('https://', 'http://')):
        return extract_video_frame_to_jpeg(video)
    return None


class AudioUnavailable(Exception):
    """Report a track failure without disclosing its source URL."""

    def __init__(self, message, status=422):
        super().__init__(message)
        self.status = status


def download_audio(track, directory):
    """Try this track's published files in order, and stop at the first audio file."""
    urls = [track.get('audio_url'), track.get('mp3_url'), *track.get('alternate_audio_urls', [])]
    sources = dict.fromkeys(url for url in urls if url and url.startswith(('https://', 'http://')))
    if not sources:
        raise AudioUnavailable('The page supplied no audio file for this song.', 400)

    for url in sources:
        try:
            with requests.get(url, timeout=60, stream=True) as response:
                response.raise_for_status()
                # Reject error pages and unusable streams before fetching the rest.
                chunks = response.iter_content(chunk_size=8192)
                first = next(chunks, b'')
                mime = magic.from_buffer(first, mime=True) if first else ''
                if mime == 'audio/mpeg':
                    extension, reader = '.mp3', MP3
                elif mime in ('audio/mp4', 'audio/x-m4a', 'application/mp4'):
                    extension, reader = '.m4a', MP4
                else:
                    failure = AudioUnavailable('The site returned data that is not a usable MP3 or M4A file.')
                    continue
                path = Path(directory) / ('track' + extension)
                with path.open('wb') as output:
                    output.write(first)
                    for chunk in chunks:
                        output.write(chunk)
                # A truncated file can have a valid header but no audio stream.
                # Parse the stream before choosing a source and running the classifier.
                if reader(path).info.length <= 0:
                    failure = AudioUnavailable('The audio stream has no duration.')
                    continue
                return path
        except (MutagenError, magic.MagicException):
            failure = AudioUnavailable('The site supplied a damaged or unreadable audio file.')
        except requests.RequestException as error:
            status = f' (HTTP {error.response.status_code})' if error.response is not None else ''
            failure = AudioUnavailable(f'The site did not deliver the audio{status}.', 502)
    raise failure


def prepare_track(track, directory, number=None, total=None):
    return tag_track(download_audio(track, directory), track, number, total)


def tag_track(path, track, number=None, total=None):
    genre = track.get('genre')
    if MUSIC_CLASSIFIER_AVAILABLE:
        try:
            genre = get_music_genre(str(path)) or genre
        except Exception as error:
            logging.warning("Genre classification failed: %s", error)

    track['genre'] = genre  # The recorder window shows what was detected.
    year = str(track.get('year') or '')
    cover, original = build_cover_art_variants(get_cover(track))
    metadata = AudioMetadata(
        title=track.get('title'), artist=track.get('artist'), album=track.get('album'),
        year=int(year) if re.fullmatch(r'\d{4}', year) else None,
        genre=genre, lyrics=track.get('lyrics'), description=track.get('description'),
        canonical_url=track.get('canonical'), cover_art=cover, secondary_cover_art=original,
        track_number=number, track_total=total
    )
    try:
        get_metadata_writer(str(path)).write_metadata(str(path), metadata)
    except Exception as error:
        logging.exception("Could not write audio tags")
        raise AudioUnavailable('The audio could not be tagged.', 500) from error
    return path


def attachment(stream, filename, mime):
    stream.seek(0)
    response = send_file(stream, as_attachment=True, download_name=filename, mimetype=mime,
                         conditional=False, etag=False, max_age=0)
    response.headers['Cache-Control'] = 'no-store, private'
    return response


def make_bundle(tracks, name, directory):
    """Preserve the source track numbers even if individual songs are unavailable."""
    output = tempfile.TemporaryFile()
    skipped = []
    width = max(2, len(str(len(tracks))))
    try:
        with ZipFile(output, 'w') as archive:
            for number, track in enumerate(tracks, 1):
                base = f'{number:0{width}} - {song_name(track)}'
                try:
                    path = prepare_track(track, directory, number, len(tracks))
                except AudioUnavailable as error:
                    skipped.append(f'{base} — {error}')
                    continue
                archive.write(path, base + path.suffix)
                path.unlink()

            if len(skipped) == len(tracks):
                raise AudioUnavailable(f'No audio could be downloaded for any of the {len(tracks)} tracks. '
                                       f'First failure: {skipped[0]}')
            if skipped:
                archive.writestr('Skipped tracks.txt', '\n'.join(skipped) + '\n')
        return attachment(output, safe_name(name) + '.zip', 'application/zip')
    except Exception:
        output.close()
        raise


@app.route('/api/download_ext', methods=['POST', 'GET'])
def download_ext():
    if request.is_json:
        data = request.json
    else:
        data = (request.form if request.method == 'POST' else request.args).to_dict()
    if not isinstance(data, dict):
        return jsonify(error='Expected a song or collection.'), 400
    collection = data.get('collection')
    tracks = data.get('tracks', [data])
    if isinstance(tracks, str):
        try:
            tracks = json.loads(tracks)
        except ValueError:
            return jsonify(error='Invalid track list.'), 400
    if (not isinstance(tracks, list) or not tracks
            or not all(isinstance(t, dict) for t in tracks)
            or (len(tracks) > 1 and not collection)
            or (collection is not None and not isinstance(collection, str))):
        return jsonify(error='Expected one song or a named collection.'), 400
    for track in tracks:
        extra = track.get('alternate_audio_urls', [])
        if (not isinstance(extra, list) or not all(isinstance(u, str) for u in extra)
                or not all(isinstance(track.get(k) or '', str) for k in ('audio_url', 'mp3_url'))):
            return jsonify(error='Invalid audio URLs.'), 400

    try:
        with tempfile.TemporaryDirectory() as directory:
            if collection:
                return make_bundle(tracks, collection, directory)
            path = prepare_track(tracks[0], directory)
            mime = 'audio/mp4' if path.suffix == '.m4a' else 'audio/mpeg'
            return attachment(BytesIO(path.read_bytes()), song_name(tracks[0]) + path.suffix, mime)
    except AudioUnavailable as error:
        if data.get('interactive') == '1':
            return render_template('download_error.html', title=collection or song_name(tracks[0]),
                                   message=str(error)), error.status, {'Cache-Control': 'no-store'}
        return jsonify(error=str(error)), error.status


def is_number(value, low, high=math.inf):
    return type(value) in (int, float) and math.isfinite(value) and low <= value <= high


def album_folder(album):
    return RECORDINGS / safe_name(album or 'Suno')


def new_file(track, number):
    """Keep every take, because Suno often gives two songs the same title."""
    folder = album_folder(track.get('album'))
    folder.mkdir(parents=True, exist_ok=True)
    base = (f'{number:02} - ' if number else '') + song_name(track)
    path, copy = folder / (base + '.mp3'), 2
    while path.exists():
        path, copy = folder / f'{base} ({copy}).mp3', copy + 1
    return path


def save_album_cover(path, url):
    """Many players show one picture per album, and use the first song's unless they find this file."""
    cover = None if path.exists() else get_cover({'image_url': url})
    if cover:
        path.write_bytes(convert_to_jpeg(cover))


@app.get('/suno')
def suno_window():
    """Receive recordings from a Suno page. Ad blockers stop it from calling this helper itself."""
    return render_template('suno.html', root=str(RECORDINGS))


def from_helper_window():
    origin = request.headers.get('Origin', '')
    return origin == request.host_url.rstrip('/') and urlsplit(origin).hostname in ('localhost', '127.0.0.1')


@app.post('/api/recording-folders')
def recording_folders():
    """Say where the songs of these albums will be saved, without creating anything."""
    if not from_helper_window():
        return {'error': 'Only the helper window can ask for folders.'}, 403
    albums = request.get_json().get('albums')
    if not isinstance(albums, list) or not all(isinstance(album, str) for album in albums):
        return {'error': 'Invalid albums.'}, 400
    return {'folders': list(dict.fromkeys(str(album_folder(album)) for album in albums))}


@app.post('/api/recording')
def save_recording():
    """Trim, level and tag a song that the userscript recorded on a Suno page."""
    if not from_helper_window():
        return {'error': 'Only the helper window can save recordings.'}, 403
    try:
        track = json.loads(request.form['track'])
        audio = request.files['audio']
        number, total = track.get('track_number'), track.get('track_total')
        valid = (isinstance(track.get('title'), str) and track['title']
                 and is_number(track.get('lead'), 0) and is_number(track.get('duration'), 0.1, 3600)
                 and is_number(track.get('volume'), 0.001, 1)
                 and (number is None or (type(number) is int and number > 0))
                 and (total is None or (type(total) is int and total >= (number or 1))))
    except (KeyError, ValueError, AttributeError):
        valid = False
    if not valid:
        return {'error': 'Invalid recording details.'}, 400

    with tempfile.TemporaryDirectory() as directory:
        source, output = Path(directory, 'source.webm'), Path(directory, 'song.mp3')
        audio.save(source)
        # The lead can hold the end of the previous song. What follows it is exact
        # silence until this song starts, so removing that gives a clean first note.
        filters = (f"atrim=start={track['lead']:.3f},silenceremove=start_periods=1:start_threshold=-90dB,"
                   f"asetpts=PTS-STARTPTS,atrim=duration={track['duration'] + 0.1:.3f},volume={1 / track['volume']:.4f}")
        try:
            subprocess.run(['ffmpeg', '-v', 'error', '-y', '-i', str(source), '-af', filters,
                            '-c:a', 'libmp3lame', '-q:a', '0', str(output)], capture_output=True, check=True)
            if MP3(output).info.length < track['duration'] - 2:
                return {'error': 'The recording is shorter than the song.'}, 422
            tag_track(output, track, number, total)
        except FileNotFoundError:
            return {'error': 'FFmpeg is not installed.'}, 500
        except (subprocess.CalledProcessError, MutagenError):
            logging.exception('Could not convert a recording')
            return {'error': 'The recording could not be converted.'}, 422
        except AudioUnavailable as error:
            return {'error': str(error)}, error.status
        path = new_file(track, number)
        shutil.move(output, path)
        save_album_cover(path.with_name('folder.jpg'), track.get('album_image_url'))
    return {'saved': str(path), 'genre': track.get('genre')}, 200


if __name__ == '__main__':
    app.run(host='127.0.0.1', port=5001)
