"""Offline checks for the Flask helper. Run from the repository root."""
import importlib
import json
import shutil
import subprocess
import tempfile
import unittest
from io import BytesIO
from pathlib import Path
from unittest.mock import patch
from zipfile import ZipFile

from mutagen.id3 import ID3
from mutagen.mp4 import MP4
from PIL import Image
from requests import Response

service = importlib.import_module('udio-flask-webservice.udio-flask-webservice')
API = '/api/download_ext'


def song(title):
    return {'title': title, 'album': 'Test album', 'artist': 'Artist', 'year': '2026',
            'canonical': 'https://suno.com/song/id-' + title, 'lyrics': 'One\nTwo',
            'description': 'Acoustic guitar'}


def media(content=b'', status=200):
    response = Response()
    response.url = 'https://cdn.example/track'
    response.status_code = status
    response.raw = BytesIO(content)
    return response


class TestDownloads(unittest.TestCase):
    def setUp(self):
        self.client = service.app.test_client()

    def test_api_contract(self):
        self.assertEqual(self.client.get(API).status_code, 400)
        for payload in ({'tracks': []}, {'tracks': [song('One'), song('Two')]},
                        {'tracks': 'incomplete'}, {'alternate_audio_urls': 'bad'}):
            self.assertEqual(self.client.post(API, json=payload).status_code, 400)
        response = self.client.post(API, data={
            'interactive': '1', 'tracks': json.dumps([song('A < B & C')])})
        self.assertEqual(response.status_code, 400)
        self.assertIn(b'A - B &amp; C', response.data)
        self.assertNotIn(b'<form', response.data)

    def test_denied_audio_returns_http_status_without_media_url(self):
        with patch.object(service.requests, 'get', return_value=media(status=403)):
            response = self.client.post(API, data={
                **song('First'), 'interactive': '1', 'mp3_url': 'https://cdn.example/song.mp3'})
        self.assertEqual(response.status_code, 502)
        self.assertIn(b'HTTP 403', response.data)
        self.assertNotIn(b'cdn.example', response.data)
        self.assertNotIn('Content-Disposition', response.headers)

    def test_media_label_alone_is_insufficient(self):
        source = media(b'not an audio recording')
        source.headers['Content-Type'] = 'audio/mp4'
        with patch.object(service.requests, 'get', return_value=source):
            response = self.client.post(API, json={'audio_url': 'https://cdn.example/song.m4a'})
        self.assertEqual(response.status_code, 422)
        self.assertNotIn('Content-Disposition', response.headers)

    def test_no_empty_archive_if_all_tracks_fail(self):
        tracks = [song('Missing'), dict(song('Denied'), mp3_url='https://cdn.example/denied')]
        with patch.object(service.requests, 'get', return_value=media(status=403)):
            response = self.client.post(API, json={'collection': 'Mix', 'tracks': tracks})
        self.assertEqual(response.status_code, 422)
        self.assertIn('2 tracks', response.json['error'])
        self.assertNotIn('Content-Disposition', response.headers)

    @unittest.skipUnless(shutil.which('ffmpeg'), 'FFmpeg needed to generate original audio samples')
    @patch.object(service, 'MUSIC_CLASSIFIER_AVAILABLE', False)
    def test_direct_and_batch_tagging(self):
        with tempfile.TemporaryDirectory() as folder:
            mp3, m4a = Path(folder, 'One.mp3'), Path(folder, 'Two.m4a')
            for path in (mp3, m4a):
                subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i',
                                'sine=frequency=440:duration=1', str(path)], check=True)
            cover = BytesIO()
            Image.new('RGB', (32, 24), 'red').save(cover, 'PNG')
            files = {'https://cdn.example/1': mp3.read_bytes(),
                     'https://cdn.example/2.m4a?version=1': m4a.read_bytes(),
                     'https://cdn.example/image': cover.getvalue()}

        def fetch(url, **kwargs):
            if url == 'https://cdn.example/denied':
                return media(status=403)
            if url == 'https://cdn.example/invalid':
                return media(b'Unusable first source')
            if url == 'https://cdn.example/truncated':
                return media(files['https://cdn.example/2.m4a?version=1'][:2048])
            return media(files[url])

        with patch.object(service.requests, 'get', side_effect=fetch) as get:
            with self.client.get(API, query_string={
                    **song('Two'), 'mp3_url': 'https://cdn.example/2.m4a?version=1'}) as direct:
                self.assertEqual(direct.mimetype, 'audio/mp4')
                self.assertEqual(MP4(BytesIO(direct.data))['\xa9nam'], ['Two'])

            with self.client.post(API, json={
                    **song('One'), 'mp3_url': 'https://cdn.example/truncated',
                    'alternate_audio_urls': ['https://cdn.example/1']}) as retry:
                self.assertEqual(retry.mimetype, 'audio/mpeg')
                self.assertEqual(str(ID3(BytesIO(retry.data))['TIT2']), 'One')

            tracks = [
                dict(song('One'), mp3_url='https://cdn.example/invalid',
                     alternate_audio_urls=['https://cdn.example/invalid', 'https://cdn.example/1'],
                     image_url='https://cdn.example/image'),
                dict(song('Missing'), mp3_url='https://cdn.example/denied'),
                dict(song('Two'), audio_url='https://cdn.example/2.m4a?version=1',
                     image_url='https://cdn.example/image')
            ]
            get.reset_mock()
            with self.client.post(API, data={
                    'collection': '../Test album', 'tracks': json.dumps(tracks), 'interactive': '1'
            }) as response:
                self.assertEqual(response.mimetype, 'application/zip')
                self.assertEqual([call.args[0] for call in get.call_args_list[:2]],
                                 ['https://cdn.example/invalid', 'https://cdn.example/1'])
                with ZipFile(BytesIO(response.data)) as archive:
                    self.assertEqual(archive.namelist(), ['01 - Artist - One.mp3', '03 - Artist - Two.m4a',
                                                         'Skipped tracks.txt'])
                    report = archive.read('Skipped tracks.txt')
                    self.assertIn(b'02 - Artist - Missing', report)
                    self.assertIn(b'HTTP 403', report)
                    first = ID3(BytesIO(archive.read(archive.namelist()[0])))
                    second = MP4(BytesIO(archive.read(archive.namelist()[1])))
                    self.assertEqual(list(map(int, str(first['TRCK']).split('/'))), [1, 3])
                    self.assertEqual(str(first['TALB']), 'Test album')
                    self.assertEqual(len(first.getall('APIC')), 2)
                    self.assertIn('Acoustic guitar', [str(tag) for tag in first.getall('COMM')])
                    self.assertEqual(second['trkn'], [(3, 3)])
                    self.assertEqual(second['\xa9lyr'], ['One\nTwo'])
                    self.assertEqual(second['desc'], ['Acoustic guitar'])
                    self.assertEqual(second['\xa9url'], [song('Two')['canonical']])
                    self.assertEqual(len(second['covr']), 2)


LOCAL = {'Origin': 'http://localhost'}


class TestRecordings(unittest.TestCase):
    def setUp(self):
        self.client = service.app.test_client()

    def post(self, track, audio=b'', headers=LOCAL):
        return self.client.post('/api/recording', headers=headers, data={
            'track': json.dumps(track), 'audio': (BytesIO(audio), 'song.webm')})

    def test_only_the_helper_window_can_save_files(self):
        for headers in ({}, {'Origin': 'https://suno.com'}, {'Origin': 'null'},
                        {'Origin': 'http://evil.example', 'Host': 'evil.example'}):
            self.assertEqual(self.post({}, headers=headers).status_code, 403, headers)

    def test_helper_window_only_listens_to_suno(self):
        page = self.client.get('/suno')
        self.assertEqual(page.status_code, 200)
        self.assertIn(b"['https://suno.com', 'https://www.suno.com']", page.data)

    def test_window_names_the_folders_before_recording(self):
        root = Path('music', 'Suno')
        with patch.object(service, 'RECORDINGS', root):
            self.assertIn(str(root).encode(), self.client.get('/suno').data)
            ask = lambda albums, headers=LOCAL: self.client.post(
                '/api/recording-folders', headers=headers, json={'albums': albums})
            self.assertEqual(ask(['A/B', 'Mix', 'A/B']).json, {'folders': [str(root / 'A-B'), str(root / 'Mix')]})
            self.assertEqual(ask(['Mix'], {'Origin': 'https://suno.com'}).status_code, 403)
            for bad in (None, 'Mix', [1]):
                self.assertEqual(ask(bad).status_code, 400)
        self.assertFalse(root.exists())

    def test_damaged_artwork_is_left_out(self):
        damaged = b'\x89PNG\r\n\x1a\n' + bytes(64)
        with self.assertLogs(level='ERROR'):
            self.assertEqual(service.build_cover_art_variants(damaged), (None, None))

    def test_incomplete_details_are_rejected(self):
        good = {'title': 'One', 'lead': 0, 'duration': 1, 'volume': 1}
        for change in ({'title': ''}, {'lead': -1}, {'duration': 0}, {'volume': 0}, {'volume': '1'},
                       {'duration': float('nan')}, {'track_number': 0},
                       {'track_number': 3, 'track_total': 2}, {'track_number': 3, 'track_total': '9'}):
            response = self.post({**good, **change})
            self.assertEqual((response.status_code, response.json['error']), (400, 'Invalid recording details.'))

    @unittest.skipUnless(shutil.which('ffmpeg'), 'FFmpeg needed')
    @patch.object(service, 'MUSIC_CLASSIFIER_AVAILABLE', False)
    def test_recording_is_trimmed_levelled_tagged_and_never_overwritten(self):
        # The end of the previous song, a gap, two seconds of this song, then the next one.
        with tempfile.TemporaryDirectory() as folder, patch.object(service, 'RECORDINGS', Path(folder)):
            source = Path(folder, 'source.mka')
            subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i',
                            "aevalsrc='0.05*sin(2*PI*440*t)*(lt(t,0.1)+between(t,0.5,2.5)+gt(t,2.9))':s=48000:d=3.5",
                            '-c:a', 'pcm_f32le', str(source)], check=True)
            art = {}
            for name, colour in (('song', 'red'), ('album', 'blue')):
                image = BytesIO()
                Image.new('RGB', (40, 40), colour).save(image, 'PNG')
                art[f'https://cdn.example/{name}'] = image.getvalue()
            track = {**song('One'), 'album': 'A/B', 'track_number': 2, 'track_total': 9, 'genre': 'Swing',
                     'image_url': 'https://cdn.example/song', 'album_image_url': 'https://cdn.example/album', 'lead': 0.4, 'duration': 2, 'volume': 0.1}
            with patch.object(service.requests, 'get', side_effect=lambda url, **_: media(art[url])):
                first = self.post(track, source.read_bytes())
                second = self.post(track, source.read_bytes())
            self.assertEqual((first.status_code, second.status_code), (200, 200), first.data)
            self.assertEqual(first.json['genre'], 'Swing')
            announced = self.client.post('/api/recording-folders', headers=LOCAL, json={'albums': ['A/B']}).json
            self.assertEqual(str(Path(first.json['saved']).parent), announced['folders'][0])
            names = sorted(str(path.relative_to(folder)) for path in Path(folder).rglob('*.mp3'))
            self.assertEqual(names, [str(Path('A-B', '02 - Artist - One (2).mp3')), str(Path('A-B', '02 - Artist - One.mp3'))])
            saved = Path(folder, 'A-B', '02 - Artist - One.mp3')
            self.assertAlmostEqual(service.MP3(saved).info.length, 2, delta=0.3)
            tags = ID3(saved)
            self.assertEqual((str(tags['TIT2']), str(tags['TALB'])), ('One', 'A/B'))
            self.assertEqual(list(map(int, str(tags['TRCK']).split('/'))), [2, 9])
            # Each song keeps its own picture. Players that show one per album use folder.jpg.
            pictures = tags.getall('APIC')
            self.assertEqual([int(picture.type) for picture in pictures], [3])
            red, _, blue = Image.open(BytesIO(pictures[0].data)).convert('RGB').getpixel((20, 20))
            self.assertGreater(red, blue)
            red, _, blue = Image.open(Path(folder, 'A-B', 'folder.jpg')).convert('RGB').getpixel((20, 20))
            self.assertGreater(blue, red)
            level = subprocess.run(['ffmpeg', '-i', str(saved), '-af', 'volumedetect', '-f', 'null', '-'],
                                   capture_output=True, text=True).stderr
            self.assertIn('max_volume: -6.', level)  # 0.05 recorded at 10% volume is 0.5


if __name__ == '__main__':
    unittest.main()
