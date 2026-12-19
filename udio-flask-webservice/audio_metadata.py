from dataclasses import dataclass
from abc import ABC, abstractmethod
import logging
import eyed3
from mutagen.mp4 import MP4, MP4Cover
from typing import Optional

@dataclass
class AudioMetadata:
    """Container for all possible audio metadata"""
    title: Optional[str] = None
    artist: Optional[str] = None
    album: Optional[str] = None
    genre: Optional[str] = None
    year: Optional[int] = None
    lyrics: Optional[str] = None
    canonical_url: Optional[str] = None
    cover_art: Optional[bytes] = None
    secondary_cover_art: Optional[bytes] = None
    track_number: Optional[int] = None
    track_total: Optional[int] = None
    description: Optional[str] = None

class AudioMetadataWriter(ABC):
    """Abstract base class for audio metadata writers"""
    @abstractmethod
    def write_metadata(self, filepath: str, metadata: AudioMetadata) -> None:
        pass

class MP3MetadataWriter(AudioMetadataWriter):
    def write_metadata(self, filepath: str, metadata: AudioMetadata) -> None:
        audio = eyed3.load(filepath)
        if audio is None:
            raise ValueError("Failed to load MP3 file")

        if audio.tag is None:
            audio.initTag(version=eyed3.id3.ID3_V2_3)

        # Set basic metadata
        if metadata.title:
            audio.tag.title = metadata.title
        if metadata.artist:
            audio.tag.artist = metadata.artist
        if metadata.album:
            audio.tag.album = metadata.album
        if metadata.track_number:
            audio.tag.track_num = (metadata.track_number, metadata.track_total)
        if metadata.genre:
            audio.tag.genre = metadata.genre

        # Set year
        if metadata.year:
            try:
                audio.tag.recording_date = eyed3.core.Date(metadata.year)
            except ValueError:
                logging.warning(f"Invalid year: {metadata.year}")

        # Set canonical URL in both URL frame and comments
        if metadata.canonical_url:
            audio.tag.audio_file_url = metadata.canonical_url
            audio.tag.comments.set(metadata.canonical_url, description=u"SOURCE_URL")
        if metadata.description:
            audio.tag.comments.set(metadata.description, description="DESCRIPTION")

        # Set lyrics
        if metadata.lyrics:
            try:
                audio.tag.lyrics.set(metadata.lyrics, description=u"", lang=b"eng")
            except Exception as e:
                logging.error(f"Error setting lyrics: {e}")

        if metadata.cover_art or metadata.secondary_cover_art:
            for image in list(audio.tag.images):
                audio.tag.images.remove(image.description)

        if metadata.cover_art:
            audio.tag.images.set(
                eyed3.id3.frames.ImageFrame.FRONT_COVER,
                metadata.cover_art,
                'image/jpeg',
                u'Cover'
            )

        if metadata.secondary_cover_art:
            audio.tag.images.set(
                eyed3.id3.frames.ImageFrame.OTHER,
                metadata.secondary_cover_art,
                'image/jpeg',
                u'Original Cover'
            )

        # Save changes
        audio.tag.save(version=eyed3.id3.ID3_V2_3, encoding='utf-8')

class M4AMetadataWriter(AudioMetadataWriter):
    def write_metadata(self, filepath: str, metadata: AudioMetadata) -> None:
        audio = MP4(filepath)

        # Set basic metadata
        if metadata.title:
            audio['\xa9nam'] = [metadata.title]
        if metadata.artist:
            audio['\xa9ART'] = [metadata.artist]
        if metadata.album:
            audio['\xa9alb'] = [metadata.album]
        if metadata.track_number:
            audio['trkn'] = [(metadata.track_number, metadata.track_total or 0)]
        if metadata.genre:
            audio['\xa9gen'] = [metadata.genre]

        # Set year
        if metadata.year:
            audio['\xa9day'] = [str(metadata.year)]

        # Set lyrics
        if metadata.lyrics:
            audio['\xa9lyr'] = [metadata.lyrics]
        if metadata.description:
            audio['desc'] = [metadata.description]

        # Set canonical URL in both URL tag and comments
        if metadata.canonical_url:
            audio['\xa9url'] = [metadata.canonical_url]  # Standard URL tag
            audio['\xa9cmt'] = [metadata.canonical_url]  # Comments field

        # Replace existing cover art deterministically so downloaded files do not
        # retain stale artwork when cover extraction fails or changes.
        if 'covr' in audio:
            del audio['covr']

        covers = []
        if metadata.cover_art:
            covers.append(MP4Cover(metadata.cover_art, imageformat=MP4Cover.FORMAT_JPEG))
        if metadata.secondary_cover_art:
            covers.append(MP4Cover(metadata.secondary_cover_art, imageformat=MP4Cover.FORMAT_JPEG))
        if covers:
            audio['covr'] = covers

        audio.save()

def get_metadata_writer(file_path: str) -> AudioMetadataWriter:
    """Factory function to get the appropriate metadata writer"""
    if file_path.lower().endswith('.m4a'):
        return M4AMetadataWriter()
    elif file_path.lower().endswith('.mp3'):
        return MP3MetadataWriter()
    else:
        raise ValueError(f"Unsupported audio format: {file_path}")
