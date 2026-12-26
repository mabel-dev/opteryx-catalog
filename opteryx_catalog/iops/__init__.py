from .base import FileIO
from .base import InputFile
from .base import OutputFile

__all__ = ["FileIO", "GcsFileIO", "InputFile", "OutputFile"]


def __getattr__(name):
    # .gcs loads google-auth and cryptography, which only a GCS user needs.
    if name == "GcsFileIO":
        from .gcs import GcsFileIO

        return GcsFileIO
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
