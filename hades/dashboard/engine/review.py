"""Shared safeguards for metadata-only research review writes."""
from .research import ResearchUnavailable


def artifact_check(path):
    """Capture provenance before reads; check it inside the SQLite transaction."""
    def marker():
        try:
            stat = path.stat()
        except OSError as exc:
            raise ResearchUnavailable("Research artifact is unavailable; reload results") from exc
        return stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns

    before = marker()

    def check():
        if marker() != before:
            raise ResearchUnavailable("Research artifact changed during the request; reload results")

    return check
