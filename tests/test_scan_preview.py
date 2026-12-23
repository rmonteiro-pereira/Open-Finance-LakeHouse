"""Only the expected scan formats reach an image decoder."""

import pytest

pytest.importorskip("psycopg")
pytest.importorskip("PIL")

from PIL import Image, UnidentifiedImageError, features

from ofl.research.processing import scan_preview


@pytest.mark.parametrize("scan_format", ["PNG", "JPEG", "TIFF"])
def test_expected_scan_becomes_a_bounded_png(tmp_path, scan_format):
    scan = tmp_path / "scan"
    Image.new("RGB", (4400, 1100), "white").save(scan, format=scan_format)
    preview = tmp_path / "preview.png"

    scan_preview(scan, preview)

    with Image.open(preview) as image:
        assert image.format == "PNG"
        assert image.size == (2200, 550)


@pytest.mark.parametrize("other_format", ["JPEG2000", "GIF", "BMP"])
def test_other_format_renamed_as_png_is_refused(tmp_path, other_format):
    if other_format == "JPEG2000" and not features.check("jpg_2000"):
        pytest.skip("this Pillow build has no JPEG 2000 support")
    renamed = tmp_path / "scan.png"
    Image.new("RGB", (64, 64), "white").save(renamed, format=other_format)
    preview = tmp_path / "preview.png"

    with pytest.raises(UnidentifiedImageError):
        scan_preview(renamed, preview)

    assert not preview.exists()
