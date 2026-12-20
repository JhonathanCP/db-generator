import pytest

from db_generator.infrastructure.txt_storage import VolumeTxtStorage


def failing_lines():
    yield b"linea 1\r\n"
    raise RuntimeError("falla a mitad")


def test_saves_the_lines_creating_the_folders(tmp_path):
    storage = VolumeTxtStorage(tmp_path)

    location = storage.save("a/b/c.txt", [b"uno\r\n", b"dos\r\n"])

    assert location == str(tmp_path / "a/b/c.txt")
    assert (tmp_path / "a/b/c.txt").read_bytes() == b"uno\r\ndos\r\n"


def test_no_lines_produce_an_empty_file(tmp_path):
    VolumeTxtStorage(tmp_path).save("vacio.txt", [])

    assert (tmp_path / "vacio.txt").read_bytes() == b""


def test_replaces_an_existing_file(tmp_path):
    storage = VolumeTxtStorage(tmp_path)
    storage.save("x.txt", [b"anterior largo\n"])

    storage.save("x.txt", [b"nuevo\n"])

    assert (tmp_path / "x.txt").read_bytes() == b"nuevo\n"


def test_a_failure_halfway_leaves_no_file_and_no_folder(tmp_path):
    with pytest.raises(RuntimeError, match="falla a mitad"):
        VolumeTxtStorage(tmp_path).save("a/b/c.txt", failing_lines())

    assert list(tmp_path.iterdir()) == []


def test_a_failure_halfway_keeps_the_previous_file_intact(tmp_path):
    storage = VolumeTxtStorage(tmp_path)
    storage.save("x.txt", [b"anterior\n"])

    with pytest.raises(RuntimeError, match="falla a mitad"):
        storage.save("x.txt", failing_lines())

    assert (tmp_path / "x.txt").read_bytes() == b"anterior\n"
