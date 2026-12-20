import pytest

from db_generator.application.ports import StoredFile
from db_generator.domain.errors import FileOutOfSyncError
from db_generator.infrastructure.txt_storage import FolderTxtStorage, VolumeTxtStorage

PREVIOUS = "Muñoz Peña\r\nNúñez\r\n".encode("cp1252")


def failing_lines():
    yield b"linea 1\r\n"
    raise RuntimeError("falla a mitad")


@pytest.fixture
def storage(tmp_path):
    return VolumeTxtStorage(tmp_path)


def test_the_first_pass_creates_the_file_and_the_folders(tmp_path, storage):
    stored = storage.append("a/b/c.txt", 0, [b"uno\r\n", b"dos\r\n"])

    assert stored == StoredFile(str(tmp_path / "a/b/c.txt"), 10)
    assert (tmp_path / "a/b/c.txt").read_bytes() == b"uno\r\ndos\r\n"


def test_appending_keeps_the_previous_bytes_exactly(tmp_path, storage):
    storage.append("x.txt", 0, [PREVIOUS])

    stored = storage.append("x.txt", len(PREVIOUS), [b"nuevo\r\n"])

    assert stored.size == len(PREVIOUS) + 7
    assert (tmp_path / "x.txt").read_bytes() == PREVIOUS + b"nuevo\r\n"


def test_what_follows_the_confirmed_bytes_is_discarded(tmp_path, storage):
    storage.append("x.txt", 0, [b"confirmado\n", b"sobrante de una pasada cortada\n"])

    stored = storage.append("x.txt", 11, [b"nuevo\n"])

    assert stored.size == 17
    assert (tmp_path / "x.txt").read_bytes() == b"confirmado\nnuevo\n"


def test_confirmed_bytes_in_zero_replace_an_existing_file(tmp_path, storage):
    storage.append("x.txt", 0, [b"anterior largo\n"])

    storage.append("x.txt", 0, [b"nuevo\n"])

    assert (tmp_path / "x.txt").read_bytes() == b"nuevo\n"


def test_content_larger_than_a_copy_block_is_kept_whole(tmp_path, storage):
    previous = b"p" * (3 * 1024 * 1024 + 5)
    new = b"n" * (2 * 1024 * 1024 + 7)
    storage.append("x.txt", 0, [previous])

    storage.append("x.txt", len(previous), [new[:1000], new[1000:]])

    assert (tmp_path / "x.txt").read_bytes() == previous + new


def test_a_missing_file_with_confirmed_bytes_is_out_of_sync(storage):
    with pytest.raises(FileOutOfSyncError, match=r"se esperaban 10 bytes y hay 0.*rebuild_broad"):
        storage.append("x.txt", 10, [b"nuevo\n"])


def test_a_file_shorter_than_the_confirmed_bytes_is_out_of_sync(tmp_path, storage):
    storage.append("x.txt", 0, [b"corto\n"])

    with pytest.raises(FileOutOfSyncError, match=r"se esperaban 10 bytes y hay 6.*rebuild_broad"):
        storage.append("x.txt", 10, [b"nuevo\n"])

    assert (tmp_path / "x.txt").read_bytes() == b"corto\n"


def test_a_failure_halfway_leaves_no_file_and_no_folder(tmp_path, storage):
    with pytest.raises(RuntimeError, match="falla a mitad"):
        storage.append("a/b/c.txt", 0, failing_lines())

    assert list(tmp_path.iterdir()) == []


def test_a_failure_halfway_keeps_the_file_as_it_was_even_with_a_leftover(tmp_path, storage):
    storage.append("x.txt", 0, [b"anterior\n", b"sobrante\n"])

    with pytest.raises(RuntimeError, match="falla a mitad"):
        storage.append("x.txt", 9, failing_lines())

    assert (tmp_path / "x.txt").read_bytes() == b"anterior\nsobrante\n"


def test_without_new_content_nothing_is_written(tmp_path, storage):
    storage.append("x.txt", 0, [b"anterior\n"])
    before = (tmp_path / "x.txt").stat().st_mtime_ns

    stored = storage.append("x.txt", 9, [])

    assert stored == StoredFile(str(tmp_path / "x.txt"), 9)
    assert (tmp_path / "x.txt").stat().st_mtime_ns == before


def test_without_new_content_a_leftover_is_still_discarded(tmp_path, storage):
    storage.append("x.txt", 0, [b"anterior\n", b"sobrante\n"])

    stored = storage.append("x.txt", 9, [])

    assert stored.size == 9
    assert (tmp_path / "x.txt").read_bytes() == b"anterior\n"


def test_the_first_pass_without_content_creates_an_empty_file(tmp_path, storage):
    stored = storage.append("vacio.txt", 0, [])

    assert stored == StoredFile(str(tmp_path / "vacio.txt"), 0)
    assert (tmp_path / "vacio.txt").read_bytes() == b""


def test_a_folder_storage_keeps_every_file_under_its_folder_and_leaves_the_rest_alone(tmp_path):
    incremental = FolderTxtStorage(VolumeTxtStorage(tmp_path), "incremental")
    new_only = FolderTxtStorage(VolumeTxtStorage(tmp_path), "new_only")

    stored = incremental.append("fijo/dia.txt", 0, [b"uno\n"])
    new_only.append("fijo/dia.txt", 0, [b"otro\n"])

    assert stored == StoredFile(str(tmp_path / "incremental/fijo/dia.txt"), 4)
    assert (tmp_path / "incremental/fijo/dia.txt").read_bytes() == b"uno\n"
    assert (tmp_path / "new_only/fijo/dia.txt").read_bytes() == b"otro\n"
