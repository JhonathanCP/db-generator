import subprocess
import sys
from pathlib import Path

import pytest

from db_generator.infrastructure.bootstrap import build_generate_txt_file

BLOB_URL = "https://cuenta.blob.core.windows.net/contenedor"


def test_blob_destination_requires_a_credential(tmp_path):
    with pytest.raises(ValueError, match="credencial"):
        build_generate_txt_file(None, "workspace", BLOB_URL, tmp_path)


def test_blob_destination_with_credential_is_built(tmp_path):
    use_case = build_generate_txt_file(None, "workspace", BLOB_URL, tmp_path, "clave")

    assert use_case is not None


def test_volume_destination_needs_no_credential(tmp_path):
    use_case = build_generate_txt_file(None, "workspace", "/Volumes/a/b/c", tmp_path)

    assert use_case is not None


def test_modules_import_without_azure_installed():
    code = (
        "import sys; sys.modules['azure'] = None; "
        "import db_generator.infrastructure.txt_storage, db_generator.infrastructure.bootstrap"
    )

    result = subprocess.run(
        [sys.executable, "-I", "-c", code],
        capture_output=True,
        text=True,
        cwd=Path(__file__).parent,
    )

    assert result.returncode == 0, result.stderr
