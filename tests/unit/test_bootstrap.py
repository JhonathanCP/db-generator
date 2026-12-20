import subprocess
import sys
from dataclasses import replace
from pathlib import Path

import pytest

from db_generator.application.append_pending_broads import AppendPendingBroads
from db_generator.application.rebuild_broad import RebuildBroad
from db_generator.infrastructure.bootstrap import (
    build_pending_broads,
    build_rebuild_broad,
    load_pipeline_settings,
)

REPOSITORY_ROOT = Path(__file__).parents[2]
BLOB_URL = "https://cuenta.blob.core.windows.net/contenedor"


def settings_with(destination: str):
    return replace(load_pipeline_settings(REPOSITORY_ROOT, "free"), destination=destination)


@pytest.mark.parametrize("build", [build_pending_broads, build_rebuild_broad])
def test_blob_destination_requires_a_credential(build):
    with pytest.raises(ValueError, match="credencial"):
        build(None, settings_with(BLOB_URL), REPOSITORY_ROOT)


def test_blob_destination_with_credential_is_built():
    settings = settings_with(BLOB_URL)

    assert isinstance(
        build_pending_broads(None, settings, REPOSITORY_ROOT, "clave"), AppendPendingBroads
    )
    assert isinstance(build_rebuild_broad(None, settings, REPOSITORY_ROOT, "clave"), RebuildBroad)


def test_volume_destination_needs_no_credential():
    settings = settings_with("/Volumes/a/b/c")

    assert isinstance(build_pending_broads(None, settings, REPOSITORY_ROOT), AppendPendingBroads)
    assert isinstance(build_rebuild_broad(None, settings, REPOSITORY_ROOT), RebuildBroad)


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
