from pathlib import Path

import pytest

from db_generator.domain.errors import InvalidDefinitionError
from db_generator.infrastructure.bootstrap import build_ingestion, load_pipeline_settings
from db_generator.infrastructure.select_ingestion import SelectIngestion
from db_generator.infrastructure.transaction_event_ingestion import StreamIngestion

REPOSITORY_ROOT = Path(__file__).parents[2]


def test_the_switch_chooses_the_ingestion():
    select = load_pipeline_settings(REPOSITORY_ROOT, "free")
    kafka = load_pipeline_settings(REPOSITORY_ROOT, "azure", source="kafka")

    assert isinstance(build_ingestion(None, select, REPOSITORY_ROOT), SelectIngestion)
    assert isinstance(build_ingestion(None, kafka, REPOSITORY_ROOT), StreamIngestion)


def test_kafka_without_bootstrap_servers_is_a_clear_error():
    settings = load_pipeline_settings(REPOSITORY_ROOT, "free", source="kafka")

    with pytest.raises(InvalidDefinitionError, match="bootstrap_servers"):
        build_ingestion(None, settings, REPOSITORY_ROOT)


def test_an_unknown_environment_is_reported():
    with pytest.raises(InvalidDefinitionError, match="no existe"):
        load_pipeline_settings(REPOSITORY_ROOT, "produccion")
