"""Patrones de fecha: lo que cada motor admite y los años que el dominio no rellena."""

from datetime import date

import pytest
from engine_support import MARK, layout_of, render_bytes, single_field_frame

from db_generator.domain.errors import InvalidDefinitionError
from db_generator.domain.fields import DateField
from db_generator.infrastructure.pipeline_settings import EngineName

# Motores que solo traducen los marcadores %Y %m %d %H %M %S %y %j: los demás no los reproducirían
# con exactitud, así que los rechazan en lugar de dar otra fecha.
LIMITED_ENGINES = {EngineName.POLARS, EngineName.POLARS_PARQUET, EngineName.SPARK}


@pytest.mark.parametrize("pattern", ["%A %d", "%b", "%f", "%Z", "%p %I", "%d%"])
def test_a_marker_outside_the_supported_set_is_a_definition_error_in_the_limited_engines(
    spark, build_engine_for, engine_name, pattern
):
    frame = spark.sql("SELECT timestamp_ntz'2024-03-05 14:30:15.123456' AS value, 'Z' AS mark")
    layout = layout_of("delimited", DateField("value", 30, pattern=pattern), MARK)
    engine = build_engine_for(engine_name, frame)

    if engine_name in LIMITED_ENGINES:
        with pytest.raises(InvalidDefinitionError, match="marcador"):
            render_bytes(engine, layout)
    else:
        reference = render_bytes(build_engine_for(EngineName.PYTHON, frame), layout)
        assert render_bytes(engine, layout) == reference


@pytest.mark.parametrize("pattern", ["%Y-%m-%d", "%Y%m%d", "%d/%m/%Y", "%y %j", "%Y"])
def test_a_year_before_1000_is_written_as_the_domain_writes_it(
    spark, build_engine_for, engine_name, pattern
):
    # strftime de Python en Linux no rellena el año con ceros; los demás motores lo igualan.
    dates = [date(1, 1, 1), date(99, 6, 7), date(999, 12, 31), date(1000, 1, 1), date(2024, 3, 5)]
    frame = single_field_frame(spark, "date", dates)
    layout = layout_of("delimited", DateField("value", 12, pattern=pattern), MARK)

    rendered = render_bytes(build_engine_for(engine_name, frame), layout)

    assert rendered == render_bytes(build_engine_for(EngineName.PYTHON, frame), layout)
