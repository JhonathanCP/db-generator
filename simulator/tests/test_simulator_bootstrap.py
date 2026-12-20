import subprocess
import sys
from pathlib import Path

import pytest

from payment_simulator.domain.errors import InvalidSecretsError
from payment_simulator.infrastructure import bootstrap
from payment_simulator.infrastructure.account_hash_secrets import read_account_hash_secrets
from payment_simulator.infrastructure.event_publishers import KafkaEventPublisher

SHIPPED_SECRETS = Path(__file__).parents[1] / "config" / "account_hash.toml"
TOPIC = "cash-collection.payment-transactions.v1"


def test_the_shipped_secrets_file_has_a_salt_and_a_key_in_hexadecimal():
    secrets = read_account_hash_secrets(SHIPPED_SECRETS)

    assert len(secrets.salt) >= 16
    assert len(secrets.key) >= 32


def test_secrets_are_read_from_hexadecimal(tmp_path):
    file = tmp_path / "secrets.toml"
    file.write_text('salt = "0a0b"\nkey = "ff00"\n', encoding="utf-8")

    secrets = read_account_hash_secrets(file)

    assert (secrets.salt, secrets.key) == (b"\n\x0b", b"\xff\x00")


@pytest.mark.parametrize(
    "content",
    [
        'key = "ff00"',
        'salt = "0a0b"',
        'salt = "zz"\nkey = "ff00"',
        'salt = ""\nkey = "ff00"',
        'salt = 5\nkey = "ff"',
    ],
)
def test_invalid_secrets_are_rejected_naming_the_field_but_not_its_value(tmp_path, content):
    file = tmp_path / "secrets.toml"
    file.write_text(content, encoding="utf-8")

    with pytest.raises(InvalidSecretsError, match=r"salt|key") as error:
        read_account_hash_secrets(file)

    assert "zz" not in str(error.value)


def test_without_kafka_servers_nothing_is_published():
    use_case = bootstrap.build_simulate_payments(None, "workspace")

    assert use_case._publisher is None


def test_kafka_servers_without_a_topic_are_rejected():
    with pytest.raises(ValueError, match="tópico"):
        bootstrap.build_simulate_payments(None, "workspace", "broker:9092")


def test_with_kafka_servers_the_producer_is_idempotent_and_waits_for_every_replica(monkeypatch):
    configurations = []

    class CapturingProducer:
        def __init__(self, configuration):
            configurations.append(configuration)

    monkeypatch.setattr("confluent_kafka.Producer", CapturingProducer)

    use_case = bootstrap.build_simulate_payments(None, "workspace", "broker:9092", TOPIC)

    assert isinstance(use_case._publisher, KafkaEventPublisher)
    assert configurations == [
        {"bootstrap.servers": "broker:9092", "acks": "all", "enable.idempotence": True}
    ]


def test_create_service_catalog_is_built_from_the_secrets_file():
    use_case = bootstrap.build_create_service_catalog(None, "workspace", SHIPPED_SECRETS)

    assert use_case is not None


def test_modules_import_without_kafka_installed():
    code = (
        "import sys; sys.modules['confluent_kafka'] = None; "
        "import payment_simulator.infrastructure.bootstrap"
    )

    result = subprocess.run(
        [sys.executable, "-I", "-c", code],
        capture_output=True,
        text=True,
        cwd=Path(__file__).parent,
    )

    assert result.returncode == 0, result.stderr
