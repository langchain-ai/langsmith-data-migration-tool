"""Connection environment variable compatibility and CLI precedence."""

import os
import subprocess
import sys
import warnings
from pathlib import Path

from dotenv import load_dotenv
import pytest

from langsmith_migrator.utils.config import Config


CONNECTION_VARS = (
    "LANGSMITH_SOURCE_API_KEY",
    "LANGSMITH_SOURCE_BASE_URL",
    "LANGSMITH_DESTINATION_API_KEY",
    "LANGSMITH_DESTINATION_BASE_URL",
    "LANGSMITH_OLD_API_KEY",
    "LANGSMITH_OLD_BASE_URL",
    "LANGSMITH_NEW_API_KEY",
    "LANGSMITH_NEW_BASE_URL",
)


@pytest.fixture
def clean_connection_env(monkeypatch):
    for name in CONNECTION_VARS:
        monkeypatch.delenv(name, raising=False)
    return monkeypatch


def test_config_reads_new_connection_variables(clean_connection_env):
    for role in ("SOURCE", "DESTINATION"):
        clean_connection_env.setenv(f"LANGSMITH_{role}_API_KEY", f"{role.lower()}-key")
        clean_connection_env.setenv(f"LANGSMITH_{role}_BASE_URL", f"https://{role.lower()}.example")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        config = Config()

    assert config.source.api_key == "source-key"
    assert config.source.base_url == "https://source.example"
    assert config.destination.api_key == "destination-key"
    assert config.destination.base_url == "https://destination.example"
    assert not caught


def test_config_supports_legacy_variables_with_warnings(clean_connection_env):
    for role in ("OLD", "NEW"):
        clean_connection_env.setenv(f"LANGSMITH_{role}_API_KEY", f"{role.lower()}-key")
        clean_connection_env.setenv(f"LANGSMITH_{role}_BASE_URL", f"https://{role.lower()}.example")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        config = Config()

    assert config.source.api_key == "old-key"
    assert config.source.base_url == "https://old.example"
    assert config.destination.api_key == "new-key"
    assert config.destination.base_url == "https://new.example"
    assert {str(warning.message).split(" is deprecated")[0] for warning in caught} == {
        f"LANGSMITH_{role}_{suffix}"
        for role in ("OLD", "NEW")
        for suffix in ("API_KEY", "BASE_URL")
    }
    assert all(warning.category is FutureWarning for warning in caught)
    assert all("old-key" not in str(warning.message) for warning in caught)
    assert all("new-key" not in str(warning.message) for warning in caught)


def test_config_prefers_new_variables_independently_of_legacy(clean_connection_env):
    clean_connection_env.setenv("LANGSMITH_SOURCE_API_KEY", "source-key")
    clean_connection_env.setenv("LANGSMITH_OLD_API_KEY", "source-key")
    clean_connection_env.setenv("LANGSMITH_OLD_BASE_URL", "https://old.example")
    clean_connection_env.setenv("LANGSMITH_DESTINATION_BASE_URL", "https://destination.example")
    clean_connection_env.setenv("LANGSMITH_NEW_BASE_URL", "https://destination.example")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        config = Config()

    assert config.source.api_key == "source-key"
    assert config.source.base_url == "https://old.example"
    assert config.destination.base_url == "https://destination.example"
    assert [str(warning.message) for warning in caught] == [
        "LANGSMITH_OLD_BASE_URL is deprecated; use LANGSMITH_SOURCE_BASE_URL instead."
    ]


def test_cli_flags_override_both_env_names_without_warning(cli_harness, clean_connection_env):
    for role in ("SOURCE", "DESTINATION", "OLD", "NEW"):
        clean_connection_env.setenv(f"LANGSMITH_{role}_API_KEY", "env-key")
        clean_connection_env.setenv(f"LANGSMITH_{role}_BASE_URL", "https://env.example")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = cli_harness.invoke(["test"])

    assert result.exit_code == 0
    config = cli_harness.orchestrator_factory.instances[0].config
    assert config.source.api_key == "src-key"
    assert config.destination.api_key == "dest-key"
    assert config.source.base_url == "https://source.example"
    assert config.destination.base_url == "https://dest.example"
    assert not caught


def test_cli_flags_override_conflicting_aliases(cli_harness, clean_connection_env):
    clean_connection_env.setenv("LANGSMITH_DESTINATION_API_KEY", "current-secret")
    clean_connection_env.setenv("LANGSMITH_NEW_API_KEY", "legacy-secret")
    clean_connection_env.setenv("LANGSMITH_DESTINATION_BASE_URL", "https://current.example")
    clean_connection_env.setenv("LANGSMITH_NEW_BASE_URL", "https://legacy.example")

    result = cli_harness.invoke(["test"])

    assert result.exit_code == 0
    assert cli_harness.orchestrator_factory.instances[0].config.destination.base_url == "https://dest.example"


def test_cli_uses_legacy_env_without_flags(cli_harness, clean_connection_env):
    clean_connection_env.setenv("LANGSMITH_OLD_API_KEY", "old-key")
    clean_connection_env.setenv("LANGSMITH_NEW_API_KEY", "new-key")
    clean_connection_env.setenv("LANGSMITH_OLD_BASE_URL", "https://old.example")
    clean_connection_env.setenv("LANGSMITH_NEW_BASE_URL", "https://new.example")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = cli_harness.invoke(["--non-interactive", "test"], add_base_args=False)

    assert result.exit_code == 0
    config = cli_harness.orchestrator_factory.instances[0].config
    assert config.source.api_key == "old-key"
    assert config.destination.api_key == "new-key"
    assert config.source.base_url == "https://old.example"
    assert config.destination.base_url == "https://new.example"
    messages = [str(warning.message) for warning in caught]
    assert any("LANGSMITH_OLD_API_KEY is deprecated" in message for message in messages)
    assert any("LANGSMITH_NEW_API_KEY is deprecated" in message for message in messages)
    assert all("old-key" not in message and "new-key" not in message for message in messages)


def test_cli_uses_new_env_without_flags(cli_harness, clean_connection_env):
    clean_connection_env.setenv("LANGSMITH_SOURCE_API_KEY", "source-key")
    clean_connection_env.setenv("LANGSMITH_DESTINATION_API_KEY", "destination-key")
    clean_connection_env.setenv("LANGSMITH_SOURCE_BASE_URL", "https://source.example")
    clean_connection_env.setenv("LANGSMITH_DESTINATION_BASE_URL", "https://destination.example")

    result = cli_harness.invoke(["--non-interactive", "test"], add_base_args=False)

    assert result.exit_code == 0
    config = cli_harness.orchestrator_factory.instances[0].config
    assert config.source.api_key == "source-key"
    assert config.destination.api_key == "destination-key"
    assert config.source.base_url == "https://source.example"
    assert config.destination.base_url == "https://destination.example"


def test_shell_legacy_conflicts_with_dotenv_destination(cli_harness, clean_connection_env, tmp_path):
    clean_connection_env.setenv("LANGSMITH_NEW_BASE_URL", "https://staging.example")
    env_file = tmp_path / ".env"
    env_file.write_text("LANGSMITH_DESTINATION_BASE_URL=https://production.example\n")
    load_dotenv(env_file)

    result = cli_harness.invoke(["--non-interactive", "test"], add_base_args=False)

    assert result.exit_code == 1
    assert "LANGSMITH_NEW_BASE_URL" in result.output
    assert "LANGSMITH_DESTINATION_BASE_URL" in result.output
    assert "staging.example" not in result.output
    assert "production.example" not in result.output
    assert not cli_harness.orchestrator_factory.instances


@pytest.mark.parametrize("role,legacy", [("SOURCE", "OLD"), ("DESTINATION", "NEW")])
@pytest.mark.parametrize("suffix,values", [
    ("API_KEY", ("current-secret", "legacy-secret")),
    ("BASE_URL", ("https://current.example", "https://legacy.example")),
    ("BASE_URL", ("", "https://legacy.example")),
])
def test_conflicting_connection_variables_fail_without_values(
    cli_harness, clean_connection_env, role, legacy, suffix, values
):
    current_name = f"LANGSMITH_{role}_{suffix}"
    legacy_name = f"LANGSMITH_{legacy}_{suffix}"
    clean_connection_env.setenv(current_name, values[0])
    clean_connection_env.setenv(legacy_name, values[1])

    result = cli_harness.invoke(["--non-interactive", "test"], add_base_args=False)

    assert result.exit_code == 1
    assert current_name in result.output
    assert legacy_name in result.output
    assert all(value not in result.output for value in values if value)
    assert not cli_harness.orchestrator_factory.instances


@pytest.mark.parametrize("role,legacy", [("SOURCE", "OLD"), ("DESTINATION", "NEW")])
def test_empty_base_url_does_not_fall_back_to_saas(
    cli_harness, clean_connection_env, role, legacy
):
    clean_connection_env.setenv("LANGSMITH_SOURCE_API_KEY", "source-key")
    clean_connection_env.setenv("LANGSMITH_DESTINATION_API_KEY", "destination-key")
    clean_connection_env.setenv(f"LANGSMITH_{legacy}_BASE_URL", "")
    result = cli_harness.invoke(["--non-interactive", "test"], add_base_args=False)
    assert result.exit_code == 1
    assert f"{role.title()} base URL is required" in result.output
    assert not cli_harness.orchestrator_factory.instances

    clean_connection_env.setenv(f"LANGSMITH_{role}_BASE_URL", "")
    result = cli_harness.invoke(["--non-interactive", "test"], add_base_args=False)
    assert result.exit_code == 1
    assert f"{role.title()} base URL is required" in result.output
    assert not cli_harness.orchestrator_factory.instances


@pytest.mark.parametrize("suffix", ["API_KEY", "BASE_URL"])
def test_cleanup_script_refuses_conflicting_destination_env(clean_connection_env, suffix):
    env = os.environ.copy()
    env[f"LANGSMITH_DESTINATION_{suffix}"] = "current-secret"
    env[f"LANGSMITH_NEW_{suffix}"] = "legacy-secret"
    script = Path(__file__).resolve().parents[2] / "scripts" / "cleanup_dest_fleet.py"

    result = subprocess.run(
        [sys.executable, str(script), "workspace-id", "--dry-run"],
        env=env, capture_output=True, text=True, check=False,
    )

    assert result.returncode == 1
    assert f"LANGSMITH_DESTINATION_{suffix}" in result.stderr
    assert f"LANGSMITH_NEW_{suffix}" in result.stderr
    assert "current-secret" not in result.stderr
    assert "legacy-secret" not in result.stderr
    assert "Cleanup target:" not in result.stdout
