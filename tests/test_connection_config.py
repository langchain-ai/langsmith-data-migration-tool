"""Connection credentials should be normalized before making requests."""

from langsmith_migrator.utils.config import Config


def test_config_strips_api_keys_from_flags_and_environment(monkeypatch):
    monkeypatch.setenv("LANGSMITH_OLD_API_KEY", "  env-source-key\n")
    monkeypatch.setenv("LANGSMITH_NEW_API_KEY", "\tdestination-key  ")

    config = Config(source_api_key="  flag-source-key\n")

    assert config.source.api_key == "flag-source-key"
    assert config.destination.api_key == "destination-key"


def test_interactive_credentials_are_stripped(monkeypatch):
    monkeypatch.delenv("LANGSMITH_OLD_API_KEY", raising=False)
    monkeypatch.delenv("LANGSMITH_NEW_API_KEY", raising=False)
    monkeypatch.setattr("langsmith_migrator.utils.config.getpass.getpass", lambda _: "  entered-key\n")
    monkeypatch.setattr(
        "langsmith_migrator.utils.config.Prompt.ask",
        lambda *args, **kwargs: "https://api.smith.langchain.com",
    )

    config = Config()
    config.prompt_for_credentials()

    assert config.source.api_key == "entered-key"
    assert config.destination.api_key == "entered-key"
