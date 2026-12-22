import pytest
from click.testing import CliRunner

from langsmith_migrator.cli import main

CLOUD = "https://api.smith.langchain.com"
IMPORT_COMMANDS = [
    ["datasets"], ["feedback-configs"], ["queues"], ["model-pricing"], ["users"], ["prompts"],
    ["rules"], ["issues"], ["migrate-all"], ["charts"], ["fleet"], ["contexts"], ["resume"],
    ["traces", "--since", "2026-06-01", "--until", "2026-06-02"],
]


@pytest.mark.parametrize(
    ("url", "expected"),
    [
        (CLOUD, True),
        ("https://eu.api.smith.langchain.com/api/v1", True),
        ("https://us-central1.p.api.smith.langchain.com", True),
        ("https://AWS.smith.langchain.com", True),
        ("https://dp1.aws.langchain-byoc.com", False),
        ("https://langsmith.example.com", False),
        ("https://smith.langchain.com.example.com", False),
        ("https://notsmith.langchain.com", False),
    ],
)
def test_is_langsmith_cloud(url, expected):
    assert main._is_langsmith_cloud(url) is expected


@pytest.fixture
def run(monkeypatch):
    """Run the CLI; reaching the orchestrator means the import was allowed to start."""

    class Started(Exception):
        pass

    def start(*_):
        raise Started

    monkeypatch.setattr(main, "MigrationOrchestrator", start)
    monkeypatch.setattr(main, "_select_resume_session", start)
    monkeypatch.setattr(main, "_stdin_is_tty", lambda: True)

    def invoke(args, *, dest=CLOUD, options=(), answer="n\n"):
        result = CliRunner().invoke(
            main.cli,
            ["--source-key", "a", "--dest-key", "b", "--source-url", "https://src.example.com",
             "--dest-url", dest, *options, *args],
            input=answer,
        )
        started = isinstance(result.exception, Started)
        assert started or result.exception is None, result.output
        return "destination is LangSmith Cloud" in result.output, started

    return invoke


@pytest.mark.parametrize("args", IMPORT_COMMANDS, ids=lambda a: a[0])
def test_import_commands_stop_unless_confirmed(run, args):
    assert run(args) == (True, False)
    assert run(args, answer="y\n") == (True, True)


def test_enter_does_not_confirm(run):
    assert run(["datasets"], answer="\n") == (True, False)


def test_non_interactive_warns_and_continues(run):
    assert run(["datasets"], options=["--non-interactive"], answer="") == (True, True)


@pytest.mark.parametrize("args", IMPORT_COMMANDS, ids=lambda a: a[0])
def test_no_terminal_fails_with_guidance(run, monkeypatch, args):
    monkeypatch.setattr(main, "_stdin_is_tty", lambda: False)
    with pytest.raises(AssertionError, match="Pass --non-interactive"):
        run(args, answer="")
    assert run(args, options=["--non-interactive"], answer="") == (True, True)


@pytest.mark.parametrize(
    ("args", "kwargs"),
    [
        (["datasets"], {"dest": "https://langsmith.example.com"}),
        (["datasets"], {"options": ["--dry-run"]}),
        (["datasets", "--validate"], {}),
        (["traces", "--since", "2026-06-01", "--until", "2026-06-02", "--to-archive", "out"],
         {"options": ["--source-url", CLOUD]}),
        (["list-projects", "--source"], {}),
    ],
    ids=["self-hosted", "dry-run", "validate", "export", "read-only"],
)
def test_no_warning_when_nothing_is_imported_into_cloud(run, args, kwargs):
    assert run(args, answer="", **kwargs) == (False, True)
