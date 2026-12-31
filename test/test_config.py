import pytest

from clinvar_ingest import config, slack

TOKEN = "not-a-real-token"  # noqa: S105


@pytest.fixture
def _env_vars(monkeypatch):
    for key, value in {
        "BQ_DEST_PROJECT": "proj",
        "CLINVAR_INGEST_RELEASE_TAG": "tag",
        "CLINVAR_INGEST_SLACK_TOKEN": TOKEN,
        "CLINVAR_INGEST_SLACK_CHANNEL": "C123",
        "CLINVAR_INGEST_BUCKET": "bucket",
        "CLINVAR_GKS_BUCKET": "gks-bucket",
        "file_format": "bq",
    }.items():
        monkeypatch.setenv(key, value)
    # The loaders cache the first env on the class
    monkeypatch.setattr(config.Env, "env", None, raising=False)


@pytest.mark.usefixtures("_env_vars")
@pytest.mark.parametrize(
    "load", [config.get_file_ingest_env, config.get_stored_procedures_env, config.get_vrsify_env]
)
def test_env_text_masks_the_slack_token(load):
    env = load()
    assert env.slack_token.get_secret_value() == TOKEN
    for text in (str(env), repr(env), str(env.model_dump()), env.model_dump_json()):
        assert TOKEN not in text
    assert "bq_dest_project='proj'" in str(env)


@pytest.mark.usefixtures("_env_vars")
def test_slack_message_is_sent_with_the_token(monkeypatch):
    sent = {}

    class Response:
        def json(self):
            return {"ok": True}

    def post(_url, **kwargs):
        sent.update(kwargs)
        return Response()

    monkeypatch.setattr(slack.requests, "post", post)
    config.get_file_ingest_env()
    slack.send_slack_message("hello")
    assert sent["headers"] == {"Authorization": f"Bearer {TOKEN}"}


@pytest.mark.usefixtures("_env_vars")
@pytest.mark.parametrize("token", [None, ""])
def test_no_slack_message_without_a_token(monkeypatch, token):
    if token is None:
        monkeypatch.delenv("CLINVAR_INGEST_SLACK_TOKEN")
    else:
        monkeypatch.setenv("CLINVAR_INGEST_SLACK_TOKEN", token)
    monkeypatch.setattr(slack.requests, "post", lambda *_args, **_kwargs: pytest.fail("posted"))
    config.get_file_ingest_env()
    slack.send_slack_message("hello")
