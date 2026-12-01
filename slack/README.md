# Slack notifications

The pipeline jobs post status messages (start, finish and failure) to Slack as the
`clinvar-ingest-notifier` app. [app-manifest.yaml](app-manifest.yaml) defines the
app. Its bot only needs the `chat:write` scope, and it must be a member of the
channel it posts to.

## Configuration

| Setting | Where it comes from |
|---|---|
| Bot token | `CLINVAR_INGEST_SLACK_TOKEN`. Deployed jobs get it from the Secret Manager secret `clinvar-ingest-slack-token` (version `latest`, read when each execution starts). |
| Channel | `CLINVAR_INGEST_SLACK_CHANNEL`, a channel ID. Defaults to the pipeline's status channel. |

Messages are sent only when both are set. `clinvar_ingest/slack.py` sends them; a
failed post is logged as `Unable to send text to slack channel.` and the job
carries on.

## Turning messages off

- **Workflow jobs:** set `CLINVAR_INGEST_SLACK_CHANNEL` to an empty string, as the
  test runs in `.github/workflows/deploy-job-main.yaml` do. An empty value also
  stops the default channel from being used.
- **vrsify:** messages are off unless the dispatcher is deployed with
  `VRSIFY_SLACK=true`, or `clinvar-ingest vrsify` is run with `--slack`.
