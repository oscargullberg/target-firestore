# target-firestore

`target-firestore` is a Singer target for Google Cloud Firestore.

Built with the [Meltano Target SDK](https://sdk.meltano.com).


## Configuration

### Accepted Config Options



A full list of supported settings and capabilities for this
target is available by running:

```bash
target-firestore --about
```

### Configure using environment variables

This Singer target will automatically import any environment variables within the working directory's
`.env` if the `--config=ENV` is provided, such that config values will be considered if a matching
environment variable is set either in the terminal context or in the `.env` file.

### Authentication and Authorization

This target requires Google Cloud authentication. Ensure your environment has the appropriate Google Cloud credentials configured, either through environment variables (`GOOGLE_APPLICATION_CREDENTIALS`) or through the Google Cloud SDK.

### Handling Large Documents

Firestore has a limit of 20,000 fields per document (including nested fields) and a maximum document size of 1MB. If your records exceed these limits, you can use the `store_as_json_blob` option to store records as JSON blobs instead of structured documents:

```json
{
  "gcp_project_id": "your-project-id",
  "firestore_collection": "your-collection",
  "document_id_field": "id",
  "store_as_json_blob": true,
  "compress_json_blob": true
}
```

When enabled, each document will contain:
- The document ID field with its original value
- A `data` field containing the entire record as a JSON blob
- A `_meta` field with format and compression information

This bypasses the field limit but prevents querying on individual fields within Firestore. Records that exceed Firestore's 1MB document size limit (even after compression) will be logged as errors and skipped.

## Usage

You can easily run `target-firestore` by itself or in a pipeline using [Meltano](https://meltano.com/).

### Executing the Target Directly

```bash
target-firestore --version
target-firestore --help
# Test using the "Smoke Test" tap:
tap-smoke-test | target-firestore --config /path/to/target-firestore-config.json
```

## Developer Resources

Follow these instructions to contribute to this project.

### Initialize your Development Environment

Prerequisites:

- Python 3.9+
- [uv](https://docs.astral.sh/uv/)

```bash
uv sync
```

### Create and Run Tests

Create tests within the `tests` subfolder and
then run:

```bash
uv run pytest
```

You can also test the `target-firestore` CLI interface directly using `uv run`:

```bash
uv run target-firestore --help
```

### Testing with [Meltano](https://meltano.com/)

_**Note:** This target will work in any Singer environment and does not require Meltano.
Examples here are for convenience and to streamline end-to-end orchestration scenarios._

<!--
Developer TODO:
Your project comes with a custom `meltano.yml` project file already created. Open the `meltano.yml` and follow any "TODO" items listed in
the file.
-->

Next, install Meltano (if you haven't already) and any needed plugins:

```bash
# Install meltano
pipx install meltano
# Initialize meltano within this directory
cd target-firestore
meltano install
```

Now you can test and orchestrate using Meltano:

```bash
# Test invocation:
meltano invoke target-firestore --version

# OR run a test ELT pipeline with the Smoke Test sample tap:
meltano run tap-smoke-test target-firestore
```

### SDK Dev Guide

See the [dev guide](https://sdk.meltano.com/en/latest/dev_guide.html) for more instructions on how to use the Meltano Singer SDK to
develop your own Singer taps and targets.
