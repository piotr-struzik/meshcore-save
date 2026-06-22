# meshcore-save

Save MeshCore channel messages from a USB-connected MeshCore companion to separate per-channel log files.

## Setup

```bash
uv add meshcore pyyaml
cp config.example.yaml config.yaml
nano config.yaml
```

Configure your MeshCore device and logging settings in `config.yaml`.

## Test

```bash
uv run python -u bot.py --config config.yaml --test
```

## Run

```bash
uv run python -u bot.py --config config.yaml
```

## Logging

By default, messages are saved to separate log files per MeshCore channel (e.g. `logs/channel_1.log`) using Python's logging module.

Configure logging in `config.yaml`:
- `log_dir`: directory for log files
- `log_level`: Python logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
- `log_format`: format string for log messages (e.g. `"%(asctime)s | %(sender)s | %(text)s | hops: %(hops)s | age: %(age)s"`)
- `include_fields`: list of fields to make available in log format. Available fields: `sender`, `text`, `channel_idx`, `hops`, `age`, `timestamp`, `raw_payload`

Example formats:
- Simple: `"%(sender)s: %(text)s"`
- With metadata: `"[%(asctime)s] %(sender)s (hops: %(hops)s, age: %(age)s): %(text)s"`
- JSON: `"{'sender': '%(sender)s', 'text': '%(text)s', 'age': '%(age)s'}"`

## Notes

## Notes

- Keep `config.yaml` private because it contains MeshCore device settings.
- `path_len` is displayed as `hops` in logs.
- If the MeshCore API exposes path hashes, they will be available as `path` (configure `include_fields` to use it).
- `age` is calculated from sender timestamp versus receive timestamp; it may include clock skew.
