import argparse
import asyncio
import json
import logging
import select
import signal
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from meshcore import MeshCore, EventType

from config_loader import load_config
from dedupe import MessageDeduper
from models import parse_meshcore_event


try:
    sys.stdout.reconfigure(line_buffering=True)
    sys.stderr.reconfigure(line_buffering=True)
except AttributeError:
    pass


_stdin_old_settings: object | None = None


def save_message(path: str, event: dict[str, Any]) -> None:
    file_path = Path(path)
    file_path.parent.mkdir(parents=True, exist_ok=True)

    with file_path.open("a", encoding="utf-8") as f:
        f.write(json.dumps(event, ensure_ascii=False) + "\n")


def setup_channel_logger(
    channel_idx: int | str,
    config,
) -> logging.Logger:
    logger_name = f"meshcore.channel_{channel_idx}"
    logger = logging.getLogger(logger_name)

    if logger.handlers:
        return logger

    log_level = getattr(logging, config.logging.log_level.upper(), logging.INFO)
    logger.setLevel(log_level)

    log_file = Path(config.logging.log_dir) / f"channel_{channel_idx}.log"
    log_file.parent.mkdir(parents=True, exist_ok=True)

    handler = logging.FileHandler(log_file, encoding="utf-8")
    handler.setLevel(log_level)

    formatter = logging.Formatter(config.logging.log_format)
    handler.setFormatter(formatter)

    logger.addHandler(handler)
    logger.propagate = False

    return logger


_channel_loggers = {}


def get_channel_logger(
    channel_idx: int | str,
    config,
) -> logging.Logger:
    if channel_idx not in _channel_loggers:
        _channel_loggers[channel_idx] = setup_channel_logger(channel_idx, config)
    return _channel_loggers[channel_idx]


def _calculate_message_age(raw_payload: dict[str, Any]) -> float | None:
    sender_timestamp = raw_payload.get("sender_timestamp")
    if sender_timestamp is None:
        return None

    try:
        sender_ts = float(sender_timestamp)
    except (TypeError, ValueError):
        return None

    received_ts = datetime.now(timezone.utc).timestamp()
    return received_ts - sender_ts


def _extract_hops(raw_payload: dict[str, Any]) -> int | None:
    for key in ["path_len", "hops", "hop_count"]:
        value = raw_payload.get(key)
        if value is None:
            continue
        try:
            return int(value)
        except (TypeError, ValueError):
            continue
    return None


def resolve_channel_log_path(path_template: str, event: dict[str, Any]) -> str:
    channel_idx = event.get("raw_payload", {}).get("channel_idx")
    if channel_idx is None:
        channel_idx = event.get("channel")

    if channel_idx is None:
        channel_label = "unknown"
    else:
        channel_label = str(channel_idx)

    return path_template.format(channel_idx=channel_label)


def normalize_meshcore_library_event(event) -> dict[str, Any]:
    """
    Convert meshcore library Event object into the dict format our bridge uses.

    We preserve the full MeshCore payload and attributes because useful fields,
    like path hashes, may be exposed by different firmware/library versions
    under different names.
    """
    payload = event.payload or {}
    attributes = getattr(event, "attributes", {}) or {}

    sender = (
        payload.get("sender")
        or payload.get("pubkey_prefix")
        or payload.get("from")
        or attributes.get("sender")
        or attributes.get("pubkey_prefix")
        or "unknown"
    )

    text = payload.get("text") or ""
    if sender == "unknown" and ":" in text:
        candidate, sep, remainder = text.partition(":")
        if candidate.strip():
            sender = candidate.strip()
            text = remainder.lstrip()

    channel_idx = payload.get("channel_idx")
    if channel_idx is None:
        channel_idx = attributes.get("channel_idx")

    if channel_idx is not None:
        channel_idx = int(channel_idx)

    received_at = datetime.now(timezone.utc).isoformat()

    raw_payload = dict(payload)
    raw_payload["meshcore_attributes"] = dict(attributes)

    raw_payload["type"] = payload.get("type", "CHAN")
    raw_payload["channel_idx"] = channel_idx
    raw_payload["text"] = text
    raw_payload["sender_timestamp"] = (
        payload.get("sender_timestamp")
        or payload.get("timestamp")
        or attributes.get("sender_timestamp")
        or attributes.get("timestamp")
    )

    return {
        "received_at": received_at,
        "sender": sender,
        "channel": None,
        "text": text,
        "raw_payload": raw_payload,
        "event_type": "CHANNEL_MSG_RECV",
    }


def handle_meshcore_event(
    event: dict[str, Any],
    config,
    deduper: MessageDeduper | None,
) -> None:
    print("Received event:", event.get("event_type"), flush=True)

    message = parse_meshcore_event(event)

    print("Parsed message:", flush=True)
    print("  channel_idx:", message.channel_idx, flush=True)
    print("  sender:", message.sender, flush=True)
    print("  text:", message.text, flush=True)

    if deduper and deduper.is_duplicate(message):
        print(f"Duplicate skipped: {message.text}", flush=True)
        return

    if config.logging.save_messages:
        raw_payload = event.get("raw_payload", {})

        extra_fields = {}
        if "sender" in config.logging.include_fields:
            extra_fields["sender"] = message.sender
        if "text" in config.logging.include_fields:
            extra_fields["text"] = message.text
        if "channel_idx" in config.logging.include_fields:
            extra_fields["channel_idx"] = message.channel_idx
        if "hops" in config.logging.include_fields:
            hops = _extract_hops(raw_payload)
            extra_fields["hops"] = hops if hops is not None else "N/A"
        if "age" in config.logging.include_fields:
            age = _calculate_message_age(raw_payload)
            extra_fields["age"] = f"{age:.1f}s" if age is not None else "N/A"
        if "timestamp" in config.logging.include_fields:
            extra_fields["timestamp"] = event.get("received_at", "unknown")
        if "raw_payload" in config.logging.include_fields:
            extra_fields["raw_payload"] = json.dumps(raw_payload, ensure_ascii=False)

        channel_label = message.channel_idx if message.channel_idx is not None else "unknown"
        logger = get_channel_logger(channel_label, config)
        logger.info("", extra=extra_fields)
        print("Logged message to channel logger", flush=True)


def fake_meshcore_listener():
    yield {
        "received_at": datetime.now(timezone.utc).isoformat(),
        "sender": "unknown",
        "channel": None,
        "text": "Xzbit: Bzzz",
        "raw_payload": {
            "type": "CHAN",
            "channel_idx": 1,
            "path_hash_mode": 0,
            "path_len": 0,
            "txt_type": 0,
            "sender_timestamp": datetime.now(timezone.utc).timestamp(),
            "text": "Xzbit: Bzzz",
        },
        "event_type": "CHANNEL_MSG_RECV",
    }


def _wait_for_q_windows(stop_event: asyncio.Event) -> None:
    import msvcrt

    try:
        while not stop_event.is_set():
            if msvcrt.kbhit():
                char = msvcrt.getwch()
                if char.lower() == "q":
                    return
            time.sleep(0.1)
    except KeyboardInterrupt:
        return


def _enable_unix_raw_mode() -> object | None:
    import termios
    import tty

    if not sys.stdin.isatty():
        return None

    fd = sys.stdin.fileno()
    old_settings = termios.tcgetattr(fd)
    tty.setcbreak(fd)
    return old_settings


def _disable_unix_raw_mode(old_settings: object | None) -> None:
    if old_settings is None or not sys.stdin.isatty():
        return

    import termios

    fd = sys.stdin.fileno()
    termios.tcsetattr(fd, termios.TCSADRAIN, old_settings)


def _wait_for_q_unix(stop_event: asyncio.Event) -> None:
    if not sys.stdin.isatty():
        while not stop_event.is_set():
            line = sys.stdin.readline()
            if not line:
                break
            if line.strip().lower() == "q":
                return
        return

    while not stop_event.is_set():
        readable, _, _ = select.select([sys.stdin], [], [], 0.1)
        if readable:
            char = sys.stdin.read(1)
            if not char:
                break
            if char.lower() == "q":
                return


def read_quit(stop_event: asyncio.Event, loop: asyncio.AbstractEventLoop) -> None:
    if sys.platform == "win32":
        _wait_for_q_windows(stop_event)
    else:
        _wait_for_q_unix(stop_event)

    loop.call_soon_threadsafe(stop_event.set)


async def run_real_meshcore_listener(config, deduper, stop_event: asyncio.Event) -> None:
    print("Connecting to MeshCore companion...", flush=True)
    print("Device:", config.meshcore.device, flush=True)
    print("Baudrate:", config.meshcore.baudrate, flush=True)

    meshcore = await MeshCore.create_serial(
        config.meshcore.device,
        config.meshcore.baudrate,
        debug=False,
    )

    print("Connected to MeshCore companion", flush=True)

    async def channel_handler(event):
        print("Raw MeshCore library event:", event, flush=True)
        print("Event payload:", event.payload, flush=True)
        print("Event attributes:", getattr(event, "attributes", {}), flush=True)
        print("Event dict:", getattr(event, "__dict__", {}), flush=True)

        normalized_event = normalize_meshcore_library_event(event)
        handle_meshcore_event(
            normalized_event,
            config,
            deduper,
        )

    meshcore.subscribe(EventType.CHANNEL_MSG_RECV, channel_handler)

    print("Subscribed to MeshCore channel messages", flush=True)

    await meshcore.start_auto_message_fetching()
    print("Auto message fetching started", flush=True)
    print("Capturing messages. Press 'q' to stop.", flush=True)

    try:
        await stop_event.wait()
    finally:
        print("Stopping MeshCore listener...", flush=True)
        try:
            await asyncio.wait_for(meshcore.stop_auto_message_fetching(), timeout=10)
        except asyncio.TimeoutError:
            print("Timeout while stopping auto fetching", flush=True)
        except Exception as e:
            print(f"Error stopping auto fetching: {e}", flush=True)

        try:
            await asyncio.wait_for(meshcore.disconnect(), timeout=10)
        except asyncio.TimeoutError:
            print("Timeout while disconnecting MeshCore", flush=True)
        except Exception as e:
            print(f"Error disconnecting MeshCore: {e}", flush=True)


async def async_main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--config",
        default="config.yaml",
        help="Path to YAML config file",
    )
    parser.add_argument(
        "--test",
        action="store_true",
        help="Send a fake MeshCore message for testing",
    )

    args = parser.parse_args()

    print("Starting saver", flush=True)
    config = load_config(args.config)
    print("Loaded config", flush=True)

    deduper = None
    if config.dedupe.enabled:
        deduper = MessageDeduper(ttl_seconds=config.dedupe.ttl_seconds)
        print("Dedupe enabled", flush=True)

    if args.test:
        print("Running in test mode", flush=True)
        for event in fake_meshcore_listener():
            handle_meshcore_event(event, config, deduper)
        return

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()

    old_settings = None
    if sys.platform != "win32":
        old_settings = _enable_unix_raw_mode()

    quit_thread = threading.Thread(target=read_quit, args=(stop_event, loop))
    quit_thread.start()

    if sys.platform == "win32":
        signal.signal(signal.SIGINT, lambda signum, frame: stop_event.set())
    else:
        loop.add_signal_handler(signal.SIGINT, stop_event.set)

    try:
        await run_real_meshcore_listener(config, deduper, stop_event)
    finally:
        stop_event.set()
        if sys.platform != "win32":
            _disable_unix_raw_mode(old_settings)
        quit_thread.join(timeout=2)


def main() -> None:
    asyncio.run(async_main())


if __name__ == "__main__":
    main()
