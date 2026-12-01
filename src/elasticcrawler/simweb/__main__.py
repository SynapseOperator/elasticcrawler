"""Command-line entry point for the HTTP service and independent truth tools."""

import argparse
import logging
import os
from contextlib import ExitStack
from dataclasses import replace
from threading import Thread

from . import audit
from .model import Config
from .server import create_server, observation_server


def serve(args: argparse.Namespace) -> None:
    config = Config.from_file(args.config)
    if args.faults:
        config = replace(config, faults=True)
    logging.basicConfig(level=args.log_level, format="%(levelname)s %(name)s %(message)s")
    with ExitStack() as stack:
        server = stack.enter_context(create_server(config, (args.bind, args.port)))
        if port := os.environ.get("EC_OBSERVATION_PORT"):
            listener = stack.enter_context(observation_server(server, (args.bind, int(port))))
            thread = Thread(target=listener.serve_forever, daemon=True)
            thread.start()
            stack.callback(thread.join)
            stack.callback(listener.shutdown)
        logging.getLogger(__name__).info(
            "serving %d pages on %d sites at %s:%d",
            config.pages,
            config.sites,
            *server.server_address,
        )
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


def main() -> int | None:
    parser = argparse.ArgumentParser(prog="python -m elasticcrawler.simweb")
    commands = parser.add_subparsers(required=True)
    http = commands.add_parser("serve", help="start the virtual HTTP sites")
    http.add_argument("--config", default="configs/small.toml")
    http.add_argument("--bind", default="127.0.0.1")
    http.add_argument("--port", type=int, default=8080)
    http.add_argument("--faults", action="store_true", help="enable the isolated /fault/ endpoints")
    http.add_argument("--log-level", choices=["DEBUG", "INFO", "WARNING"], default="INFO")
    http.set_defaults(func=serve)
    audit.register_commands(commands)
    args = parser.parse_args()
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
