import logging

from aiohttp import web

from .server import application

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    web.run_app(application(), host="0.0.0.0", port=8080, access_log=None)
