import pathlib

from fastapi import staticfiles
from starlette import datastructures
from starlette import exceptions
from starlette import responses
from starlette import types

_INDEX_FILE_NAME = "index.html"
_BACKEND_PATH_ROOTS = frozenset(["api", "services", "docs", "redoc", "openapi.json"])


class SinglePageAppStaticFiles(staticfiles.StaticFiles):
    """Serves the Web app's index.html for unknown page paths.

    The Web app routes pages like /runs/<id> in the browser, so reloading such a page
    must return the app instead of a 404. Missing asset files and unknown backend paths
    still return 404.
    """

    async def get_response(self, path: str, scope: types.Scope) -> responses.Response:
        try:
            response = await super().get_response(path, scope)
        except exceptions.HTTPException as ex:
            if ex.status_code == 404 and _is_web_app_page(path, scope):
                return await super().get_response(_INDEX_FILE_NAME, scope)
            raise
        if response.status_code == 404 and _is_web_app_page(path, scope):
            return await super().get_response(_INDEX_FILE_NAME, scope)
        return response


def _is_web_app_page(path: str, scope: types.Scope) -> bool:
    pure_path = pathlib.PurePath(path)
    if pure_path.parts and pure_path.parts[0] in _BACKEND_PATH_ROOTS:
        return False
    return not pure_path.suffix or _accepts_html(scope)


def _accepts_html(scope: types.Scope) -> bool:
    return "text/html" in datastructures.Headers(scope=scope).get("accept", "")
