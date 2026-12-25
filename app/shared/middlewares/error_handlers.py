from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from starlette.middleware.base import BaseHTTPMiddleware

from app.shared.middlewares.exceptions import (BadRequestException,
                                               CustomHTTPException,
                                               ForbiddenException,
                                               ItemNotFoundException,
                                               UnauthorizedException)


async def custom_http_exception_handler(request: Request, exc: CustomHTTPException):
    return JSONResponse(
        status_code=exc.status_code,
        content=exc.to_dict()
    )

async def item_not_found_exception_handler(request: Request, exc: ItemNotFoundException):
    return JSONResponse(
        status_code=exc.status_code,
        content=exc.to_dict()
    )

async def unauthorized_exception_handler(request: Request, exc: UnauthorizedException):
    return JSONResponse(
        status_code=exc.status_code,
        content=exc.to_dict()
    )

async def bad_request_exception_handler(request: Request, exc: BadRequestException):
    return JSONResponse(
        status_code=exc.status_code,
        content=exc.to_dict()
    )

async def forbidden_exception_handler(request: Request, exc: ForbiddenException):
    return JSONResponse(
        status_code=exc.status_code,
        content=exc.to_dict()
    )

async def general_exception_handler(request: Request, exc: Exception):
    return JSONResponse(
        status_code=500,
        content={
                "type": "InternalServerError",
                "message": "An unexpected error occurred.",
                "error": str(exc),

            },
    )


class GeneralExceptionMiddleware(BaseHTTPMiddleware):
    """Catches whatever exception escapes the router/other handlers below.

    This has to be real ASGI middleware added via app.add_middleware(),
    not an app.add_exception_handler(Exception, ...) registration: Starlette
    wires a handler registered for the base Exception (or 500) into
    ServerErrorMiddleware, which wraps *outside* CORSMiddleware, so that
    response never gets CORS headers. A caller on a different origin (e.g.
    the local dev frontend on :4200 hitting the backend on :8080) then has
    its browser silently discard the response for missing CORS headers, so
    any backend crash shows up there as a generic connection failure
    instead of the real error. Being user middleware added before
    CORSMiddleware keeps this one inside it, so its response is still
    CORS-wrapped like any normal response.
    """
    async def dispatch(self, request: Request, call_next):
        try:
            return await call_next(request)
        except Exception as exc:
            return await general_exception_handler(request, exc)


# Registering all exception handlers as a group
def register_error_handlers(app: FastAPI):
    app.add_exception_handler(CustomHTTPException, custom_http_exception_handler)
    app.add_exception_handler(ItemNotFoundException, item_not_found_exception_handler)
    app.add_exception_handler(UnauthorizedException, unauthorized_exception_handler)
    app.add_exception_handler(BadRequestException, bad_request_exception_handler)
    app.add_exception_handler(ForbiddenException, forbidden_exception_handler)
    # Added before CORSMiddleware (see main.py) so it stays inside it - see
    # GeneralExceptionMiddleware's docstring for why that ordering matters.
    app.add_middleware(GeneralExceptionMiddleware)