import logging

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from platform_app.api.core.ids import new_request_id

logger = logging.getLogger("ecommerce_api.error")

_REQUEST_ID_HEADER = "X-Request-ID"


class RequestContextMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:
        request_id = new_request_id()
        request.state.request_id = request_id
        try:
            response = await call_next(request)
        except Exception:
            logger.exception(
                "request_failed",
                extra={
                    "request_id": request_id,
                    "error_code": getattr(request.state, "error_code", "INTERNAL_ERROR"),
                },
            )
            raise

        response.headers[_REQUEST_ID_HEADER] = request_id
        return response
