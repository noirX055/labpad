from typing import Any, Dict, Optional
import httpx
from fastapi import HTTPException, status

from shared.config import ServiceConfig
from shared.logger import get_request_id, get_service_logger


class ServiceHttpClient:
    """
    Synchronous HTTP client for inter-service communication (REST).
    - Automatically injects X-Request-ID header for distributed tracing.
    - Supports both real network HTTP calls and optional registered FastAPI TestClient registry
      for fast, deterministic unit/integration testing.
    - Handles timeouts and upstream service failures gracefully without exposing stack traces.
    """

    _test_clients: Dict[str, Any] = {}

    @classmethod
    def register_test_client(cls, service_name: str, client: Any) -> None:
        cls._test_clients[service_name] = client

    @classmethod
    def clear_test_clients(cls) -> None:
        cls._test_clients.clear()

    @classmethod
    def request(
        cls,
        caller_service: str,
        target_service: str,
        method: str,
        path: str,
        json_body: Optional[Dict[str, Any]] = None,
        params: Optional[Dict[str, Any]] = None,
        headers: Optional[Dict[str, str]] = None,
        timeout: float = 5.0,
    ) -> Dict[str, Any]:
        logger = get_service_logger(caller_service)
        req_headers = {"X-Request-ID": get_request_id()}
        if headers:
            req_headers.update(headers)

        # If running inside an in-memory test harness, route directly through the registered TestClient
        if target_service in cls._test_clients:
            test_client = cls._test_clients[target_service]
            resp = test_client.request(
                method=method,
                url=path,
                json=json_body,
                params=params,
                headers=req_headers,
            )
            if resp.status_code >= 400:
                detail = resp.json().get("error", {}).get("message", resp.text) if resp.text else "Upstream error"
                raise HTTPException(status_code=resp.status_code, detail=detail)
            return resp.json()

        base_url = ServiceConfig.get_service_url(target_service)
        url = f"{base_url.rstrip('/')}/{path.lstrip('/')}"
        try:
            with httpx.Client(timeout=timeout) as client:
                resp = client.request(
                    method=method,
                    url=url,
                    json=json_body,
                    params=params,
                    headers=req_headers,
                )
            if resp.status_code >= 400:
                try:
                    err_payload = resp.json()
                    detail = (
                        err_payload.get("error", {}).get("message")
                        or err_payload.get("detail")
                        or resp.text
                    )
                except Exception:
                    detail = resp.text
                logger.warning(
                    f"Upstream {target_service} returned HTTP {resp.status_code}: {detail}"
                )
                raise HTTPException(status_code=resp.status_code, detail=detail)
            return resp.json()
        except HTTPException:
            raise
        except httpx.TimeoutException as exc:
            logger.error(f"Timeout calling {target_service} at {url}: {exc}")
            raise HTTPException(
                status_code=status.HTTP_504_GATEWAY_TIMEOUT,
                detail=f"Upstream service '{target_service}' timed out",
            ) from exc
        except httpx.RequestError as exc:
            logger.error(f"Connection error calling {target_service} at {url}: {exc}")
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail=f"Upstream service '{target_service}' is currently unavailable",
            ) from exc
