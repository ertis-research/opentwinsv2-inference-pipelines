import re
from typing import Any, Dict, Optional

import httpx

PAGE_SIZE = 100
MAX_PAGES = 50  # safety cap to avoid endless paging

# Explicit timeouts so a stuck Bentloy cannot hang the API or the worker.
LIST_MODELS_TIMEOUT = httpx.Timeout(30.0)
PREDICT_TIMEOUT = httpx.Timeout(60.0, connect=10.0)


class BentloyError(Exception):
    """Bentloy failed, rejected the request or answered something unusable.

    It never means "model not found": get_model returns None for that.
    """


_URL_PATTERN = re.compile(r"https?://[^\s\"'<>]+", re.IGNORECASE)


def _error_detail(response: httpx.Response) -> str:
    """Reason given by Bentloy, without service addresses (clients of the API see it)."""
    try:
        body = response.json()
    except ValueError:
        body = None
    detail = str(body["detail"]) if isinstance(body, dict) and "detail" in body else response.text
    host = response.request.url.netloc.decode("ascii")
    return re.sub(rf"(?<!\w){re.escape(host)}(?!\w)", "<address>", _URL_PATTERN.sub("<address>", detail))[:500]


class BentloyService:
    url: str

    def __init__(self, url: str):
        self.url = url

    async def _post_json(self, client: httpx.AsyncClient, path: str, payload: Dict[str, Any], action: str) -> Any:
        """POST to Bentloy and return the decoded JSON. Every failure becomes a BentloyError.

        Messages carry the exception class, never its text: that text can include the service address.
        """
        try:
            response = await client.post(f"{self.url}{path}", json=payload)
        except (httpx.HTTPError, httpx.InvalidURL) as e:
            raise BentloyError(f"Could not {action}: {type(e).__name__}") from e
        if response.status_code == 400:
            raise BentloyError(f"Bentloy rejected the request to {action}: {_error_detail(response)}")
        if not response.is_success:
            raise BentloyError(f"Could not {action}: Bentloy answered HTTP {response.status_code}")
        try:
            return response.json()
        except ValueError as e:
            raise BentloyError(f"Could not {action}: Bentloy answered invalid JSON") from e

    async def get_model(self, model_name: str) -> Optional[Dict[str, Any]]:
        """Find the model with exactly this name.

        Returns None only when discovery worked and no model has that name.
        Raises BentloyError for any failure, so a failure is never taken for a missing model.
        """
        # `query` is a case-insensitive substring match on `inferred_model_name`, so several
        # models can match (e.g. "churn_v2" also matches "churn_v2_eu"). We page through the
        # results and require an exact match on the name.
        action = "list the models"
        # One client for all pages: creating a client is slow (it loads the TLS certificates).
        async with httpx.AsyncClient(timeout=LIST_MODELS_TIMEOUT) as client:
            return await self._find_exact_model(client, model_name, action)

    async def _find_exact_model(
        self, client: httpx.AsyncClient, model_name: str, action: str
    ) -> Optional[Dict[str, Any]]:
        for page in range(1, MAX_PAGES + 1):
            body = await self._post_json(
                client, "/list_models", {"page": page, "page_size": PAGE_SIZE, "query": model_name}, action
            )
            if not isinstance(body, dict):
                raise BentloyError(f"Could not {action}: unexpected response from Bentloy")
            discovery = body.get("discovery") or {}
            if not isinstance(discovery, dict):
                raise BentloyError(f"Could not {action}: unexpected response from Bentloy")
            if discovery.get("status") == "error":
                raise BentloyError(f"Bentloy model discovery failed: {discovery.get('error')}")
            models = body.get("discovered_models")
            if not isinstance(models, list) or not all(isinstance(model, dict) for model in models):
                raise BentloyError(f"Could not {action}: unexpected response from Bentloy")
            for model in models:
                if model.get("inferred_model_name") == model_name:
                    return model
            pagination = body.get("pagination") or {}
            model_pagination = (pagination.get("discovered_models") or {}) if isinstance(pagination, dict) else None
            if not isinstance(model_pagination, dict):
                raise BentloyError(f"Could not {action}: unexpected response from Bentloy")
            if not model_pagination.get("has_next"):
                return None
        raise BentloyError(
            f"Could not {action}: more than {MAX_PAGES} pages of models match '{model_name}', "
            "so the model cannot be told apart from the others"
        )

    async def infere_with_model(self, model_name: str, input: Dict[str, Any]) -> Any:
        """Use the deployed model to infere and predict.

        Raises BentloyError when the model is missing or Bentloy fails. Never returns an empty
        result instead of an error.
        """
        model = await self.get_model(model_name)
        if model is None:
            raise BentloyError(f"Model {model_name} was not found in Bentloy")
        service_name = model.get("service_name", model_name)
        predict_url = model.get("predict_endpoint", f"http://{service_name}:3000/predict")

        payload = {
            "model_name": model.get("inferred_model_name", model_name),
            "model_url": predict_url,
            "data": input
        }
        async with httpx.AsyncClient(timeout=PREDICT_TIMEOUT) as client:
            response_json = await self._post_json(client, "/predict", payload, f"get a prediction from {model_name}")
        if isinstance(response_json, dict):
            return response_json.get("predictions", response_json)
        if isinstance(response_json, list):
            return response_json
        raise BentloyError(f"Could not get a prediction from {model_name}: unexpected response from Bentloy")
