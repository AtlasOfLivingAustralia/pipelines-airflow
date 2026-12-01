import time

from ala import ala_helper

_EXPIRY_BUFFER_SECONDS = 60
_TOKEN_CACHE: dict[tuple[str, str, str], tuple[str, float]] = {}


class Authenticator:

    def __init__(self, token_url, client_id, client_secret, scope) -> None:
        self.token_url = token_url
        self.client_id = client_id
        self.client_secret = client_secret
        self.scope = scope

    def get_token(self):
        cache_key = (self.token_url, self.client_id, self.scope)
        cached = _TOKEN_CACHE.get(cache_key)
        if cached and time.monotonic() < cached[1]:
            return cached[0]

        print(f"Authenticating with {self.token_url}")
        response = ala_helper.http_request_with_retry(
            "POST",
            self.token_url,
            data={"grant_type": "client_credentials", "scope": self.scope},
            auth=(self.client_id, self.client_secret),
            max_retries=5,
        )
        response_text = response.json()
        access_token = response_text["access_token"]

        expires_in = int(response_text.get("expires_in", 300))
        expires_at = time.monotonic() + max(0, expires_in - _EXPIRY_BUFFER_SECONDS)
        _TOKEN_CACHE[cache_key] = (access_token, expires_at)
        print(f"Access token is acquired successfully from {self.token_url}, client id {self.client_id}")
        return access_token
