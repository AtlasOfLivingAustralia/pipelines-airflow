import time
from ala import ala_helper

class Token:

    refresh_when_remaining = 60

    def __init__(self, access_token: str, expires_in: int, token_type: str):
        self.access_token = access_token
        self.token_type = token_type

        self.refresh_time = int(time.time()) + (expires_in - self.refresh_when_remaining)

    def expires_soon(self) -> bool:
        return int(time.time()) >= self.refresh_time

# Module level token dict for storing generated tokens
tokens: dict[str, Token] = {}

def get_token(token_url: str, client_id: str, client_secret: str, scope: str) -> str:
    token_key = f"{token_url}-{client_id}-{scope}"
    current_token = tokens.get(token_key, None)

    # Use existing token if one exists and is not expiring soon
    if current_token is not None and not current_token.expires_soon():
        return current_token.access_token

    print(f'Authencticating with {token_url}')
    response = ala_helper.http_request_with_retry(
        "POST",
        token_url,
        data={"grant_type": "client_credentials", "scope": scope},
        auth=(client_id, client_secret),
        max_retries=5,
    )

    data: dict = response.json()
    access_token = data.get("access_token", None)
    if access_token is None:
        raise Exception("No access token granted")

    expires_in = data.get("expires_in", 3600)
    token_type = data.get("token_type", "Unknown") # Unused currently

    new_token = Token(access_token, expires_in, token_type)
    tokens[token_key] = new_token

    print(f"Access token is acquired successfully from {token_url}, client id {client_id} ")
    return new_token.access_token
