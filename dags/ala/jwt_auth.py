import time
from ala import ala_helper

class Token:

    expiration_buffer = 10 # A buffer in seconds for calls that are made very close to expiry time

    def __init__(self, access_token: str, expires_in: int, token_type: str):
        self.access_token = access_token
        self.token_type = token_type
        self.expire_time = int(time.time()) + (expires_in - self.expiration_buffer)

    def expired(self, refresh_when_remaining: int) -> bool:
        return int(time.time()) >= (self.expire_time - refresh_when_remaining)

    def get_key(self) -> str:
        return self.access_token

# Module level token dict for storing generated tokens
tokens: dict[str, Token] = {}

def get_token(token_url: str, client_id: str, client_secret: str, scope: str, refresh_when_remaining: int = 0) -> str:
    token_key = f"{client_id}-{scope}"
    current_token = tokens.get(token_key, None)

    # Use existing token if one exists
    if current_token is not None:
        print(f"Previous token exists for client id {client_id} with scope {scope}")
        if not current_token.expired(refresh_when_remaining): # Use current token if not expired
            return current_token.get_key()

        print("Token is expired, generating a new one")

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

    expires_in = data.get("expires_in", 0)
    token_type = data.get("token_type", "Unknown") # Unused currently

    new_token = Token(access_token, expires_in, token_type)
    tokens[token_key] = new_token

    print(f"Access token is acquired successfully from {token_url}, client id {client_id} ")
    return new_token.get_key()
