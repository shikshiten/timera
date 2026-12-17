"""One-time helper to generate yt_token.json from client_secret.json via browser OAuth."""

from pathlib import Path
from google_auth_oauthlib.flow import InstalledAppFlow

BASE_DIR = Path(__file__).resolve().parent
SCOPES = ["https://www.googleapis.com/auth/youtube"]


def main() -> None:
    secret_path = BASE_DIR / "client_secret.json"
    token_path = BASE_DIR / "yt_token.json"
    flow = InstalledAppFlow.from_client_secrets_file(str(secret_path), SCOPES)
    creds = flow.run_local_server(port=8080, prompt="consent", access_type="offline")
    token_path.write_text(creds.to_json(), encoding="utf-8")
    print(f"Saved YouTube token to {token_path}")


if __name__ == "__main__":
    main()
