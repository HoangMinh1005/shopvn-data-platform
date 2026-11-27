"""Create local-only Superset credentials in a separate git-ignored environment file."""

import secrets
from pathlib import Path


def main():
    path = Path("runtime/superset/credentials.env")
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open("x", encoding="utf-8") as out:
            out.write("SUPERSET_SECRET_KEY=" + secrets.token_urlsafe(64) + "\n")
            out.write("SUPERSET_ADMIN_PASSWORD=" + secrets.token_urlsafe(32) + "\n")
    except FileExistsError:
        pass
    print(f"Superset local credentials: {path} (not printed or rotated)")


if __name__ == "__main__":
    main()
