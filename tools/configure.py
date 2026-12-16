"""Write a new local credential file without printing its contents."""
from pathlib import Path
from secrets import token_urlsafe
ROOT=Path(__file__).resolve().parents[1]
try:
    with (ROOT/".env").open("x", encoding="utf-8",newline="\n") as f:
        f.write("TITAN_TOKEN="+token_urlsafe(36)+"\nTITAN_PEER_TOKEN="+token_urlsafe(36)+"\n")
    print("Created TITAN's local credentials.")
except FileExistsError:
    print("Kept existing TITAN credentials.")
