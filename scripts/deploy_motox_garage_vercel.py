"""Bouw Motox-catalogus + fitment.bin en deploy motox-garage naar Vercel.

Bron is global.fits_on op ktm-shop-nederland (e-Bihr, motofilter). POS-kopieën
zonder fits_on leveren geen model.

Vereist: SHOPIFY_MOTOX_* in env, VERCEL_TOKEN (of ingelogde Vercel CLI).
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import requests

ROOT = Path(__file__).resolve().parents[1]
STAGE_SCRIPT = ROOT / "scripts" / "stage_motox_garage_vercel.py"
TEAM = "team_2Y41wljbzDGs0xqwn9vGD8Ie"
PROJECT_NAME = "motox-garage"


def run(cmd: list[str], *, cwd: Path | None = None) -> None:
    print("+", " ".join(cmd), flush=True)
    subprocess.check_call(cmd, cwd=str(cwd or ROOT))


def _upsert_vercel_env(vercel_token: str, pairs: dict[str, str]) -> None:
    """Zet leestoken/shop op Vercel zodat /proxy/collection Admin GraphQL gebruikt."""
    wanted = {key: value for key, value in pairs.items() if value}
    if not wanted:
        return
    headers = {
        "Authorization": f"Bearer {vercel_token}",
        "Content-Type": "application/json",
    }
    team_q = f"?teamId={TEAM}"
    listed = requests.get(
        f"https://api.vercel.com/v9/projects/{PROJECT_NAME}/env{team_q}",
        headers=headers,
        timeout=(15, 60),
    )
    listed.raise_for_status()
    existing = {
        item.get("key"): item.get("id")
        for item in (listed.json() or {}).get("envs") or []
        if isinstance(item, dict) and item.get("key")
    }
    for key, value in wanted.items():
        payload = {
            "key": key,
            "value": value,
            "type": "encrypted",
            "target": ["production", "preview", "development"],
        }
        env_id = existing.get(key)
        if env_id:
            response = requests.patch(
                f"https://api.vercel.com/v9/projects/{PROJECT_NAME}/env/{env_id}{team_q}",
                headers=headers,
                json={"value": value, "type": "encrypted", "target": payload["target"]},
                timeout=(15, 60),
            )
        else:
            response = requests.post(
                f"https://api.vercel.com/v10/projects/{PROJECT_NAME}/env{team_q}",
                headers=headers,
                json=payload,
                timeout=(15, 60),
            )
        if response.status_code >= 400:
            raise RuntimeError(f"Vercel env {key} opslaan mislukt ({response.status_code})")
        print(f"Vercel env bijgewerkt: {key}", flush=True)


def main() -> int:
    run([sys.executable, str(ROOT / "scripts" / "export_motox_vehicle_catalog.py")])
    run([sys.executable, str(ROOT / "scripts" / "build_motox_fitment_index.py")])
    run([sys.executable, str(ROOT / "scripts" / "build_motox_fitment_compact.py")])
    run([sys.executable, str(STAGE_SCRIPT)])
    stage = ROOT / "motox" / "garage" / "host" / "stage"
    token = (os.environ.get("VERCEL_TOKEN") or "").strip()
    shop = (os.environ.get("SHOPIFY_MOTOX_SHOP_DOMAIN") or "").strip()
    access = (os.environ.get("SHOPIFY_MOTOX_ACCESS_TOKEN") or "").strip()
    api_version = (os.environ.get("SHOPIFY_MOTOX_ADMIN_API_VERSION") or "2024-10").strip()
    if token:
        _upsert_vercel_env(
            token,
            {
                "SHOPIFY_MOTOX_SHOP_DOMAIN": shop,
                "SHOPIFY_SHOP_DOMAIN": shop,
                "SHOPIFY_MOTOX_ACCESS_TOKEN": access,
                "SHOPIFY_ACCESS_TOKEN": access,
                "SHOPIFY_MOTOX_ADMIN_API_VERSION": api_version,
                "SHOPIFY_ADMIN_API_VERSION": api_version,
            },
        )
    link = [
        "npx",
        "--yes",
        "vercel@60.0.1",
        "link",
        "--yes",
        "--project",
        PROJECT_NAME,
        "--scope",
        TEAM,
    ]
    deploy = [
        "npx",
        "--yes",
        "vercel@60.0.1",
        "deploy",
        "--prod",
        "--yes",
        "--scope",
        TEAM,
    ]
    if token:
        link.extend(["--token", token])
        deploy.extend(["--token", token])
    run(link, cwd=stage)
    run(deploy, cwd=stage)
    print("Motox garage gedeployed.", flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
