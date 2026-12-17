#!/usr/bin/env python3
"""EJIS delta-import Motox: maten als varianten, logo, alleen POS, tag EJIS-import.

Leest tabblad `import` uit voorraad_20261214_1556.xlsx.

- HOOFD + MAAT → één product met optie Maat; voorraad alleen op maten
- PRODUCT → los product (alleen regels die in het tabblad staan, voorraad > 0)
- Hervatbaar via output/ejis_delta_variant_state.jsonl
- Buiten de export: geen voorraad→0, niet wissen
"""

from __future__ import annotations

import html
import json
import os
import re
import sys
import time
from collections import defaultdict
from pathlib import Path

import requests
from openpyxl import load_workbook

ROOT = Path(__file__).resolve().parents[1]
XLSX = ROOT / "input" / "voorraad" / "voorraad_20261214_1556.xlsx"
STATE = ROOT / "output" / "ejis_delta_variant_state.jsonl"
PID = ROOT / "output" / "ejis_delta_variant_import.pid"
POS = "gid://shopify/Publication/41879732309"
LOC = "gid://shopify/Location/87187358025"
IMAGE = (
    "https://cdn.shopify.com/s/files/1/0254/9651/8741/files/"
    "logo-motoxshop_a1d9984d-ae2f-4bb4-8206-9af3bc048d38.jpg?v=1797000895"
)
TAG = "EJIS-import"


def load_env() -> tuple[str, str, str]:
    vals: dict[str, str] = {}
    for line in (ROOT / ".env.motox").read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, raw = line.split("=", 1)
        vals[key.strip()] = raw.strip().strip("'").strip('"')
    token = vals.get("SHOPIFY_MOTOX_ACCESS_TOKEN") or vals.get("SHOPIFY_ACCESS_TOKEN") or ""
    domain = vals.get("SHOPIFY_MOTOX_SHOP_DOMAIN") or vals.get("SHOPIFY_SHOP_DOMAIN") or ""
    api = vals.get("SHOPIFY_MOTOX_ADMIN_API_VERSION") or vals.get("SHOPIFY_ADMIN_API_VERSION") or "2024-10"
    if not token or not domain:
        raise SystemExit("Motox-sleutels ontbreken in .env.motox")
    return domain, token, api


def gql(sess: requests.Session, url: str, token: str, query: str, variables: dict | None = None) -> dict:
    payload: dict = {"query": query}
    if variables is not None:
        payload["variables"] = variables
    last: dict = {}
    last_exc: Exception | None = None
    for attempt in range(30):
        try:
            response = sess.post(
                url,
                headers={"Content-Type": "application/json", "X-Shopify-Access-Token": token},
                json=payload,
                timeout=90,
            )
            if response.status_code in (429, 500, 502, 503, 504):
                time.sleep(min(2.0 * (attempt + 1), 30.0))
                continue
            response.raise_for_status()
            last = response.json()
        except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as exc:
            last_exc = exc
            time.sleep(min(2.0 * (attempt + 1), 30.0))
            continue
        errors = last.get("errors") or []
        if any((err.get("extensions") or {}).get("code") == "THROTTLED" for err in errors):
            time.sleep(min(2.0 * (attempt + 1), 30.0))
            continue
        return last
    if last_exc is not None and not last:
        raise last_exc
    return last


def user_errors(body: dict, key: str) -> list:
    return (((body.get("data") or {}).get(key)) or {}).get("userErrors") or []


def clean_title(value: str) -> str:
    text = value.replace("\\&#3904", "'04").replace("&#3904", "'04")
    text = text.replace("\\&#39", "'").replace("&#39", "'")
    return html.unescape(text).strip()


def parent_base(code: str) -> str | None:
    match = re.match(r"^(.*)X$", (code or "").strip(), re.I)
    return match.group(1) if match else None


def load_done() -> set[str]:
    done: set[str] = set()
    if not STATE.is_file():
        return done
    for line in STATE.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        rec = json.loads(line)
        if rec.get("ok") and rec.get("key"):
            done.add(rec["key"])
    return done


def load_jobs() -> tuple[list[dict], list[dict]]:
    workbook = load_workbook(XLSX, read_only=True, data_only=True)
    sheet = workbook["import"]
    hoofden: dict[str, dict] = {}
    maten: dict[str, list[dict]] = defaultdict(list)
    products: list[dict] = []
    for index, row in enumerate(sheet.iter_rows(values_only=True)):
        if index == 0:
            continue
        cells = list(row) + [None] * 13
        rtype, aid, title, maat, sku, barcode, price_incl, _pex, _btw, qty = cells[:10]
        aid = str(aid or "").strip()
        sku = str(sku or "").strip() if sku not in (None, "") else ""
        title = clean_title(str(title or "").strip())
        if rtype == "HOOFD":
            hoofden[aid] = {
                "aid": aid,
                "title": title,
                "price": float(price_incl or 0),
                "qty": float(qty or 0),
            }
        elif rtype == "MAAT" and aid:
            maten[aid].append(
                {
                    "sku": sku,
                    "maat": str(maat or "").strip(),
                    "barcode": str(barcode or "").strip() if barcode not in (None, "") else "",
                    "price": float(price_incl or 0),
                    "qty": int(float(qty or 0)),
                }
            )
        elif rtype == "PRODUCT" and sku:
            products.append(
                {
                    "sku": sku,
                    "title": title or sku,
                    "barcode": str(barcode or "").strip() if barcode not in (None, "") else "",
                    "price": float(price_incl or 0),
                    "qty": int(float(qty or 0)),
                }
            )
    workbook.close()

    # Parent SKU from empty-maat rows in voorraad sheet (prefer *X)
    csv_path = ROOT / "input" / "voorraad" / "voorraad_20261214_1556.csv"
    by_aid: dict[str, list[dict]] = defaultdict(list)
    if csv_path.is_file():
        import csv

        for rec in csv.DictReader(csv_path.open(encoding="utf-8"), delimiter=";"):
            by_aid[rec["Artikel_id"]].append(rec)

    sized: list[dict] = []
    for aid, hoofd in hoofden.items():
        variants = [m for m in maten.get(aid, []) if m["sku"] and m["maat"]]
        if not variants:
            continue
        parent_sku = ""
        plains = [r for r in by_aid.get(aid, []) if not (r.get("Maat") or "").strip()]
        xcodes = [
            (r.get("Artikelcode") or "").strip()
            for r in plains
            if parent_base((r.get("Artikelcode") or "").strip())
        ]
        codes = [(r.get("Artikelcode") or "").strip() for r in plains if (r.get("Artikelcode") or "").strip()]
        if xcodes:
            parent_sku = xcodes[0]
        elif codes:
            parent_sku = codes[0]
        sized.append(
            {
                "key": f"sized:{aid}",
                "aid": aid,
                "title": hoofd["title"],
                "parent_sku": parent_sku,
                "variants": variants,
            }
        )
    singles = [{**row, "key": f"single:{row['sku']}"} for row in products]
    return sized, singles


def quote_sku(sku: str) -> str:
    return '"' + sku.replace("\\", "\\\\").replace('"', '\\"') + '"'


def find_by_skus(sess, url, token, skus: list[str]) -> dict[str, dict]:
    wanted = [s for s in skus if s]
    found: dict[str, dict] = {}
    for offset in range(0, len(wanted), 15):
        batch = wanted[offset : offset + 15]
        query = " OR ".join(f"sku:{quote_sku(sku)}" for sku in batch)
        body = gql(
            sess,
            url,
            token,
            """
            query($q: String!) {
              productVariants(first: 50, query: $q) {
                nodes {
                  id
                  sku
                  inventoryQuantity
                  price
                  inventoryItem { id }
                  product {
                    id
                    title
                    status
                    tags
                    hasOnlyDefaultVariant
                    featuredImage { id }
                    options { name values }
                    variants(first: 50) {
                      nodes {
                        id
                        sku
                        inventoryItem { id }
                        selectedOptions { name value }
                      }
                    }
                    resourcePublications(first: 20) {
                      nodes {
                        isPublished
                        publication { id name }
                      }
                    }
                  }
                }
              }
            }
            """,
            {"q": query},
        )
        if body.get("errors"):
            raise RuntimeError(json.dumps(body["errors"])[:400])
        nodes = (((body.get("data") or {}).get("productVariants")) or {}).get("nodes") or []
        for node in nodes:
            sku = (node.get("sku") or "").strip()
            if sku in batch and sku not in found:
                found[sku] = node
    return found


def read_available(sess, url, token, item_id: str) -> int | None:
    body = gql(
        sess,
        url,
        token,
        """
        query($id: ID!) {
          inventoryItem(id: $id) {
            inventoryLevel(locationId: "gid://shopify/Location/87187358025") {
              quantities(names: ["available"]) { quantity }
            }
          }
        }
        """,
        {"id": item_id},
    )
    level = (((body.get("data") or {}).get("inventoryItem") or {}).get("inventoryLevel")) or {}
    quantities = level.get("quantities") or []
    if not quantities:
        return None
    return int(quantities[0]["quantity"])


def set_qty(sess, url, token, item_id: str, qty: int, current: int | None = None) -> None:
    gql(
        sess,
        url,
        token,
        """
        mutation($item: ID!, $loc: ID!) {
          inventoryActivate(inventoryItemId: $item, locationId: $loc) { userErrors { message } }
        }
        """,
        {"item": item_id, "loc": LOC},
    )
    last_errors: list = []
    for _attempt in range(6):
        if current is None:
            current = read_available(sess, url, token, item_id)
        if current is None:
            current = 0
        if current == qty:
            return
        body = gql(
            sess,
            url,
            token,
            """
            mutation($input: InventorySetQuantitiesInput!) {
              inventorySetQuantities(input: $input) { userErrors { message code } }
            }
            """,
            {
                "input": {
                    "name": "available",
                    "reason": "correction",
                    "referenceDocumentUri": "https://ktm-shop-nederland.myshopify.com/ejis-delta-variant",
                    "quantities": [
                        {
                            "inventoryItemId": item_id,
                            "locationId": LOC,
                            "quantity": qty,
                            "changeFromQuantity": current,
                        }
                    ],
                }
            },
        )
        last_errors = user_errors(body, "inventorySetQuantities")
        if not last_errors:
            return
        codes = {err.get("code") for err in last_errors}
        if "CHANGE_FROM_QUANTITY_STALE" in codes:
            current = read_available(sess, url, token, item_id)
            time.sleep(0.4)
            continue
        break
    raise RuntimeError("qty " + json.dumps(last_errors)[:250])


def ensure_image(sess, url, token, product_id: str, has_image: bool) -> None:
    if has_image:
        return
    body = gql(
        sess,
        url,
        token,
        """
        mutation($productId: ID!, $media: [CreateMediaInput!]!) {
          productCreateMedia(productId: $productId, media: $media) {
            media { id }
            mediaUserErrors { field message code }
          }
        }
        """,
        {
            "productId": product_id,
            "media": [
                {
                    "originalSource": IMAGE,
                    "mediaContentType": "IMAGE",
                    "alt": "Motox",
                }
            ],
        },
    )
    payload = ((body.get("data") or {}).get("productCreateMedia")) or {}
    errors = payload.get("mediaUserErrors") or body.get("errors") or []
    if errors:
        raise RuntimeError("image " + json.dumps(errors)[:250])


def ensure_pos_only(sess, url, token, product_id: str, publications: list[dict], online_id: str | None) -> None:
    published = {
        ((node.get("publication") or {}).get("id")): bool(node.get("isPublished"))
        for node in publications or []
    }
    if not published.get(POS):
        body = gql(
            sess,
            url,
            token,
            """
            mutation($id: ID!, $input: [PublicationInput!]!) {
              publishablePublish(id: $id, input: $input) { userErrors { message } }
            }
            """,
            {"id": product_id, "input": [{"publicationId": POS}]},
        )
        errors = user_errors(body, "publishablePublish")
        if errors:
            raise RuntimeError("publish POS " + json.dumps(errors)[:200])
    if online_id and published.get(online_id):
        body = gql(
            sess,
            url,
            token,
            """
            mutation($id: ID!, $input: [PublicationInput!]!) {
              publishableUnpublish(id: $id, input: $input) { userErrors { message } }
            }
            """,
            {"id": product_id, "input": [{"publicationId": online_id}]},
        )
        errors = user_errors(body, "publishableUnpublish")
        if errors:
            raise RuntimeError("unpublish online " + json.dumps(errors)[:200])


def add_tag(sess, url, token, product_id: str) -> None:
    body = gql(
        sess,
        url,
        token,
        """
        mutation($id: ID!) {
          tagsAdd(id: $id, tags: ["EJIS-import"]) { userErrors { message } }
        }
        """,
        {"id": product_id},
    )
    errors = user_errors(body, "tagsAdd")
    if errors:
        raise RuntimeError("tag " + json.dumps(errors)[:200])


def delete_product(sess, url, token, product_id: str) -> None:
    body = gql(
        sess,
        url,
        token,
        """
        mutation($id: ID!) {
          productDelete(input: {id: $id}) {
            deletedProductId
            userErrors { message }
          }
        }
        """,
        {"id": product_id},
    )
    errors = user_errors(body, "productDelete")
    if errors:
        raise RuntimeError("delete " + json.dumps(errors)[:200])


def product_set_sized(sess, url, token, product_id: str | None, title: str, variants: list[dict]) -> dict:
    option_values = []
    seen = set()
    variant_inputs = []
    for item in variants:
        maat = item["maat"]
        if maat not in seen:
            seen.add(maat)
            option_values.append({"name": maat})
        variant = {
            "optionValues": [{"optionName": "Maat", "name": maat}],
            "sku": item["sku"],
            "price": f"{float(item['price'] or 0):.2f}",
            "inventoryPolicy": "DENY",
            "inventoryItem": {"tracked": True},
        }
        if item.get("barcode"):
            variant["barcode"] = item["barcode"]
        variant_inputs.append(variant)

    product_input: dict = {
        "title": title[:255],
        "status": "ACTIVE",
        "tags": [TAG],
        "productOptions": [{"name": "Maat", "values": option_values}],
        "variants": variant_inputs,
    }
    if product_id:
        product_input["id"] = product_id

    mutation = """
    mutation ($input: ProductSetInput!) {
      productSet(input: $input, synchronous: true) {
        product {
          id
          title
          status
          featuredImage { id }
          options { name values }
          variants(first: 50) {
            nodes { id sku inventoryItem { id } }
          }
          resourcePublications(first: 20) {
            nodes { isPublished publication { id name } }
          }
        }
        userErrors { field message code }
      }
    }
    """
    body = gql(sess, url, token, mutation, {"input": product_input})
    errors = user_errors(body, "productSet")
    if errors and any("barcode" in json.dumps(err).lower() for err in errors):
        for variant in variant_inputs:
            variant.pop("barcode", None)
        body = gql(sess, url, token, mutation, {"input": product_input})
        errors = user_errors(body, "productSet")
    if errors or body.get("errors"):
        raise RuntimeError(json.dumps(errors or body.get("errors"))[:400])
    product = ((body.get("data") or {}).get("productSet") or {}).get("product")
    if not product or not product.get("id"):
        raise RuntimeError("productSet zonder product")
    return product


def create_single(sess, url, token, row: dict) -> dict:
    variant = {
        "optionValues": [{"optionName": "Title", "name": "Default Title"}],
        "sku": row["sku"],
        "price": f"{float(row['price'] or 0):.2f}",
        "inventoryPolicy": "DENY",
        "inventoryItem": {"tracked": True},
    }
    if row.get("barcode"):
        variant["barcode"] = row["barcode"]
    product_input = {
        "title": (row["title"] or row["sku"])[:255],
        "status": "ACTIVE",
        "tags": [TAG],
        "productOptions": [{"name": "Title", "values": [{"name": "Default Title"}]}],
        "variants": [variant],
    }
    mutation = """
    mutation ($input: ProductSetInput!) {
      productSet(input: $input, synchronous: true) {
        product {
          id
          featuredImage { id }
          variants(first: 1) { nodes { inventoryItem { id } } }
          resourcePublications(first: 20) {
            nodes { isPublished publication { id name } }
          }
        }
        userErrors { field message code }
      }
    }
    """
    body = gql(sess, url, token, mutation, {"input": product_input})
    errors = user_errors(body, "productSet")
    if errors and "barcode" in variant:
        variant.pop("barcode", None)
        body = gql(sess, url, token, mutation, {"input": product_input})
        errors = user_errors(body, "productSet")
    if errors or body.get("errors"):
        raise RuntimeError(json.dumps(errors or body.get("errors"))[:400])
    product = ((body.get("data") or {}).get("productSet") or {}).get("product") or {}
    if not product.get("id"):
        raise RuntimeError("single zonder id")
    return product


def resolve_online_publication(sess, url, token) -> str | None:
    body = gql(
        sess,
        url,
        token,
        """
        query {
          publications(first: 30) {
            nodes { id name }
          }
        }
        """,
    )
    nodes = (((body.get("data") or {}).get("publications")) or {}).get("nodes") or []
    for node in nodes:
        name = (node.get("name") or "").strip().lower()
        if name in {"online store", "online store / webshop", "webshop"} or "online store" in name:
            return node["id"]
    for node in nodes:
        name = (node.get("name") or "").strip().lower()
        if "online" in name and "pos" not in name and "point" not in name:
            return node["id"]
    return None


def process_sized(sess, url, token, job: dict, online_id: str | None) -> str:
    skus = [job["parent_sku"]] + [v["sku"] for v in job["variants"] if v["sku"]]
    found = find_by_skus(sess, url, token, [s for s in skus if s])

    product_ids: dict[str, dict] = {}
    for sku, node in found.items():
        product = node["product"]
        product_ids[product["id"]] = product

    primary_id = None
    if job["parent_sku"] and job["parent_sku"] in found:
        primary_id = found[job["parent_sku"]]["product"]["id"]
    elif product_ids:
        # Prefer product that already holds most size SKUs
        best = None
        best_n = -1
        want = {v["sku"] for v in job["variants"]}
        for pid, product in product_ids.items():
            have = {
                (variant.get("sku") or "").strip()
                for variant in ((product.get("variants") or {}).get("nodes") or [])
            }
            score = len(want & have)
            if score > best_n:
                best_n = score
                best = pid
        primary_id = best

    product = product_set_sized(sess, url, token, primary_id, job["title"], job["variants"])
    product_id = product["id"]
    ensure_image(sess, url, token, product_id, bool(product.get("featuredImage")))
    ensure_pos_only(
        sess,
        url,
        token,
        product_id,
        ((product.get("resourcePublications") or {}).get("nodes") or []),
        online_id,
    )
    add_tag(sess, url, token, product_id)

    qty_by_sku = {v["sku"]: int(v["qty"]) for v in job["variants"]}
    for variant in ((product.get("variants") or {}).get("nodes") or []):
        sku = (variant.get("sku") or "").strip()
        item_id = ((variant.get("inventoryItem") or {}).get("id"))
        if sku in qty_by_sku and item_id:
            set_qty(sess, url, token, item_id, qty_by_sku[sku])

    # Remove wrongly separate size products
    for pid in list(product_ids):
        if pid != product_id:
            delete_product(sess, url, token, pid)

    return product_id


def process_single(sess, url, token, job: dict, online_id: str | None) -> str:
    found = find_by_skus(sess, url, token, [job["sku"]])
    if job["sku"] in found:
        node = found[job["sku"]]
        product = node["product"]
        product_id = product["id"]
        item_id = ((node.get("inventoryItem") or {}).get("id"))
        if not item_id:
            raise RuntimeError("bestaand zonder inventoryItem")
        current = node.get("inventoryQuantity")
        target = int(job["qty"])
        # Ongewijzigde singles: niets doen (plan).
        if current is not None and int(current) == target:
            return product_id
        set_qty(
            sess,
            url,
            token,
            item_id,
            target,
            int(current) if current is not None else None,
        )
        ensure_image(sess, url, token, product_id, bool(product.get("featuredImage")))
        ensure_pos_only(
            sess,
            url,
            token,
            product_id,
            ((product.get("resourcePublications") or {}).get("nodes") or []),
            online_id,
        )
        add_tag(sess, url, token, product_id)
        return product_id

    product = create_single(sess, url, token, job)
    product_id = product["id"]
    item_id = (((product.get("variants") or {}).get("nodes") or [{}])[0].get("inventoryItem") or {}).get("id")
    if not item_id:
        raise RuntimeError("nieuw single zonder inventoryItem")
    ensure_image(sess, url, token, product_id, bool(product.get("featuredImage")))
    ensure_pos_only(
        sess,
        url,
        token,
        product_id,
        ((product.get("resourcePublications") or {}).get("nodes") or []),
        online_id,
    )
    set_qty(sess, url, token, item_id, int(job["qty"]))
    return product_id


def acquire_lock() -> None:
    STATE.parent.mkdir(parents=True, exist_ok=True)
    if PID.is_file():
        try:
            old = int(PID.read_text().strip())
        except ValueError:
            old = 0
        if old and Path(f"/proc/{old}").exists():
            raise SystemExit(f"import loopt al, pid {old}")
    PID.write_text(str(os.getpid()))


def main() -> None:
    acquire_lock()
    try:
        domain, token, api = load_env()
        url = f"https://{domain}/admin/api/{api}/graphql.json"
        sess = requests.Session()
        sess.trust_env = False
        sized, singles = load_jobs()
        done = load_done()
        online_id = resolve_online_publication(sess, url, token)
        jobs = sized + singles
        pending = [job for job in jobs if job["key"] not in done]
        print(
            f"totaal {len(jobs)} sized {len(sized)} singles {len(singles)} "
            f"al klaar {len(jobs) - len(pending)} te doen {len(pending)} "
            f"online_pub {online_id}",
            flush=True,
        )
        ok = fail = 0
        started = time.time()
        with STATE.open("a", encoding="utf-8") as state:
            for index, job in enumerate(pending, 1):
                action = "sized" if job["key"].startswith("sized:") else "single"
                try:
                    if action == "sized":
                        product_id = process_sized(sess, url, token, job, online_id)
                    else:
                        product_id = process_single(sess, url, token, job, online_id)
                    ok += 1
                    state.write(
                        json.dumps(
                            {
                                "key": job["key"],
                                "action": action,
                                "ok": True,
                                "product_id": product_id,
                                "sku": job.get("sku") or job.get("parent_sku"),
                                "title": job.get("title"),
                            }
                        )
                        + "\n"
                    )
                    state.flush()
                except Exception as exc:
                    fail += 1
                    message = str(exc)[:400]
                    print(f"FOUT {job['key']} {message}", flush=True)
                    state.write(
                        json.dumps(
                            {
                                "key": job["key"],
                                "action": action,
                                "ok": False,
                                "error": message,
                                "sku": job.get("sku") or job.get("parent_sku"),
                                "title": job.get("title"),
                            }
                        )
                        + "\n"
                    )
                    state.flush()
                if index % 20 == 0 or index == 1 or index == len(pending):
                    print(
                        f"{index}/{len(pending)} ok {ok} fout {fail} "
                        f"{time.time() - started:.0f}s",
                        flush=True,
                    )
        print(f"KLAAR ok {ok} fout {fail} {time.time() - started:.0f}s", flush=True)
    finally:
        if PID.is_file() and PID.read_text().strip() == str(os.getpid()):
            PID.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
