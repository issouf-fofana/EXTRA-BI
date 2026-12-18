"""Client HTTP minimal vers l'API RPOS (Prosuma) — même endpoint/format que REASSORT_AUTO
(backend/src/services/rposClient.js côté Node), réécrit en Python pour un projet autonome qui
écrit en fichiers plutôt qu'en base.

TLS auto-signé côté RPOS : vérification désactivée volontairement (réseau interne Prosuma,
jamais exposé publiquement).
"""
import os
import time
import urllib3
import requests
from requests.auth import HTTPBasicAuth

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

PAGE_SIZE = 250
TIMEOUT_S = 20
MAX_RETRIES = 3

# /api/stock_move/ sert des pages bien plus grosses (STOCK_MOVE_PAGE_SIZE=1000, contre 250 pour
# /api/product_line/) — un timeout de 20s suffisant pour les ventes a provoqué des "Read timed
# out" systématiques sur les mouvements de stock (rencontré en conditions réelles le 2026-11-22,
# magasins 035/050/110/120, PROBIDEVETL02 : échec des 3 tentatives sur tous les magasins testés).
STOCK_TIMEOUT_S = 60

# /api/delivery/ et /api/delivery_line/ ont montré une forte variabilité de temps de réponse en
# conditions réelles le 2026-11-23 (magasin 035) : un appel a dépassé 90s (surcharge RPOS
# ponctuelle, probablement liée au filtre created_at_0/created_at_1 sur delivery_line, moins
# optimisé que date_0/date_1), un appel identique quelques minutes plus tard a répondu en 1.3s.
# Timeout généreux par précaution, même principe que STOCK_TIMEOUT_S.
DELIVERY_TIMEOUT_S = 60

# Délai entre tentatives (secondes), multiplié par le numéro de tentative : 2s puis 4s avant la
# 2e/3e tentative. Augmenté depuis 0.5s/1s (rencontré en conditions réelles le 2026-11-19 :
# magasins 110 et 417, RPOS 502 sur les 3 tentatives HTTP consécutives malgré un retry existant —
# relancé manuellement quelques minutes plus tard, succès immédiat, donc un pic de charge RPOS
# trop court pour le délai d'origine. Les 3 tentatives de chunked_sync.py (au niveau tranche,
# au-dessus de ce retry HTTP) donnent une marge supplémentaire au-delà de ce module.
RETRY_BACKOFF_S = 2.0

TRANSIENT_STATUS_CODES = {502, 503, 504}


class RposError(Exception):
    pass


def _rpos_get(shop: dict, path: str, params: dict, timeout: float = TIMEOUT_S) -> dict:
    url = shop["base_url"].rstrip("/") + path
    auth = HTTPBasicAuth(shop["user"], shop["password"])

    last_err = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.get(url, params=params, auth=auth, timeout=timeout, verify=False)
            if resp.status_code in TRANSIENT_STATUS_CODES:
                raise RposError(f"RPOS {resp.status_code} sur {path} (tentative {attempt})")
            resp.raise_for_status()
            body = resp.json()
            if not isinstance(body, dict):
                # Observé en conditions réelles le 2026-11-23 sous forte charge (36 magasins en
                # synchro simultanée) : RPOS répond parfois 200 avec un corps JSON valide mais non
                # structuré (une simple chaîne, ex: message de throttling/erreur serveur) au lieu
                # du {count, results, next_page, ...} attendu. Sans ce contrôle, l'appelant
                # plantait sur data.get(...) ("'str' object has no attribute 'get'"), masquant la
                # vraie cause (surcharge RPOS) derrière une erreur de type. Traité comme une
                # erreur transitoire, retentée comme un 502/503/504.
                raise RposError(
                    f"RPOS a renvoyé un corps inattendu (type {type(body).__name__}) sur {path} "
                    f"(tentative {attempt})"
                )
            return body
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout, RposError) as err:
            last_err = err
            if attempt < MAX_RETRIES:
                time.sleep(RETRY_BACKOFF_S * attempt)
                continue
            raise
    raise last_err


def fetch_shops(server: dict) -> list:
    """Liste les magasins connus d'un serveur RPOS (utilisé pour résoudre shop_reference ->
    rpos_shop_id, cf. resolve_shop_id ci-dessous). `server` n'a besoin que de base_url/user/password.
    """
    data = _rpos_get(server, "/api/shop/", {"fields": "id,reference,name"})
    return data.get("results", data if isinstance(data, list) else [])


def resolve_shop_id(shop: dict) -> str:
    """Résout l'UUID RPOS interne ("shop_id", attendu par /api/product_line/?shop=<UUID>) à
    partir du code magasin humain (shop["shop_reference"], ex: "110") — RPOS n'accepte PAS ce
    code directement en paramètre "shop", contrairement à ce qu'on pourrait croire : il faut
    d'abord l'UUID renvoyé par /api/shop/ pour ce magasin, sur ce même serveur RPOS (vérifié dans
    REASSORT_AUTO : backend/src/services/rposServersService.js, modèle Shop.rposShopId).
    """
    shops = fetch_shops(shop)
    for s in shops:
        if str(s.get("reference")) == str(shop["shop_reference"]):
            return s["id"]
    raise RposError(
        f"Magasin de référence {shop['shop_reference']!r} introuvable via /api/shop/ sur {shop['base_url']}"
    )


def count_rpos_rows(shop: dict, path: str, date_param_prefix: str, date_start, date_end,
                     extra_params: dict = None, timeout: float = TIMEOUT_S) -> int:
    """Lit le "count" annoncé par RPOS sur une période, SANS télécharger les lignes elles-mêmes
    (page_size=1 : une seule ligne de résultat suffit pour lire data["count"], déjà présent dès
    la 1ère page sur tous les endpoints utilisés ici). Utilisé par reconcile.py (réconciliation
    quotidienne RPOS vs base SQL) — appeler fetch_all_* pour un simple comptage retélécharge
    inutilement toute la journée.

    date_param_prefix : "date" pour /api/delivery/ et /api/supplier_order/ (filtre correct sur
    date_0/date_1), "created_at" pour /api/delivery_line/ et /api/supplier_order_line/ (qui
    ignorent silencieusement date_0/date_1, cf. fetch_delivery_line_page/
    fetch_supplier_order_line_page pour le détail déjà établi)."""
    fmt = lambda d: d.strftime("%Y-%m-%dT%H:%M:%S")
    params = {
        "shop": shop["shop_id"],
        f"{date_param_prefix}_0": fmt(date_start),
        f"{date_param_prefix}_1": fmt(date_end),
        "page": 1,
        "page_size": 1,
    }
    if extra_params:
        params.update(extra_params)
    data = _rpos_get(shop, path, params, timeout=timeout)
    return data.get("count") or 0


def fetch_product_lines_page(shop: dict, date_start, date_end, page: int) -> dict:
    """Récupère une seule page de lignes de vente pour un magasin/période donnés.

    shop["shop_id"] doit être l'UUID RPOS (voir resolve_shop_id), jamais le code magasin humain.
    """
    fmt = lambda d: d.strftime("%Y-%m-%dT%H:%M:%S")
    params = {
        "shop": shop["shop_id"],
        "date_0": fmt(date_start),
        "date_1": fmt(date_end),
        "page": page,
        "page_size": PAGE_SIZE,
    }
    # PRODUCT_LINE_FIELDS dans .env permet de surcharger la liste de champs demandés à RPOS (vide
    # -> aucun filtre, RPOS renvoie tout) pour du diagnostic ponctuel. Par défaut, liste complète
    # des champs utilisés par le nouvel export (cf. db_writer.py/csv_writer.py) — déterminée par
    # inspection réelle de la réponse RPOS le 2026-11-19 (voir src/diag_fields.py).
    default_fields = (
        "ean,input_ean,serial_number,label_1,quantity,total_incl_tax,total_excl_tax,"
        "total_vat,vat_rate,discount,original_price,forced_price,date,receipt,"
        "department,motive_text"
    )
    fields = os.environ.get("PRODUCT_LINE_FIELDS", default_fields)
    if fields:
        params["fields"] = fields
    return _rpos_get(shop, "/api/product_line/", params)


def fetch_receipt_info(shop: dict, receipt_id: str) -> dict:
    """Récupère caisse/caissier/carte fidélité pour UN ticket donné, via /api/receipt/ — ces
    informations n'existent pas dans /api/product_line/ (confirmé par inspection réelle le
    2026-11-19, voir src/diag_fields.py), uniquement sur l'entité ticket elle-même. Un seul appel
    par ticket (pas par ligne produit) : l'appelant doit mettre le résultat en cache par
    receipt_id (plusieurs lignes produit partagent le même ticket).
    """
    data = _rpos_get(shop, "/api/receipt/", {"id": receipt_id, "page_size": 1})
    results = data.get("results", [])
    return results[0] if results else {}


def fetch_all_product_lines(shop: dict, date_start, date_end, on_page) -> dict:
    """Récupère TOUTES les lignes de vente d'un magasin sur une période, en paginant.

    on_page(rows, reported_count) est appelé après chaque page, pour écrire au fur et à mesure
    sans tout garder en mémoire (utile sur de grosses périodes). reported_count (le "count"
    renvoyé par RPOS dès la 1ère page, connu avant même la fin de la pagination) permet à
    l'appelant d'afficher une vraie barre de progression (lignes reçues / total attendu), pas
    seulement un compteur qui avance sans savoir où s'arrêter.

    Retourne {"total": N, "reported_count": M} — comparé après coup pour une réconciliation
    (cf. run.py), même principe que la réconciliation de salesSyncJob.js côté REASSORT_AUTO (qui
    recompare count RPOS vs count local).
    """
    page = 1
    total = 0
    reported_count = None
    while True:
        data = fetch_product_lines_page(shop, date_start, date_end, page)
        if reported_count is None:
            reported_count = data.get("count")
        rows = data.get("results", [])
        total += len(rows)
        on_page(rows, reported_count)
        next_page = data.get("next_page")
        if not next_page:
            break
        page = next_page
    return {"total": total, "reported_count": reported_count}


STOCK_MOVE_PAGE_SIZE = 1000


def fetch_stock_move_page(shop: dict, date_start, date_end, page: int, page_size: int = STOCK_MOVE_PAGE_SIZE) -> dict:
    """Récupère une seule page de mouvements de stock pour un magasin/période donnés, TOUS types
    confondus (pas de filtre stock_move_type dans la requête — le type est une colonne du CSV de
    sortie, pas un critère de filtrage, cf. run_stock.py). shop["shop_id"] doit être l'UUID RPOS
    (voir resolve_shop_id), jamais le code magasin humain.
    """
    fmt = lambda d: d.strftime("%Y-%m-%dT%H:%M:%S")
    return _rpos_get(shop, "/api/stock_move/", {
        "shop": shop["shop_id"],
        "date_0": fmt(date_start),
        "date_1": fmt(date_end),
        "page": page,
        "page_size": page_size,
    }, timeout=STOCK_TIMEOUT_S)


def fetch_all_stock_moves(shop: dict, date_start, date_end, on_page) -> dict:
    """Récupère TOUS les mouvements de stock d'un magasin sur une période, en paginant.

    Contrairement à /api/product_line/ (qui annonce la page suivante via "next_page"),
    /api/stock_move/ ne documente pas ce champ — la pagination s'arrête quand une page renvoie
    moins de résultats que page_size (même logique, validée en pratique, que
    MOUV_STOCK/api_ventes_article.py:_get_mouvements_for_product).

    Même contrat que fetch_all_product_lines (on_page(rows, reported_count), retourne
    {"total": N, "reported_count": M}) pour rester interchangeable côté chunked_sync.py.
    """
    page = 1
    total = 0
    reported_count = None
    page_size = STOCK_MOVE_PAGE_SIZE
    while True:
        data = fetch_stock_move_page(shop, date_start, date_end, page, page_size=page_size)
        if reported_count is None:
            reported_count = data.get("count")
        rows = data.get("results", [])
        total += len(rows)
        on_page(rows, reported_count)
        if len(rows) < page_size:
            break
        page += 1
    return {"total": total, "reported_count": reported_count}


DELIVERY_PAGE_SIZE = 250


def fetch_delivery_page(shop: dict, date_start, date_end, page: int) -> dict:
    """Récupère une seule page de réceptions de commande (en-têtes) pour un magasin/période
    donnés. Filtre correctement sur date_0/date_1 (confirmé par appel réel le 2026-11-23,
    magasin 035 — contrairement à /api/delivery_line/, cf. fetch_delivery_line_page).
    shop["shop_id"] doit être l'UUID RPOS (voir resolve_shop_id), jamais le code magasin humain.
    """
    fmt = lambda d: d.strftime("%Y-%m-%dT%H:%M:%S")
    return _rpos_get(shop, "/api/delivery/", {
        "shop": shop["shop_id"],
        "date_0": fmt(date_start),
        "date_1": fmt(date_end),
        "page": page,
        "page_size": DELIVERY_PAGE_SIZE,
    }, timeout=DELIVERY_TIMEOUT_S)


def _clean_rows(rows: list, path: str) -> list:
    """Vérifie que tous les éléments de `results` sont bien des objets JSON (observé en
    conditions réelles le 2026-11-23 sous forte charge concurrente : RPOS renvoie parfois, au
    milieu d'une page sinon valide, un ou plusieurs éléments non structurés — une simple chaîne —
    au lieu de l'objet attendu ; le contrôle sur le corps entier dans _rpos_get ne suffit pas car
    le corps RACINE reste un dict valide, seul un élément de la LISTE results est corrompu).

    Lève une RposError (transitoire, retentée comme un 502/503/504) au lieu de laisser
    l'appelant planter sur row.get(...) avec une AttributeError opaque. Écarter silencieusement
    ces lignes au lieu de retenter romprait la réconciliation total==reported_count (comptage
    RPOS basé sur la page brute, pas sur un sous-ensemble nettoyé), donc on retente plutôt
    l'appel entier — un retry a de bonnes chances de récupérer une réponse propre."""
    if any(not isinstance(r, dict) for r in rows):
        raise RposError(f"{path} a renvoyé {len(rows)} élément(s) dont au moins un non structuré")
    return rows


def fetch_all_deliveries(shop: dict, date_start, date_end, on_page) -> dict:
    """Récupère TOUTES les réceptions de commande (en-têtes) d'un magasin sur une période, en
    paginant via next_page (même modèle que /api/product_line/, confirmé par appel réel le
    2026-11-23 — contrairement à /api/stock_move/, qui n'a pas ce champ)."""
    page = 1
    total = 0
    reported_count = None
    while True:
        data = fetch_delivery_page(shop, date_start, date_end, page)
        if reported_count is None:
            reported_count = data.get("count")
        rows = _clean_rows(data.get("results", []), "/api/delivery/")
        total += len(rows)
        on_page(rows, reported_count)
        next_page = data.get("next_page")
        if not next_page:
            break
        page = next_page
    return {"total": total, "reported_count": reported_count}


def fetch_delivery_line_page(shop: dict, date_start, date_end, page: int) -> dict:
    """Récupère une seule page de lignes d'article reçues pour un magasin/période donnés.

    IMPORTANT (confirmé par appel réel le 2026-11-23, magasin 035) : /api/delivery_line/ IGNORE
    silencieusement le filtre date_0/date_1 (renvoie le count total non filtré) — il faut filtrer
    sur created_at_0/created_at_1 à la place, qui ne diverge que de quelques secondes de la date
    de la réception parente (delivery.date), fiable pour une fenêtre journalière/horaire.
    shop["shop_id"] doit être l'UUID RPOS (voir resolve_shop_id), jamais le code magasin humain.
    """
    fmt = lambda d: d.strftime("%Y-%m-%dT%H:%M:%S")
    return _rpos_get(shop, "/api/delivery_line/", {
        "shop": shop["shop_id"],
        "created_at_0": fmt(date_start),
        "created_at_1": fmt(date_end),
        "page": page,
        "page_size": DELIVERY_PAGE_SIZE,
    }, timeout=DELIVERY_TIMEOUT_S)


def fetch_all_delivery_lines(shop: dict, date_start, date_end, on_page) -> dict:
    """Récupère TOUTES les lignes d'article reçues d'un magasin sur une période, en paginant via
    next_page (même modèle que /api/delivery/ et /api/product_line/)."""
    page = 1
    total = 0
    reported_count = None
    while True:
        data = fetch_delivery_line_page(shop, date_start, date_end, page)
        if reported_count is None:
            reported_count = data.get("count")
        rows = _clean_rows(data.get("results", []), "/api/delivery_line/")
        total += len(rows)
        on_page(rows, reported_count)
        next_page = data.get("next_page")
        if not next_page:
            break
        page = next_page
    return {"total": total, "reported_count": reported_count}


SUPPLIER_ORDER_PAGE_SIZE = 250


def fetch_supplier_order_page(shop: dict, date_start, date_end, page: int) -> dict:
    """Récupère une seule page de commandes fournisseur (en-têtes) pour un magasin/période
    donnés. Filtre correctement sur date_0/date_1 (confirmé par appel réel le 2026-11-24,
    magasin 035 — contrairement à /api/supplier_order_line/, cf. fetch_supplier_order_line_page).
    shop["shop_id"] doit être l'UUID RPOS (voir resolve_shop_id), jamais le code magasin humain.
    """
    fmt = lambda d: d.strftime("%Y-%m-%dT%H:%M:%S")
    return _rpos_get(shop, "/api/supplier_order/", {
        "shop": shop["shop_id"],
        "date_0": fmt(date_start),
        "date_1": fmt(date_end),
        "page": page,
        "page_size": SUPPLIER_ORDER_PAGE_SIZE,
    }, timeout=DELIVERY_TIMEOUT_S)


def fetch_all_supplier_orders(shop: dict, date_start, date_end, on_page) -> dict:
    """Récupère TOUTES les commandes fournisseur (en-têtes) d'un magasin sur une période, en
    paginant via next_page (même modèle que /api/delivery/)."""
    page = 1
    total = 0
    reported_count = None
    while True:
        data = fetch_supplier_order_page(shop, date_start, date_end, page)
        if reported_count is None:
            reported_count = data.get("count")
        rows = _clean_rows(data.get("results", []), "/api/supplier_order/")
        total += len(rows)
        on_page(rows, reported_count)
        next_page = data.get("next_page")
        if not next_page:
            break
        page = next_page
    return {"total": total, "reported_count": reported_count}


def fetch_supplier_order_line_page(shop: dict, date_start, date_end, page: int) -> dict:
    """Récupère une seule page de lignes d'article commandées pour un magasin/période donnés.

    IMPORTANT (confirmé par appel réel le 2026-11-24, magasin 035) : /api/supplier_order_line/
    IGNORE silencieusement le filtre date_0/date_1 (count quasi identique filtré/non filtré :
    258138 vs 258139) — il faut filtrer sur created_at_0/created_at_1 à la place (count cohérent
    avec une fenêtre d'un jour : 2814), même piège que /api/delivery_line/.
    shop["shop_id"] doit être l'UUID RPOS (voir resolve_shop_id), jamais le code magasin humain.
    """
    fmt = lambda d: d.strftime("%Y-%m-%dT%H:%M:%S")
    return _rpos_get(shop, "/api/supplier_order_line/", {
        "shop": shop["shop_id"],
        "created_at_0": fmt(date_start),
        "created_at_1": fmt(date_end),
        "page": page,
        "page_size": SUPPLIER_ORDER_PAGE_SIZE,
    }, timeout=DELIVERY_TIMEOUT_S)


def fetch_all_supplier_order_lines(shop: dict, date_start, date_end, on_page) -> dict:
    """Récupère TOUTES les lignes d'article commandées d'un magasin sur une période, en paginant
    via next_page (même modèle que /api/delivery_line/)."""
    page = 1
    total = 0
    reported_count = None
    while True:
        data = fetch_supplier_order_line_page(shop, date_start, date_end, page)
        if reported_count is None:
            reported_count = data.get("count")
        rows = _clean_rows(data.get("results", []), "/api/supplier_order_line/")
        total += len(rows)
        on_page(rows, reported_count)
        next_page = data.get("next_page")
        if not next_page:
            break
        page = next_page
    return {"total": total, "reported_count": reported_count}


SHOP_DETAIL_PAGE_SIZE = 250


def fetch_shop_detail_page(shop: dict, date_start, date_end, page: int) -> dict:
    """Récupère une seule page de fiches magasin (/api/shop/, infos complètes : adresse,
    société, SIRET, fournisseur préféré...) pour la fenêtre de modification donnée. Filtre sur
    updated_at_0/updated_at_1 (confirmé par appel réel le 2026-12-18, même endpoint que
    resolve_shop_id/fetch_shops ci-dessus, mais PAS le même usage : ici on veut TOUTES les
    colonnes, pas seulement id/reference/name pour résoudre un UUID).

    Un article RPOS est un référentiel qui change en continu, comme /api/product/ — même
    principe de synchro incrémentielle. shop["shop_id"] doit être l'UUID RPOS (voir
    resolve_shop_id), jamais le code magasin humain : /api/shop/ accepte aussi bien un filtre
    large (tous les magasins du serveur) qu'un filtre par id, mais ce module interroge TOUJOURS
    un seul magasin à la fois (shop["shop_id"]), même convention que les autres fetch_*.
    """
    fmt = lambda d: d.strftime("%Y-%m-%dT%H:%M:%S")
    return _rpos_get(shop, "/api/shop/", {
        "id": shop["shop_id"],
        "updated_at_0": fmt(date_start),
        "updated_at_1": fmt(date_end),
        "page": page,
        "page_size": SHOP_DETAIL_PAGE_SIZE,
    }, timeout=DELIVERY_TIMEOUT_S)


def fetch_all_shop_details(shop: dict, date_start, date_end, on_page) -> dict:
    """Récupère toutes les fiches magasin modifiées pour CE magasin sur une période, en
    paginant via next_page (même modèle que /api/delivery/ et /api/product/). En pratique une
    seule ligne au maximum (un magasin = une fiche), mais le contrat reste identique aux autres
    fetch_all_* pour rester interchangeable côté chunked_sync.py."""
    page = 1
    total = 0
    reported_count = None
    while True:
        data = fetch_shop_detail_page(shop, date_start, date_end, page)
        if reported_count is None:
            reported_count = data.get("count")
        rows = _clean_rows(data.get("results", []), "/api/shop/")
        total += len(rows)
        on_page(rows, reported_count)
        next_page = data.get("next_page")
        if not next_page:
            break
        page = next_page
    return {"total": total, "reported_count": reported_count}


PRODUCT_PAGE_SIZE = 250


def fetch_product_page(shop: dict, date_start, date_end, page: int) -> dict:
    """Récupère une seule page d'articles (référentiel produit + stock par magasin) pour un
    magasin/période donnés. Filtre sur updated_at_0/updated_at_1 (confirmé par appel réel le
    2026-12-18, magasin 035 : count passe de 145924 (non filtré) à 6447 sur une fenêtre d'un
    jour) — contrairement à delivery/supplier_order, /api/product/ n'a pas de notion de "date de
    création" pertinente ici : un article est un référentiel qui évolue en continu (le stock
    change à tout instant), donc on synchronise ses MODIFICATIONS plutôt qu'un flux d'événements
    datés. shop["shop_id"] doit être l'UUID RPOS (voir resolve_shop_id), jamais le code magasin
    humain.
    """
    fmt = lambda d: d.strftime("%Y-%m-%dT%H:%M:%S")
    return _rpos_get(shop, "/api/product/", {
        "shop": shop["shop_id"],
        "updated_at_0": fmt(date_start),
        "updated_at_1": fmt(date_end),
        "page": page,
        "page_size": PRODUCT_PAGE_SIZE,
    }, timeout=DELIVERY_TIMEOUT_S)


def fetch_all_products(shop: dict, date_start, date_end, on_page) -> dict:
    """Récupère TOUS les articles modifiés d'un magasin sur une période, en paginant via
    next_page (même modèle que /api/delivery/ et /api/product_line/)."""
    page = 1
    total = 0
    reported_count = None
    while True:
        data = fetch_product_page(shop, date_start, date_end, page)
        if reported_count is None:
            reported_count = data.get("count")
        rows = _clean_rows(data.get("results", []), "/api/product/")
        total += len(rows)
        on_page(rows, reported_count)
        next_page = data.get("next_page")
        if not next_page:
            break
        page = next_page
    return {"total": total, "reported_count": reported_count}
