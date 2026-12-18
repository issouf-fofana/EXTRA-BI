"""Faux serveur RPOS minimal pour tester rpos_client.py et run.py bout en bout, sans dépendre
d'un vrai serveur RPOS. Reproduit le format de pagination maison observé côté REASSORT_AUTO :
{"count": N, "next_page": n|null, "results": [...]}.
"""
import base64
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import urlparse, parse_qs

VALID_USER = "testuser"
VALID_PASSWORD = "testpass"
PAGE_SIZE = 250


class FakeRposHandler(BaseHTTPRequestHandler):
    # Toutes les lignes de vente disponibles côté serveur de test, injectées par le test.
    all_rows = []
    # Magasins connus de ce serveur ({id, reference, name}), pour /api/shop/ — reproduit la
    # distinction réelle entre code humain ("reference") et UUID interne ("id") que
    # /api/product_line/?shop= attend, cf. rpos_client.resolve_shop_id.
    shops = [{"id": "uuid-test-shop", "reference": "TEST", "name": "Magasin de test"}]
    # Dernier paramètre "shop" effectivement reçu sur /api/product_line/ — permet aux tests de
    # vérifier qu'on envoie bien l'UUID, jamais le code humain.
    last_shop_param = None
    # Nombre de pages à servir normalement avant de simuler une coupure réseau (500) — pour
    # tester le comportement sur un échec EN COURS de pagination, pas seulement avant la
    # première requête. None = jamais de coupure.
    fail_after_page = None
    # Nombre de requêtes déjà servies sur /api/product_line/ (toutes pages confondues) —
    # remis à 0 à chaque start_fake_server, incrémenté à chaque requête reçue.
    request_count = 0
    # Si fixé, le "count" annoncé dans la réponse diffère volontairement du nombre réel de
    # lignes servies — pour tester la détection de réconciliation côté run.py.
    fake_reported_count = None
    # Lignes de mouvements de stock disponibles pour /api/stock_move/, injectées par le test.
    # Pagination SANS next_page (contrairement à /api/product_line/) — arrêt sur
    # len(results) < page_size, cf. rpos_client.fetch_all_stock_moves.
    all_stock_moves = []
    stock_move_page_size = 1000
    last_stock_move_params = None
    # Réceptions de commande fournisseur (/api/delivery/ + /api/delivery_line/), injectées par
    # le test — pagination AVEC next_page (même modèle que /api/product_line/, confirmé par
    # appel réel le 2026-11-23, contrairement à /api/stock_move/).
    all_deliveries = []
    all_delivery_lines = []
    delivery_page_size = 250
    # Commandes fournisseur (/api/supplier_order/ + /api/supplier_order_line/), injectées par le
    # test — même modèle de pagination AVEC next_page (confirmé par appel réel le 2026-11-24).
    all_supplier_orders = []
    all_supplier_order_lines = []
    supplier_order_page_size = 250
    # Référentiel articles (/api/product/), injecté par le test — même modèle de pagination
    # AVEC next_page (confirmé par appel réel le 2026-12-18).
    all_products = []
    product_page_size = 250
    # Fiches magasin complètes (/api/shop/ avec updated_at_0, run_shop.py), injectées par le
    # test — même modèle de pagination AVEC next_page (confirmé par appel réel le 2026-12-18).
    all_shop_details = []
    shop_detail_page_size = 250

    def log_message(self, fmt, *args):
        pass  # silence les logs HTTP pendant les tests

    def do_GET(self):
        auth = self.headers.get("Authorization", "")
        expected = "Basic " + base64.b64encode(f"{VALID_USER}:{VALID_PASSWORD}".encode()).decode()
        if auth != expected:
            self.send_response(401)
            self.end_headers()
            return

        parsed = urlparse(self.path)
        qs = parse_qs(parsed.query)

        if parsed.path == "/api/shop/":
            # run_shop.py (fetch_shop_detail_page) interroge /api/shop/ avec updated_at_0/
            # updated_at_1 pour récupérer les fiches COMPLÈTES (adresse, société, SIRET...),
            # alors que resolve_shop_id/fetch_shops l'interroge avec juste "fields" pour
            # résoudre un UUID — même endpoint, deux usages distincts, distingués ici par la
            # présence du paramètre updated_at_0 (signature du premier usage).
            if "updated_at_0" in qs:
                rows = type(self).all_shop_details
                page_size = type(self).shop_detail_page_size
                page = int(qs.get("page", ["1"])[0])
                start = (page - 1) * page_size
                end = start + page_size
                page_rows = rows[start:end]
                next_page = page + 1 if end < len(rows) else None
                body = json.dumps({"count": len(rows), "next_page": next_page, "results": page_rows}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(body)
                return
            body = json.dumps({"count": len(type(self).shops), "next_page": None, "results": type(self).shops}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/api/stock_move/":
            type(self).last_stock_move_params = qs
            page = int(qs.get("page", ["1"])[0])
            # page_size vient du CLIENT (comme un vrai serveur RPOS) ; stock_move_page_size n'est
            # qu'un plafond optionnel côté test pour forcer des petites pages sans changer le
            # client (simule un serveur qui tronque les grosses demandes).
            page_size = min(int(qs.get("page_size", [str(type(self).stock_move_page_size)])[0]), type(self).stock_move_page_size)
            rows = type(self).all_stock_moves
            start = (page - 1) * page_size
            end = start + page_size
            page_rows = rows[start:end]
            body = json.dumps({"count": len(rows), "results": page_rows}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path in ("/api/delivery/", "/api/delivery_line/"):
            rows = type(self).all_deliveries if parsed.path == "/api/delivery/" else type(self).all_delivery_lines
            page_size = type(self).delivery_page_size
            page = int(qs.get("page", ["1"])[0])
            start = (page - 1) * page_size
            end = start + page_size
            page_rows = rows[start:end]
            next_page = page + 1 if end < len(rows) else None
            body = json.dumps({"count": len(rows), "next_page": next_page, "results": page_rows}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path in ("/api/supplier_order/", "/api/supplier_order_line/"):
            rows = type(self).all_supplier_orders if parsed.path == "/api/supplier_order/" else type(self).all_supplier_order_lines
            page_size = type(self).supplier_order_page_size
            page = int(qs.get("page", ["1"])[0])
            start = (page - 1) * page_size
            end = start + page_size
            page_rows = rows[start:end]
            next_page = page + 1 if end < len(rows) else None
            body = json.dumps({"count": len(rows), "next_page": next_page, "results": page_rows}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path == "/api/product/":
            rows = type(self).all_products
            page_size = type(self).product_page_size
            page = int(qs.get("page", ["1"])[0])
            start = (page - 1) * page_size
            end = start + page_size
            page_rows = rows[start:end]
            next_page = page + 1 if end < len(rows) else None
            body = json.dumps({"count": len(rows), "next_page": next_page, "results": page_rows}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(body)
            return

        if parsed.path != "/api/product_line/":
            self.send_response(404)
            self.end_headers()
            return

        type(self).last_shop_param = qs.get("shop", [None])[0]
        type(self).request_count += 1

        if type(self).fail_after_page is not None and type(self).request_count > type(self).fail_after_page:
            # Simule une coupure réseau/serveur EN COURS de pagination, pas avant la première
            # page — c'est le cas réel qu'on veut couvrir (fichier déjà partiellement écrit).
            self.send_response(500)
            self.end_headers()
            return

        page = int(qs.get("page", ["1"])[0])
        rows = type(self).all_rows
        start = (page - 1) * PAGE_SIZE
        end = start + PAGE_SIZE
        page_rows = rows[start:end]
        next_page = page + 1 if end < len(rows) else None

        count = type(self).fake_reported_count if type(self).fake_reported_count is not None else len(rows)
        body = json.dumps({"count": count, "next_page": next_page, "results": page_rows}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(body)


def start_fake_server(rows: list, shops: list = None, fail_after_page: int = None,
                       fake_reported_count: int = None, stock_moves: list = None,
                       stock_move_page_size: int = None, deliveries: list = None,
                       delivery_lines: list = None, supplier_orders: list = None,
                       supplier_order_lines: list = None, products: list = None,
                       shop_details: list = None) -> tuple:
    """Démarre le faux serveur sur un port libre, dans un thread. Retourne (server, base_url)."""
    FakeRposHandler.all_rows = rows
    if shops is not None:
        FakeRposHandler.shops = shops
    FakeRposHandler.last_shop_param = None
    FakeRposHandler.fail_after_page = fail_after_page
    FakeRposHandler.request_count = 0
    FakeRposHandler.fake_reported_count = fake_reported_count
    FakeRposHandler.all_stock_moves = stock_moves if stock_moves is not None else []
    if stock_move_page_size is not None:
        FakeRposHandler.stock_move_page_size = stock_move_page_size
    FakeRposHandler.last_stock_move_params = None
    FakeRposHandler.all_deliveries = deliveries if deliveries is not None else []
    FakeRposHandler.all_delivery_lines = delivery_lines if delivery_lines is not None else []
    FakeRposHandler.all_supplier_orders = supplier_orders if supplier_orders is not None else []
    FakeRposHandler.all_supplier_order_lines = supplier_order_lines if supplier_order_lines is not None else []
    FakeRposHandler.all_products = products if products is not None else []
    FakeRposHandler.all_shop_details = shop_details if shop_details is not None else []
    server = HTTPServer(("127.0.0.1", 0), FakeRposHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = server.server_address[1]
    return server, f"http://127.0.0.1:{port}"
