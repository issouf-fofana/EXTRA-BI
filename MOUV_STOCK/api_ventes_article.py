#!/usr/bin/env python3
"""
Extracteur API Prosuma RPOS - Mouvements de stock par type, période et magasin(s)
Déroulé interactif :
  1. Choix du type de mouvement (Arrivage, Vente, Casse, ...)
  2. Choix de la période (date début / date fin)
  3. Choix du ou des magasin(s) (un, plusieurs, ou tous)
  4. Choix optionnel d'un article (EAN) ou "tous les articles"
Exporte un CSV détaillé + un CSV résumé par magasin.
"""

import requests
import os
import csv
import json
import logging
import socket
from datetime import datetime
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FutureTimeoutError
from dotenv import load_dotenv
import urllib3

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Filet de sécurité: certains serveurs POS peuvent accepter la connexion TCP
# puis ne jamais répondre (hang complet), un cas que le timeout `requests`
# ne couvre pas toujours de façon fiable. On impose aussi un timeout socket
# par défaut au niveau du processus.
socket.setdefaulttimeout(30)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))

# Types de mouvements de stock disponibles (valeur API -> libellé affiché)
STOCK_MOVE_TYPES = {
    1: 'Vente',
    2: 'Arrivage',
    0: 'Défaut',
    3: 'Déstockage',
    5: 'Annulation',
    6: 'Dégustation gratuite',
    7: 'Dégustation payante',
    8: 'Cadeau client',
    9: 'Remplacement article défectueux',
    10: 'Casse',
    11: 'Article abîmé',
    12: 'Article volé',
    13: 'Casse livraison',
    14: 'Démonstration',
    16: 'Retour entrepôt',
    17: 'S.A.V.',
    21: 'Régularisation',
    25: 'Frais généraux',
    26: 'Inventaire manuel',
    27: 'Arrivage manuel',
    28: 'Cession inter-rayon',
}
# Ordre d'affichage du menu (les plus utilisés en premier)
MENU_ORDER = [1, 2, 10, 3, 26, 16, 21, 0, 5, 6, 7, 8, 9, 11, 12, 13, 14, 17, 25, 27, 28]

# Exécuteur utilisé pour imposer un timeout "dur" sur chaque requête HTTP,
# au cas où un serveur POS distant resterait bloqué indéfiniment sans jamais
# répondre ni couper la connexion (hang observé en pratique, non couvert de
# façon fiable par les timeouts natifs de `requests`/`socket`).
_HTTP_EXECUTOR = ThreadPoolExecutor(max_workers=4)


def http_get_hard_timeout(session, url, params=None, timeout=25, hard_timeout=35):
    """Effectue un GET avec un timeout dur : si la requête ne revient pas
    dans `hard_timeout` secondes (même en cas de hang réseau total), on
    abandonne et on lève un TimeoutError. Le thread sous-jacent peut rester
    bloqué en arrière-plan (la connexion finira par expirer de son côté),
    mais le programme principal n'attend jamais plus que `hard_timeout`.
    """
    future = _HTTP_EXECUTOR.submit(session.get, url, params=params, timeout=timeout)
    try:
        return future.result(timeout=hard_timeout)
    except FutureTimeoutError:
        raise TimeoutError(f"Timeout dur ({hard_timeout}s) dépassé pour {url}")


logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger(__name__)


class ProsumaMouvementExtractor:
    def __init__(self):
        config_path = os.path.join(BASE_DIR, 'config.env')
        if not os.path.exists(config_path):
            raise FileNotFoundError(f"Fichier config.env introuvable: {config_path}")

        load_dotenv(config_path)
        self.username = os.getenv('PROSUMA_USER')
        self.password = os.getenv('PROSUMA_PASSWORD')
        if not self.username or not self.password:
            raise ValueError("PROSUMA_USER et PROSUMA_PASSWORD doivent être configurés dans config.env")

        logger.info(f"👤 Compte utilisé: {self.username}")

        magasins_path = os.path.join(BASE_DIR, 'magasins.json')
        with open(magasins_path, 'r', encoding='utf-8') as f:
            self.pos_servers = json.load(f)

        self.session = requests.Session()
        self.session.auth = (self.username, self.password)
        self.session.verify = False
        # Désactiver le keep-alive : chaque requête ouvre/ferme sa connexion.
        # Évite les connexions zombies vers les multiples serveurs POS distants
        # qui provoquaient des blocages (hangs) après plusieurs requêtes.
        self.session.headers.update({'Connection': 'close'})
        adapter = requests.adapters.HTTPAdapter(pool_connections=1, pool_maxsize=1)
        self.session.mount('https://', adapter)
        self.session.mount('http://', adapter)

        self.start_date = None
        self.end_date = None
        self.article_ean = None  # None = tous les articles
        self.move_type = None
        self.move_type_label = None
        self.selected_shops = []  # liste de tuples (pos, shop)

    # ------------------------------------------------------------------
    # Étapes interactives
    # ------------------------------------------------------------------

    def setup_move_type_interactive(self):
        """Demande le type de mouvement de stock à extraire"""
        print("\nType de mouvement à extraire :")
        for i, code in enumerate(MENU_ORDER, 1):
            print(f"  {i:2d}. {STOCK_MOVE_TYPES[code]}")

        while True:
            choice = input("\nChoix (numéro): ").strip()
            if choice.isdigit() and 1 <= int(choice) <= len(MENU_ORDER):
                self.move_type = MENU_ORDER[int(choice) - 1]
                self.move_type_label = STOCK_MOVE_TYPES[self.move_type]
                logger.info(f" Type sélectionné: {self.move_type_label} (code {self.move_type})")
                break
            print(" Choix invalide, réessayez.")

    def setup_dates_interactive(self):
        while True:
            start_str = input(" Date de début (AAAA-MM-JJ): ").strip()
            try:
                self.start_date = datetime.strptime(start_str, '%Y-%m-%d')
                break
            except ValueError:
                print(" Format invalide, exemple: 2026-09-01")

        while True:
            end_str = input(" Date de fin (AAAA-MM-JJ): ").strip()
            try:
                self.end_date = datetime.strptime(end_str, '%Y-%m-%d')
                break
            except ValueError:
                print(" Format invalide, exemple: 2026-09-18")

        logger.info(f" Période sélectionnée: {self.start_date.date()} -> {self.end_date.date()}")

    def setup_shops_interactive(self):
        """Permet de choisir un, plusieurs ou tous les magasins"""
        all_shops = []
        for pos in self.pos_servers:
            for shop in pos['shops']:
                all_shops.append((pos, shop))

        print("\nMagasins disponibles:")
        for i, (pos, shop) in enumerate(all_shops, 1):
            print(f"  {i:2d}. {shop['code']} - {shop['name']} ({pos['pos_id']})")

        while True:
            choice = input(
                "\nExtraire pour TOUS les magasins ou une sélection ?\n"
                "  [A] Tous les magasins\n"
                "  [S] Sélection (numéros séparés par des virgules, ex: 1,3,5)\n"
                "Choix [A/S]: "
            ).strip().upper()

            if choice == 'A':
                self.selected_shops = all_shops
                break
            elif choice == 'S':
                nums_str = input("Numéros des magasins à extraire: ").strip()
                indices = set()
                for part in nums_str.split(','):
                    part = part.strip()
                    if part.isdigit():
                        idx = int(part)
                        if 1 <= idx <= len(all_shops):
                            indices.add(idx)
                selected = [all_shops[i - 1] for i in sorted(indices)]
                if not selected:
                    print(" Aucun magasin valide sélectionné, réessayez.")
                    continue
                self.selected_shops = selected
                break
            else:
                print(" Choix invalide, réessayez.")

        logger.info(f" Magasins sélectionnés: {[s['code'] for _, s in self.selected_shops]}")

    def setup_article_interactive(self):
        """Demande si on filtre sur un article précis (EAN) ou tous les articles"""
        while True:
            choice = input(
                "\nFiltrer sur un article précis ?\n"
                "  [E] Oui, par code article (EAN)\n"
                "  [T] Non, tous les articles\n"
                "Choix [E/T]: "
            ).strip().upper()

            if choice == 'E':
                self.article_ean = input(" Code article (EAN) à rechercher (ex: 100017246): ").strip()
                while not self.article_ean:
                    self.article_ean = input(" Code article invalide. Code article (EAN): ").strip()
                logger.info(f" Article filtré: {self.article_ean}")
                break
            elif choice == 'T':
                self.article_ean = None
                logger.info(" Aucun filtre article: tous les articles seront extraits")
                break
            else:
                print(" Choix invalide, réessayez.")

    # ------------------------------------------------------------------
    # Appels API
    # ------------------------------------------------------------------

    def get_shop_info(self, base_url, shop_code):
        for attempt in range(2):
            try:
                response = http_get_hard_timeout(
                    self.session,
                    f"{base_url}/api/shop/",
                    params={'reference': shop_code},
                    timeout=20,
                    hard_timeout=30,
                )
                response.raise_for_status()
                data = response.json()
                if data.get('results'):
                    return data['results'][0]
                return None
            except Exception as e:
                logger.warning(f" Tentative {attempt+1}/2 échouée pour magasin {shop_code} ({base_url}): {e}")
        logger.error(f" Erreur récupération magasin {shop_code} ({base_url}) après 2 tentatives")
        return None

    def get_product_ids(self, base_url, ean):
        """Récupère TOUS les id produit correspondant à l'EAN sur ce serveur POS.

        Un même EAN peut correspondre à plusieurs fiches produit distinctes
        sur un serveur POS (doublons, variantes, historique...). Ne prendre
        que le premier résultat fait rater les mouvements enregistrés sur
        les autres fiches produit — bug constaté en pratique (magasin avec
        des ventes visibles dans l'UI mais absentes de l'extraction).
        """
        for attempt in range(2):
            try:
                response = http_get_hard_timeout(
                    self.session,
                    f"{base_url}/api/product/",
                    params={'ean': ean, 'page_size': 100},
                    timeout=20,
                    hard_timeout=30,
                )
                response.raise_for_status()
                data = response.json()
                results = data.get('results', [])
                return [r['id'] for r in results if r.get('id')]
            except Exception as e:
                logger.warning(f" Tentative {attempt+1}/2 échouée pour produit EAN {ean} ({base_url}): {e}")
        logger.error(f" Erreur récupération produit EAN {ean} ({base_url}) après 2 tentatives")
        return []

    def _get_mouvements_for_product(self, base_url, shop_id, shop_code, product_id=None):
        """Récupère tous les mouvements du type sélectionné pour ce magasin et
        (optionnellement) cette fiche produit précise, avec pagination."""
        all_data = []
        page = 1
        page_size = 1000

        start_with_time = self.start_date.replace(hour=0, minute=0, second=0, microsecond=0)
        end_with_time = self.end_date.replace(hour=23, minute=59, second=59, microsecond=999999)

        while True:
            url = f"{base_url}/api/stock_move/"
            params = {
                'shop': shop_id,
                'stock_move_type': self.move_type,
                'page_size': page_size,
                'page': page,
                'date_0': start_with_time.strftime('%Y-%m-%dT%H:%M:%S'),
                'date_1': end_with_time.strftime('%Y-%m-%dT%H:%M:%S'),
            }
            if product_id:
                params['product'] = product_id

            try:
                response = http_get_hard_timeout(self.session, url, params=params, timeout=25, hard_timeout=35)
            except Exception as e:
                logger.error(f" Erreur réseau magasin {shop_code} page {page}: {e}")
                break

            if response.status_code != 200:
                logger.error(f" Erreur {response.status_code} magasin {shop_code} page {page}: {response.text[:300]}")
                break

            data = response.json()
            items = data.get('results', [])
            if not items:
                break

            all_data.extend(items)
            logger.info(f"   Magasin {shop_code} - page {page}: {len(items)} mouvements (total: {len(all_data)}/{data.get('count', '?')})")

            if len(items) < page_size:
                break
            page += 1

        return all_data

    def get_mouvements(self, base_url, shop_id, shop_code, product_ids=None):
        """Récupère tous les mouvements du type sélectionné pour ce magasin.

        Si `product_ids` est fourni (liste de fiches produit correspondant
        au même EAN sur ce serveur), interroge l'API une fois par fiche et
        cumule les résultats, dédupliqués par id de mouvement — un EAN peut
        correspondre à plusieurs fiches produit distinctes sur un même
        serveur POS (doublons/variantes), et ignorer les autres fiches fait
        rater des mouvements bien réels.
        """
        if not product_ids:
            return self._get_mouvements_for_product(base_url, shop_id, shop_code, product_id=None)

        seen_ids = set()
        all_data = []
        for product_id in product_ids:
            items = self._get_mouvements_for_product(base_url, shop_id, shop_code, product_id=product_id)
            for item in items:
                key = item.get('id')
                if key is not None and key in seen_ids:
                    continue
                if key is not None:
                    seen_ids.add(key)
                all_data.append(item)

        return all_data

    # ------------------------------------------------------------------
    # Export CSV
    # ------------------------------------------------------------------

    def _filename_suffix(self):
        suffix = self.move_type_label.replace(' ', '_').replace('.', '')
        if self.article_ean:
            suffix += f"_{self.article_ean}"
        return suffix

    def export_to_csv(self, all_mouvements):
        """Exporte tous les mouvements (tous magasins confondus) dans un seul CSV"""
        if not all_mouvements:
            logger.warning("Aucun mouvement à exporter.")
            return None

        export_dir = os.path.join(BASE_DIR, 'exports')
        os.makedirs(export_dir, exist_ok=True)

        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f'Mouvements_{self._filename_suffix()}_{timestamp}.csv'
        filepath = os.path.join(export_dir, filename)

        fieldnames = set()
        for m in all_mouvements:
            fieldnames.update(m.keys())
        fieldnames.discard('shop_code')
        fieldnames.discard('shop_name')
        fieldnames = ['shop_code', 'shop_name'] + sorted(fieldnames)

        with open(filepath, 'w', newline='', encoding='utf-8-sig') as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=fieldnames, delimiter=';')
            writer.writeheader()
            for m in all_mouvements:
                row = {}
                for k, v in m.items():
                    if isinstance(v, (dict, list)):
                        v = json.dumps(v, ensure_ascii=False)
                    row[k] = v
                writer.writerow(row)

        logger.info(f" CSV créé: {filepath} ({len(all_mouvements)} lignes)")
        return filepath

    def export_summary_csv(self, summary_by_shop):
        """Exporte un résumé des quantités par magasin"""
        export_dir = os.path.join(BASE_DIR, 'exports')
        os.makedirs(export_dir, exist_ok=True)

        timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
        filename = f'Resume_Mouvements_{self._filename_suffix()}_{timestamp}.csv'
        filepath = os.path.join(export_dir, filename)

        with open(filepath, 'w', newline='', encoding='utf-8-sig') as csvfile:
            writer = csv.writer(csvfile, delimiter=';')
            writer.writerow(['shop_code', 'shop_name', 'nb_mouvements', 'quantite_totale'])
            for shop_code, info in summary_by_shop.items():
                writer.writerow([shop_code, info['name'], info['nb_mouvements'], info['quantite']])

        logger.info(f" CSV résumé créé: {filepath}")
        return filepath

    # ------------------------------------------------------------------
    # Orchestration
    # ------------------------------------------------------------------

    def extract(self):
        all_mouvements = []
        summary_by_shop = {}
        not_found = []
        failed = []

        for pos, shop in self.selected_shops:
            base_url = pos['base_url']
            shop_code = shop['code']
            shop_name = shop['name']

            logger.info("=" * 60)
            logger.info(f" {shop_code} - {shop_name} ({pos['pos_id']} / {base_url})")

            shop_info = self.get_shop_info(base_url, shop_code)
            if not shop_info:
                logger.warning(f" Magasin {shop_code} ignoré (info introuvable / serveur injoignable)")
                failed.append(f"{shop_code} - {shop_name}")
                continue

            shop_id = shop_info.get('id')

            product_ids = None
            if self.article_ean:
                product_ids = self.get_product_ids(base_url, self.article_ean)
                if not product_ids:
                    logger.info(f"ℹ Article {self.article_ean} introuvable sur le serveur {pos['pos_id']} ({shop_code})")
                    not_found.append(f"{shop_code} - {shop_name}")
                    continue
                if len(product_ids) > 1:
                    logger.info(f"   ℹ {len(product_ids)} fiches produit trouvées pour l'EAN {self.article_ean} sur {pos['pos_id']} (toutes interrogées)")

            mouvements = self.get_mouvements(base_url, shop_id, shop_code, product_ids)

            qty_totale = 0.0
            for m in mouvements:
                try:
                    qty_totale += abs(float(m.get('quantity', 0)))
                except (TypeError, ValueError):
                    pass

            summary_by_shop[shop_code] = {
                'name': shop_name,
                'nb_mouvements': len(mouvements),
                'quantite': qty_totale,
            }

            if mouvements:
                for m in mouvements:
                    m['shop_code'] = shop_code
                    m['shop_name'] = shop_name
                all_mouvements.extend(mouvements)
                logger.info(f" ✅ {len(mouvements)} mouvements trouvés pour {shop_code} (qté totale: {qty_totale})")
            else:
                logger.info(f"ℹ Aucun mouvement pour {shop_code} sur la période")

        logger.info("=" * 60)
        logger.info(f" TERMINÉ - Total mouvements extraits: {len(all_mouvements)}")
        if not_found:
            logger.info(f"ℹ Article non trouvé dans {len(not_found)} magasin(s): {not_found}")
        if failed:
            logger.warning(f" Magasins en échec: {failed}")

        self.export_to_csv(all_mouvements)
        self.export_summary_csv(summary_by_shop)


def main():
    extractor = ProsumaMouvementExtractor()
    extractor.setup_move_type_interactive()
    extractor.setup_dates_interactive()
    extractor.setup_shops_interactive()
    extractor.setup_article_interactive()
    extractor.extract()


if __name__ == "__main__":
    main()
