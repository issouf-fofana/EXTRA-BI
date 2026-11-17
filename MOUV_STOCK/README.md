# MOUV_STOCK — extraction ponctuelle des mouvements de stock (interactif)

> **Tu veux lancer une extraction directement avec des arguments (--date, --from/--to, tous les
> types d'un coup) sans répondre à des questions ?** C'est `src/run_stock.py`, à la racine du
> projet, qu'il faut utiliser — pas ce dossier. Voir [Quand utiliser quoi](#quand-utiliser-quoi)
> plus bas pour le détail des commandes.

Script **interactif** (`api_ventes_article.py`) pour extraire les mouvements de stock RPOS
(`/api/stock_move/`) sur une période précise, un ou plusieurs magasins, **un seul type de
mouvement par extraction** (Vente, Arrivage, Casse, Inventaire, ...), et éventuellement un seul
article (EAN) — usage ponctuel/manuel pour une investigation précise, pas pour une synchro
automatisée.

## Installation

```bash
cd MOUV_STOCK
python3 -m venv .venv          # ou réutiliser le .venv de la racine du projet
source .venv/bin/activate
pip install -r requirements.txt
```

`config.env` et `magasins.json` sont déjà présents sur ce poste avec les vrais identifiants
RPOS et les 18 serveurs Prosuma — ne jamais les committer (déjà dans `.gitignore` à la racine).

## Lancer une extraction

```bash
python api_ventes_article.py
```

Le script pose les questions dans l'ordre, aucun argument de ligne de commande :

### 1. Type de mouvement

Un menu numéroté s'affiche avec tous les types disponibles :

```
Type de mouvement à extraire :
   1. Vente
   2. Arrivage
   3. Casse
   4. Déstockage
   5. Inventaire manuel
   ...
Choix (numéro):
```

### 2. Période (date de début / date de fin)

**C'est ici que tu choisis une longue période** — aucune limite de durée côté script (contrairement
à `run_stock.py` qui découpe en tranches internes, ici tout est récupéré en une seule passe) :

```
Date de début (AAAA-MM-JJ): 2026-09-01
Date de fin (AAAA-MM-JJ): 2026-11-17
```

Format attendu : `AAAA-MM-JJ` (ex: `2026-09-01`), jamais `JJ-MM-AAAA`.

### 3. Magasin(s)

```
Magasins disponibles:
   1. 035 - HYPER HAYAT (pos4)
   2. 110 - ... (pos1)
   ...

Extraire pour TOUS les magasins ou une sélection ?
  [A] Tous les magasins
  [S] Sélection (numéros séparés par des virgules, ex: 1,3,5)
Choix [A/S]:
```

### 4. Filtre article (optionnel)

```
Filtrer sur un article précis ?
  [E] Oui, par code article (EAN)
  [T] Non, tous les articles
Choix [E/T]:
```

Si `[E]`, le script demande le code EAN et récupère uniquement les mouvements de cet article
(toutes les fiches produit correspondant à cet EAN sur chaque serveur, au cas où il y en aurait
plusieurs).

## Résultat

Deux fichiers CSV sont écrits dans `MOUV_STOCK/exports/` (créé automatiquement) :

- `Mouvements_{type}_{EAN?}_{horodatage}.csv` — détail ligne par ligne, tous magasins confondus
  (colonne `shop_code`/`shop_name` en premier, puis toutes les colonnes renvoyées par l'API,
  triées alphabétiquement).
- `Resume_Mouvements_{type}_{EAN?}_{horodatage}.csv` — résumé par magasin : nombre de mouvements
  et quantité totale.

Délimiteur `;`, encodage `utf-8-sig` (compatible Excel directement).

## Exemple concret

Pour extraire toute la casse du magasin 035 sur octobre 2026 :

1. `python api_ventes_article.py`
2. Type : `3` (Casse) — numéro exact selon l'ordre affiché par le menu
3. Date de début : `2026-10-01`
4. Date de fin : `2026-10-31`
5. Magasins : `[S]` puis le numéro correspondant à `035`
6. Article : `[T]` (tous les articles)

## Quand utiliser quoi

**Pour récupérer directement tous les mouvements sans répondre à des questions** — ex: "tous les
mouvements d'hier à maintenant", "tout le mois d'octobre", une synchro régulière en cron — utilise
`src/run_stock.py` à la racine du projet, **pas** ce script :

```bash
cd /home/youssef/Documents/rpos-sales-extractor

# Tous types confondus, hier -> maintenant (1er lancement), incrémental ensuite
python src/run_stock.py sync

# Une journée précise
python src/run_stock.py sync --date 16-11-2026

# Une période précise (ex: tout octobre)
python src/run_stock.py sync --from 01-10-2026 --to 31-10-2026

# Historique sur N jours (défaut 90)
python src/run_stock.py backfill 90

# Limiter à un ou plusieurs magasins
python src/run_stock.py sync --from 01-10-2026 --to 31-10-2026 --shops 035,110
```

`run_stock.py` récupère **tous les types de mouvement en une seule passe** (le type devient une
colonne du CSV), gère la reprise incrémentale et découpe les grosses périodes en tranches avec
retry automatique — voir le README principal du projet pour le détail complet.

`MOUV_STOCK/api_ventes_article.py` (ce dossier) reste utile pour deux cas que `run_stock.py` ne
couvre pas : filtrer sur **un seul type de mouvement** précis, ou filtrer sur **un seul article
(EAN)**.

## Différences avec `run_stock.py` (racine du projet)

| | `MOUV_STOCK/api_ventes_article.py` | `src/run_stock.py` |
|---|---|---|
| Mode | Interactif (`input()`) | CLI, non-interactif (cron) |
| Types de mouvement | Un seul type choisi par exécution | Tous les types à chaque synchro (colonne, pas filtre) |
| Filtre par article (EAN) | Oui | Non |
| Synchro incrémentale | Non — toujours la période demandée | Oui (`sync`, reprend où ça s'est arrêté) |
| Grosse période | Une seule requête paginée, pas de découpage | Découpée en tranches d'1 jour, retry par tranche |
| Fichier de sortie | Un par extraction, dans `MOUV_STOCK/exports/` | Un par magasin et par exécution, dans `OUTPUT_DIR` |
| Config | `MOUV_STOCK/config.env` + `magasins.json` | `.env` + `shops.json` (racine) |

Utilise `api_ventes_article.py` pour une recherche ponctuelle (ex: "tous les Arrivages du
magasin 220 en juillet") ; utilise `run_stock.py` pour une collecte automatique régulière.
