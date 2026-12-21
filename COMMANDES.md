# Toutes les commandes et arguments

Référence rapide — tous les arguments disponibles pour `python src/run.py` (lignes de vente).

**`run_stock.py`, `run_delivery.py`, `run_supplier_order.py`, `run_product.py` et `run_shop.py`
ont exactement les mêmes modes et arguments** — tout ce qui suit s'applique identiquement, en
remplaçant `run.py` par le script voulu. Seules différences par flux (voir le README pour le
détail complet) :

| Script | Donnée | État de synchro séparé | Préfixe email |
|---|---|---|---|
| `run.py` | Ventes | `data/sync_state.json` | `[rpos-sales-extractor]` |
| `run_stock.py` | Mouvements de stock | `data/sync_state_stock.json` | `[rpos-stock-extractor]` |
| `run_delivery.py` | Réceptions de commande fournisseur | `data/sync_state_delivery.json` | `[rpos-delivery-extractor]` |
| `run_supplier_order.py` | Commandes fournisseur | `data/sync_state_supplier_order.json` | `[rpos-supplier-order-extractor]` |
| `run_product.py` | Référentiel articles (stock + prix par magasin) | `data/sync_state_product.json` | `[rpos-product-extractor]` |
| `run_shop.py` | Référentiel magasins (adresse, société, SIRET...) | `data/sync_state_shop.json` | `[rpos-shop-extractor]` |

`run_delivery.py` et `run_supplier_order.py` récupèrent chacun DEUX entités liées (en-tête +
lignes d'article), donc produisent deux CSV et insèrent dans deux tables SQL par exécution — le
reste (modes, arguments, logs, reprise) est identique aux deux flux à une seule entité.

**`run_product.py` et `run_shop.py` sont de nature différente des quatre flux ci-dessus** :
ventes/stock/réceptions/commandes sont des ÉVÉNEMENTS figés une fois créés (filtrés sur une date
de création), alors qu'un article ou une fiche magasin est un RÉFÉRENTIEL qui change en continu
(stock, prix, adresse...) — filtré sur `updated_at_0`/`updated_at_1` (date de dernière
modification) et upserté en base à l'identique (chaque réextraction remplace les valeurs
précédentes). Les modes/arguments CLI restent identiques, seul le sens de "`sync` hier →
maintenant" change : ici il récupère ce qui a été MODIFIÉ sur la période, pas ce qui a été CRÉÉ.

Voir aussi `python src/reconcile.py` (réconciliation quotidienne RPOS vs base SQL, section
dédiée en bas de ce fichier) — mode de fonctionnement différent des 4 scripts ci-dessus.

## Les 2 modes

| Mode | Rôle |
|---|---|
| `sync` | Synchro incrémentale, à relancer régulièrement (cron) |
| `backfill [jours]` | Récupère un historique de N jours en une fois (défaut 90) |

## Tous les arguments (`--option valeur`)

| Argument | S'applique à | Valeur attendue | Effet |
|---|---|---|---|
| `--date` | `sync` uniquement | `JJ-MM-AAAA` (ex: `16-11-2026`) | Force UNE journée calendaire précise et complète (00h00 à 23h59:59), sans toucher à l'état de synchro normale |
| `--from` + `--to` | `sync` uniquement | `JJ-MM-AAAA` chacun (ou `"JJ-MM-AAAA HH:MM"` pour une heure précise) | Force une PÉRIODE exacte (date de début → date de fin), sans toucher à l'état de synchro normale. `--to` en jour seul couvre toute cette journée (jusqu'à 23h59:59) |
| `--shops` | `sync` et `backfill` | codes séparés par des virgules (ex: `035,110,220`) | Limite le traitement à ces magasins précis au lieu de tous |

**Pour tous les magasins** : ne mets simplement **pas** `--shops` — c'est le comportement par défaut (les 51 magasins de `shops.json`).

`--date` et `--from`/`--to` sont exclusifs (un seul des deux à la fois) : `--date` pour un seul
jour, `--from`/`--to` pour une période de plusieurs jours (ou une plage à l'heure précise).

## Logs et email de suivi

- **Chaque exécution** écrit ses logs dans `logs/log_<AAAA_MM_JJ>/<mode>_<horodatage>/`, en plus
  de la sortie console normale — jamais à sa place :
  - **Un fichier par magasin** (`<magasin>_log_<mode>_<AAAA_MM_JJ>.txt`) — uniquement les lignes
    concernant ce magasin précis, jamais mélangées avec les autres (plusieurs magasins tournent
    en parallèle via `ThreadPoolExecutor`, un fichier partagé entrelacerait leurs lignes).
  - **Un fichier récap** (`recap_<mode>_<AAAA_MM_JJ>.txt`) — tout le reste (configuration, email,
    erreurs globales) et le résumé final : nombre de magasins OK, total de lignes, liste des
    magasins en échec avec leur message d'erreur, durée totale.
- **Email envoyé à CHAQUE exécution** (via SMTP — `smtplib`, fonctionne identique sur Linux et
  Windows) — configurable avec `ALERT_EMAIL_TO` + `SMTP_HOST`/`SMTP_PORT`/`SMTP_USER`/
  `SMTP_PASSWORD`/`SMTP_USE_TLS` dans `.env` :
  - **Envoyé que ce soit un succès ou un échec** — le but est de confirmer que la synchro a bien
    tourné, pas seulement d'alerter en cas de problème.
  - Sujet clair : `[rpos-sales-extractor] OK — N magasin(s) synchronisé(s)` ou
    `[rpos-sales-extractor] ÉCHEC — N magasin(s) en échec`.
  - Contient : le statut (OK/ÉCHEC), le résumé des magasins OK/en échec, le détail de chaque
    erreur, et le chemin complet du fichier de log pour investigation.
  - `ALERT_EMAIL_TO` ou `SMTP_HOST` vide (défaut) = aucun envoi, comportement inchangé.
  - Un échec d'envoi d'email (ex: serveur SMTP inaccessible) n'affecte jamais la synchro RPOS
    elle-même, seulement un avertissement de plus.

## Un seul fichier final par magasin

En interne, une grosse période est découpée en tranches d'1 jour (`CHUNK_DAYS`) pour la
robustesse (retry/réconciliation/reprise par tranche en cas d'échec — cf. "Ce qui N'A PAS encore
été fait" plus bas et HANDOFF.md pour le détail). **Mais à la fin, une fois toutes les tranches
réussies, elles sont automatiquement fusionnées en UN SEUL fichier CSV par magasin et par
exécution** (demande explicite du 2026-11-17 : "a la fin je dois avoir un seul fichier pour
chaque mag pas plusieur") — jamais plusieurs fichiers pour un même magasin dans `OUTPUT_DIR`.

Les fichiers de tranche intermédiaires (`.chunk_<magasin>_<hash>_<n>.csv`, cachés) sont
automatiquement supprimés après la fusion. S'ils restent visibles dans `OUTPUT_DIR`, c'est
qu'une tranche a échoué et que la période n'est pas encore entièrement acquise — ils seront
fusionnés (et supprimés) dès que la reprise aura terminé la période avec succès.

## Ce qui s'affiche pendant l'exécution

- **Au tout début** : si `EXPORT_DEST_DIR` est configuré ou non dans `.env`, et où les CSV iront.
- **Pendant chaque tranche** (1 jour), en terminal interactif : une vraie barre de progression
  mise à jour à chaque page reçue, ex: `[035] tranche 0 [████████░░░░░░░░░░░] 42% (3600/8658)` —
  RPOS annonce le nombre total de lignes dès la première page, ce qui permet d'afficher un vrai
  pourcentage. **Aucune barre si la sortie est redirigée vers un fichier** (cron, `>> log.txt`) :
  elle produirait des milliers de lignes illisibles dans ce cas, donc désactivée automatiquement.
- **À la fin de chaque tranche** : le total de lignes de cette tranche (fichier de tranche
  temporaire, pas encore le fichier final).
- **Une fois TOUTES les tranches réussies** : le total de lignes au total et le chemin du
  fichier final unique (fusionné), pour ce magasin.
- **Après la fusion, si au moins 1 ligne** et si `EXPORT_DEST_DIR` est configuré : une ligne
  confirmant la copie du fichier final vers cette destination (ou un avertissement si la copie
  échoue — ça n'arrête jamais la récupération RPOS elle-même).
- **À la toute fin** : un résumé des magasins en échec, s'il y en a.

## Combinaisons possibles

```bash
# --- Synchro normale (cron), TOUS les magasins ---
python src/run.py sync

# --- Synchro normale, UN magasin seulement ---
python src/run.py sync --shops 035

# --- Synchro normale, PLUSIEURS magasins ---
python src/run.py sync --shops 035,110,220

# --- Rejouer UN jour précis, tous les magasins ---
python src/run.py sync --date 16-11-2026

# --- Rejouer UN jour précis, UN magasin seulement ---
python src/run.py sync --date 16-11-2026 --shops 035

# --- Rejouer UN jour précis, plusieurs magasins ---
python src/run.py sync --date 16-11-2026 --shops 035,110

# --- Rejouer UNE PÉRIODE précise (date de début -> date de fin), tous les magasins ---
python src/run.py sync --from 01-11-2026 --to 05-11-2026

# --- Même période, un magasin seulement ---
python src/run.py sync --from 01-11-2026 --to 05-11-2026 --shops 035

# --- Même période, avec une heure précise de début/fin (pas juste le jour) ---
python src/run.py sync --from "01-11-2026 08:00" --to "01-11-2026 14:30"

# --- Backfill 90 jours (défaut), tous les magasins ---
python src/run.py backfill

# --- Backfill N jours, tous les magasins ---
python src/run.py backfill 30

# --- Backfill N jours, un ou plusieurs magasins ---
python src/run.py backfill 30 --shops 035
python src/run.py backfill 30 --shops 035,110

# --shops peut être avant ou après le nombre de jours, les deux marchent :
python src/run.py backfill --shops 035 30
python src/run.py backfill 30 --shops 035
```

## Variables d'environnement (`.env`, pas des arguments de ligne de commande)

| Variable | Rôle | Défaut si absente |
|---|---|---|
| `RPOS_USER` | Identifiant RPOS (obligatoire) | — |
| `RPOS_PASSWORD` | Mot de passe RPOS (obligatoire) | — |
| `EXPORT_DEST_DIR` | Dossier où copier automatiquement chaque CSV en plus de `OUTPUT_DIR` (ex: partage SMB déjà monté) | vide = pas de copie |
| `OUTPUT_DIR` | Dossier où les CSV sont écrits | `data/output/` |
| `SYNC_STATE_FILE` | Fichier d'état de synchro (usage interne/tests) | `data/sync_state.json` |
| `SHOP_ID_CACHE_FILE` | Cache UUID RPOS par magasin (usage interne/tests) | `data/shop_id_cache.json` |
| `ALERT_EMAIL_TO` | Adresse qui reçoit un email à chaque exécution (succès ou échec) | vide = pas d'email |
| `SMTP_HOST` | Serveur SMTP pour l'envoi d'email (requis avec `ALERT_EMAIL_TO`) | vide = pas d'email |
| `SMTP_PORT` | Port SMTP | `587` |
| `SMTP_USER` | Identifiant SMTP (si authentification requise) | vide = pas d'authentification |
| `SMTP_PASSWORD` | Mot de passe SMTP | — |
| `SMTP_FROM` | Adresse d'expéditeur affichée | `SMTP_USER`, sinon générée automatiquement |
| `SMTP_USE_TLS` | Active STARTTLS | `true` |
| `LOGS_DIR` | Dossier des fichiers de log horodatés (usage interne/tests) | `logs/` |

Ces variables se changent dans `.env`, jamais en argument de commande — et peuvent être
modifiées à tout moment sans toucher au code, elles sont relues à chaque lancement.

### Variables SQL Server (écriture en base, en plus du CSV)

| Variable | Rôle | Défaut si absente |
|---|---|---|
| `DB_ENABLED` | Active l'écriture en base (`true`/`false`) | `false` = CSV uniquement |
| `DB_SERVER` | Serveur SQL Server | — |
| `DB_NAME` | Base de données | — |
| `DB_USER` | Identifiant SQL | — |
| `DB_PASSWORD` | Mot de passe SQL | — |
| `DB_DRIVER` | Pilote ODBC | `ODBC Driver 17 for SQL Server` |
| `DB_TABLE` | Table des ventes (`run.py`) | `ventes_asten_2026` |
| `DB_STOCK_TABLE` | Table des mouvements de stock (`run_stock.py`) | `mouvements_stock_asten_2026` |
| `DB_DELIVERY_TABLE` / `DB_DELIVERY_LINE_TABLE` | Tables réceptions (`run_delivery.py`) | `delivery_asten_2026` / `delivery_line_asten_2026` |
| `DB_SUPPLIER_ORDER_TABLE` / `DB_SUPPLIER_ORDER_LINE_TABLE` | Tables commandes fournisseur (`run_supplier_order.py`) | `supplier_order_asten_2026` / `supplier_order_line_asten_2026` |
| `DB_PRODUCT_TABLE` | Table référentiel articles (`run_product.py`) | `product_asten_2026` |
| `DB_SHOP_TABLE` | Table référentiel magasins (`run_shop.py`) | `shop_asten_2026` |
| `DB_JOB_LOGS_TABLE` | Table miroir BRUT des logs d'exécution (tous les scripts), consultable depuis SSMS | `JobExecutionLogs` |
| `DB_JOB_SUMMARY_TABLE` | Table STRUCTURÉE (une ligne par magasin par exécution : statut, nombre récupéré/inséré, période, heures) | `JobExecutionSummary` |

`delivery_asten_2026`/`delivery_line_asten_2026`/`supplier_order_asten_2026`/
`supplier_order_line_asten_2026`/`product_asten_2026`/`shop_asten_2026` fonctionnent en
**upsert** (MERGE) : une ligne déjà en base (même clé) est mise à jour avec les valeurs
actuelles de RPOS, jamais ignorée — une réception/commande qui change de statut, ou un
article/magasin dont le stock/prix/adresse change, reflète bien son dernier état.
`product_asten_2026` a une clé composite (`[id article]` + `[numéro magasin]`, le même article
existe dans plusieurs magasins), les autres une clé simple. `DB_TABLE` et `DB_STOCK_TABLE`
restent en anti-doublon simple (INSERT ... WHERE NOT EXISTS).

## Erreurs explicites

- Code magasin inconnu dans `--shops` → erreur immédiate qui liste tous les codes valides.
- `--date` mal formaté → erreur immédiate qui précise le format attendu.
- `--from` sans `--to` (ou l'inverse) → erreur immédiate (les deux doivent être fournis ensemble).
- `--from` postérieur ou égal à `--to` → erreur immédiate.
- `--date` ET `--from`/`--to` en même temps → erreur immédiate (exclusifs).
- `RPOS_USER`/`RPOS_PASSWORD` manquants dans `.env` → erreur immédiate.

## Réconciliation quotidienne (`reconcile.py`)

À planifier **une seule fois par jour, juste après minuit** (ex: 00h15, cron/Planificateur de
tâches/SSIS) — pas sur le même intervalle que les `sync` normaux (toutes les 30min-1h).

```bash
python src/reconcile.py                      # vérifie HIER, les 4 flux, tous les magasins
python src/reconcile.py --date 16-11-2026      # force une journée précise
python src/reconcile.py --shops 035,110        # limite à ces magasins
python src/reconcile.py --flows sales,stock    # limite à ces flux (défaut : les 4 : sales,stock,delivery,supplier_order)
python src/reconcile.py --stock --supplier     # flags dédiés, combinables : --sales/--stock/--delivery/--supplier
```

Pour chaque magasin/flux, compare le nombre de lignes de la journée entre RPOS et la base SQL
(`DB_*` ci-dessus doit être configuré pour le(s) flux à contrôler, sinon ignoré silencieusement).
Tout écart déclenche automatiquement `run_<flux>.py sync --date <jour> --shops <magasin>` pour
CE magasin précis — sûr à rejouer, ne touche jamais `last_synced_until` (filet de sécurité a
posteriori, jamais une source de vérité sur la synchro incrémentale normale).

