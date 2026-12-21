# rpos-sales-extractor (Python)

Projet autonome, séparé de REASSORT_AUTO : récupère les lignes de vente depuis l'API RPOS
(Prosuma) et les écrit en fichiers CSV dans un dossier de sortie
(`<code_magasin>_statvente-lignes_articles_<date>.csv`), format complet (numéro magasin, caisse,
n° ticket, série ticket, id ticket, date, code/nom département, caissier, code caissier, vendeur,
code vendeur, EAN, EAN D.L.V./variante/lot, EAN saisi, prix d'origine, prix forcé, quantité
vendue, CA T.T.C., CA H.T., total T.V.A., taux T.V.A., remises, libellé produit, carte de
fidélité, motif).

À déployer sur son propre serveur (proche du réseau RPOS), indépendamment de REASSORT_AUTO.

**Référence rapide de toutes les commandes et arguments disponibles : [COMMANDES.md](COMMANDES.md)**

## Installation

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp shops.example.json shops.json   # utilisable tel quel : les 51 magasins Prosuma réels, un par ligne
cp .env.example .env
# éditer .env : RPOS_USER / RPOS_PASSWORD (un seul couple valide sur tous les serveurs,
# même principe que REASSORT_AUTO : backend/.env.example)
```

`shops.json` ne contient AUCUN secret (ni mot de passe, ni UUID RPOS) — seulement
`pos_id`/`base_url`/`shop_reference`/`shop_name` par magasin. Les identifiants viennent
uniquement de `.env`. L'UUID interne que l'API RPOS attend réellement en paramètre `shop=`
(différent du code magasin "110") est résolu automatiquement au premier appel (via
`GET /api/shop/` sur chaque serveur) et mis en cache dans `data/shop_id_cache.json`, pour ne
jamais le redemander ensuite.

## Utilisation

```bash
# Synchro incrémentale : TOUJOURS hier COMPLET (00:00:00) jusqu'à MAINTENANT, à CHAQUE
# lancement (demande explicite du 2026-12-03) — couvre systématiquement la journée d'hier
# entière et les heures déjà écoulées aujourd'hui, peu importe la dernière synchro réussie.
python src/run.py sync

# Force la récupération d'UNE journée calendaire précise et complète (00:00:00 à 23:59:59),
# sans toucher à l'état de synchro incrémentale normal (n'avance jamais last_synced_until) —
# utile pour rejouer un jour précis après un incident, sans désynchroniser le cron habituel.
python src/run.py sync --date 16-11-2026

# Backfill historique (90 jours par défaut) : N derniers jours jusqu'à l'instant du lancement
python src/run.py backfill 90

# Force la récupération d'une plage exacte (JJ-MM-AAAA, ou "JJ-MM-AAAA HH:MM" pour une heure
# précise), sans toucher à l'état de synchro incrémentale normal — exclusif avec --date
python src/run.py sync --from 01-11-2026 --to 05-11-2026
```

### Limiter à un ou plusieurs magasins précis (`--shops`)

Par défaut, `sync` et `backfill` traitent tous les magasins de `shops.json` (51 magasins). Pour
n'en traiter que quelques-uns, ajoutez `--shops` avec les codes magasin séparés par des
virgules :

```bash
# Un seul magasin
python src/run.py sync --shops 035

# Plusieurs magasins
python src/run.py sync --shops 035,110,220

# Combinable avec --date et avec le backfill
python src/run.py sync --date 16-11-2026 --shops 035
python src/run.py backfill 30 --shops 035,110
```

Un code magasin inconnu (faute de frappe) fait échouer immédiatement avec un message explicite,
plutôt que de silencieusement ne rien traiter.

Les fichiers CSV sont écrits dans `data/output/` (configurable via la variable d'environnement
`OUTPUT_DIR`).

### Magasins traités en parallèle, avec verrou anti-chevauchement

`run.py` traite jusqu'à `SHOP_SYNC_WORKERS` (10 par défaut) magasins **en parallèle** — chaque
magasin peut viser un serveur RPOS physiquement différent, un seul lent ou en panne ne doit pas
retarder tous les suivants (même mécanisme que `run_stock.py`, décrit plus bas).

Si une nouvelle exécution démarre alors qu'une précédente traite encore un magasin (cron pouvant
se chevaucher, ex: programmé toutes les 30 min alors qu'une synchro peut parfois prendre plus
longtemps), ce magasin est **ignoré** par la nouvelle exécution — jamais attendu, jamais retraité
en double. Il est repris normalement au prochain passage. Verrou géré par `src/shop_lock.py`
(fichiers `data/locks/sales_<magasin>.lock`, distincts des locks `stock_<magasin>.lock` de
`run_stock.py` : une synchro ventes en cours sur un magasin n'empêche jamais sa synchro stock, et
réciproquement). Un verrou resté bloqué par un crash/kill expire automatiquement après
`LOCK_MAX_AGE_MINUTES` (120 minutes), sans nettoyage manuel requis.

### Copie automatique vers une destination externe

Si `EXPORT_DEST_DIR` est renseigné dans `.env` (ex: un partage SMB déjà monté manuellement sur
le serveur, comme `smb://10.0.70.169/share/FOFANA` monté sur `/mnt/fofana` — le montage est fait
côté système, pas par ce projet), chaque fichier CSV produit y est automatiquement copié en plus
de `OUTPUT_DIR`, dès qu'une tranche réussit. Laisser `EXPORT_DEST_DIR` vide désactive cette copie
(comportement par défaut). Cette valeur peut être changée à tout moment dans `.env`, sans
redéployer le code — elle est relue à chaque lancement.

Une destination non accessible (ex: partage non monté) ne fait JAMAIS échouer la récupération
RPOS elle-même — seul un avertissement est affiché, le CSV local reste disponible dans
`OUTPUT_DIR`.

Une fois les CSV disponibles (localement ou sur la destination externe), ils peuvent être
importés dans REASSORT_AUTO (`SALES_FILES_DIR` côté REASSORT_AUTO, ou dépôt manuel via l'UI
Paramètres > Fichiers de ventes).

## Synchro périodique (prod)

### Linux (cron)

Planifiez `python src/run.py sync` via cron sur le serveur hébergeant ce projet — toutes les
30 minutes, par exemple :

```cron
*/30 * * * * cd /chemin/vers/rpos-sales-extractor && .venv/bin/python src/run.py sync >> logs/sync.log 2>&1
```

Ou toutes les heures :

```cron
0 * * * * cd /chemin/vers/rpos-sales-extractor && .venv/bin/python src/run.py sync >> logs/sync.log 2>&1
```

### Windows (Planificateur de tâches)

Le code fonctionne identique sur Windows (testé compatible : chemins `os.path.join`, SMTP via
`smtplib` plutôt que `sendmail`/Postfix, voir section Logs ci-dessous). Seule la planification
change — `cron` n'existe pas sur Windows, utilisez le **Planificateur de tâches** :

```powershell
# Créer une tâche qui tourne toutes les 30 minutes (PowerShell, à exécuter en administrateur)
$action = New-ScheduledTaskAction -Execute "C:\chemin\vers\rpos-sales-extractor\.venv\Scripts\python.exe" `
  -Argument "src\run.py sync" -WorkingDirectory "C:\chemin\vers\rpos-sales-extractor"
$trigger = New-ScheduledTaskTrigger -Once -At (Get-Date) -RepetitionInterval (New-TimeSpan -Minutes 30)
Register-ScheduledTask -TaskName "rpos-sales-extractor-sync" -Action $action -Trigger $trigger
```

Ou via l'interface graphique : `taskschd.msc` → Créer une tâche de base → Déclencheur "Tous les
jours, répéter toutes les 30 minutes" → Action "Démarrer un programme" → Programme
`C:\chemin\vers\rpos-sales-extractor\.venv\Scripts\python.exe`, arguments `src\run.py sync`,
dossier de démarrage `C:\chemin\vers\rpos-sales-extractor`.

Installation sur Windows : identique à la section Installation ci-dessus, avec
`.venv\Scripts\activate` au lieu de `source .venv/bin/activate` pour activer l'environnement
virtuel.

Aucune configuration supplémentaire n'est nécessaire côté logique : `sync` sans aucune option
récupère TOUJOURS hier (00:00:00) jusqu'à maintenant, à chaque lancement (demande explicite du
2026-12-03) — pas une fenêtre glissante étroite limitée au delta depuis le dernier passage.
Plus coûteux en appels RPOS à chaque exécution (2 jours calendaires systématiques), mais sûr
grâce à l'anti-doublon/upsert déjà en place sur toutes les tables : relancer la même fenêtre à
chaque passage ne crée jamais de doublon. `last_synced_until` continue d'avancer en interne à
chaque passage (utilisé par `reconcile.py`/le diagnostic), mais n'est plus utilisé pour calculer
la fenêtre elle-même — identique sur Linux et Windows.

### Réconciliation quotidienne (`reconcile.py`, cf. section dédiée plus bas)

À planifier une fois par jour, juste après minuit (ex: 00h15) :

```cron
15 0 * * * cd /chemin/vers/rpos-sales-extractor && .venv/bin/python src/reconcile.py >> logs/reconcile.log 2>&1
```

```powershell
$action = New-ScheduledTaskAction -Execute "C:\chemin\vers\rpos-sales-extractor\.venv\Scripts\python.exe" `
  -Argument "src\reconcile.py" -WorkingDirectory "C:\chemin\vers\rpos-sales-extractor"
$trigger = New-ScheduledTaskTrigger -Daily -At "00:15"
Register-ScheduledTask -TaskName "rpos-reconcile-daily" -Action $action -Trigger $trigger
```

## Logs et email de suivi

Chaque exécution écrit automatiquement ses logs dans
`logs/log_<AAAA_MM_JJ>/<mode>_<horodatage>/` (un dossier par jour, un sous-dossier par
exécution) — en plus de la sortie console/cron existante, jamais à sa place :

```
logs/
  log_2026_11_30/
    delivery_sync_2026-11-30T16-17-09/
      035_log_delivery_sync_2026_11_30.txt   ← uniquement les lignes du magasin 035
      110_log_delivery_sync_2026_11_30.txt   ← uniquement les lignes du magasin 110
      recap_delivery_sync_2026_11_30.txt     ← résumé global (configuration, email, bilan final)
```

**Un fichier séparé par magasin** : plusieurs magasins sont traités en parallèle
(`ThreadPoolExecutor`), donc un seul fichier partagé entrelacerait leurs lignes de progression —
chaque `<magasin>_log_<mode>_<date>.txt` ne contient QUE ce qui concerne ce magasin précis,
lisible d'une traite. Le fichier `recap_*` contient tout le reste (configuration, envoi email,
bilan final par magasin — nombre de lignes OK, magasins en échec, durée totale).

Pour recevoir un email à CHAQUE exécution, confirmant que la synchro a bien tourné — succès ou
échec — renseignez un serveur SMTP dans `.env` (via `smtplib`, fonctionne identique sur Linux et
Windows ; pas besoin de Postfix/sendmail installé localement, un compte Gmail/Outlook/autre
fournisseur SMTP convient) :

```bash
# Dans .env
ALERT_EMAIL_TO="toi@exemple.com"
SMTP_HOST="smtp.exemple.com"
SMTP_PORT="587"
SMTP_USER="compte@exemple.com"
SMTP_PASSWORD="motdepasse"
SMTP_USE_TLS="true"
```

Le sujet de l'email dit clairement "OK" ou "ÉCHEC", avec le détail de chaque erreur s'il y en a
et le chemin du fichier de log complet. Laisser `ALERT_EMAIL_TO` ou `SMTP_HOST` vide désactive
tout envoi (comportement par défaut).

### Logs miroités en base SQL (`JobExecutionLogs` + `JobExecutionSummary`)

Quand `DB_ENABLED=true`, deux tables SQL Server sont alimentées automatiquement (créées au
premier lancement) — utile quand le job est lancé via SQL Server Agent/SSIS, sans console ni
accès direct aux fichiers `logs/` :

- **`dbo.JobExecutionLogs`** (nom personnalisable via `DB_JOB_LOGS_TABLE`) : miroir BRUT, une
  ligne par message déjà imprimé pendant l'exécution — pour du diagnostic détaillé (erreurs,
  progression), pas pour une lecture synthétique.
- **`dbo.JobExecutionSummary`** (nom personnalisable via `DB_JOB_SUMMARY_TABLE`) : une ligne
  **structurée par magasin par exécution**, écrite une seule fois à la fin (colonnes `JobName`,
  `ShopReference`, `Status`, `TotalRecupere`, `TotalInsere`, `PeriodeDebut`/`PeriodeFin`,
  `TraitementDebut`/`TraitementFin`, `Detail`, `ExecutionDate`) — c'est celle-ci qu'on interroge
  pour un vrai récap, sans parser de texte.

```sql
-- Diagnostic détaillé (log brut)
SELECT TOP 100 * FROM dbo.JobExecutionLogs WHERE JobName = 'delivery_sync' ORDER BY Id DESC;

-- Récap du jour, par magasin, pour un flux donné
SELECT ShopReference, Status, TotalRecupere, TotalInsere, TraitementDebut, TraitementFin
FROM dbo.JobExecutionSummary
WHERE JobName = 'delivery_sync' AND ExecutionDate = CAST(GETUTCDATE() AS DATE)
ORDER BY ShopReference;
```

Best-effort pour les deux : si l'écriture en base échoue (DB_ENABLED désactivé, connexion
impossible, permission manquante), le job continue normalement — un avertissement `⚠ Logs en
base désactivés...`/`⚠ Échec de l'écriture du récap en base...` apparaît dans le fichier `logs/`
pour diagnostiquer, avec la liste exacte des variables manquantes le cas échéant.

Pour chaque magasin, le résumé final (fichier + email) détaille aussi la période RPOS
interrogée, le nombre de lignes récupérées/insérées en base, et les heures de début/fin réelles
du traitement de ce magasin — utile pour vérifier concrètement quelle fenêtre de synchro a été
utilisée à un lancement donné.

### Retry automatique sur deadlock SQL Server (delivery/supplier_order)

`delivery_asten_2026`/`delivery_line_asten_2026`/`supplier_order_asten_2026`/
`supplier_order_line_asten_2026` utilisent un `MERGE WITH (HOLDLOCK)` (upsert, cf. section
dédiée plus bas) — avec plusieurs magasins traités en parallèle (`ThreadPoolExecutor`), SQL
Server peut occasionnellement choisir une de ces transactions comme "victime" d'un deadlock
(erreur `40001`/1205) quand deux threads se bloquent mutuellement sur la même table. C'est un
comportement normal sous forte concurrence : la transaction annulée est automatiquement
retentée jusqu'à 3 fois (avec un court délai croissant) avant d'être considérée comme un
véritable échec.

## Mouvements de stock (`run_stock.py`)

En plus des lignes de vente, `src/run_stock.py` synchronise les mouvements de stock RPOS
(`/api/stock_move/` — arrivages, casse, inventaire, vente, etc.). Même surface CLI que `run.py`,
mêmes `shops.json`/`.env` (`RPOS_USER`/`RPOS_PASSWORD`/`EXPORT_DEST_DIR`/logs/email), mais :

- **Tous les types de mouvement sont récupérés à chaque synchro**, dans un seul CSV par magasin
  — le type (code + libellé humain, fourni directement par l'API) est une colonne du fichier,
  pas un filtre de requête.
- **Dossier de sortie séparé des ventes** : `STOCK_OUTPUT_DIR` dans `.env` (si vide, retombe sur
  `OUTPUT_DIR` et les deux types de CSV cohabitent dans le même dossier).
- **État de synchro séparé** : `data/sync_state_stock.json` (au lieu de `data/sync_state.json`)
  — la progression de la synchro des ventes et celle des mouvements de stock pour un même
  magasin sont deux flux indépendants, qui ne s'écrasent jamais mutuellement.
- Fichiers nommés `{code_magasin}_mouvements-stock_{horodatage}.csv`.
- Emails préfixés `[rpos-stock-extractor]` (au lieu de `[rpos-sales-extractor]`) pour les
  distinguer dans la boîte mail si les deux tournent en cron sur le même serveur.
- **Magasins traités en parallèle** (`STOCK_SYNC_WORKERS = 10` dans `src/run_stock.py`), pas un
  par un — chaque magasin peut viser un serveur RPOS physiquement différent, un seul lent ou en
  panne ne doit pas retarder tous les suivants.
- **Verrou par magasin** (`src/shop_lock.py`, fichiers sous `data/locks/`) : si une exécution
  précédente de `run_stock.py` traite encore un magasin au moment où une nouvelle exécution
  démarre (cron qui se chevauche, ex: programmé toutes les 30 min alors qu'une synchro peut
  parfois prendre plus longtemps), ce magasin est **ignoré** par la nouvelle exécution — jamais
  attendu, jamais retraité en double. Il est repris normalement au prochain passage. Un verrou
  resté bloqué à cause d'un crash/kill du process précédent expire automatiquement après
  `LOCK_MAX_AGE_MINUTES` (120 minutes par défaut) et ne nécessite aucun nettoyage manuel.

```bash
python src/run_stock.py sync
python src/run_stock.py sync --date 16-11-2026
python src/run_stock.py sync --from 01-11-2026 --to 05-11-2026
python src/run_stock.py backfill 90
python src/run_stock.py sync --shops 035,110
```

## Réceptions de commande fournisseur (`run_delivery.py`)

En plus des ventes et du stock, `src/run_delivery.py` synchronise les réceptions de commande
fournisseur RPOS (`/api/delivery/` + `/api/delivery_line/`). Même surface CLI que
`run.py`/`run_stock.py`, mêmes `shops.json`/`.env`, mais :

- **Deux entités liées, deux CSV et deux tables SQL séparés** (décision explicite : miroir exact
  de la structure RPOS, reliées comme en SQL classique) : `/api/delivery/` donne l'en-tête d'une
  réception (n° bon de livraison, fournisseur, date, statut...), `/api/delivery_line/` donne
  chaque article reçu dans cette réception, lié à son en-tête via `[id réception]`.
- Fichiers nommés `{code_magasin}_receptions-commande_{horodatage}.csv` (en-têtes) et
  `{code_magasin}_receptions-lignes_{horodatage}.csv` (articles).
- **État de synchro séparé** : `data/sync_state_delivery.json`.
- Emails préfixés `[rpos-delivery-extractor]`.
- Mêmes magasins en parallèle (`DELIVERY_SYNC_WORKERS = 10`) et verrou anti-chevauchement
  (prefix `"delivery"`, distinct de `"sales"`/`"stock"` sur le même magasin) que `run.py`/
  `run_stock.py`.
- `/api/delivery_line/` ignore silencieusement le filtre `date_0`/`date_1` (confirmé par appel
  réel le 2026-11-23) — filtré sur `created_at_0`/`created_at_1` à la place, qui ne diverge que
  de quelques secondes de la date de la réception parente.

```bash
python src/run_delivery.py sync
python src/run_delivery.py sync --date 16-11-2026
python src/run_delivery.py sync --from 01-11-2026 --to 05-11-2026
python src/run_delivery.py backfill 90
python src/run_delivery.py sync --shops 035,110
```

## Commandes fournisseur (`run_supplier_order.py`)

En plus des ventes, du stock et des réceptions, `src/run_supplier_order.py` synchronise les
commandes fournisseur RPOS (`/api/supplier_order/` + `/api/supplier_order_line/`). Même surface
CLI que `run.py`/`run_stock.py`/`run_delivery.py`, mêmes `shops.json`/`.env`, mais :

- **Deux entités liées, deux CSV et deux tables SQL séparés** (même principe que
  delivery/delivery_line) : `/api/supplier_order/` donne l'en-tête d'une commande (n°, date,
  statut, fournisseur...), `/api/supplier_order_line/` donne chaque article commandé, lié à son
  en-tête via `[id commande]`.
- Fichiers nommés `{code_magasin}_commandes-fournisseur_{horodatage}.csv` (en-têtes) et
  `{code_magasin}_commandes-fournisseur-lignes_{horodatage}.csv` (articles).
- **État de synchro séparé** : `data/sync_state_supplier_order.json`.
- Emails préfixés `[rpos-supplier-order-extractor]`.
- Mêmes magasins en parallèle (`SUPPLIER_ORDER_SYNC_WORKERS = 10`) et verrou anti-chevauchement
  (prefix `"supplier_order"`, distinct de `"sales"`/`"stock"`/`"delivery"` sur le même magasin).
- `/api/supplier_order_line/` ignore silencieusement le filtre `date_0`/`date_1` (confirmé par
  appel réel le 2026-11-24, même piège que `delivery_line`) — filtré sur
  `created_at_0`/`created_at_1` à la place.
- Ni `supplier_order` ni `supplier_order_line` n'ont de champ `shop` dans la réponse RPOS
  (contrairement à `delivery.shop`) — le numéro magasin vient de la requête elle-même
  (`shop_reference` connu de l'appelant), même situation que `stock_move`.

```bash
python src/run_supplier_order.py sync
python src/run_supplier_order.py sync --date 16-11-2026
python src/run_supplier_order.py sync --from 01-11-2026 --to 05-11-2026
python src/run_supplier_order.py backfill 90
python src/run_supplier_order.py sync --shops 035,110
```

## Référentiel articles (`run_product.py`)

`src/run_product.py` synchronise le référentiel articles RPOS (`/api/product/`), stock ET prix
inclus par magasin. Même surface CLI que les autres flux, mais une différence de fond :

- **Un article n'est pas un événement figé** une fois créé (contrairement à une réception ou une
  commande) — c'est un référentiel qui **change en continu** (le stock varie à chaque
  vente/réception, le prix peut changer à tout moment). La synchro filtre donc sur
  `updated_at_0`/`updated_at_1` (date de dernière modification), pas sur une date de création.
- **Upsert sur clé composite `[id article]` + `[numéro magasin]`** : le même article RPOS existe
  dans plusieurs magasins, chacun avec un stock/prix propre — chaque réextraction **remplace**
  les valeurs précédentes (jamais un simple ajout).
- Fichiers nommés `{code_magasin}_articles_{horodatage}.csv`.
- **État de synchro séparé** : `data/sync_state_product.json`.
- Emails préfixés `[rpos-product-extractor]`.
- Mêmes magasins en parallèle (`PRODUCT_SYNC_WORKERS = 10`) et verrou anti-chevauchement (prefix
  `"product"`, distinct des autres flux sur le même magasin).
- Colonnes retenues (décision explicite du 2026-12-18) : code article (EAN), désignation,
  stock, prix enseigne (RPOS `global_price`), prix magasin (RPOS `shop_price`, souvent vide),
  classification (`department.name`), bloqué.

```bash
python src/run_product.py sync
python src/run_product.py sync --date 18-12-2026
python src/run_product.py sync --from 15-12-2026 --to 18-12-2026
python src/run_product.py backfill 90
python src/run_product.py sync --shops 035,110
```

## Référentiel magasins (`run_shop.py`)

`src/run_shop.py` synchronise la fiche complète de chaque magasin RPOS (`/api/shop/` — adresse,
société, SIRET/SIREN/APE, fournisseur préféré...), **pas** le stock/prix d'articles (cf.
`run_product.py` pour ça — aucune colonne stock/prix/EAN dans `/api/shop/`). Même principe que
`run_product.py` (référentiel qui change en continu, filtré sur `updated_at_0`/`updated_at_1`),
mais :

- **Upsert sur clé simple `[id magasin]`** (pas composite comme product) — une fiche n'existe
  que pour UN SEUL magasin.
- Fichiers nommés `{code_magasin}_fiche-magasin_{horodatage}.csv`.
- **État de synchro séparé** : `data/sync_state_shop.json`.
- Emails préfixés `[rpos-shop-extractor]`.
- Mêmes magasins en parallèle (`SHOP_SYNC_WORKERS = 10`) et verrou anti-chevauchement (prefix
  `"shop"`, distinct des autres flux sur le même magasin).
- `preferred_supplier` est un objet RPOS imbriqué complet (code + nom directement présents) —
  pas besoin d'appel API supplémentaire pour le résoudre.

```bash
python src/run_shop.py sync
python src/run_shop.py sync --date 18-12-2026
python src/run_shop.py sync --from 15-12-2026 --to 18-12-2026
python src/run_shop.py backfill 90
python src/run_shop.py sync --shops 035,110
```

## Réconciliation quotidienne RPOS vs base SQL (`reconcile.py`)

`src/reconcile.py` compare, pour chaque magasin et chaque flux (ventes, stock, réceptions,
commandes fournisseur), le nombre de lignes de la journée annoncé par RPOS et le nombre
réellement présent en base SQL — et relance automatiquement une extraction ciblée
(`sync --date <jour> --shops <magasin>`) sur tout magasin/flux en écart. Filet de sécurité a
posteriori : jamais une source de vérité sur la progression normale de la synchro incrémentale
(ne touche jamais `last_synced_until`), juste un contrôle qui corrige silencieusement les écarts
restants (échec réseau transitoire non rattrapé, etc.) sans intervention manuelle.

**À lancer juste après minuit** (ex: 00h15, cron/Planificateur de tâches quotidien) : sans
`--date`, vérifie **HIER** — la journée calendaire qui vient de se terminer, jamais aujourd'hui
qui vient à peine de commencer :

```bash
python src/reconcile.py                                   # vérifie hier, les 4 flux, tous les magasins
python src/reconcile.py --date 16-11-2026                  # force une journée précise (rejouer un contrôle)
python src/reconcile.py --shops 035,110                    # limite à ces magasins
python src/reconcile.py --flows sales,stock                # limite à ces flux (défaut : les 4)
python src/reconcile.py --stock                            # flag dédié : uniquement le stock
python src/reconcile.py --stock --supplier                 # combinable : uniquement stock + commandes fournisseur
python src/reconcile.py --delivery --flows sales           # combinable aussi avec --flows : sales + delivery
```

Flags dédiés par flux : `--sales` / `--stock` / `--delivery` / `--supplier` — combinables entre
eux et avec `--flows`. Aucun des deux fourni = les 4 flux (comportement par défaut).

Le comptage RPOS est un appel léger (`page_size=1`, juste pour lire le `count` annoncé — pas de
téléchargement complet de la journée), sauf pour `/api/stock_move/` qui n'a pas de `count`
documenté comme fiable (pagine réellement, même garantie que `fetch_all_stock_moves`). Même
email récap que les autres flux (`mailer.py`), sujet `[rpos-reconcile]`.

## Écriture directe en base SQL Server (en plus du CSV)

`src/run.py`, `src/run_stock.py`, `src/run_delivery.py`, `src/run_supplier_order.py`,
`src/run_product.py` **et** `src/run_shop.py` peuvent insérer chaque ligne directement dans une
table SQL Server, **en plus** du CSV habituel — le CSV reste produit à l'identique quoi qu'il
arrive, c'est un filet de sécurité qui ne dépend jamais de la base.

Désactivé par défaut (`DB_ENABLED="false"` ou absent dans `.env`) — comportement actuel
totalement inchangé tant que ce n'est pas explicitement activé. Pour l'activer :

```bash
# Dans .env
DB_ENABLED="true"
DB_SERVER="PRODEVETLSQL"
DB_NAME="bd_ventes_2026_asten"
DB_TABLE="ventes_asten_2026"
DB_USER="..."
DB_PASSWORD="..."
DB_DRIVER="ODBC Driver 17 for SQL Server"   # à adapter si une autre version est installée
```

Nécessite `pyodbc` (déjà dans `requirements.txt`) et le driver ODBC SQL Server installé sur la
machine qui exécute ce projet.

Chaque tranche (~1 jour, cf. découpage ci-dessus) est insérée en une seule transaction, juste
après que RPOS a confirmé le nombre de lignes (réconciliation) et avant que le CSV de cette
tranche soit validé comme fichier final — un échec d'insertion empêche la promotion du CSV et
fait retenter toute la tranche (RPOS + CSV + DB), exactement comme un échec RPOS aujourd'hui.

**Anti-doublon** : une ligne `(ticket_number, ticket_series, ean, shop_reference)` déjà présente
en base n'est jamais réinsérée (`INSERT ... WHERE NOT EXISTS`, avec une contrainte `UNIQUE` côté
SQL Server en filet de sécurité) — relancer la même synchro plusieurs fois n'ajoute jamais de
doublon.

**Ticket de caisse** : RPOS renvoie le champ `receipt` comme un objet imbriqué
(`{"nb": ..., "series": ..., "id": ...}`), jamais un numéro simple. Il est éclaté en 3 colonnes
exploitables : `ticket_number` (n° ticket, `nb`), `ticket_series` (série ticket, `series`) et
`ticket_id` (UUID interne RPOS, `id`, traçabilité uniquement, hors clé anti-doublon).

**Lignes sans receipt ou sans EAN** (remises, frais, lignes RPOS sans article associé, ...) :
exclues de l'insertion DB — `ean` est `NOT NULL` et fait partie de la clé anti-doublon avec
`ticket_number`/`ticket_series`, une ligne sans l'un de ces éléments n'a pas d'identité fiable en
base. Ces lignes restent dans le CSV comme avant, seule l'insertion DB les ignore (pas d'erreur,
pas de blocage de la tranche).

**Validation de la connexion au démarrage** : avant de traiter le premier magasin, `run.py`
teste une vraie connexion SQL Server si `DB_ENABLED="true"` — un problème de configuration
(driver ODBC absent, mauvais mot de passe, serveur injoignable) arrête immédiatement avec un
message clair, plutôt que d'être découvert au milieu de la première synchro après avoir déjà
interrogé RPOS et écrit un CSV.

**Caisse / caissier / vendeur / carte de fidélité** : absents de `/api/product_line/` (confirmé
par inspection réelle le 2026-11-19), disponibles uniquement via `/api/receipt/`, par ticket.
`run.py` fait donc un appel `/api/receipt/` supplémentaire par ticket UNIQUE (mis en cache en
mémoire pour la durée de la tranche — plusieurs lignes produit partagent le même ticket, jamais
rappelé pour chacune). Cela ralentit sensiblement la synchro des magasins à fort volume (un
magasin avec des milliers de tickets/jour fait autant d'appels HTTP supplémentaires) — accepté
comme compromis pour l'instant (décision utilisateur 2026-11-19), à optimiser plus tard si
nécessaire. RPOS n'expose qu'un seul champ `cashier` (caissier), pas de champ `seller` (vendeur)
distinct peuplé : les colonnes vendeur dupliquent donc le caissier faute d'une autre source RPOS.
Si l'appel `/api/receipt/` échoue pour un ticket, ces colonnes restent vides plutôt que de faire
échouer toute la tranche.

**Performance** : les lignes d'une tranche sont insérées en un seul batch (`executemany` avec
`fast_executemany` quand le driver le permet), pas une requête SQL par ligne — un magasin à
plusieurs milliers de lignes/jour ne multiplie pas les allers-retours réseau pour l'insertion
elle-même (voir ci-dessus pour le coût des appels `/api/receipt/`).

**La table est créée automatiquement au premier lancement si elle n'existe pas déjà**
(`IF OBJECT_ID(...) IS NULL CREATE TABLE ...`, vérifié une seule fois par exécution de
`run.py`, pas à chaque tranche/magasin) — aucune étape manuelle SQL requise pour démarrer.
Nécessite juste que le compte `DB_USER` ait le droit `CREATE TABLE` sur `DB_NAME` (en plus de
`INSERT`/`SELECT`). Schéma exact créé automatiquement, pour référence :

Les noms de colonnes reprennent EXACTEMENT l'intitulé français demandé par l'utilisateur
(espaces et accents compris), entre crochets dans le SQL généré automatiquement — alignés sur la
table d'un autre projet existant auquel cette base doit pouvoir se brancher sans adaptation.

```sql
CREATE TABLE ventes_asten_2026 (
    id                                   BIGINT IDENTITY(1,1) PRIMARY KEY,
    [numéro magasin]                     NVARCHAR(20)    NOT NULL,
    [caisse]                             NVARCHAR(20)    NULL,   -- receipt.pos.code
    [n° ticket]                          NVARCHAR(20)    NULL,   -- receipt.nb
    [série ticket]                       NVARCHAR(10)    NULL,   -- receipt.series
    [id ticket]                          NVARCHAR(50)    NULL,   -- UUID RPOS, receipt.id
    [date]                               DATETIME2       NULL,
    [code département]                  NVARCHAR(50)    NULL,   -- department.code
    [nom département]                   NVARCHAR(255)   NULL,   -- department.name
    [caissier]                           NVARCHAR(255)   NULL,   -- receipt.cashier.name
    [code caissier]                      NVARCHAR(50)    NULL,   -- receipt.cashier.code
    [vendeur]                            NVARCHAR(255)   NULL,   -- = caissier, pas de source distincte
    [code vendeur]                       NVARCHAR(50)    NULL,   -- = code caissier, idem
    [EAN]                                NVARCHAR(50)    NOT NULL,
    [EAN D.L.V. / variante / N° de lot]  NVARCHAR(100)   NULL,
    [EAN saisi]                          NVARCHAR(50)    NULL,
    [prix d'origine]                     DECIMAL(18,2)   NULL,
    [prix forcé]                         DECIMAL(18,2)   NULL,
    [quantité vendue]                    DECIMAL(18,3)   NULL,
    [CA T.T.C.]                          DECIMAL(18,2)   NULL,
    [CA H.T.]                            DECIMAL(18,2)   NULL,
    [total T.V.A.]                       DECIMAL(18,2)   NULL,
    [taux T.V.A.]                        DECIMAL(9,2)    NULL,
    [remises]                            DECIMAL(18,2)   NULL,
    [Libellé produit]                    NVARCHAR(255)   NULL,
    [carte de fidélité]                  NVARCHAR(50)    NULL,   -- receipt.loyalty_card_number
    [motif]                              NVARCHAR(255)   NULL,
    inserted_at                          DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_ventes_asten_2026_dedup UNIQUE ([n° ticket], [série ticket], [EAN], [numéro magasin])
);
```

### Mouvements de stock (`run_stock.py`)

Même principe, variables `.env` séparées (`DB_STOCK_TABLE`, même serveur/base/identifiants que
les ventes via `DB_SERVER`/`DB_NAME`/`DB_USER`/`DB_PASSWORD`/`DB_DRIVER`) — table distincte de
celle des ventes, jamais partagée. Anti-doublon sur `[id mouvement]` (UUID RPOS, unique par
mouvement — pas besoin de composer plusieurs champs comme pour les ventes).

```bash
# Dans .env, en plus de la config ventes déjà vue plus haut
DB_STOCK_TABLE="mouvements_stock_asten_2026"
```

```sql
CREATE TABLE mouvements_stock_asten_2026 (
    id                           BIGINT IDENTITY(1,1) PRIMARY KEY,
    [numéro magasin]             NVARCHAR(20)    NOT NULL,
    [EAN]                        NVARCHAR(50)    NOT NULL,
    [Libellé produit]            NVARCHAR(255)   NULL,
    [EAN variante]               NVARCHAR(100)   NULL,   -- product_variant_ean
    [N° de lot]                  NVARCHAR(100)   NULL,   -- production_batch_number
    [EAN fin de vie]             NVARCHAR(100)   NULL,   -- end_of_life_product_ean
    [code type mouvement]        NVARCHAR(50)    NULL,   -- stock_move_type
    [type mouvement]             NVARCHAR(100)   NULL,   -- stock_move_type_label (ex: "Vente")
    [quantité]                   DECIMAL(18,3)   NULL,
    [quantité avant mouvement]   DECIMAL(18,3)   NULL,   -- previous_quantity
    [prix de vente]              DECIMAL(18,2)   NULL,   -- selling_price
    [prix d'achat H.T.]          DECIMAL(18,2)   NULL,   -- buying_price_excl_tax
    [gs1 128]                    NVARCHAR(100)   NULL,   -- receipt_gs1_128
    [id mouvement]               NVARCHAR(50)    NOT NULL,  -- id RPOS, clé anti-doublon
    [date]                       DATETIME2       NULL,
    inserted_at                  DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_mouvements_stock_asten_2026_dedup UNIQUE ([id mouvement])
);
```

### Réceptions de commande fournisseur (`run_delivery.py`)

**Deux tables séparées**, miroir exact des deux entités RPOS liées (décision explicite :
reliées comme en SQL classique, pas une seule table aplatie). `delivery_line_asten_2026.[id
réception]` référence `delivery_asten_2026.[id réception]` — jointure applicative, pas une FK
SQL stricte (les deux tables peuvent recevoir leurs lignes dans un ordre quelconque selon la
pagination RPOS).

**Upsert (pas un simple insert)** : une réception/ligne déjà en base (même clé) est **mise à
jour** avec les valeurs actuelles de RPOS (`MERGE ... WHEN MATCHED THEN UPDATE ... WHEN NOT
MATCHED THEN INSERT ...`) au lieu d'être ignorée. Une réception qui change de statut ou de
quantité livrée entre deux extractions reflète bien son dernier état en base, elle ne reste pas
figée sur sa toute première version vue.

```bash
# Dans .env, en plus de la config ventes/stock déjà vue plus haut
DB_DELIVERY_TABLE="delivery_asten_2026"
DB_DELIVERY_LINE_TABLE="delivery_line_asten_2026"
```

```sql
CREATE TABLE delivery_asten_2026 (
    id                      BIGINT IDENTITY(1,1) PRIMARY KEY,
    [numéro magasin]        NVARCHAR(20)    NOT NULL,
    [nom magasin]           NVARCHAR(255)   NULL,   -- delivery.shop.name
    [n° bon livraison]      NVARCHAR(50)    NULL,   -- delivery.delivery_number
    [nom réception]         NVARCHAR(255)   NULL,   -- delivery.name
    [date]                  DATETIME2       NULL,
    [date validation]       DATETIME2       NULL,
    [validé]                BIT             NULL,
    [créé par]              NVARCHAR(100)   NULL,
    [validé par]            NVARCHAR(100)   NULL,
    [statut commande]       NVARCHAR(100)   NULL,   -- order_status.display_name
    [quantité totale]       DECIMAL(18,3)   NULL,
    [montant total H.T.]    DECIMAL(18,4)   NULL,
    [fournisseur]           NVARCHAR(255)   NULL,   -- delivery.supplier.name
    [code fournisseur]      NVARCHAR(50)    NULL,   -- delivery.supplier.code
    [n° commande]           NVARCHAR(50)    NULL,   -- delivery.order.reference
    [nom commande]          NVARCHAR(255)   NULL,   -- delivery.order.name
    [date commande]         DATETIME2       NULL,
    [id réception]          NVARCHAR(50)    NOT NULL,  -- id RPOS, clé anti-doublon
    inserted_at             DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_delivery_asten_2026_dedup UNIQUE ([id réception])
);

-- Schéma anglais (noms complets exacts demandés le 2026-11-25) : migré automatiquement par le
-- code si la table existe déjà avec l'ancien schéma français ou le schéma intermédiaire abrégé
-- (cf. delivery_db_writer._rename_legacy_columns) — jamais besoin d'exécuter de SQL à la main.
CREATE TABLE delivery_line_asten_2026 (
    id                      BIGINT IDENTITY(1,1) PRIMARY KEY,
    [InstanceId]            NVARCHAR(50)    NOT NULL,  -- id RPOS, clé anti-doublon
    [DeliveryNumber]        NVARCHAR(50)    NULL,  -- lisible, extrait de delivery.name (RPOS ne l'expose pas séparément ici)
    [DeliveryDate]          DATETIME2       NULL,  -- delivery.date
    [OrderReference]        NVARCHAR(50)    NULL,  -- NULL : delivery_line.delivery ne contient pas order
    [ProductEAN]            NVARCHAR(50)    NOT NULL,  -- ean
    [ProductLabel]          NVARCHAR(255)   NULL,  -- label_1
    [SupplierName]          NVARCHAR(255)   NULL,  -- résolu par lookup sur delivery_asten_2026.[fournisseur]
    [SupplierCode]          NVARCHAR(50)    NULL,  -- résolu par lookup sur delivery_asten_2026.[code fournisseur]
    [BuyingPriceExclTax]    DECIMAL(18,4)   NULL,  -- buying_price_incl_tax
    [ProductSellingPrice]   DECIMAL(18,4)   NULL,  -- selling_price
    [Quantity]              DECIMAL(18,3)   NULL,  -- quantity
    [CreatedAt]             DATETIME2       NULL,  -- row.get("created_at") si RPOS le fournit un jour
    [UpdatedAt]             DATETIME2       NULL,  -- row.get("updated_at") si RPOS le fournit un jour
    [StockMove]             NVARCHAR(50)    NULL,  -- réservé, pas encore alimenté
    [ShopReference]         NVARCHAR(20)    NULL,
    inserted_at             DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_delivery_line_asten_2026_dedup UNIQUE ([InstanceId])
);
```

### Commandes fournisseur (`run_supplier_order.py`)

**Deux tables séparées**, miroir exact des deux entités RPOS liées, même principe que
delivery/delivery_line. `supplier_order_line_asten_2026.[id commande]` référence
`supplier_order_asten_2026.[id commande]` — jointure applicative, pas une FK SQL stricte.

**Upsert (pas un simple insert)**, même principe que delivery/delivery_line ci-dessus : une
commande/ligne déjà en base est mise à jour (statut de livraison, quantité livrée, date de
validation, etc.) plutôt qu'ignorée.

```bash
# Dans .env, en plus de la config ventes/stock/réceptions déjà vue plus haut
DB_SUPPLIER_ORDER_TABLE="supplier_order_asten_2026"
DB_SUPPLIER_ORDER_LINE_TABLE="supplier_order_line_asten_2026"
```

Schéma anglais (noms exacts demandés le 2026-11-25) — migré automatiquement par le code si la
table existe déjà avec l'ancien schéma français ou le schéma intermédiaire abrégé (cf.
supplier_order_db_writer._rename_legacy_columns) — jamais besoin d'exécuter de SQL à la main.

```sql
CREATE TABLE supplier_order_asten_2026 (
    id                  BIGINT IDENTITY(1,1) PRIMARY KEY,
    [InstanceId]        NVARCHAR(50)    NOT NULL,  -- id RPOS, clé anti-doublon
    [CreatedAt]         NVARCHAR(100)   NULL,   -- created_by (renommage, pas une date malgré le nom)
    [Reference]         NVARCHAR(50)    NULL,   -- reference
    [ShopReference]     NVARCHAR(20)    NULL,   -- pas de champ shop dans la réponse RPOS, vient de la requête
    [OrderDate]         DATETIME2       NULL,   -- date
    [ValidationDate]    DATETIME2       NULL,   -- validation_date
    [DeliveryDate]      DATETIME2       NULL,   -- delivery_date
    [SupplierName]      NVARCHAR(255)   NULL,   -- supplier.name
    [SupplierCode]      NVARCHAR(50)    NULL,   -- supplier.code
    inserted_at         DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_supplier_order_asten_2026_dedup UNIQUE ([InstanceId])
);

CREATE TABLE supplier_order_line_asten_2026 (
    id                          BIGINT IDENTITY(1,1) PRIMARY KEY,
    [InstanceId]                NVARCHAR(50)    NOT NULL,  -- id RPOS, clé anti-doublon
    [IsDelivered]               BIT             NULL,   -- is_delivered
    [DeliveredQuantity]         DECIMAL(18,3)   NULL,   -- delivered_quantity
    [QuantityToBeDelivered]     DECIMAL(18,3)   NULL,   -- quantity_to_be_delivered
    [Valorisation]              DECIMAL(18,4)   NULL,   -- valorisation
    [ValorisationInclTax]       DECIMAL(18,4)   NULL,   -- valorisation_incl_tax
    [EAN]                       NVARCHAR(50)    NOT NULL,  -- ean
    [ProductLabel]              NVARCHAR(255)   NULL,   -- label_1
    [BuyingPriceInclTax]        DECIMAL(18,4)   NULL,   -- buying_price_incl_tax
    [ProductBuyingPrice]        DECIMAL(18,4)   NULL,   -- product_buying_price
    [Quantity]                  DECIMAL(18,3)   NULL,   -- quantity
    [OrderingUnit]              NVARCHAR(50)    NULL,   -- ordering_unit
    [ProductOrderingUnit]       NVARCHAR(50)    NULL,   -- product_ordering_unit
    [BuyingPriceExclTax]        DECIMAL(18,4)   NULL,   -- buying_price_excl_tax
    [SellingPrice]              DECIMAL(18,4)   NULL,   -- selling_price
    [SupplierReference]         NVARCHAR(50)    NULL,   -- supplier_reference
    [OrderReference]            NVARCHAR(50)    NULL,   -- order.reference
    [CreatedAt]                 DATETIME2       NULL,   -- row.get("created_at") si RPOS le fournit
    [UpdatedAt]                 DATETIME2       NULL,   -- row.get("updated_at") si RPOS le fournit
    inserted_at                 DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_supplier_order_line_asten_2026_dedup UNIQUE ([InstanceId])
);
```

### Référentiel articles (`run_product.py`)

**Une seule table**, pas deux comme delivery/supplier_order (pas d'entité "lignes" séparée côté
RPOS). **Anti-doublon composite** sur `[id article]` + `[numéro magasin]` — le même article
existe dans plusieurs magasins avec un stock/prix propre à chacun.

**Upsert (pas un simple insert)** : chaque réextraction **remplace** les valeurs précédentes
(stock, prix, blocage) — un article est un référentiel qui change en continu, jamais un
événement figé une fois créé.

```bash
# Dans .env, en plus de la config ventes/stock/réceptions/commandes déjà vue plus haut
DB_PRODUCT_TABLE="product_asten_2026"
```

```sql
CREATE TABLE product_asten_2026 (
    id                  BIGINT IDENTITY(1,1) PRIMARY KEY,
    [numéro magasin]    NVARCHAR(20)    NOT NULL,
    [nom magasin]       NVARCHAR(255)   NULL,
    [code article]      NVARCHAR(50)    NULL,   -- ean
    [désignation]       NVARCHAR(255)   NULL,   -- label_1
    [stock]             DECIMAL(18,4)   NULL,   -- stock
    [prix enseigne]     DECIMAL(18,4)   NULL,   -- global_price
    [prix magasin]      DECIMAL(18,4)   NULL,   -- shop_price (souvent vide)
    [classification]    NVARCHAR(255)   NULL,   -- department.name
    [bloqué]            BIT             NULL,   -- blocked
    [id article]        NVARCHAR(50)    NOT NULL,  -- id RPOS
    inserted_at         DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_product_asten_2026_dedup UNIQUE ([id article], [numéro magasin])
);
```

### Référentiel magasins (`run_shop.py`)

**Une seule table**, anti-doublon **simple** sur `[id magasin]` (pas composite comme product —
une fiche n'existe que pour un seul magasin).

**Upsert** : adresse, téléphone, fournisseur préféré, etc. peuvent changer — chaque
réextraction remplace les valeurs précédentes.

```bash
# Dans .env, en plus de la config déjà vue plus haut
DB_SHOP_TABLE="shop_asten_2026"
```

```sql
CREATE TABLE shop_asten_2026 (
    id                          BIGINT IDENTITY(1,1) PRIMARY KEY,
    [numéro magasin]            NVARCHAR(20)    NULL,
    [nom magasin]               NVARCHAR(255)   NULL,   -- name
    [nom affiché]               NVARCHAR(255)   NULL,   -- displayed_name
    [formation]                 BIT             NULL,   -- training
    [entrepôt]                  BIT             NULL,   -- is_warehouse
    [réception entrepôt]        BIT             NULL,   -- warehouse_reception
    [adresse 1]                 NVARCHAR(255)   NULL,   -- address_1
    [adresse 2]                 NVARCHAR(255)   NULL,   -- address_2
    [adresse 3]                 NVARCHAR(255)   NULL,   -- address_3
    [code postal]               NVARCHAR(20)    NULL,   -- postal_code
    [ville]                     NVARCHAR(100)   NULL,   -- city
    [code pays]                 NVARCHAR(10)    NULL,   -- country.value
    [nom pays]                  NVARCHAR(100)   NULL,   -- country.display_name
    [indicatif téléphone]       NVARCHAR(10)    NULL,   -- phone_prefix
    [téléphone 1]               NVARCHAR(50)    NULL,   -- phone_1
    [téléphone 2]               NVARCHAR(50)    NULL,   -- phone_2
    [fax]                       NVARCHAR(50)    NULL,   -- fax
    [email]                     NVARCHAR(255)   NULL,   -- email
    [email expéditeur]          NVARCHAR(255)   NULL,   -- from_email
    [url]                       NVARCHAR(255)   NULL,   -- url
    [raison sociale]            NVARCHAR(255)   NULL,   -- company_name
    [société]                   NVARCHAR(255)   NULL,   -- company
    [n° TVA]                    NVARCHAR(50)    NULL,   -- vat_number
    [n° SIRET]                  NVARCHAR(50)    NULL,   -- siret_number
    [n° SIREN]                  NVARCHAR(50)    NULL,   -- siren_number
    [code APE]                  NVARCHAR(20)    NULL,   -- ape_code
    [capital]                   DECIMAL(18,2)   NULL,   -- capital
    [code fournisseur préféré]  NVARCHAR(50)    NULL,   -- preferred_supplier.code
    [nom fournisseur préféré]   NVARCHAR(255)   NULL,   -- preferred_supplier.name
    [heure début journée]       NVARCHAR(20)    NULL,   -- day_start_time
    [créé le]                   DATETIME2       NULL,   -- created_at
    [modifié le]                DATETIME2       NULL,   -- updated_at
    [id magasin]                NVARCHAR(50)    NOT NULL,  -- id RPOS
    inserted_at                 DATETIME2       NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT UQ_shop_asten_2026_dedup UNIQUE ([id magasin])
);
```

## Tests

```bash
# Tests unitaires + intégration (faux serveur RPOS local, pas besoin d'accès réseau réel)
python -m unittest discover -s tests -v

# Vérification du vrai CLI ventes (python src/run.py sync) en conditions proches du réel
python tests/manual_cli_check.py
```

## Notes

- `.env` contient les mots de passe en clair — ne jamais le committer (déjà dans `.gitignore`).
- Le TLS auto-signé de RPOS est accepté tel quel (réseau interne Prosuma, jamais exposé publiquement).
- Ce projet n'écrit jamais dans la base de données de REASSORT_AUTO — uniquement des fichiers CSV
  à transférer manuellement ou par un script de copie séparé.
