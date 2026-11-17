# Passation — rpos-sales-extractor

## C'est quoi

Projet Python **autonome**, séparé de REASSORT_AUTO (`/home/youssef/Documents/REASSORT_AUTO`).
Récupère les lignes de vente depuis l'API RPOS (ERP/POS Prosuma) et les écrit en fichiers CSV
dans un dossier de sortie, au même format que l'export natif RPOS déjà consommé par
REASSORT_AUTO (`<code_magasin>_statvente-lignes_articles_<date>.csv`).

**But final** : tourner sur un serveur séparé (proche du réseau RPOS), déposer régulièrement des
CSV que REASSORT_AUTO pourra ensuite importer (dépôt manuel via l'UI Paramètres > Fichiers de
ventes, ou copie vers le dossier `SALES_FILES_DIR` que REASSORT_AUTO surveille).

**Ne jamais toucher à REASSORT_AUTO depuis ce projet** — ce dépôt n'écrit jamais dans sa base de
données, uniquement des fichiers CSV à transférer manuellement ou par un script de copie séparé.

## Compatibilité Windows

Le code fonctionne tel quel sur Windows (demande explicite du 2026-11-17 : "il faut voir si je
peux lancer sur le windows sans souci") — vérifié par relecture complète, pas de dépendance
spécifique à Linux dans le code (`os.path.join` partout, pas de `/chemin/en/dur`, pas d'appel
shell Unix). Le point initialement bloquant était `mailer.py`, qui utilisait la commande
`sendmail` (Postfix, Unix uniquement) — **remplacé par `smtplib`** (bibliothèque standard
Python, identique sur Linux/Windows), avec les paramètres dans `.env`
(`SMTP_HOST`/`SMTP_PORT`/`SMTP_USER`/`SMTP_PASSWORD`/`SMTP_USE_TLS`). Seule la planification
diffère entre les deux OS : `cron` sur Linux, Planificateur de tâches Windows côté serveur — les
deux commandes sont documentées dans le README.

## État actuel (vérifié)

- Code complet, 72 tests automatisés passent (unitaires + intégration avec faux serveur RPOS
  local, sans dépendre d'un accès réseau réel).
- **Période de synchro clarifiée** (demande explicite du 2026-11-17 : "le dernier 24H doit etre
  hier 00h a hier 23h59:59") :
  - 1er lancement de `sync` (aucun historique connu) : récupère la journée calendaire COMPLÈTE
    d'hier (00:00:00 à 23:59:59 UTC), jamais une fenêtre glissante de 24h par rapport à l'heure
    de lancement.
  - Lancements suivants : comportement incrémentaire normal, inchangé (reprend depuis
    `last_synced_until - 30min` jusqu'à l'instant présent).
  - Nouvelle option `sync --date JJ-MM-AAAA` : force la récupération d'UNE journée calendaire
    précise et complète, SANS jamais toucher à `last_synced_until` (`advance_state=False`) —
    utile pour rejouer un jour précis après un incident sans désynchroniser le cron habituel.
  - Testé par 4 tests dédiés (`tests/test_sync_period.py`).
- **Filtre `--shops`** (demande explicite du 2026-11-17 : "je dois avoir la possibilité de
  choisi un pou plusieur magasin si j'veux pas extraire tout") : `sync`/`backfill --shops
  035,110,220` limite le traitement à ces magasins précis au lieu des 51 de `shops.json` —
  combinable avec `--date` et avec le "jours" positionnel de backfill, quel que soit l'ordre des
  arguments (`_positional_args` retire les flags avant de chercher le positionnel). Code inconnu
  → erreur explicite immédiate (liste tous les codes valides), jamais un silence qui ferait
  croire à une synchro réussie. Testé par 14 tests dédiés (`tests/test_shop_filter.py`).
- **Robustesse alignée sur REASSORT_AUTO** (demande explicite du 2026-11-17, "le python doit
  etre comme le reassort... meme robustess ou plus que ca") :
  - **Jamais de fichier partiel exposé** : écriture dans `<fichier>.csv.part`, renommage atomique
    (`os.replace`) vers le nom final UNIQUEMENT en cas de succès complet — équivalent de la
    purge+réinsertion atomique par fenêtre de `salesSyncJob.js` (pas de transaction DB possible
    ici sans base, donc la même garantie passe par le système de fichiers).
  - **Retry automatique par magasin** (`MAX_SHOP_ATTEMPTS = 3`, backoff `2s × tentative`), en
    plus du retry réseau bas niveau déjà présent — même esprit que les 3 tentatives par tranche
    de `salesBackfillService.js`.
  - **Réconciliation** : compare le `count` annoncé par RPOS à la 1ère page vs le nombre de
    lignes réellement reçues/écrites — un écart fait échouer la tentative (jamais un fichier
    final silencieusement incomplet), même principe que la réconciliation 48h de
    `salesSyncJob.js`.
  - **État de synchro jamais avancé en cas d'échec** (après toutes les tentatives) : la prochaine
    exécution retente exactement la même fenêtre — aucune vente perdue silencieusement.
  - **Statut d'échec persisté** par magasin (`sync_state.set_sync_status`/`get_failing_shops`),
    équivalent de `SalesSyncState.lastSyncStatus`/`lastSyncError` côté REASSORT_AUTO — visible
    sans fouiller les logs, et `run.py` affiche un résumé des magasins en échec à la fin de
    chaque exécution.
  - **Découpage en tranches temporelles** (`CHUNK_DAYS = 1`, suite à la question explicite du
    2026-11-17 : "si mon api me donne 500k ligne pour un mag comment il gere ?") : toute période
    (24h en synchro, ou N jours en backfill) est découpée en tranches d'1 jour, chacune avec son
    propre fichier/retry/réconciliation. La progression par tranche est persistée
    (`sync_state.set_chunk_progress`/`get_chunk_progress`) — si une tranche échoue définitivement
    après ses 3 tentatives, les tranches précédentes DÉJÀ RÉUSSIES ne sont jamais retéléchargées ;
    la reprise au prochain lancement repart exactement de la tranche en échec. Avant ce
    découpage, toute la période globale était retéléchargée à chaque tentative, ce qui pouvait ne
    jamais réussir sur un très gros volume (RPOS se dégrade en pagination profonde).
  - Testé par 6 tests dédiés (`tests/test_robustness.py`) : échec en cours de pagination, retry
    réussi après coupure transitoire, détection de réconciliation, échec persistant n'avance pas
    l'état, et reprise par tranche sans retéléchargement des tranches déjà acquises.
  - **Conséquence visible** : une synchro ou un backfill produit maintenant potentiellement
    PLUSIEURS fichiers CSV (un par tranche d'1 jour), jamais un seul gros fichier pour toute la
    période — à prendre en compte côté transfert vers REASSORT_AUTO (section "pas encore fait"
    ci-dessous).
- **Testé en conditions réelles** le 2026-11-17 : synchro réelle sur le magasin 035 (HYPER HAYAT)
  avec les vrais identifiants RPOS → 19 173 lignes récupérées, fichier CSV produit avec succès,
  `exit code 0`. Les accès RPOS dans `.env` sont donc confirmés fonctionnels.
- `.env` et `shops.json` existent déjà sur ce poste, remplis avec les vrais accès (copiés depuis
  `REASSORT_AUTO/backend/.env`, `RPOS_USER`/`RPOS_PASSWORD`) et les 51 vrais magasins Prosuma
  (copiés depuis `REASSORT_AUTO/backend/magasins.json`). **Ces deux fichiers sont dans
  `.gitignore` — ne jamais les committer, ils ne se régénèrent pas tout seuls sur un nouveau
  poste/serveur.**
- Jamais lancé en synchro complète sur les 51 magasins, ni en backfill historique. Le seul test
  réel a porté sur UN SEUL magasin et une fenêtre de 24h.

## Architecture (pourquoi c'est découpé comme ça)

```
src/
  rpos_client.py    — parle à l'API RPOS : auth Basic, pagination, retry, résolution UUID magasin
  csv_writer.py      — écrit le format CSV attendu par REASSORT_AUTO
  sync_state.py       — où on s'est arrêté par magasin (JSON local, pour la synchro incrémentale)
  shop_id_cache.py    — cache local code magasin -> UUID RPOS (voir piège ci-dessous)
  run.py              — point d'entrée CLI, assemble les 4 autres
tests/
  fake_rpos_server.py        — faux serveur HTTP local qui imite RPOS (auth, pagination, /api/shop/)
  test_*.py                   — tests unitaires/intégration contre ce faux serveur
  manual_cli_check.py          — vérifie le VRAI point d'entrée CLI (sous-processus) contre le faux serveur
data/   — généré à l'exécution (CSV produits, fichiers d'état) — vide dans le repo
logs/   — pour rediriger la sortie du cron (prévu, pas encore utilisé)
```

## Piège découvert pendant le développement — IMPORTANT

**Le paramètre `shop=` de l'URL RPOS (`/api/product_line/?shop=XXX`) n'est PAS le code magasin
humain** (ex: `"110"`), contrairement à ce qu'on pourrait croire en lisant `magasins.json`. C'est
un **UUID interne RPOS**, récupérable uniquement via `GET /api/shop/` sur le même serveur (champ
`id`, alors que le code humain est dans `reference`).

Preuve : `REASSORT_AUTO/backend/src/services/rposServersService.js` et le modèle `Shop` dans
`REASSORT_AUTO/backend/prisma/schema.prisma` (`rposShopId` = UUID RPOS, `reference` = code
humain "110" — deux champs distincts).

C'est pour ça que `shops.json` ne contient PAS cet UUID : `rpos_client.resolve_shop_id()` le
résout automatiquement au premier appel pour chaque magasin, et `shop_id_cache.py` le met en
cache dans `data/shop_id_cache.json` pour ne jamais le redemander. Si un jour `run.py` échoue
avec une erreur RPOS bizarre sur un magasin précis, vérifier D'ABORD que la résolution a bien
fonctionné pour ce magasin avant de chercher ailleurs.

## Variables d'environnement

- `RPOS_USER` / `RPOS_PASSWORD` (dans `.env`) — un seul couple d'identifiants valide sur tous les
  serveurs pos1..pos18 (même principe que `REASSORT_AUTO/backend/.env` : `RPOS_USER`/`RPOS_PASSWORD`).
- `OUTPUT_DIR` — dossier de sortie des CSV (défaut `./data/output`)
- `SYNC_STATE_FILE` / `SHOP_ID_CACHE_FILE` — surchargeables pour isoler l'état (utilisé par les tests)
- `EXPORT_DEST_DIR` (dans `.env`, ajouté le 2026-11-17) — dossier de destination où chaque CSV
  produit est automatiquement copié EN PLUS de `OUTPUT_DIR` (ex: partage SMB déjà monté
  manuellement sur le serveur — demande explicite : "je vais les envoyer dans le dossier
  smb://10.0.70.169/share/FOFANA donc la destinaion doit etre configurable dans le .env aussi je
  peux change a tout moment"). Vide = pas de copie (défaut). Le MONTAGE du partage est fait côté
  système (comme `mount -t cifs` déjà utilisé pour REASSORT_AUTO), jamais par ce projet — ce
  projet fait seulement une copie de fichier normale (`src/export_dest.py`) vers ce chemin déjà
  monté. Une destination non accessible (partage pas monté) ne fait jamais échouer la
  récupération RPOS elle-même, seulement un avertissement (cf. `_run_chunk_with_retry` dans
  `run.py`). Testé par `tests/test_export_dest.py` + 1 test d'intégration dans
  `tests/test_robustness.py`.

## Ce qui N'A PAS encore été fait

1. **Synchro complète sur les 51 magasins** jamais lancée — seul un magasin (035) a été testé.
   Avant de lancer `python src/run.py sync` sans argument sur tous les magasins, s'attendre à un
   volume important (19k lignes pour un seul magasin sur 24h → possiblement 500k+ lignes au total).
2. **Backfill historique** (`python src/run.py backfill <jours>`) jamais testé en conditions
   réelles, seulement contre le faux serveur de test — le découpage en tranches (cf. section
   robustesse ci-dessus) n'a été validé QUE contre le faux serveur, jamais en conditions réelles
   sur un vrai gros volume RPOS.
3. **Pas de verrou anti-chevauchement** : rien n'empêche de lancer `sync` deux fois en parallèle
   (cron mal configuré, ou lancement manuel pendant qu'un cron tourne) — ça écrirait dans les
   mêmes fichiers `.part` en même temps. REASSORT_AUTO a `createJobLock` pour ça, ce projet n'a
   rien d'équivalent.
4. **Pas de timeout global par magasin** : aucune limite de temps sur un magasin qui répondrait
   très lentement sans jamais tomber en erreur franche — pourrait bloquer les magasins suivants
   derrière lui dans la boucle séquentielle de `main()`.
5. **Pas d'alerte active** en cas d'échec persistant — visible seulement via les logs/
   `sync_state.json` (`get_failing_shops()`), personne n'est notifié automatiquement (pas
   d'email/webhook).
3. **Déploiement sur le serveur cible final** jamais fait — ce projet tourne pour l'instant
   uniquement en local sur ce poste de dev. Il reste à :
   - copier ce dossier sur le serveur cible (hors REASSORT_AUTO, serveur séparé)
   - vérifier la joignabilité réseau RPOS depuis ce nouveau serveur (pas garanti identique à ce
     poste de dev — réseau interne Prosuma)
   - remplir `.env`/`shops.json` sur ce serveur (les copier depuis ce poste, ou regénérer depuis
     `REASSORT_AUTO/backend/.env` + `magasins.json` si accessible depuis là-bas)
   - planifier `python src/run.py sync` en cron (exemple dans le README)
4. **Script de transfert des CSV produits vers REASSORT_AUTO** pas encore écrit — `run.py` écrit
   seulement en local dans `data/output/`. Il manque la dernière étape : copier ces fichiers
   (scp/rsync) vers le dossier que REASSORT_AUTO surveille (`SALES_FILES_DIR`), ou les déposer via
   l'UI. À décider : scp automatisé en fin de `sync`, ou tâche cron séparée.

## Commandes utiles

```bash
# Tests (aucun accès réseau réel nécessaire)
cd /home/youssef/Documents/rpos-sales-extractor
.venv/bin/python -m unittest discover -s tests -v
.venv/bin/python tests/manual_cli_check.py

# Synchro réelle sur UN SEUL magasin (prudence avant de lancer sur les 51)
cd /home/youssef/Documents/rpos-sales-extractor
python3 -c "
import json
with open('shops.json') as f: shops = json.load(f)
json.dump([s for s in shops if s['shop_reference'] == '035'], open('/tmp/shop-test.json', 'w'))
"
cp shops.json shops.json.bak && cp /tmp/shop-test.json shops.json
.venv/bin/python src/run.py sync
mv shops.json.bak shops.json  # remettre les 51 magasins après le test
```

## Liens avec REASSORT_AUTO (lecture seule, référence)

- `REASSORT_AUTO/backend/magasins.json` — source des 51 magasins (déjà copié dans `shops.example.json`)
- `REASSORT_AUTO/backend/.env` — source de `RPOS_USER`/`RPOS_PASSWORD` (déjà copié dans `.env`)
- `REASSORT_AUTO/backend/src/services/rposClient.js` — implémentation Node.js équivalente (lecture
  seule, ne jamais modifier depuis ce projet)
- `REASSORT_AUTO/backend/src/services/salesFileService.js` — côté REASSORT_AUTO qui importera
  les CSV produits ici (format CSV exactement compatible, vérifié)
