---
title: "Concepts du cours appliqués au projet ADIA-11"
subtitle: "ACID, BASE, CAP, SCD, SQL / NoSQL, gouvernance"
---

# Concepts du cours appliqués au projet ADIA-11

Ce document relie les notions théoriques du cours à l'architecture **réellement présente** dans le projet. Pour chaque notion : la définition, ce que fait le projet, et, honnêtement, ce qu'il **ne** fait **pas** (aucune technologie n'a été ajoutée juste pour illustrer une notion).

| Notion | Présente dans le projet ? | Où |
|---|---|---|
| ACID | Oui, pour les tables Hudi (Silver, Gold) | commits Hudi, upsert |
| BASE / cohérence à terme | Partiellement : comportement du *pipeline*, pas d'une base NoSQL | Kafka → Bronze → Silver → Gold |
| SQL vs NoSQL | SQL (Spark SQL) ; pas de base NoSQL, mais des données semi-structurées | `transforms.build_gold`, Bronze JSON |
| CAP | Théorique ici : déploiement mono-nœud | Kafka, MinIO |
| SCD (Slowly Changing Dimensions) | Équivalent « Type 1 » en Silver ; historique via Bronze et Hudi | upsert, time travel |
| Gouvernance des données | Oui, version légère | `docs/gouvernance_donnees.md` |

# 1. ACID

**Définition.** Une transaction est **A**tomique (tout ou rien), **C**ohérente (les règles d'intégrité restent vraies), **I**solée (les lecteurs ne voient pas un état à moitié écrit) et **D**urable (une fois validée, elle survit aux pannes).

**Dans le projet : les tables Hudi (Silver et Gold).** Un fichier Parquet simple n'offre pas ces garanties ; Hudi les ajoute grâce à sa **timeline** de commits (dossier `.hoodie` visible dans MinIO) :

- **Atomicité** : chaque `upsert` est un *commit* qui passe par les états *requested → inflight → completed*. Si le job Spark s'arrête au milieu de l'écriture, le commit n'est jamais « completed » et est annulé : la table Silver n'est pas corrompue.
- **Cohérence** : la clé d'enregistrement (`job_id`) et le champ de précombinaison (`updated_at`) garantissent **une seule ligne par offre**, et qu'une version ancienne arrivée en retard n'écrase pas une version récente (`DefaultHoodieRecordPayload`). Le contrôle qualité vérifie ensuite l'absence de doublons.
- **Isolation** : un lecteur (le job Gold, par exemple) lit un instantané correspondant au dernier commit terminé ; il ne voit jamais un commit en cours. Hudi utilise par défaut **un seul écrivain** : c'est pourquoi le DAG Airflow est configuré avec `max_active_runs=1`.
- **Durabilité** : les fichiers sont écrits dans MinIO (stockage objet) avant que le commit soit déclaré terminé.

**Ce qui n'est pas ACID.** La zone **Bronze** est un simple dossier Parquet alimenté par Structured Streaming. Elle n'a pas de transactions de table, mais une garantie voisine : le *checkpoint* et le journal du sink fichier évitent les pertes et les doublons après un redémarrage (traitement « exactly-once » pour ce sink). Côté Kafka, le producteur utilise `acks=all` et `enable.idempotence` pour ne pas dupliquer un message en cas de nouvel essai.

# 2. BASE et cohérence à terme

**Définition.** BASE (*Basically Available, Soft state, Eventually consistent*) est la philosophie de nombreuses bases NoSQL distribuées : on privilégie la disponibilité, et les copies de données peuvent être temporairement différentes avant de converger.

**Dans le projet.** Il n'y a pas de base NoSQL, donc pas de BASE au sens strict. On retrouve toutefois de la **cohérence à terme au niveau du pipeline** :

- Bronze a un retard d'au plus un micro-batch (30 s) sur Kafka ;
- Silver et Gold ne sont mis à jour qu'à l'exécution du DAG (hebdomadaire, ou à la demande) : le tableau de bord peut donc être *en retard* sur le flux, d'où l'affichage de la date « Données Gold calculées le… ».

Ce choix est assumé : les décisions sur les tendances de compétences n'ont pas besoin du temps réel.

# 3. SQL et NoSQL

| | Dans le projet |
|---|---|
| **SQL (relationnel, schéma strict)** | **Spark SQL** interroge Silver et Gold (`RANK()`, `LAG()`, jointures, agrégats). Les tables Silver et Gold ont un schéma fixe (voir le dictionnaire de données), avec les garanties ACID de Hudi. Ce ne sont pas des bases relationnelles classiques, mais le langage et le modèle de tables sont ceux du SQL. |
| **NoSQL (clé-valeur, document, colonnes, graphe)** | **Aucune base NoSQL.** On retrouve des *idées* NoSQL : un message Kafka est un couple clé-valeur dont la valeur est un **document JSON** ; la zone Bronze conserve ce JSON brut (**schéma à la lecture** : le schéma n'est appliqué qu'au passage en Silver) ; MinIO est un stockage objet (clé = chemin). |

**Pourquoi ne pas en ajouter une ?** Les besoins du projet (agrégations sur de gros volumes, requêtes analytiques, historique) sont ceux d'une analyse de données, bien servis par Parquet + Hudi + Spark SQL. Une base NoSQL (par exemple MongoDB pour stocker les offres en documents, ou Redis comme cache du tableau de bord) serait une **évolution possible**, mais n'apporterait rien d'essentiel aujourd'hui.

# 4. Théorème CAP

**Définition.** Dans un système **distribué**, lorsqu'une **partition réseau** survient (P), on doit choisir entre la **cohérence** (C : tous les nœuds voient la même chose) et la **disponibilité** (A : le système répond toujours). La partition étant inévitable en pratique, le choix réel est CP ou AP.

**Dans le projet.** Le déploiement Docker Compose est **mono-nœud** : un seul broker Kafka (facteur de réplication 1), un seul serveur MinIO, Spark en mode local. Il n'y a donc **pas de partition réseau possible entre répliques** et le compromis CAP n'est pas réellement exercé. En production :

- **Kafka** : avec 3 brokers, un facteur de réplication de 3, `min.insync.replicas=2` et `acks=all` (déjà utilisé par le producteur), Kafka refuse les écritures plutôt que de risquer des copies divergentes : un comportement orienté **cohérence (CP)**, au prix d'une disponibilité réduite en cas de panne.
- **MinIO** en mode distribué : écritures et lectures fortement cohérentes (lecture immédiate après écriture), ce dont Hudi a besoin pour ses commits.
- **Hudi** hérite de ces choix : il suppose un stockage objet fortement cohérent et un seul écrivain.

# 5. SCD : Slowly Changing Dimensions

**Définition.** Les *dimensions à variation lente* décrivent comment un entrepôt de données gère l'évolution d'un attribut (par exemple le salaire ou le contrat d'une offre) :

- **Type 1** : on **écrase** l'ancienne valeur (pas d'historique) ;
- **Type 2** : on **ajoute une ligne** avec une période de validité (`date_debut`, `date_fin`) : tout l'historique est conservé ;
- **Type 3** : on garde la valeur actuelle et la précédente dans deux colonnes.

**Dans le projet.** Une offre d'emploi peut être modifiée après publication (salaire, contrat, description). Le traitement de ces changements :

- **Silver ≈ Type 1** : l'upsert Hudi remplace la ligne d'une offre par sa version la plus récente.
- **Historique conservé ailleurs** : le **Bronze** garde *toutes* les versions (ajout seul), et Hudi permet la **requête incrémentale** et le **time travel** (`06_hudi_incremental_demo.py`). Le time travel est limité par la politique de nettoyage des anciennes versions de Hudi (valeur par défaut conservée).
- **Pas de Type 2 explicite** (pas de colonnes `valide_de` / `valide_a`) : les questions du sujet portent sur l'état courant des offres et sur les volumes par mois de publication. Il serait possible de le construire depuis le Bronze si l'historique des changements devenait un besoin.
- **Pas de modèle en étoile** : il n'y a pas de tables de dimensions (ville, entreprise, métier) ; le Gold contient des agrégats dénormalisés. La notion de SCD s'applique donc ici à l'*entité* « offre » plutôt qu'à des tables de dimensions.

# 6. Gouvernance des données

Voir `docs/gouvernance_donnees.md` : règles de qualité (4 critiques qui bloquent le DAG, 4 alertes), quarantaine des rejets, traçabilité (offsets Kafka, commits Hudi, runs MLflow), lignage et dictionnaire de données générés depuis `spark/jobs/data_catalog.py`, et limites assumées.

# 7. Terminologie de la planche du prof : ce qui n'a pas pu être vérifié

Certains mots manuscrits de la planche sont difficiles à lire (par exemple « Matt. », un sigle commençant par « ST… », deux cadres avant les flèches « Spark SQL / MLlib / DF », « 4 kp »). **Aucune exigence n'a été inventée à partir de ces mots** : seuls les éléments identifiables (Docker Compose, GitHub Actions / CI-CD, Jupyter, Spark SQL / DataFrames / MLlib, MLflow, MinIO / S3, Hudi / Iceberg, Airflow, ACID, BASE, CAP, SCD) ont été traités. Hudi et Iceberg sont deux formats de table alternatifs (la barre oblique de la planche) : le guide impose Hudi, utilisé ici.
