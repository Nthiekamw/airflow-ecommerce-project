# Pipeline E-commerce — Git / Jenkins / Airflow / MongoDB

Projet d'industrialisation d'un pipeline de données e-commerce (Master Data Engineering).
Ce guide est écrit pour être réalisé **entièrement dans le navigateur**, sans droits
administrateur sur la machine locale, grâce à **GitHub Codespaces** (environnement
Linux cloud avec Docker) et **MongoDB Atlas** (base MongoDB 100% web).

---

## 0. Prérequis et mise en place (à faire une seule fois)

### 0.1 Compte GitHub
1. Va sur https://github.com et crée un compte si tu n'en as pas.
2. Si tu es étudiant, active le [GitHub Student Developer Pack](https://education.github.com/pack)
   pour plus d'heures Codespaces gratuites (sinon le quota gratuit standard, 60h/mois,
   suffit largement pour ce projet).

### 0.2 Créer le dépôt
1. Sur GitHub, clique **New repository** → nomme-le `airflow-ecommerce-project`.
2. Coche "Add a README" puis crée-le.
3. Une fois créé, clique sur le bouton vert **Code → Codespaces → Create codespace
   on main**. Cela ouvre un VS Code complet dans ton navigateur, avec un terminal
   Linux et Docker déjà installés — **aucun droit admin nécessaire**, tout tourne
   dans le cloud GitHub.

### 0.3 MongoDB Atlas (base de données cloud)
1. Va sur https://www.mongodb.com/cloud/atlas/register et crée un compte gratuit.
2. Crée un cluster **M0 Free**.
3. Dans "Database Access", crée un utilisateur avec mot de passe.
4. Dans "Network Access", ajoute `0.0.0.0/0` (accès depuis n'importe où — pratique
   pour Codespaces dont l'IP change) ou l'IP de ton Codespace.
5. Récupère la **connection string** (`mongodb+srv://user:password@cluster.../`).
   Tu peux l'utiliser à la place du conteneur `mongodb` local en changeant la
   variable d'environnement `MONGO_URI` dans `docker-compose.yml` et dans
   `dags/ecommerce_sales_pipeline.py` / `scripts/check_mongodb.py`.
   *(Le `docker-compose.yml` fourni inclut aussi un conteneur MongoDB local si tu
   préfères rester 100% dans le Codespace sans dépendance externe.)*

---

## 1. Partie 1 — Git (dans le terminal du Codespace)

```bash
git checkout -b dev
# ... copie ici tous les fichiers de ce projet (dags/, tests/, data/, scripts/,
# docker/, Jenkinsfile, requirements.txt, docker-compose.yml, README.md) ...
git add .
git commit -m "Ajout de la structure initiale du projet"

# quelques commits supplémentaires pour montrer l'historique
git add dags/ecommerce_sales_pipeline.py
git commit -m "Implémentation du DAG ecommerce_sales_pipeline"
git add Jenkinsfile
git commit -m "Ajout du pipeline Jenkins"

# fusion dev -> main
git checkout main
git merge dev
git push origin main
git push origin dev
```

Livrable attendu : deux branches (`main`, `dev`) visibles sur GitHub, avec un
historique de commits clair.

---

## 2. Partie dataset

Le dataset fourni ici (`data/dataset.csv`) est un **échantillon volontairement
petit** avec des lignes invalides (montant négatif, quantité nulle, identifiant
dupliqué/manquant) pour que tu puisses tester toute la logique du DAG rapidement.

Pour le vrai projet :
- **Option Olist** : télécharge https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce,
  puis fusionne `olist_orders_dataset`, `olist_order_items_dataset`,
  `olist_products_dataset` et `olist_customers_dataset` pour obtenir un fichier
  unique avec les colonnes : `commande_id, date, produit, categorie, quantite,
  prix, montant, region, client`. Je peux te générer ce script de fusion
  (pandas) si tu veux — dis-le-moi.
- **Option Online Retail** : ce dataset a déjà une structure proche (Invoice,
  StockCode, Description, Quantity, InvoiceDate, UnitPrice, CustomerID,
  Country) : il suffit de renommer les colonnes.

Remplace ensuite `data/dataset.csv` par ton fichier réel avant de lancer le DAG
en conditions réelles.

---

## 3. Partie 3 — Lancer l'infrastructure (Docker Compose dans le Codespace)

```bash
docker compose up -d --build
```

Cela démarre : PostgreSQL (métadonnées Airflow), MongoDB, Airflow init/webserver/
scheduler, et Jenkins.

Dans l'onglet **Ports** du Codespace (en bas de VS Code), rends les ports
**8080** (Airflow) et **8081** (Jenkins) publics ou "port forwarded", puis
clique dessus pour les ouvrir dans ton navigateur — c'est ta "version web" de
Jenkins et Airflow, sans rien installer localement.

- Airflow : `admin` / `admin` (créé par le service `airflow-init`)
- Jenkins : au premier lancement, récupère le mot de passe initial avec :
  ```bash
  docker exec -it airflow-ecommerce-project-jenkins-1 cat /var/jenkins_home/secrets/initialAdminPassword
  ```
  puis installe les plugins suggérés + le plugin **Pipeline** et **Git**.

---

## 4. Partie 2 — Le DAG (`dags/ecommerce_sales_pipeline.py`)

Le DAG fourni couvre point par point les exigences du sujet :

| Exigence | Implémentation |
|---|---|
| Attendre le fichier CSV | `FileSensor` (`wait_for_file`) |
| Vérifier l'existence | tâche `check_file_exists` |
| Vérifier que le fichier n'est pas vide | tâche `check_file_not_empty` |
| Contrôle qualité | tâche `check_data_quality` (montant négatif, quantité ≤ 0, id manquant/dupliqué → isolés dans `errors.csv`) |
| BranchPythonOperator | `branch_on_quality` choisit entre `load_data`, `stop_pipeline_empty_file`, `stop_pipeline_no_valid_data` |
| Chargement des données | `load_data` |
| Calcul des indicateurs | `compute_global_kpis` (CA, panier moyen, top produits, CA par région, évolution mensuelle) |
| XComs | utilisés partout pour transmettre les métriques entre tâches |
| Tâches dynamiques par catégorie | `analyze_category_task` généré via **dynamic task mapping** (`.expand(op_kwargs=load.output)`) |
| Trigger Rules | `NONE_FAILED_MIN_ONE_SUCCESS` sur `generate_final_report`, `ALL_DONE` sur `store_to_mongodb` |
| Rapport final | `generate_final_report` |
| Stockage MongoDB | `store_to_mongodb` (structure conforme au document attendu dans le sujet, section 9) |

Pour tester le DAG seul (sans Jenkins) :
```bash
docker exec -it airflow-ecommerce-project-airflow-webserver-1 \
  airflow dags trigger ecommerce_sales_pipeline
```
Puis observe l'exécution dans l'interface web Airflow (Graph view), et vérifie
les logs de chaque tâche.

---

## 5. Partie Jenkins (`Jenkinsfile`)

1. Dans Jenkins, crée un item **New Item → Pipeline**, nomme-le
   `ecommerce-pipeline`.
2. Dans la config du job, section **Pipeline**, choisis **Pipeline script from
   SCM**, indique l'URL de ton dépôt GitHub et la branche `main`.
3. Lance un build (**Build Now**). Jenkins va exécuter les 7 stages définis
   dans le `Jenkinsfile` : Checkout, Install dependencies, Run tests, Validate
   DAG, Deploy DAG, Trigger DAG, Verify MongoDB.

Note : comme Jenkins tourne dans un conteneur du même `docker compose`, il peut
utiliser `docker cp` / `docker exec` vers le conteneur Airflow grâce au socket
Docker monté (`/var/run/docker.sock`) — adapte le nom du conteneur
(`AIRFLOW_CONTAINER`) si `docker compose ps` te montre un nom différent.

---

## 6. Vérification MongoDB

Dans l'interface web MongoDB Atlas (onglet **Browse Collections**) ou via
`mongosh`/Compass si tu utilises le conteneur local, vérifie que la collection
`ecommerce_analytics.sales_metrics` contient bien un document par exécution,
avec la structure décrite dans le sujet (section 9).

---

## 7. Pour le rapport (8-12 pages)

Prends des captures d'écran de :
- **Jenkins** : vue pipeline avec les 7 stages verts, logs de la stage "Run tests"
- **Airflow** : Graph view du DAG (avec la branche empruntée en surbrillance),
  logs d'une tâche, vue Gantt d'une exécution
- **MongoDB** : le document inséré dans `sales_metrics` (Atlas ou Compass)
- **GitHub** : historique des commits, les deux branches

Structure suggérée du rapport : contexte métier → problématique → dataset
choisi → architecture technique (reprends le schéma du sujet) → description du
DAG (tableau ci-dessus) → description de la pipeline Jenkins → résultats
obtenus (KPIs calculés sur ton dataset réel) → difficultés rencontrées →
conclusion.

---

## Structure du projet

```
airflow-ecommerce-project/
├── dags/ecommerce_sales_pipeline.py
├── tests/test_pipeline.py
├── data/dataset.csv
├── scripts/check_mongodb.py
├── docker/Dockerfile.jenkins
├── Jenkinsfile
├── requirements.txt
├── docker-compose.yml
└── README.md
```
