# Lab3: Programmation des RDDs avec Spark

Repository: https://github.com/OussamaKhouya/rdd-spark.git

## Exercice 1 :

### 1. Énoncé - Ventes Total Par Ville

On souhaite développer une application Spark permettant, à partir d’un fichier texte (`ventes.txt`) en entré, contenant les ventes d’une entreprise dans les différentes villes, de déterminer le total des ventes par ville. La structure du fichier `ventes.txt` est de la forme suivante :

`date ville produit prix`

![alt text](screenshots/ventes.txt.png)

Vous testez votre code en local avant de lancer le job sur le cluster.

### Réponse

- Code : `src/main/java/ma/enset/bigdata/rdd/VentesTotalParVille.java:1`
- RDD : `textFile` → `split` → `(ville, prix)` → `reduceByKey(sum)`


![alt text](screenshots/VentesTotalParVille.png)

![alt text](screenshots/VentesTotalParVille-output.png)


### 2. Énoncé - Ventes Total Par Ville Par Annee

Vous créez une deuxième application permettant de calculer le prix total des ventes des produits par ville et par année.

![alt text](screenshots/ventesTParVilleParAnnee-output.png)
### Réponse

- Code : `src/main/java/ma/enset/bigdata/rdd/VentesTotalParVilleParAnnee.java:1`
- RDD : extraction `annee` depuis `date` → clé `(ville, annee)` → `reduceByKey(sum)`

![alt text](screenshots/VentesTotalParVilleParAnnee-code.png)

![alt text](screenshots/VentesTotalParVilleParAnnee-output.png)

## Exercice 2 : Analyse de fichiers de logs avec RDD en Java

On dispose d’un fichier de logs d’un serveur web au format Apache. Chaque ligne représente une requête envoyée par un client au serveur, contenant des informations comme l’adresse IP, la date, la ressource demandée, le code HTTP de la réponse, etc.

Exemple de format général :

```
IP - identifiant_utilisateur [date:heure +zone] "méthode URL protocole" code_HTTP taille "referer" "user-agent"
```

Exemple de fichier `access.log` (dans ce projet : `data/access.log`) :

![alt text](screenshots/access.log.png)

### Travail demandé :

#### 1. Lecture des données :

Énoncé : Charger le fichier de logs dans un RDD à partir du système de fichiers local.

Réponse : 
![alt text](screenshots/image.png)

#### 2. Extraction des champs :

Énoncé : À partir de chaque ligne, extraire :

o L’adresse IP du client,  
o La date/heure,  
o La méthode HTTP (GET, POST, …),  
o La ressource demandée (ex. /index.html),  
o Le code HTTP (200, 404, 500, …),  
o La taille de la réponse.

Réponse :

- Parsing regex Apache 

![alt text](screenshots/image-1.png)

- Stockage dans `LogEntry` (getters : `ip`, `dateTimeRaw`, `method`, `resource`, `status`, `size`)

![alt text](screenshots/image-2.png)

![alt text](screenshots/image-3.png)

#### 3. Statistiques de base :

Énoncé :

o Le nombre total de requêtes,  
o Le nombre total d’erreurs (codes HTTP ≥ 400),  
o Le pourcentage d’erreurs par rapport au total.

Réponse :

![alt text](screenshots/image-4.png)

![alt text](screenshots/image-5.png)

#### 4. Top 5 des adresses IP ayant effectué le plus de requêtes.

Réponse : `mapToPair(ip, 1)` → `reduceByKey(sum)` → `takeOrdered(5, comparatorDescCount)`.

![alt text](screenshots/image-6.png)

#### 5. Top 5 des ressources les plus demandées.

Réponse : `mapToPair(resource, 1)` → `reduceByKey(sum)` → `takeOrdered(5, comparatorDescCount)`.

![alt text](screenshots/image-7.png)

#### 6. Répartition des requêtes par code HTTP (200, 302, 404, 500, etc.).

Réponse : `mapToPair(status, 1)` → `reduceByKey(sum)` → `sortByKey`.

![alt text](screenshots/image-8.png)