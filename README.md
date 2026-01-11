# ATP Tour GraphX Analysis

Exemple pédagogique en Scala + Apache Spark GraphX qui illustre la construction d'un graphe joueurs↔matchs (vainqueur -> perdant) et plusieurs analyses : PageRank, points totaux, wins/losses et paires rejouées.

## Prérequis
- Java 11 (ou 8 selon votre configuration)
- sbt (1.x)
- (optionnel) Apache Spark si vous voulez exécuter le JAR via `spark-submit`

## Build
Cloner et compiler :

```powershell
git clone <repo-url>
cd <repo-dir>
sbt clean compile
```

## Exécution (local)
Le code est configuré pour `local[*]` dans `FinalATPTourGraphX.scala`.

```powershell
sbt run
```

Ou packager et lancer avec spark-submit :

```powershell
sbt package
spark-submit --class atp.FinalATPTourGraphX --master local[*] target/scala-2.12/<your-jar>.jar
```

## Structure
- `build.sbt` — configuration (Scala 2.12.18, Spark 3.5.0)
- `src/main/scala/atp/FinalATPTourGraphX.scala` — programme principal

## Licence
Apache-2.0 (voir `LICENSE`)

## Aide
Si le push vers GitHub échoue pour cause d'authentification, configurer vos identifiants Git (SSH ou token) ou exécuter les commandes indiquées dans le terminal. Je peux générer les commandes de push pour vous.

