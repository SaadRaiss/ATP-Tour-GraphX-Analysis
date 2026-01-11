package atp

// Imports Spark GraphX + SparkSession
import org.apache.spark.graphx.{Edge, Graph}
import org.apache.spark.graphx.lib.PageRank
import org.apache.spark.sql.SparkSession

// Optionnel : réduire les logs Spark dans la console (plus propre)
import org.apache.log4j.{Level, Logger}

object FinalATPTourGraphX {

  // Un joueur = (nom, pays)
  case class Player(name: String, country: String)

  // Un match = (type_match, points, head2HeadCount)
  case class Match(matchType: String, points: Int, head2HeadCount: Int)

  def main(args: Array[String]): Unit = {

    // -------------------------
    // A) Création de SparkSession
    // -------------------------
    val spark = SparkSession.builder()
      .appName("Final ATP Tour 2015 - GraphX")
      .master("local[*]") // utilise tous les coeurs CPU disponibles
      .getOrCreate()

    val sc = spark.sparkContext

    // Réduire les logs
    Logger.getLogger("org").setLevel(Level.WARN)
    Logger.getLogger("akka").setLevel(Level.WARN)
    sc.setLogLevel("WARN")

    // -------------------------
    // B) Sommets (vertices) : joueurs
    // -------------------------
    val players = sc.parallelize(Array(
      (1L,  Player("Novak Djokovic",  "SRB")),
      (3L,  Player("Roger Federer",   "SUI")),
      (5L,  Player("Tomas Berdych",   "CZE")),
      (7L,  Player("Kei Nishikori",   "JPN")),
      (11L, Player("Andy Murray",     "GBR")),
      (15L, Player("Stan Wawrinka",   "SUI")),
      (17L, Player("Rafael Nadal",    "ESP")),
      (19L, Player("David Ferrer",    "ESP"))
    ))

    // -------------------------
    // C) Arêtes (edges) : matchs
    // -------------------------
    // IMPORTANT : l’arête va du VAINQUEUR -> PERDANT
    // matchType : G1 / G2 / S / F
    // points : 1 (group), 5 (semi), 11 (final)
    val matches = sc.parallelize(Array(
      Edge(1L, 5L, Match("G1", 1, 1)),
      Edge(1L, 7L, Match("G1", 1, 1)),
      Edge(3L, 1L, Match("G1", 1, 1)),
      Edge(3L, 5L, Match("G1", 1, 1)),
      Edge(3L, 7L, Match("G1", 1, 1)),
      Edge(7L, 5L, Match("G1", 1, 1)),

      Edge(11L, 19L, Match("G2", 1, 1)),
      Edge(15L, 11L, Match("G2", 1, 1)),
      Edge(15L, 19L, Match("G2", 1, 1)),
      Edge(17L, 11L, Match("G2", 1, 1)),
      Edge(17L, 15L, Match("G2", 1, 1)),
      Edge(17L, 19L, Match("G2", 1, 1)),

      Edge(3L, 15L, Match("S", 5, 1)),
      Edge(1L, 17L, Match("S", 5, 1)),

      Edge(1L, 3L, Match("F", 11, 1))
    ))

    // -------------------------
    // D) Construction du graphe GraphX
    // -------------------------
    val defaultPlayer = Player("Unknown", "NA")
    val graph: Graph[Player, Match] = Graph(players, matches, defaultPlayer).cache()

    // Vérification du graphe
    println(s"Nb joueurs (vertices) = ${graph.vertices.count()}")
    println(s"Nb matchs (edges)     = ${graph.edges.count()}")

    // Ordre logique d'affichage (Groupes -> Demi -> Finale)
    val matchOrder = Map("G1" -> 1, "G2" -> 2, "S" -> 3, "F" -> 4)

    // =========================================================
    // Q1) Lister tous les détails du match.
    // =========================================================
    println("\n==================== Q1 : Détails de tous les matchs ====================\n")

    val q1Triplets = graph.triplets
      .collect() // OK ici car le graphe est petit (15 matchs)
      .sortBy(t => (matchOrder.getOrElse(t.attr.matchType, 99), -t.attr.points, t.srcId, t.dstId))

    q1Triplets.foreach { t =>
      val winnerId = t.srcId
      val loserId  = t.dstId
      val winner   = t.srcAttr
      val loser    = t.dstAttr
      val m        = t.attr

      println(
        s"- MatchType=${m.matchType} | points=${m.points} | head2Head=${m.head2HeadCount} " +
          s"=> Winner($winnerId, ${winner.name}, ${winner.country}) -> " +
          s"Loser($loserId, ${loser.name}, ${loser.country})"
      )
    }

    // =========================================================
    // Q2) Lister tous les matchs sous la forme :
    //     nom_vainqueur a battu nom_perdant lors du match type_match.
    // =========================================================
    println("\n==================== Q2 : Résumé texte des matchs ====================\n")

    q1Triplets.foreach { t =>
      val winner = t.srcAttr.name
      val loser  = t.dstAttr.name
      val typ    = t.attr.matchType
      println(s"- $winner a battu $loser lors du match $typ.")
    }

    // =========================================================
    // Q3) Lister en ordre tous les vainqueurs du Groupe 1
    //     avec le total des points des matches.
    // =========================================================
    println("\n==================== Q3 : Vainqueurs Groupe 1 (total points) ====================\n")

    val group1Points = graph.triplets
      .filter(t => t.attr.matchType == "G1")
      .map(t => (t.srcId, t.attr.points))      // (winnerId, points)
      .reduceByKey(_ + _)                      // total points par joueur
      .join(graph.vertices)                    // (id, (totalPoints, Player))
      .map { case (_, (pts, p)) => (p.name, p.country, pts) }
      .sortBy(x => (-x._3, x._1))
      .collect()

    group1Points.foreach { case (name, country, pts) =>
      println(s"- $name ($country) : totalPointsG1 = $pts")
    }

    // =========================================================
    // Q4) Lister en ordre tous les vainqueurs du Groupe 2
    //     avec le total des points des matches.
    // =========================================================
    println("\n==================== Q4 : Vainqueurs Groupe 2 (total points) ====================\n")

    val group2Points = graph.triplets
      .filter(t => t.attr.matchType == "G2")
      .map(t => (t.srcId, t.attr.points))
      .reduceByKey(_ + _)
      .join(graph.vertices)
      .map { case (_, (pts, p)) => (p.name, p.country, pts) }
      .sortBy(x => (-x._3, x._1))
      .collect()

    group2Points.foreach { case (name, country, pts) =>
      println(s"- $name ($country) : totalPointsG2 = $pts")
    }

    // =========================================================
    // Q5) Lister tous les vainqueurs des demi-finales
    //     avec les points du match.
    // =========================================================
    println("\n==================== Q5 : Vainqueurs des demi-finales ====================\n")

    val semis = graph.triplets
      .filter(t => t.attr.matchType == "S")
      .collect()
      .sortBy(t => (-t.attr.points, t.srcAttr.name))

    semis.foreach { t =>
      println(s"- ${t.srcAttr.name} a battu ${t.dstAttr.name} | points = ${t.attr.points}")
    }

    // =========================================================
    // Q6) Afficher le vainqueur final avec les points du match.
    // =========================================================
    println("\n==================== Q6 : Vainqueur final ====================\n")

    val finalMatch = graph.triplets
      .filter(t => t.attr.matchType == "F")
      .collect()

    if (finalMatch.isEmpty) {
      println("Aucun match de finale (type F) trouvé.")
    } else {
      // Normalement il n'y a qu'une seule finale
      finalMatch.foreach { t =>
        println(s"- Vainqueur final : ${t.srcAttr.name} (${t.srcAttr.country}) | points finale = ${t.attr.points}")
      }
    }

    // =========================================================
    // Q7) Lister les joueurs avec le total de points gagnés
    //     pendant tout le tournoi.
    // =========================================================
    println("\n==================== Q7 : Total points par joueur (tournoi) ====================\n")

    val totalPointsById = graph.triplets
      .map(t => (t.srcId, t.attr.points))   // seul le vainqueur reçoit les points
      .reduceByKey(_ + _)

    val pointsAllPlayers = graph.vertices
      .leftOuterJoin(totalPointsById)       // (id, (Player, Option[points]))
      .map { case (_, (p, optPts)) => (p.name, p.country, optPts.getOrElse(0)) }
      .sortBy(x => (-x._3, x._1))
      .collect()

    pointsAllPlayers.foreach { case (name, country, pts) =>
      println(s"- $name ($country) : totalPoints = $pts")
    }

    // =========================================================
    // Q8) Trouver le vainqueur du tournoi en se basant sur
    //     le plus grand nombre de points gagnés.
    // =========================================================
    println("\n==================== Q8 : Vainqueur (max points) ====================\n")

    val maxPts = pointsAllPlayers.map(_._3).max
    val winnersByPoints = pointsAllPlayers.filter(_._3 == maxPts)

    println(s"Max points = $maxPts")
    winnersByPoints.foreach { case (name, country, pts) =>
      println(s"- Vainqueur (par points) : $name ($country) | totalPoints = $pts")
    }

    // =========================================================
    // Q9) Dans les matchs de groupe, détecter les paires rejouées :
    //     Joueur_A et Joueur_B ont joué X fois.
    // =========================================================
    println("\n==================== Q9 : Paires rejouées (Groupes) ====================\n")

    val pairCounts = graph.triplets
      .filter(t => t.attr.matchType == "G1" || t.attr.matchType == "G2")
      .map { t =>
        val a = t.srcId
        val b = t.dstId
        val key = if (a < b) (a, b) else (b, a) // paire non orientée
        (key, 1)
      }
      .reduceByKey(_ + _)

    val repeatedPairs = pairCounts
      .filter { case (_, cnt) => cnt > 1 }
      .collect()

    val idToName = graph.vertices.mapValues(_.name).collectAsMap()

    if (repeatedPairs.isEmpty) {
      println("Aucune paire de joueurs ne s'est affrontée plus d'une fois dans les matchs de groupe.")
    } else {
      repeatedPairs.foreach { case ((idA, idB), cnt) =>
        val nameA = idToName.getOrElse(idA, s"Unknown($idA)")
        val nameB = idToName.getOrElse(idB, s"Unknown($idB)")
        println(s"$nameA et $nameB ont joué $cnt fois.")
      }
    }

    // =========================================================
    // Q10) Lister :
    //   - joueurs avec au moins une victoire
    //   - joueurs avec au moins une défaite
    //   - joueurs avec au moins une victoire et une défaite
    // =========================================================
    println("\n==================== Q10 : Victoires / Défaites ====================\n")

    val winsDeg   = graph.outDegrees   // (id, wins)
    val lossesDeg = graph.inDegrees    // (id, losses)

    val playersWL = graph.vertices
      .mapValues(p => (p.name, p.country))
      .leftOuterJoin(winsDeg)
      .leftOuterJoin(lossesDeg)
      .map { case (_, (((nameCountry, optWins), optLosses))) =>
        val name = nameCountry._1
        val country = nameCountry._2
        val wins = optWins.getOrElse(0)
        val losses = optLosses.getOrElse(0)
        (name, country, wins, losses)
      }
      .cache()

    val wonAtLeastOne = playersWL.filter(_._3 >= 1).sortBy(x => (-x._3, x._1)).collect()
    val lostAtLeastOne = playersWL.filter(_._4 >= 1).sortBy(x => (-x._4, x._1)).collect()
    val wonAndLost = playersWL.filter(x => x._3 >= 1 && x._4 >= 1).sortBy(x => (-x._3, -x._4, x._1)).collect()

    println("A) Joueurs qui ont gagné au moins un match :")
    wonAtLeastOne.foreach { case (n, c, w, l) => println(s"- $n ($c) | wins=$w, losses=$l") }

    println("\nB) Joueurs qui ont perdu au moins un match :")
    lostAtLeastOne.foreach { case (n, c, w, l) => println(s"- $n ($c) | wins=$w, losses=$l") }

    println("\nC) Joueurs qui ont gagné au moins un match ET perdu au moins un match :")
    wonAndLost.foreach { case (n, c, w, l) => println(s"- $n ($c) | wins=$w, losses=$l") }

    // =========================================================
    // Q11) Afficher les joueurs qui n’ont aucune victoire.
    // =========================================================
    println("\n==================== Q11 : Joueurs sans victoire ====================\n")

    val playersNoWin = graph.vertices
      .leftOuterJoin(graph.outDegrees) // (id, (Player, Option[wins]))
      .map { case (_, (p, optW)) => (p.name, p.country, optW.getOrElse(0)) }
      .filter(_._3 == 0)
      .sortBy(_._1)
      .collect()

    if (playersNoWin.isEmpty) {
      println("Tous les joueurs ont au moins une victoire.")
    } else {
      println("Joueurs sans victoire :")
      playersNoWin.foreach { case (n, c, _) => println(s"- $n ($c)") }
    }

    // =========================================================
    // Q12) Afficher les joueurs qui n’ont subi aucune perte.
    // =========================================================
    println("\n==================== Q12 : Joueurs sans défaite ====================\n")

    val playersNoLoss = graph.vertices
      .leftOuterJoin(graph.inDegrees) // (id, (Player, Option[losses]))
      .map { case (_, (p, optL)) => (p.name, p.country, optL.getOrElse(0)) }
      .filter(_._3 == 0)
      .sortBy(_._1)
      .collect()

    if (playersNoLoss.isEmpty) {
      println("Aucun joueur n'est invaincu (tous ont au moins une défaite).")
    } else {
      println("Joueurs invaincus :")
      playersNoLoss.foreach { case (n, c, _) => println(s"- $n ($c)") }
    }

    // =========================================================
    // Q13) Top 3 joueurs les plus importants (classement sommets).
    // Astuce PDF : inverser le graphe pour que le gagnant devienne destination.
    // Comparer avec les joueurs qui ont remporté le plus grand nombre de matchs.
    // =========================================================
    println("\n==================== Q13 : Top 3 joueurs (importance) ====================\n")

    // 1) Inversion : loser -> winner
    val reversed = graph.reverse.cache()

    // 2) Pour PageRank, on crée un graphe non pondéré (edge attr = 1.0)
    val reversedForPR = reversed.mapEdges(_ => 1.0).cache()

    // 3) PageRank (classement des sommets)
    val pr = PageRank.run(reversedForPR, numIter = 20)
    val ranks = pr.vertices // (id, rank)

    val top3Important = ranks
      .join(graph.vertices) // (id, (rank, Player))
      .map { case (_, (rank, p)) => (p.name, p.country, rank) }
      .sortBy(x => (-x._3, x._1))
      .take(3)

    println("Top 3 joueurs les plus importants (PageRank sur graphe inversé) :")
    top3Important.zipWithIndex.foreach { case ((n, c, r), i) =>
      println(f"${i + 1}%d) $n ($c) | rank = $r%.6f")
    }

    // Comparaison : joueurs avec le plus grand nombre de matchs gagnés
    val maxWins = graph.outDegrees.map(_._2).max()
    val topByWins = graph.outDegrees
      .filter { case (_, w) => w == maxWins }
      .join(graph.vertices) // (id, (wins, Player))
      .map { case (_, (w, p)) => (p.name, p.country, w) }
      .collect()
      .sortBy(_._1)

    println("\nComparaison : joueur(s) avec le plus grand nombre de matchs gagnés :")
    println(s"Max wins = $maxWins")
    topByWins.foreach { case (n, c, w) =>
      println(s"- $n ($c) | wins = $w")
    }

    // Fin
    spark.stop()
  }
}
