object AnalyseSahlPayGraphX {
  def run(spark: org.apache.spark.sql.SparkSession): Unit = {
    import org.apache.spark.graphx._
    import org.apache.spark.rdd.RDD
    import org.apache.spark.sql.functions._
    import spark.implicits._

    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    val base = "s3a://lake/gold/graph_analysis"

    val sommets = spark.read.parquet(base + "/input/vertices")
      .filter($"type" === "wallet")
      .select($"vertex_id", $"id")
      .cache()

    val relations = spark.read.parquet(base + "/input/edges")
      .filter($"relationship" === "TRANSFERS_TO")
      .cache()

    val verticesRDD: RDD[(VertexId, String)] = sommets.rdd.map { r =>
      (r.getAs[Long]("vertex_id"), r.getAs[String]("id"))
    }

    val edgesRDD: RDD[Edge[Long]] = relations.rdd.map { r =>
      Edge(
        r.getAs[Long]("src_long"),
        r.getAs[Long]("dst_long"),
        r.getAs[Long]("nombre_transactions")
      )
    }

    val graphe = Graph(verticesRDD, edgesRDD).cache()

    val nbSommets = graphe.vertices.count()
    val nbAretes = graphe.edges.count()

    println(s"Sommets GraphX : $nbSommets")
    println(s"Aretes de transfert GraphX : $nbAretes")

    require(nbSommets == 1025L, "Nombre de comptes inattendu")
    require(nbAretes == 906L, "Nombre de relations inattendu")

    val debutDegres = System.nanoTime()

    val degres = graphe.vertices
      .leftOuterJoin(graphe.inDegrees)
      .mapValues { case (nom, entrant) =>
        (nom, entrant.getOrElse(0))
      }
      .leftOuterJoin(graphe.outDegrees)
      .map { case (vertexId, ((nom, entrant), sortantOption)) =>
        val sortant = sortantOption.getOrElse(0)
        (vertexId, nom, entrant, sortant, entrant + sortant)
      }
      .toDF("vertex_id", "id", "inDegree", "outDegree", "degree")
      .cache()

    degres.count()

    val tempsDegres = (System.nanoTime() - debutDegres) / 1e9

    println(s"Temps des degres GraphX : $tempsDegres secondes")
    degres.orderBy(desc("inDegree"), asc("id")).show(10, false)

    degres.write.mode("overwrite")
      .parquet(base + "/comparison/degrees_graphx")

    Seq(("GraphX", "degrees", tempsDegres))
      .toDF("api", "operation", "temps_secondes")
      .write.mode("overwrite")
      .parquet(base + "/comparison/timing_graphx")

    // Composantes faiblement connexes, incluant les comptes isolés.
    val composantes = graphe.connectedComponents().vertices
      .toDF("vertex_id", "component")
      .join(sommets, Seq("vertex_id"))
      .cache()

    composantes.write.mode("overwrite")
      .parquet(base + "/graphx/components")

    println("Principales composantes connexes :")
    composantes.groupBy("component").count()
      .orderBy(desc("count"))
      .show(10, false)

    // PageRank structurel, sans pondération par les montants ou volumes.
    val rangs = graphe.pageRank(0.0001).vertices
      .toDF("vertex_id", "pagerank")
      .join(sommets, Seq("vertex_id"))
      .cache()

    rangs.write.mode("overwrite")
      .parquet(base + "/graphx/pagerank")

    println("Principaux comptes par PageRank :")
    rangs.orderBy(desc("pagerank"), asc("id")).show(10, false)

    println("ANALYSE GRAPHX VALIDEE : resultats sauvegardes dans MinIO.")

    rangs.unpersist()
    composantes.unpersist()
    degres.unpersist()
    graphe.unpersist()
    sommets.unpersist()
    relations.unpersist()
  }
}