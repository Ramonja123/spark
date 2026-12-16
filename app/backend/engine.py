"""Moteur Spark : charge les couches Gold et les modèles depuis MinIO, exécute les prédictions."""
import os, sys, math, time, tempfile
import numpy as np, pandas as pd, boto3, xgboost as xgb
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, DoubleType
from pyspark.ml import PipelineModel

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://localhost:9000")
S3_KEY = os.getenv("S3_KEY", "minioadmin")
S3_SECRET = os.getenv("S3_SECRET", "minioadmin")
GOLD, SILVER, MODELS = "s3a://gold", "s3a://silver", "s3a://models"

FEATS = ["tend_item", "tend_activite", "tend_corps", "ecart_niveau", "g1", "g2", "vol", "lp1",
         "tend_ville_g1", "corps_i", "activite_i", "item_i", "annee"]
FEAT_LABELS = {
    "tend_item": "Tendance du matériau (autres régions)",
    "tend_activite": "Tendance de l'activité (autres régions)",
    "tend_corps": "Tendance du corps de métier (autres régions)",
    "ecart_niveau": "Écart de prix vs moyenne nationale",
    "g1": "Variation locale l'an dernier",
    "g2": "Variation locale il y a 2 ans",
    "vol": "Volatilité locale récente",
    "lp1": "Niveau de prix de l'an dernier",
    "tend_ville_g1": "Dynamique de la ville l'an dernier",
    "corps_i": "Corps de métier", "activite_i": "Activité", "item_i": "Matériau", "annee": "Année",
}


def pct(x):
    return None if x is None or (isinstance(x, float) and math.isnan(x)) else 100 * (math.exp(x) - 1)


def clean(df: pd.DataFrame):
    return df.replace({np.nan: None}).to_dict(orient="records")


class Engine:
    def __init__(self):
        t0 = time.time()
        self.spark = (SparkSession.builder.appName("MateriauxConstruction-API").master("local[*]")
                      .config("spark.jars.packages", "org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262")
                      .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
                      .config("spark.driver.memory", "4g").config("spark.sql.shuffle.partitions", "8")
                      .config("spark.sql.execution.arrow.pyspark.enabled", "true")
                      .config("spark.ui.showConsoleProgress", "false")
                      .config("spark.hadoop.fs.s3a.endpoint", S3_ENDPOINT)
                      .config("spark.hadoop.fs.s3a.access.key", S3_KEY)
                      .config("spark.hadoop.fs.s3a.secret.key", S3_SECRET)
                      .config("spark.hadoop.fs.s3a.path.style.access", "true")
                      .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
                      .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
                      .getOrCreate())
        self.spark.sparkContext.setLogLevel("ERROR")
        sp = self.spark

        # --- Couches Gold / Silver (Spark) ---
        self.features = sp.read.parquet(f"{GOLD}/features_ml").cache()
        self.validation = sp.read.parquet(f"{GOLD}/predictions_validation").cache()
        self.features.count(); self.validation.count()
        self.silver_pd = sp.read.parquet(f"{SILVER}/prix_materiaux").filter("niveau = 'ville'").toPandas()
        self.feat_pd = self.features.toPandas()
        self.valid_pd = self.validation.toPandas()
        self.metrics = sp.read.parquet(f"{GOLD}/metriques_modeles").toPandas()
        self.indice = sp.read.parquet(f"{GOLD}/indice_ville_annee").toPandas()
        self.corps = sp.read.parquet(f"{GOLD}/inflation_corps_annee").toPandas()
        self.ecarts = sp.read.parquet(f"{GOLD}/ecarts_prix_villes_2019").toPandas()
        self.estim = sp.read.parquet(f"{GOLD}/estimations_2020_2022").toPandas()
        self.clusters = sp.read.parquet(f"{GOLD}/clusters_villes").toPandas()

        # --- Modèles (MinIO) ---
        self.gbt = PipelineModel.load(f"{MODELS}/gbt_mllib_pipeline")
        s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id=S3_KEY, aws_secret_access_key=S3_SECRET)
        self.xgb_raw = s3.get_object(Bucket="models", Key="xgboost/xgb_nowcast.json")["Body"].read()
        self.booster = xgb.Booster()
        self.booster.load_model(bytearray(self.xgb_raw))
        self.booster.set_param({"device": "cpu"})
        self.scen_raw = s3.get_object(Bucket="models", Key="xgboost/xgb_scenario_monotone.json")["Body"].read()
        self.scenario = xgb.Booster()                      # variante monotone : réponse cohérente aux chocs
        self.scenario.load_model(bytearray(self.scen_raw))
        self.scenario.set_param({"device": "cpu"})

        self._index()
        self.load_s = round(time.time() - t0, 1)

    # ------------------------------------------------------------------ référentiels
    def _index(self):
        s = self.silver_pd
        self.items = (s[["corps", "activite", "item"]].drop_duplicates().sort_values(["corps", "activite", "item"]))
        last = s.groupby("region").annee.max()
        self.missing_regions = sorted(last[last < 2022].index)
        villes = s.groupby(["region", "ville"]).annee.agg(["min", "max"]).reset_index()
        self.villes = villes
        self.corps_list = sorted(s.corps.unique())
        self.feat_idx = self.feat_pd.set_index(["ville", "item", "annee"], drop=False).sort_index()
        self.valid_idx = self.valid_pd.set_index(["ville", "item", "annee"], drop=False).sort_index()
        self._index_projection()

    # ------------------------------------------------------------------ projections 2023+
    SCENARIOS = {"calme": ("Rythme 2010-2019", 2010, 2019), "central": ("Tendance longue 2006-2022", 2006, 2022),
                 "choc": ("Prolongation du choc 2021-2022", 2021, 2022)}

    def _index_projection(self):
        cols = ["region", "ville", "corps", "activite", "item", "annee"]
        obs = self.silver_pd[cols + ["prix"]]
        est = self.estim.rename(columns={"prix_estime": "prix"})[cols + ["prix"]]
        h = pd.concat([obs, est], ignore_index=True).sort_values(["ville", "item", "annee"])
        h["lp"] = np.log(h.prix)
        h["y"] = h.groupby(["ville", "item"]).lp.diff()
        self.hist = h                                                     # séries 2005-2022 (publiées + estimées)
        y = obs.sort_values(["ville", "item", "annee"]).assign(lp=lambda d: np.log(d.prix))
        y["y"] = y.groupby(["ville", "item"]).lp.diff()
        y = y[y.y.abs() <= math.log(2)]
        self.nat_y = {k: y.groupby([k, "annee"]).y.mean() for k in ["item", "activite", "corps"]}   # tendances nationales observées
        self.nat_annee = y[y.annee >= 2007].groupby("annee").y.mean()     # inflation nationale moyenne par année
        self.codes = self.feat_pd[["item", "corps_i", "activite_i", "item_i"]].drop_duplicates("item").set_index("item")

    def _nat_trend(self, scenario, custom_pct):
        """Hypothèse nationale annuelle (log) par matériau / activité / corps."""
        if scenario == "perso":
            v = math.log1p(custom_pct / 100)
            return {k: (lambda key, v=v: v) for k in ["item", "activite", "corps"]}
        _, a, b = self.SCENARIOS[scenario]
        out = {}
        for k, s in self.nat_y.items():
            m = s[(s.index.get_level_values("annee") >= a) & (s.index.get_level_values("annee") <= b)].groupby(level=0).mean()
            out[k] = (lambda key, m=m: float(m.get(key, 0.0)))
        return out

    def _project(self, ville, horizon, scenario, custom_pct=0.0):
        h = self.hist[self.hist.ville == ville]
        last = h.annee.max()
        nat = self._nat_trend(scenario, custom_pct)
        lp_nat = self.hist[self.hist.annee == last].groupby("item").lp.mean()
        rate = float(np.mean([nat["item"](i) for i in lp_nat.index]))
        analog = int((self.nat_annee - rate).abs().idxmin())               # année passée au régime d'inflation le plus proche
        st = (h.groupby(["region", "ville", "corps", "activite", "item"])
               .apply(lambda g: pd.Series({"annee_fin": g.annee.max(), "lp": g.lp.iloc[-1], "ys": list(g.y.dropna().iloc[-4:])}),
                      include_groups=False).reset_index())
        st = st[st.annee_fin == last].join(self.codes, on="item")
        rows = []
        for t in range(last + 1, horizon + 1):
            X = pd.DataFrame({
                "tend_item": st.item.map(nat["item"]), "tend_activite": st.activite.map(nat["activite"]),
                "tend_corps": st.corps.map(nat["corps"]),
                "ecart_niveau": st.lp - st.item.map(lp_nat),
                "g1": st.ys.map(lambda v: v[-1] if v else 0.0), "g2": st.ys.map(lambda v: v[-2] if len(v) > 1 else 0.0),
                "vol": st.ys.map(lambda v: float(np.std(v, ddof=1)) if len(v) > 1 else 0.0), "lp1": st.lp,
                "corps_i": st.corps_i, "activite_i": st.activite_i, "item_i": st.item_i,
                "annee": float(analog),                                   # l'année future est représentée par son analogue historique
            })
            X["tend_ville_g1"] = X.g1.mean()
            yhat = self.scenario.inplace_predict(X[FEATS].astype("float64"))   # modèle monotone : cohérent avec l'hypothèse
            st = st.assign(lp=st.lp + yhat, ys=[(v + [float(d)])[-4:] for v, d in zip(st.ys, yhat)])
            lp_nat = lp_nat + pd.Series({i: nat["item"](i) for i in lp_nat.index})   # le niveau national suit l'hypothèse
            rows.append(st[["item", "corps"]].assign(annee=t, prix=np.exp(st.lp)))
        return pd.concat(rows, ignore_index=True), analog

    def projections(self, ville, item, horizon=2028, custom_pct=None):
        horizon = int(min(max(horizon, 2023), 2030))
        scen = {k: v[0] for k, v in self.SCENARIOS.items()}
        if custom_pct is not None:
            scen["perso"] = f"Personnalisé : {custom_pct:+.1f} %/an"
        hist = self.hist[(self.hist.ville == ville)]
        base_year = int(hist.annee.max())
        base_all = hist[hist.annee == base_year].set_index("item").prix
        out = {"ville": ville, "item": item, "annee_base": base_year,
               "region": hist.region.iloc[0], "estimee": hist.region.iloc[0] in self.missing_regions,
               "historique": [{"annee": int(r.annee), "prix": float(r.prix), "estime": bool(r.annee > 2019 and r.region in self.missing_regions)}
                              for _, r in hist[hist["item"] == item].iterrows()],
               "scenarios": []}
        for k, label in scen.items():
            p, analog = self._project(ville, horizon, k if k != "perso" else "perso", custom_pct or 0.0)
            it = p[p["item"] == item]
            fin = p[p.annee == horizon].set_index("item").prix
            ville_pct = float(100 * (np.exp(np.log(fin / base_all.reindex(fin.index)).mean()) - 1))
            nat_rate = 100 * (math.exp(self._nat_trend(k, custom_pct or 0.0)["item"](item)) - 1)
            par_corps = (pd.DataFrame({"corps": p[p.annee == horizon].set_index("item").corps, "r": np.log(fin / base_all.reindex(fin.index))})
                         .groupby("corps").r.mean().apply(lambda x: 100 * (math.exp(x) - 1)))
            out["scenarios"].append({"cle": k, "libelle": label, "hypothese_nationale_pct": nat_rate,
                                     "serie": [{"annee": int(r.annee), "prix": float(r.prix)} for _, r in it.iterrows()],
                                     "hausse_ville_pct": ville_pct, "annee_analogue": analog,
                                     "par_corps": [{"corps": c, "pct": float(v)} for c, v in par_corps.items()]})
        return out

    def status(self):
        return {"spark": self.spark.version, "xgboost": xgb.__version__, "load_s": self.load_s,
                "observations": int(len(self.silver_pd)), "features": int(len(self.feat_pd)),
                "models": ["gbt_mllib_pipeline", "xgboost/xgb_nowcast.json", "xgboost/xgb_scenario_monotone.json", "kmeans_villes", "string_indexer"]}

    def catalog(self):
        regions = []
        for reg, g in self.villes.groupby("region"):
            regions.append({"region": reg, "publiee_jusqua": int(g["max"].max()),
                            "villes": [{"ville": r.ville, "debut": int(r["min"]), "fin": int(r["max"])} for _, r in g.sort_values("ville").iterrows()]})
        corps = []
        for c, g in self.items.groupby("corps"):
            corps.append({"corps": c, "items": [{"item": r["item"], "activite": r["activite"]} for _, r in g.iterrows()]})
        return {"regions": regions, "corps": corps, "missing_regions": self.missing_regions,
                "feat_labels": FEAT_LABELS}

    # ------------------------------------------------------------------ vue d'ensemble
    def overview(self):
        nat = self.indice.groupby("annee").indice_2005_100.mean().round(2)
        corps = self.corps.pivot(index="annee", columns="corps", values="inflation_pct").sort_index()
        e = self.ecarts.sort_values("ecart_vs_mediane_pct")
        m = self.metrics.copy()
        imp = self.booster.get_score(importance_type="gain")
        tot = sum(imp.values())
        importance = sorted(({"feature": k, "label": FEAT_LABELS.get(k, k), "share": 100 * v / tot} for k, v in imp.items()),
                            key=lambda d: -d["share"])
        return {
            "kpis": {"observations": int(len(self.silver_pd)), "villes": int(self.silver_pd.ville.nunique()),
                     "materiaux": int(self.silver_pd.item.nunique()), "regions": int(self.silver_pd.region.nunique()),
                     "indice_2022": float(nat.loc[2022]), "indice_2019": float(nat.loc[2019])},
            "indice_national": {"annees": nat.index.tolist(), "valeurs": nat.tolist()},
            "inflation_corps": {"annees": corps.index.tolist(),
                                "series": [{"corps": c, "valeurs": corps[c].round(2).replace({np.nan: None}).tolist()} for c in corps.columns]},
            "ecarts": {"bas": clean(e.head(8)), "haut": clean(e.tail(8).iloc[::-1])},
            "metrics": clean(m),
            "importance": importance,
        }

    # ------------------------------------------------------------------ test unitaire du modèle
    def history(self, ville, item):
        s = self.silver_pd
        obs = s[(s.ville == ville) & (s.item == item)].sort_values("annee")
        nat = s[s.item == item].groupby("annee").prix.median()
        out = {"observe": [{"annee": int(r.annee), "prix": float(r.prix)} for _, r in obs.iterrows()],
               "mediane_nationale": [{"annee": int(a), "prix": float(p)} for a, p in nat.items()]}
        v = self.valid_pd[(self.valid_pd.ville == ville) & (self.valid_pd.item == item)].sort_values("annee")
        out["validation"] = [{"annee": int(r.annee), "xgb": math.exp(r.lp1 + r.pred_xgb), "gbt": math.exp(r.lp1 + r.pred_gbt),
                              "naif": math.exp(r.lp1)} for _, r in v.iterrows()]
        est = self.estim[(self.estim.ville == ville) & (self.estim.item == item)].sort_values("annee")
        out["estimation"] = [{"annee": int(r.annee), "prix": float(r.prix_estime)} for _, r in est.iterrows()]
        out["annees_testables"] = sorted(int(a) for a in v.annee.unique())
        return out

    def _row(self, ville, item, annee):
        try:
            r = self.feat_idx.loc[(ville, item, annee)]
        except KeyError:
            return None
        return r.iloc[0] if isinstance(r, pd.DataFrame) else r

    def _predict_frame(self, X: pd.DataFrame, booster=None):
        """Prédit avec les deux modèles : XGBoost (natif) et le Pipeline Spark MLlib (GBT)."""
        t = time.time()
        p_xgb = (booster or self.booster).inplace_predict(X[FEATS].astype("float64"))
        t_xgb = time.time() - t
        t = time.time()
        sdf = self.spark.createDataFrame(X[FEATS].astype("float64").reset_index(drop=True))
        p_gbt = np.array([r.prediction for r in self.gbt.transform(sdf).select("prediction").collect()])
        t_gbt = time.time() - t
        return p_xgb, p_gbt, {"xgb_ms": round(1000 * t_xgb, 1), "gbt_spark_ms": round(1000 * t_gbt, 1)}

    def _contribs(self, X: pd.DataFrame, booster=None):
        c = (booster or self.booster).predict(xgb.DMatrix(X[FEATS].astype("float64")), pred_contribs=True)[0]
        items = [{"feature": f, "label": FEAT_LABELS[f], "valeur_pct": 100 * float(v)} for f, v in zip(FEATS, c[:-1])]
        return sorted(items, key=lambda d: -abs(d["valeur_pct"])), 100 * float(c[-1])

    def predict(self, ville, item, annee):
        row = self._row(ville, item, annee)
        if row is None:
            return None
        X = pd.DataFrame([row[FEATS]])
        p_xgb, p_gbt, timing = self._predict_frame(X)
        contribs, base = self._contribs(X)
        prev, reel = math.exp(row.lp1), math.exp(row.lp)
        val = self.valid_idx.loc[(ville, item, annee)]
        val = val.iloc[0] if isinstance(val, pd.DataFrame) else val
        def m(y):
            p = prev * math.exp(y)
            return {"variation_pct": pct(y), "prix": p, "erreur_pct": 100 * (p - reel) / reel}
        return {
            "ville": ville, "item": item, "annee": annee, "region": row.region,
            "prix_precedent": prev, "prix_reel": reel, "variation_reelle_pct": pct(row.y),
            "test": {"xgb": m(val.pred_xgb), "gbt": m(val.pred_gbt), "tendance": m(val.pred_tendance), "naif": m(0.0)},
            "production": {"xgb": m(float(p_xgb[0])), "gbt": m(float(p_gbt[0]))},
            "contributions": contribs, "base_pct": base, "timing": timing,
            "inputs": {f: float(row[f]) for f in FEATS},
        }

    # ------------------------------------------------------------------ simulateur what-if
    def simulate(self, ville, item, annee, hausse_materiau, hausse_activite, hausse_corps, variation_locale, prix_precedent):
        row = self._row(ville, item, annee)
        if row is None:
            return None
        x = row[FEATS].astype("float64").copy()
        if hausse_materiau is not None: x["tend_item"] = math.log1p(hausse_materiau / 100)
        if hausse_activite is not None: x["tend_activite"] = math.log1p(hausse_activite / 100)
        if hausse_corps is not None: x["tend_corps"] = math.log1p(hausse_corps / 100)
        if variation_locale is not None: x["g1"] = math.log1p(variation_locale / 100)
        if prix_precedent:
            nat = row.lp1 - row.ecart_niveau
            x["lp1"] = math.log(prix_precedent); x["ecart_niveau"] = x["lp1"] - nat
        X = pd.DataFrame([x, row[FEATS].astype("float64")])           # ligne 0 : scénario, ligne 1 : situation observée
        t = time.time()
        p = self.scenario.inplace_predict(X[FEATS])
        timing = {"xgb_ms": round(1000 * (time.time() - t), 1)}
        prev, prev0 = math.exp(x["lp1"]), math.exp(row.lp1)
        contribs, base = self._contribs(X.iloc[[0]], self.scenario)
        return {"prix_precedent": prev,
                "scenario": {"variation_pct": pct(float(p[0])), "prix": prev * math.exp(float(p[0]))},
                "observe": {"variation_pct": pct(float(p[1])), "prix": prev0 * math.exp(float(p[1])), "prix_reel": math.exp(row.lp)},
                "contributions": contribs, "base_pct": base, "timing": timing,
                "defaults": {"hausse_materiau": pct(row.tend_item), "hausse_activite": pct(row.tend_activite),
                             "hausse_corps": pct(row.tend_corps), "variation_locale": pct(row.g1),
                             "prix_precedent": math.exp(row.lp1)}}

    # ------------------------------------------------------------------ job Spark distribué
    def batch(self, region, annee, choc_pct, distribue=False):
        t0 = time.time()
        df = self.features
        if region: df = df.filter(F.col("region") == region)
        if annee: df = df.filter(F.col("annee") == annee)
        choc = math.log1p(choc_pct / 100) if choc_pct else 0.0
        for c in ["tend_item", "tend_activite", "tend_corps"]:
            df = df.withColumn(c, F.col(c) + F.lit(choc))           # scénario : choc appliqué aux tendances nationales

        df = (self.gbt.transform(df).withColumnRenamed("prediction", "pred_gbt").drop("features"))
        booster, raw = (self.scenario, self.scen_raw) if choc else (self.booster, self.xgb_raw)
        bc, feats = self.spark.sparkContext.broadcast(raw), FEATS

        if distribue:
            def score_xgb(it):                                        # XGBoost exécuté dans chaque partition Spark
                b = xgb.Booster(); b.load_model(bytearray(bc.value)); b.set_param({"device": "cpu"})
                for pdf in it:
                    pdf["pred_xgb"] = b.inplace_predict(pdf[feats].astype("float64")).astype("float64")
                    yield pdf
            schema = StructType(df.schema.fields + [StructField("pred_xgb", DoubleType())])
            df = df.coalesce(4).mapInPandas(score_xgb, schema=schema)
        else:
            # Prédiction XGBoost vectorisée côté driver, résultat réinjecté dans Spark (Arrow)
            keys = df.select("ville", "item", *FEATS).toPandas()            # "annee" fait partie de FEATS
            keys["pred_xgb"] = booster.inplace_predict(keys[FEATS].astype("float64")).astype("float64")
            px = self.spark.createDataFrame(keys[["ville", "item", "annee", "pred_xgb"]]
                                            .astype({"ville": object, "item": object, "annee": "int32"}))
            df = df.join(px, ["ville", "item", "annee"])

        v = self.validation.select("ville", "item", "annee", F.col("pred_xgb").alias("val_xgb"), F.col("pred_gbt").alias("val_gbt"))
        df = df.join(v, ["ville", "item", "annee"], "left").cache()
        ape = lambda c: F.abs(F.exp(F.col("lp1") + F.col(c)) - F.exp("lp")) / F.exp("lp") * 100
        agg = (df.groupBy("region", "ville").agg(
                    F.count("*").alias("n"),
                    (100 * (F.exp(F.avg("pred_xgb")) - 1)).alias("hausse_xgb_pct"),
                    (100 * (F.exp(F.avg("pred_gbt")) - 1)).alias("hausse_gbt_pct"),
                    (100 * (F.exp(F.avg("y")) - 1)).alias("hausse_reelle_pct"),
                    F.avg(ape("val_xgb")).alias("mape_xgb"), F.avg(ape("val_gbt")).alias("mape_gbt"),
                    F.avg(F.abs(F.exp("lp1") - F.exp("lp")) / F.exp("lp") * 100).alias("mape_naif"))
               .orderBy("region", "ville"))
        rows = agg.toPandas()
        tot = df.agg(F.count("*").alias("n"), F.avg(ape("val_xgb")).alias("mape_xgb"), F.avg(ape("val_gbt")).alias("mape_gbt"),
                     F.avg(F.abs(F.exp("lp1") - F.exp("lp")) / F.exp("lp") * 100).alias("mape_naif"),
                     (100 * (F.exp(F.avg("pred_xgb")) - 1)).alias("hausse_xgb_pct"),
                     (100 * (F.exp(F.avg("pred_gbt")) - 1)).alias("hausse_gbt_pct"),
                     (100 * (F.exp(F.avg("y")) - 1)).alias("hausse_reelle_pct")).toPandas().iloc[0]
        plan = agg._jdf.queryExecution().executedPlan().toString()
        nparts = df.rdd.getNumPartitions()
        df.unpersist(); bc.unpersist()
        return {"villes": clean(rows), "total": {k: (None if pd.isna(v) else float(v)) for k, v in tot.items()},
                "duree_s": round(time.time() - t0, 2), "partitions": nparts, "mode": "mapInPandas" if distribue else "driver",
                "modele_xgb": "XGBoost scénario (monotone)" if choc else "XGBoost estimation",
                "plan": "\n".join(l[:160] for l in plan.splitlines()[:22])}

    # ------------------------------------------------------------------ estimations & clusters
    def estimations(self, ville=None, item=None):
        e, s = self.estim, self.silver_pd
        base = s[(s.region.isin(self.missing_regions)) & (s.annee == 2019)][["ville", "item", "prix"]]
        e22 = e[e.annee == 2022].merge(base, on=["ville", "item"])
        # mêmes définitions que le notebook (§ 6.5) : moyenne des hausses par matériau
        hausse = (e22.assign(h=100 * (e22.prix_estime / e22.prix - 1)).groupby(["region", "ville"]).h.mean()
                  .reset_index().sort_values("h", ascending=False))
        obs = s[~s.region.isin(self.missing_regions) & s.annee.isin([2019, 2022])].pivot_table(index=["ville", "item"], columns="annee", values="prix").dropna()
        ref = (100 * (obs[2022] / obs[2019] - 1)).mean()
        out = {"villes": [{"region": r.region, "ville": r.ville, "hausse_pct": r.h} for _, r in hausse.iterrows()],
               "hausse_moyenne_estimee": float(hausse.h.mean()), "hausse_observee_autres": float(ref),
               "regions": self.missing_regions}
        if ville:
            d = e[e.ville == ville]
            b = s[(s.ville == ville) & (s.annee == 2019)].set_index("item").prix
            t = d.pivot_table(index=["corps", "item"], columns="annee", values="prix_estime").reset_index()
            t["prix_2019"] = t.item.map(b)
            t["hausse_pct"] = 100 * (t[2022] / t.prix_2019 - 1)
            t.columns = [str(c) for c in t.columns]
            out["detail"] = clean(t.sort_values("hausse_pct", ascending=False))
        return out

    def zones(self):
        cl = self.clusters.copy()
        cols = [f"infl_corps_{i}" for i in range(len(self.corps_list))]
        cl["inflation_moy_pct"] = 100 * (np.exp(cl[cols].mean(axis=1)) - 1)
        cl["niveau_pct"] = 100 * (np.exp(cl.niveau_prix) - 1)
        prof = []
        for k, g in cl.groupby("cluster"):
            prof.append({"cluster": int(k), "nb": int(len(g)), "niveau_pct": float(g.niveau_pct.mean()),
                         "inflation_pct": float(g.inflation_moy_pct.mean()), "volatilite": float(g.volatilite.mean()),
                         "corps": [{"corps": c, "pct": float(100 * (math.exp(g[col].mean()) - 1))} for c, col in zip(self.corps_list, cols)],
                         "villes": sorted(g.ville.tolist())})
        pts = cl[["ville", "region", "cluster", "niveau_pct", "inflation_moy_pct", "volatilite"]]
        return {"profils": prof, "points": clean(pts)}
