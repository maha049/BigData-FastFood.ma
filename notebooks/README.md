# Notebooks Jupyter

Le conteneur `jupyter` expose Jupyter Lab sur <http://localhost:8888> (sans token).

Le répertoire de travail est `/opt/workspace` ; il contient :

- `scripts/` : les scripts PySpark des Parties 1 à 4 (également exécutables via
  `spark-submit`) ;
- `data/` : `restaurants.json` et `orders_history.jsonl` ;
- `notebooks/` : ce dossier, pour vos propres notebooks.

## Créer un notebook

Dans Jupyter Lab, créez un notebook Python et utilisez :

```python
import os, sys
sys.path.insert(0, "/opt/workspace/scripts")
from common import build_spark

spark = build_spark("FastFood-Notebook")
spark.version
```

La session se connecte automatiquement au master `spark://spark-master:7077`
(variable `SPARK_MASTER_URL`).

## Alternative : exécuter les scripts

Les scripts sont conçus pour être lancés en mode batch :

```bash
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 /opt/workspace/scripts/partie2_rdd.py
```

Ils sont volontairement autonomes (pas de dépendance à un état de notebook) et
peuvent aussi être copiés dans une cellule Jupyter pour une démonstration.
