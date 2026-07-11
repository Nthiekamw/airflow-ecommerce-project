"""
Script appelé par Jenkins (stage "Verify MongoDB") pour vérifier qu'un
document a bien été inséré dans la collection sales_metrics après
le déclenchement du DAG.
"""
import os
import sys
import time

from pymongo import MongoClient

MONGO_URI = os.environ.get("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB = "ecommerce_analytics"
MONGO_COLLECTION = "sales_metrics"


def wait_for_recent_document(timeout_seconds=120, poll_seconds=5):
    client = MongoClient(MONGO_URI)
    collection = client[MONGO_DB][MONGO_COLLECTION]

    waited = 0
    while waited < timeout_seconds:
        doc = collection.find_one(sort=[("_id", -1)])
        if doc is not None:
            print(f"Document trouvé : execution_date={doc.get('execution_date')}, "
                  f"status={doc.get('status')}")
            return doc
        print("Aucun document trouvé pour le moment, nouvelle tentative...")
        time.sleep(poll_seconds)
        waited += poll_seconds

    return None


if __name__ == "__main__":
    document = wait_for_recent_document()
    if document is None:
        print("ECHEC : aucun document trouvé dans MongoDB.")
        sys.exit(1)
    print("OK : la collection sales_metrics contient bien des données.")
    sys.exit(0)
