import redis
import requests
import time
from pymongo import MongoClient
from cassandra.cluster import Cluster
from neo4j import GraphDatabase
from datetime import datetime

# conexão redis
redis_client = redis.Redis(host='localhost', port=6379, decode_responses=True)

# conexão MongoDB
mongo_client = MongoClient("mongodb://localhost:27017/")
mongo_db = mongo_client["market_db"]
mongo_collection = mongo_db["cotacoes"]

# conexão cassandra
try:
    cluster = Cluster(["localhost"])
    cassandra_session = cluster.connect()

    cassandra_session.execute("""
    CREATE KEYSPACE IF NOT EXISTS market
    WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}
    """)

    cassandra_session.set_keyspace("market")

    cassandra_session.execute("""
    CREATE TABLE IF NOT EXISTS historico_precos (
        moeda text,
        data_coleta timestamp,
        valor double,
        PRIMARY KEY (moeda, data_coleta)
    ) WITH CLUSTERING ORDER BY (data_coleta DESC);
    """)

    print("[CASSANDRA] Conectado e estrutura criada.")

except Exception as e:
    print("[CASSANDRA] Erro ao conectar:", e)

# conexão neo4j
try:
    driver = GraphDatabase.driver(
        "bolt://localhost:7687",
        auth=("neo4j", "password")
    )
    print("[NEO4J] Conectado com sucesso.")
except Exception as e:
    print("[NEO4J] Erro ao conectar:", e)

with driver.session() as neo_session:
    result = neo_session.run("RETURN 'Neo4j funcionando!' AS msg")
    for record in result:
        print(record["msg"])

#api para requests
API_URL = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT"
CACHE_KEY = "BTCUSDT_PRECO"
TTL = 10

##investidores ficticios gerados
investidores = ["Alice", "Bob", "Carlos"]
moeda = "BTCUSDT"

with driver.session() as neo_session:
    
    # cria o nó da moeda
    neo_session.run(
        "MERGE (m:Moeda {nome: $moeda})",
        moeda=moeda
    )

    # cria investidores e relacionamento
    for nome in investidores:
        neo_session.run(
            """
            MERGE (i:Investidor {nome: $nome})
            WITH i
            MATCH (m:Moeda {nome: $moeda})
            MERGE (i)-[:ACOMPANHA]->(m)
            """,
            nome=nome,
            moeda=moeda
        )

print("[NEO4J] Investidores configurados.")

preco_anterior = None

#sessão while para loop
while True:

    print("\n==============================")
    print("[SISTEMA] Nova consulta iniciada")
    print("==============================")
    print("[API] Preparando consulta do preço do Bitcoin")

    try:
        preco_cache = redis_client.get(CACHE_KEY)
    except Exception as e:
        print("[REDIS] Erro ao consultar cache:", e)
        preco_cache = None

    if preco_cache:
        print(f"[REDIS] Cache HIT → preço: {preco_cache}")

    else:
        print("[REDIS] Cache MISS → consultando API...")

        try:
            response = requests.get(API_URL, timeout=5)
            data = response.json()
        except Exception as e:
            print("[API] Erro ao consultar Binance:", e)
            time.sleep(5)
            continue

        preco = float(data["price"])

        if preco_anterior is not None:

            if preco > preco_anterior:
                print(f"[VOLATILIDADE] 🟢 Subiu → {preco}")

            elif preco < preco_anterior:
                print(f"[VOLATILIDADE] 🔴 Caiu → {preco}")

            else:
                print(f"[VOLATILIDADE] ⚪ Estável → {preco}")

        preco_anterior = preco

        redis_client.setex(CACHE_KEY, TTL, str(preco))

        print(f"[API] Preço obtido: {preco}")

        payload = {
            "moeda": data["symbol"],
            "valor": float(preco),
            "data_coleta": datetime.now()
        }

        try:
            mongo_collection.insert_one(payload)
            print("[MONGO] Payload salvo no Data Lake")
        except Exception as e:
            print("[MONGO] Erro ao salvar:", e)

        try:
            cassandra_session.execute(
                """
                INSERT INTO historico_precos (moeda, data_coleta, valor)
                VALUES (%s, %s, %s)
                """,
                ("BTCUSDT", datetime.now(), float(preco))
            )
            print("[CASSANDRA] Preço salvo na série temporal.")
        except Exception as e:
            print("[CASSANDRA] Erro ao salvar:", e)

        try:
            with driver.session() as neo_session:

                result = neo_session.run(
                    """
                    MATCH (i:Investidor)-[:ACOMPANHA]->(m:Moeda {nome: $moeda})
                    RETURN i.nome AS nome
                    """,
                    moeda="BTCUSDT"
                )

                investidores = [record["nome"] for record in result]

                print(f"[NEO4J] Notificando investidores: {', '.join(investidores)}")

        except Exception as e:
            print("[NEO4J] Erro:", e)

    time.sleep(5)