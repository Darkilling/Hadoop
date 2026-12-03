import json
import os
import time
import urllib.request
from datetime import datetime, timezone
from kafka import KafkaProducer

API_URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
BOOTSTRAP_SERVERS = [
    s.strip()
    for s in os.getenv("KAFKA_BOOTSTRAP_SERVERS", "172.27.1.16:9092").split(",")
    if s.strip()
]
TOPIC = "bicing_saturacion_Darkilling"
INTERVALO_SEGUNDOS = 15


def obtener_estaciones(url: str) -> list[dict]:
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=15) as resp:
        payload = json.loads(resp.read().decode("utf-8"))

    estaciones = payload.get("data", {}).get("stations", [])
    fecha_consulta = datetime.now(timezone.utc).isoformat()

    registros = []
    for st in estaciones:
        station_id = st.get("station_id")
        if station_id is None:
            continue
        registros.append({
            "station_id": str(station_id),
            "num_bikes_available": int(st.get("num_bikes_available", 0)),
            "num_docks_available": int(st.get("num_docks_available", 0)),
            "last_reported": int(st.get("last_reported", 0)),
            "fecha_consulta_utc": fecha_consulta,
        })
    return registros


def main() -> None:
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
        acks="all",
        retries=3,
        request_timeout_ms=20000,
        metadata_max_age_ms=10000,
    )

    ciclo = 0
    print(
        f"Iniciando productor hacia '{TOPIC}' via {BOOTSTRAP_SERVERS} "
        f"cada {INTERVALO_SEGUNDOS}s. Ctrl+C para detener."
    )
    try:
        while True:
            ciclo += 1
            estaciones = obtener_estaciones(API_URL)
            enviados = 0
            ultima_meta = None

            for reg in estaciones:
                future = producer.send(TOPIC, key=reg["station_id"], value=reg)
                record_metadata = future.get(timeout=20)
                ultima_meta = record_metadata
                enviados += 1

            producer.flush()
            if ultima_meta is not None:
                print(
                    f"[Ciclo {ciclo}] Publicadas {enviados} estaciones en '{ultima_meta.topic}' "
                    f"| última partición={ultima_meta.partition}, último offset={ultima_meta.offset}"
                )
            else:
                print(f"[Ciclo {ciclo}] No se recibieron estaciones en esta consulta.")

            time.sleep(INTERVALO_SEGUNDOS)
    except KeyboardInterrupt:
        print("\nDeteniendo productor...")
    finally:
        producer.flush(timeout=10)
        producer.close()


if __name__ == "__main__":
    main()
