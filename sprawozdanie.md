# Sprawozdanie z projektu  
**Czat z filtrowaniem przekleństw w czasie rzeczywistym**  
Autorzy: **Filip Borucki 193489, Jędrzej Borkowski 188943**

---

## Wstęp
Celem projektu było stworzenie systemu czatu działającego w czasie rzeczywistym, w którym wiadomości przesyłane przez użytkowników są filtrowane i wulgaryzmy zostają zastąpione gwiazdkami.  
Do realizacji tego celu wykorzystano następujące technologie:
- **Apache Kafka** — system kolejkowania wiadomości,
- **Apache Spark Structured Streaming** — przetwarzanie strumieniowe i filtracja słów,
- **FastAPI + WebSocket** — obsługa połączeń użytkowników,
- **Docker Compose** — uruchomienie wszystkich komponentów.
- **Tailscale** — VPN do łączenia się z urządzeniami w innych sieciach.

---

## Struktura projektu
Projekt składa się z następujących plików i katalogów:
- **docker-compose.yml** — uruchamia wszystkie usługi (Kafka, Spark, Gateway),
- **Dockerfile** — opis budowy obrazów dla Sparka i Gatewaya,
- **banned_words.txt** — lista słów do ocenzurowania,
- **gateway/app.py** — serwer FastAPI obsługujący WebSockety i komunikację z Kafką,
- **chat-filter/profanity_stream.py** — kod filtra w Spark Structured Streaming,
- **client/** — klient czatu,
- **README.md** — instrukcja uruchomienia.

---

## Opis działania plików

### docker-compose.yml
Plik `docker-compose.yml` odpowiada za uruchomienie wszystkich elementów systemu w kontenerach.  
Określa on, jakie usługi mają się uruchomić (np. Kafka, Spark, Gateway) oraz jakie mają między sobą połączenia.  
Dzięki temu jednym poleceniem można wystartować cały system.

```yaml
profanity-filter:
  build:
    context: .
    target: filter
  environment:
    KAFKA_BOOTSTRAP_SERVERS: kafka:9092
    INPUT_TOPIC: chat-messages
    OUTPUT_TOPIC: chat-messages-clean
    CHECKPOINT_DIR: /chkpt
    BANNED_WORDS_FILE: /app/banned_words.txt
```

Fragment przedstawia konfigurację usługi filtra. Spark pobiera wiadomości z tematu
`chat-messages`, filtruje je, a następnie zapisuje wynik w `chat-messages-clean`.
Plik `banned_words.txt` zawiera listę słów zakazanych. Ładowane są one podczas uruchomienia profanity_stream.py, a wiadomości filtrowane są w funkcji clean_and_flag, która flaguje oraz cenzuruje ofensywne.

---

### Dockerfile
Plik `Dockerfile` opisuje, jak mają zostać zbudowane obrazy dla poszczególnych komponentów.  
W projekcie istnieją dwa główne obrazy: jeden dla filtra (Spark), a drugi dla gatewaya (FastAPI).

```dockerfile
FROM python:3.11-slim AS gateway
WORKDIR /app
COPY gateway/requirements.txt .
RUN pip install -r requirements.txt
COPY gateway/ .
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8000"]
```

Powyższy fragment pokazuje część budującą obraz dla gatewaya. Instalowane są wymagane paczki
(`fastapi`, `uvicorn`, `aiokafka`), a następnie uruchamiany jest serwer FastAPI.

---

### banned_words.txt
Plik `banned_words.txt` zawiera listę słów, które mają być filtrowane.  
Można go łatwo edytować bez zmiany kodu.

```
hell
damn
idiot
```

Podczas działania programu Spark odczytuje zawartość tego pliku i wykorzystuje go do cenzurowania wiadomości.

---

### gateway/app.py
Plik `app.py` zawiera kod serwera FastAPI, który obsługuje komunikację użytkowników przez WebSocket.  
Odpowiada on za wysyłanie wiadomości do Kafki oraz odbieranie przefiltrowanych wiadomości i rozsyłanie ich wszystkim klientom.
GUI otwiera połączenie WebSocket z serwerem za pomocą biblioteki websocket. Wiadomości są przesyłane w formacie JSON zawierającym treść oraz nick. Są one również walidowane, a w przypadku niepoprawnego formatu wysyłana jest cała treść a nick dopisywany do niej to "anon".

**Obsługa wiadomości od użytkowników:**
```python
@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        while True:
            msg = await ws.receive_text()
            await producer.send_and_wait(INPUT_TOPIC, msg.encode("utf-8"))
```

Tutaj użytkownik łączy się z serwerem, a każda wpisana wiadomość zostaje przesłana do Kafki
do tematu `chat-messages`.

**Odbieranie przefiltrowanych wiadomości:**
```python
async def consume_loop():
    consumer = AIOKafkaConsumer(
        OUTPUT_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=GROUP_ID,
        auto_offset_reset="latest",
    )
    await consumer.start()
    async for msg in consumer:
        data = json.loads(msg.value.decode("utf-8"))
        for ws in clients:
            await ws.send_json(data)
```

Ten fragment pokazuje konsumenta Kafki. Odbiera on przefiltrowane wiadomości z tematu
`chat-messages-clean` i wysyła je do wszystkich podłączonych użytkowników czatu.

---

### chat-filter/profanity_stream.py
Plik `profanity_stream.py` zawiera logikę Sparka odpowiedzialną za filtrowanie słów.  
Spark odbiera wiadomości z Kafki, sprawdza je z listą zakazanych słów i zapisuje wynik w osobnym temacie.

```python
def clean_and_flag(s: str):
    banned = ["hell", "damn", "idiot"]
    txt, found = s, False
    for w in banned:
        if w in txt.lower():
            found = True
            txt = txt.replace(w, "*" * len(w))
    return (txt, found)
```

Funkcja `clean_and_flag` sprawdza, czy wiadomość zawiera słowa z listy zakazanych,
zamienia je na gwiazdki i ustawia flagę informującą, że wiadomość zawierała wulgaryzm.

Przykład: `"hello damn world"` → `"hello **** world"`.

---

## Działanie systemu
Cały proces wygląda następująco:
1. Użytkownik wysyła wiadomość przez klienta do serwera Gateway (WebSocket),
2. Gateway przesyła ją do Kafki (temat `chat-messages`),
3. Spark odbiera wiadomość, filtruje i zapisuje efekt do `chat-messages-clean`,
4. Gateway nasłuchuje tego tematu i rozsyła wiadomości do wszystkich użytkowników.

Przy zerwaniu połączenia klient otrzyma odpowiednie zdarzenie, po którym następuje próba ponownego połączenia (po 2 sekundach).

---

## Przykład działania systemu

### GUI czatu
![GUI czatu](/img/gui.png)

Na powyższym zrzucie ekranu widoczny jest klient czatu z dwoma użytkownikami
(`user1` i `user2`). Widać, że zwykłe wiadomości przechodzą bez zmian, a słowa z listy zakazanych
(np. `idiot`, `beast`) są maskowane gwiazdkami.

### Logi JSON
![Logi JSON](/img/logi.png)

Na zrzucie logów widać rekordy JSON emitowane po filtrze (Spark):
- `nick` — nadawca,
- `original` — oryginalna treść,
- `cleaned` — treść po maskowaniu,
- `is_offensive` — flaga, czy wykryto zakazane słowo jako osobny wyraz.

Na przykład: wiadomość `idiot (idio t)` zostaje zamaskowana do `***** (idio t)` i oznaczona jako obraźliwa,
natomiast długi ciąg zawierający `...didiot` pozostaje bez zmiany, gdyż zakazane słowo nie wystąpiło jako oddzielny wyraz.

---

## Podsumowanie
Projekt pokazał, jak połączyć Kafkę, Sparka i FastAPI w jeden system.  
Dzięki temu nauczyliśmy się:
- korzystać z Kafki do przesyłania wiadomości,
- filtrować dane w czasie rzeczywistym za pomocą Sparka,
- obsługiwać połączenia WebSocket w FastAPI.
