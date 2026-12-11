# -*- coding: utf-8 -*-
"""
Twitch Clipper Bot: управление конвейером (запись -> чат -> транскрипция ->
скоринг LLM -> нарезка клипов -> отправка в Telegram -> уборка) через Telegram.

Запуск:
    python twitch_telegram_bot.py            # режим бота
    python twitch_telegram_bot.py --console  # прежний консольный режим
    python twitch_telegram_bot.py --console --test  # тест на готовом MKV в work_dir

Доступ: только Telegram ID из CONFIG["allowed_ids"].
Если список пуст — бот при /start пришлёт ваш ID, чтобы вы вписали его в CONFIG.
"""

import os
import re
import sys
import glob
import time
import json
import signal
import queue
import shutil
import ssl
import socket
import threading
import subprocess
import collections
import logging
from datetime import datetime

import requests
import telebot
from telebot import types

try:
    from openai import OpenAI
    OPENAI_OK = True
except ImportError:
    OPENAI_OK = False

# ============================== CONFIG ==============================
CONFIG = {
    # --- Telegram ---
    "telegram_token": "",        # токен от @BotFather
    "allowed_ids": [],           # Telegram ID пользователей, которым разрешён доступ
    "delete_after_send": True,   # удалять клипы после успешной отправки
    "keep_oversized": True,      # клипы >50 МБ не отправляются и НЕ удаляются

    "channel": "mellstroy",      # канал по умолчанию
    "work_dir": "work",
    "clip_dir": "clips",

    # Ожидание стрима
    "wait_for_stream": True,
    "poll_interval": 60,

    # Чат: окно 10 с, z-score порог, мин. сообщений во всплеске
    "chat_window": 10.0,
    "chat_z_threshold": 3.0,
    "chat_min_msgs": 8,
    "chat_merge_gap": 90.0,
    "chat_pad": 20.0,
    "chat_idle_ping": 120.0,
    "chat_reconnect_delay": 15.0,

    # Транскрипция (Whisper через ProxyAPI)
    "groq_api_key": "",          # ключ ProxyAPI
    "groq_url": "https://api.proxyapi.ru/v1/audio/transcriptions",
    "groq_model": "openai/whisper-large-v3-turbo",
    "audio_chunk_sec": 2400,

    # LLM-скоринг (DeepSeek через ProxyAPI)
    "llm_api_key": "",
    "llm_api_env": "PROXYAPI_KEY",
    "llm_base_url": "https://api.proxyapi.ru/v1",
    "llm_model": "deepseek-v4-flash",
    "llm_fragment_sec": 120.0,
    "llm_score_threshold": 7.0,
    "llm_pad": 25.0,
    "llm_max_chars": 6000,
    "llm_retries": 2,
}

GQL_URL = "https://gql.twitch.tv/gql"
GQL_CLIENT_ID = "kimne78kx3ncx6brgo4mv6wki5h1ko"
MAX_TG_FILE = 49 * 1024 * 1024  # запас под лимит Telegram 50 МБ

# ============================ ЛОГИРОВАНИЕ ============================
os.system("")

def _c(code, text):
    return "\033[" + code + "m" + text + "\033[0m"

_TECH = ("[streamlink]", "[чат]", "[groq]", "[LLM]", "[ffmpeg]", "[бот]", "[уборка]")
_KEY = ("СТРИМ НАЧАЛСЯ", "СТРИМ ЗАВЕРШЁН", "ЭТАП", "ИТОГ", "ГОТОВО",
        "Запись завершена", "Запись не удалась", "Клип ")

def _pick_color(msg, level):
    if level >= logging.ERROR:
        return "91"
    if level >= logging.WARNING:
        return "93"
    if msg.startswith(_TECH):
        return "94"
    if any(k in msg for k in _KEY):
        return "91"
    return "97"

class _ColorFormatter(logging.Formatter):
    def __init__(self):
        super().__init__("%(asctime)s | %(levelname)-7s | %(message)s",
                         datefmt="%H:%M:%S")
    def format(self, record):
        msg = record.getMessage()
        record.msg = _c(_pick_color(msg, record.levelno), msg)
        record.args = ()
        return super().format(record)

_handler = logging.StreamHandler(sys.stdout)
_handler.setFormatter(_ColorFormatter())
log = logging.getLogger("clipper")
log.setLevel(logging.INFO)
log.addHandler(_handler)
log.propagate = False

def stage(msg):
    log.info("=" * 60)
    log.info(msg)

def info(msg, *a):
    log.info(msg, *a)

def warn(msg, *a):
    log.warning(msg, *a)

def error(msg, *a):
    log.error(msg, *a)

def success(msg, *a):
    log.info(msg, *a)

# ====================== TELEGRAM NOTIFY BRIDGE ======================
tg_queue = queue.Queue()
OWNER = {"chat_id": None}     # куда слать события (заполняется после /run)
BOT = {"instance": None}

def tg_notify(text):
    """Ставит сообщение в очередь для отправки владельцу (не блокирует конвейер)."""
    if OWNER["chat_id"] is not None:
        tg_queue.put(str(text)[:3500])

def tg_sender_worker():
    while True:
        text = tg_queue.get()
        if text is None:
            break
        try:
            BOT["instance"].send_message(OWNER["chat_id"], text)
        except Exception as e:
            log.warning("[бот] Не удалось отправить сообщение: %s", e)

class _TGHandler(logging.Handler):
    """Пересылает ключевые события и предупреждения в Telegram."""
    def emit(self, record):
        try:
            msg = record.getMessage()
            if record.levelno >= logging.WARNING or any(k in msg for k in _KEY):
                lvl = "⚠️ " if record.levelno == logging.WARNING else \
                      ("❗ " if record.levelno >= logging.ERROR else "")
                tg_notify(lvl + msg[:1500])
        except Exception:
            pass

# ============================== SUBPROCESS ==============================

def run_cmd(cmd, **kw):
    kw.setdefault("encoding", "utf-8")
    kw.setdefault("errors", "replace")
    return subprocess.run(cmd, **kw)

# ============================== WAIT / RECORD ==============================

def gql_is_live(channel):
    q = {"query": '{ user(login: "%s") { stream { id title } } }' % channel}
    r = requests.post(
        GQL_URL, json=q,
        headers={"Client-ID": GQL_CLIENT_ID, "Content-Type": "application/json"},
        timeout=10,
    )
    r.raise_for_status()
    user = (r.json().get("data") or {}).get("user")
    if user is None:
        return False, "канал не найден — проверьте логин канала"
    s = user.get("stream")
    return (bool(s), (s.get("title") or "в эфире") if s else "оффлайн")

def streamlink_is_live(channel):
    out = run_cmd(["streamlink", "https://twitch.tv/%s" % channel, "--json"],
                  capture_output=True, timeout=30)
    try:
        data = json.loads(out.stdout or "{}")
    except json.JSONDecodeError:
        return False, "streamlink вернул не-JSON: %s" % ((out.stderr or out.stdout or "")[:150])
    if data.get("streams"):
        return True, "streamlink: потоки есть"
    msg = data.get("message") or data.get("error") or "причина не указана"
    if "offline" in msg.lower() or "not found" in msg.lower():
        return False, "streamlink: оффлайн (%s)" % msg.strip()[:120]
    return False, "streamlink: ошибка плагина (%s) — обновите: pip install -U streamlink" % msg.strip()[:120]

def wait_for_stream(channel, interval, stop_event):
    info("Ждём выход в эфир twitch.tv/%s (опрос каждые %d с)", channel, interval)
    while not stop_event.is_set():
        try:
            try:
                live, reason = gql_is_live(channel)
            except Exception as e:
                warn("GQL недоступен (%s), переключаюсь на streamlink", e)
                live, reason = streamlink_is_live(channel)
            if live:
                success("СТРИМ НАЧАЛСЯ! (%s)", reason)
                return True
            info("Оффлайн (%s), следующая проверка через %d с", reason, interval)
        except Exception as e:
            error("Ошибка проверки онлайна: %r", e)
        # спим мелкими шагами, чтобы реагировать на /stop
        for _ in range(int(interval)):
            if stop_event.is_set():
                return False
            time.sleep(1)
    return False

def _fix_mkv_index(src):
    fixed = src.replace(".mkv", "_fixed.mkv")
    r = run_cmd(["ffmpeg", "-y", "-i", src, "-c", "copy", fixed],
                capture_output=True)
    if r.returncode == 0 and os.path.exists(fixed) and os.path.getsize(fixed) > 0:
        info("Индекс восстановлен: %s", os.path.basename(fixed))
        return fixed
    warn("Ремюкс не удался, работаю с исходным файлом как есть")
    return src

def record_stream(channel, out_path, stop_event, finish_event, max_attempts=10):
    """Пишет стрим через streamlink. Возвращает (путь, длительность)."""
    stage("ЭТАП 1: Запись стрима twitch.tv/%s" % channel)
    info("Файл записи: %s", out_path)

    run_cmd(["taskkill", "/F", "/IM", "streamlink.exe"], capture_output=True)

    cmd = [
        "streamlink", "https://twitch.tv/%s" % channel, "best",
        "--output", out_path,
        "--retry-open", "200",
        "--retry-streams", "30",
        "--retry-max", "200",
        "--stream-timeout", "60",
    ]

    link_log = out_path.replace(".mkv", "_streamlink.log")
    t0 = time.time()
    proc = None

    for attempt in range(1, max_attempts + 1):
        if stop_event.is_set() or finish_event.is_set():
            break
        info("Попытка записи %d/%d", attempt, max_attempts)
        with open(link_log, "w", encoding="utf-8", errors="replace") as lf:
            proc = subprocess.Popen(cmd, stdout=lf, stderr=subprocess.STDOUT,
                                    stdin=subprocess.DEVNULL)
            info("streamlink запущен, PID %d, лог: %s", proc.pid, link_log)

        t_start = time.time()
        last_size = -1.0
        last_progress = time.time()
        min_shown = -1
        stalled = False
        try:
            while proc.poll() is None and not stop_event.is_set() and not finish_event.is_set():
                time.sleep(5.0)
                size = os.path.getsize(out_path) / 1e6 if os.path.exists(out_path) else 0.0
                if size > last_size:
                    last_size = size
                    last_progress = time.time()
                minutes = int((time.time() - t_start) / 60)
                if minutes > min_shown:
                    min_shown = minutes
                    info("Пишем уже %d мин... (%.0f МБ)", minutes, size)
                if size < 1.0 and time.time() - last_progress > 180:
                    stalled = True
                    break
                if size >= 1.0 and time.time() - last_progress > 120:
                    stalled = True
                    break
        except KeyboardInterrupt:
            finish_event.set()
            warn("Остановка записи по Ctrl+C")

        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()

        if finish_event.is_set():
            warn("Получен /finish — останавливаю запись и перехожу к нарезке")
            break
        if stop_event.is_set():
            warn("Получен /stop — прерываю всё")
            break
        if stalled:
            try:
                with open(link_log, encoding="utf-8", errors="replace") as lf:
                    tail = [l.rstrip() for l in lf if l.strip()][-5:]
                for l in tail:
                    info("[streamlink] %s", l)
            except OSError:
                pass
            warn("Запись не двигается — перезапуск через 15 с (попытка %d)", attempt + 1)
            time.sleep(15)
            continue
        if os.path.exists(out_path) and os.path.getsize(out_path) >= 1_000_000:
            success("СТРИМ ЗАВЕРШЁН (streamlink дошёл до конца эфира)")
            break
        warn("streamlink завершился без данных — повторная попытка через 15 с")
        time.sleep(15)

    dur = time.time() - t0
    if not os.path.exists(out_path) or os.path.getsize(out_path) < 1_000_000:
        error("Запись не удалась: файл пуст или слишком мал (код выхода streamlink: %s)",
              proc.returncode if proc else "нет процесса")
        return None, 0

    src = _fix_mkv_index(out_path)
    success("Запись завершена: %.1f мин, %.1f МБ", dur / 60, os.path.getsize(src) / 1e6)
    return src, dur

# ============================== CHAT ==============================

def chat_logger(channel, path, q, stop):
    info("[чат] Подключаюсь к чату twitch.tv/%s", channel)
    t0 = time.time()
    attempt = 0
    while not stop.is_set():
        attempt += 1
        info("[чат] Попытка подключения %d", attempt)
        try:
            sock = socket.create_connection(("irc.chat.twitch.tv", 6697), timeout=15)  # 6697 = IRC over TLS
            sock.settimeout(5.0)
            ctx = ssl.create_default_context()
            wsock = ctx.wrap_socket(sock, server_hostname="irc.chat.twitch.tv")
            wsock.settimeout(1.0)
        except Exception as e:
            warn("[чат] Не удалось подключиться: %s. Повтор через %d с.",
                 e, int(CONFIG["chat_reconnect_delay"]))
            time.sleep(CONFIG["chat_reconnect_delay"])
            continue

        info("[чат] Подключено, лог чата: %s", path)
        try:
            wsock.sendall(b"PASS SCHMOOPIIE\r\n")
            wsock.sendall(b"NICK justinfan12345\r\n")
            wsock.sendall(b"CAP REQ :twitch.tv/tags\r\n")
            wsock.sendall(("JOIN #%s\r\n" % channel).encode())
        except Exception as e:
            warn("[чат] Рукопожатие не прошло: %s", e)
            try:
                wsock.close()
            except OSError:
                pass
            time.sleep(CONFIG["chat_reconnect_delay"])
            continue

        buf = b""
        last_traffic = time.time()
        fw = None
        try:
            fw = open(path, "a", encoding="utf-8")
            while not stop.is_set():
                try:
                    data = wsock.recv(4096)
                    if not data:
                        raise ConnectionError("соединение закрыто сервером")
                    buf += data
                    last_traffic = time.time()
                except socket.timeout:
                    data = b""
                now = time.time()
                if now - last_traffic > CONFIG["chat_idle_ping"]:
                    try:
                        wsock.sendall(b"PING :tmi.twitch.tv\r\n")
                        last_traffic = now
                        warn("[чат] Тишина %.0f с — отправлен свой PING",
                             CONFIG["chat_idle_ping"])
                    except OSError:
                        raise ConnectionError("сокет умер при отправке PING")
                if now - last_traffic > CONFIG["chat_idle_ping"] * 3:
                    raise ConnectionError("нет ответа на PING — переподключаюсь")
                if b"\r\n" in buf:
                    lines = buf.split(b"\r\n")
                    buf = lines.pop()
                    for raw in lines:
                        line = raw.decode("utf-8", errors="replace").strip()
                        if not line:
                            continue
                        if line.startswith("PING"):
                            wsock.sendall(b"PONG :tmi.twitch.tv\r\n")
                            continue
                        m = re.search(r"PRIVMSG #\S+ :(.+)$", line)
                        if m:
                            fw.write("%.1f\t%s\n" % (time.time() - t0, m.group(1)))
                            q.put(time.time() - t0)
                    fw.flush()
        except ConnectionError as e:
            warn("[чат] Соединение прервано: %s. Переподключение через %d с.",
                 e, int(CONFIG["chat_reconnect_delay"]))
        except Exception as e:
            warn("[чат] Ошибка чтения чата: %s. Переподключение через %d с.",
                 e, int(CONFIG["chat_reconnect_delay"]))
        finally:
            if fw:
                fw.close()
                info("[чат] Лог закрыт")
            try:
                wsock.close()
            except OSError:
                pass
            if not stop.is_set():
                time.sleep(CONFIG["chat_reconnect_delay"])
    q.put(None)

def chat_spikes(chat_log_path, dur, window, z_thr, min_msgs, merge_gap, pad):
    """Возвращает список dicts: start, end, msgs."""
    stage("ЭТАП 2: Анализ чата")
    if not os.path.exists(chat_log_path):
        warn("Лог чата не найден — пропускаю.")
        return []
    stamps = []
    with open(chat_log_path, encoding="utf-8") as f:
        for line in f:
            try:
                t = float(line.split("\t", 1)[0])
                stamps.append(t)
            except ValueError:
                continue
    if not stamps:
        warn("В чате нет сообщений — всплесков нет.")
        return []
    n_bins = int(dur // window) + 1
    bins = collections.Counter((int(t // window)) for t in stamps)
    counts = [bins.get(i, 0) for i in range(n_bins)]
    mean = sum(counts) / len(counts)
    var = sum((c - mean) ** 2 for c in counts) / max(len(counts), 1)
    std = var ** 0.5
    hot = [i for i, c in enumerate(counts)
           if std > 0 and (c - mean) / std >= z_thr and c >= min_msgs]
    if not hot:
        info("Всплесков чата не найдено (среднее %.1f сообщ/окно, σ %.1f)", mean, std)
        return []
    info("Всплесков найдено: %d (среднее %.1f сообщ/окно, σ %.1f)", len(hot), mean, std)
    groups = [[hot[0]]]
    for i in hot[1:]:
        if i - groups[-1][-1] <= merge_gap / window:
            groups[-1].append(i)
        else:
            groups.append([i])
    spikes = []
    for g in groups:
        start = max(0, g[0] * window - pad)
        end = min(dur, (g[-1] + 1) * window + pad)
        spikes.append({"start": start, "end": end, "msgs": sum(counts[i] for i in g)})
        info("  пик: %.1f–%.1f мин (сообщений в пике: %d)", start / 60, end / 60, spikes[-1]["msgs"])
    return spikes

# ============================== TRANSCRIPTION ==============================

def extract_audio(src, out_prefix, chunk_sec):
    stage("ЭТАП 3: Подготовка аудио")
    info("Сжатие в opus mono 32k, куски по %d с", chunk_sec)
    out_dir = os.path.dirname(out_prefix) or "."
    base = os.path.basename(out_prefix)
    cmd = ["ffmpeg", "-y", "-i", src, "-vn", "-ac", "1", "-ar", "16000",
           "-b:a", "32k", "-f", "segment", "-segment_time", str(chunk_sec),
           "%s_chunk_%%03d.opus" % out_prefix]
    r = run_cmd(cmd, capture_output=True)
    if r.returncode != 0:
        error("ffmpeg (аудио) упал:\n%s", (r.stderr or "")[-800:])
        return []
    chunks = sorted(f for f in os.listdir(out_dir)
                    if f.startswith(base + "_chunk_") and f.endswith(".opus"))
    chunks = [os.path.join(out_dir, c) for c in chunks]
    for c in chunks:
        info("  %s (%.1f МБ)", os.path.basename(c), os.path.getsize(c) / 1e6)
    return chunks

def transcribe_chunk(chunk_path, offset, api_key):
    segs = []
    for attempt in range(1, 4):
        try:
            with open(chunk_path, "rb") as fh:
                r = requests.post(
                    CONFIG["groq_url"],
                    headers={"Authorization": "Bearer %s" % api_key},
                    files={"file": (os.path.basename(chunk_path), fh)},
                    data={"model": CONFIG["groq_model"],
                          "response_format": "verbose_json"},
                    timeout=600,
                )
            if r.status_code == 429:
                warn("[groq] Лимит (429), пауза 60 с, попытка %d/3", attempt)
                time.sleep(60)
                continue
            r.raise_for_status()
            data = r.json()
            for seg in data.get("segments", []):
                segs.append((seg["start"] + offset, seg["end"] + offset, seg["text"]))
            return segs
        except requests.RequestException as e:
            warn("[groq] Ошибка запроса (попытка %d/3): %s", attempt, e)
            time.sleep(10 * attempt)
    error("[groq] Не удалось транскрибировать %s — пропускаю кусок", chunk_path)
    return segs

def transcribe_all(chunks, dur):
    stage("ЭТАП 4: Транскрипция (Whisper через ProxyAPI)")
    if not CONFIG["groq_api_key"]:
        warn("groq_api_key не задан — транскрипция пропущена, LLM-этап отключён.")
        return []
    segments, offset = [], 0.0
    for i, c in enumerate(chunks, 1):
        info("[groq] Кусок %d/%d (%s)...", i, len(chunks), os.path.basename(c))
        segs = transcribe_chunk(c, offset, CONFIG["groq_api_key"])
        info("[groq] получено %d реплик", len(segs))
        segments.extend(segs)
        offset += CONFIG["audio_chunk_sec"]
    if segments:
        info("Всего реплик: %d, покрытие ~%.0f%% длительности",
             len(segments), 100 * min(segments[-1][1], dur) / max(dur, 1))
    return segments

# ============================== LLM SCORING ==============================

SYSTEM_PROMPT = (
    "Ты — редактор стрим-хайлайтов. Тебе дают фрагмент транскрипта стрима в формате "
    "[сек] текст. Оцени, есть ли здесь смешной, эмоциональный или запоминающийся "
    "момент (включая яркую реакцию стримера). Ответь СТРОГО одним JSON без пояснений: "
    '{\"score\": число 0-10, \"reason\": \"кратко почему\", \"quote\": \"самая яркая реплика или пусто\"}'
)

def score_fragments(segments, dur):
    stage("ЭТАП 5: Скоринг моментов (LLM: %s)" % CONFIG["llm_model"])
    if not OPENAI_OK:
        warn("Пакет openai не установлен (pip install openai) — LLM-этап пропущен.")
        return []
    api_key = (CONFIG.get("llm_api_key") or "").strip() \
        or os.environ.get(CONFIG["llm_api_env"], "").strip()
    if not api_key:
        warn("Ключ LLM не задан — этап пропущен.")
        return []
    try:
        client = OpenAI(api_key=api_key, base_url=CONFIG["llm_base_url"])
    except Exception as e:
        error("Не удалось инициализировать LLM-клиент: %s", e)
        return []

    frags = []
    t = 0.0
    while t < dur:
        frags.append((t, min(t + CONFIG["llm_fragment_sec"], dur)))
        t += CONFIG["llm_fragment_sec"]
    info("Фрагментов на оценку: %d (по %.0f с)", len(frags), CONFIG["llm_fragment_sec"])

    scored = []
    for i, (a, b) in enumerate(frags, 1):
        text = " ".join("[%d] %s" % (int(ts), tx) for ts, te, tx in segments if a <= ts < b)
        if not text.strip():
            continue
        text = text[:CONFIG["llm_max_chars"]]
        got = None
        for attempt in range(1, CONFIG["llm_retries"] + 2):
            try:
                resp = client.chat.completions.create(
                    model=CONFIG["llm_model"],
                    messages=[
                        {"role": "system", "content": SYSTEM_PROMPT},
                        {"role": "user", "content": text},
                    ],
                    temperature=0.2,
                    max_tokens=200,
                )
                content = (resp.choices[0].message.content or "").strip()
                m = re.search(r"\{.*\}", content, re.S)
                if not m:
                    raise ValueError("нет JSON в ответе: %r" % content[:120])
                j = json.loads(m.group(0))
                got = {"start": a, "end": b,
                       "score": float(j.get("score", 0)),
                       "reason": str(j.get("reason", "")),
                       "quote": str(j.get("quote", ""))}
                break
            except Exception as e:
                warn("[LLM] Попытка %d/%d, фрагмент %d: %s",
                     attempt, CONFIG["llm_retries"] + 1, i, e)
                time.sleep(2 * attempt)
        if got is None:
            warn("[LLM] Фрагмент %d так и не оценён — пропускаю", i)
            continue
        scored.append(got)
        if got["score"] >= CONFIG["llm_score_threshold"]:
            success("[LLM] фрагмент %d/%d: %.0f–%.0f мин | score %.1f | %s",
                    i, len(frags), a / 60, b / 60, got["score"], got["reason"])
        else:
            info("[LLM] фрагмент %d/%d: score %.1f", i, len(frags), got["score"])
    good = [s for s in scored if s["score"] >= CONFIG["llm_score_threshold"]]
    info("Прошло порог %.0f: %d из %d фрагментов",
         CONFIG["llm_score_threshold"], len(good), len(scored))
    return good

def merge_spikes(spikes):
    merged = []
    for s in sorted(spikes, key=lambda x: x[0] if isinstance(x, (list, tuple)) else x["start"]):
        a, b = (s[0], s[1]) if isinstance(s, (list, tuple)) else (s["start"], s["end"])
        if merged and a <= merged[-1]["end"] + 30:
            merged[-1]["end"] = max(merged[-1]["end"], b)
            merged[-1]["start"] = min(merged[-1]["start"], a)
        else:
            merged.append({"start": a, "end": b})
    return merged

# ============================== CUTTING ==============================

def cut_clips(src, ranges, out_dir, prefix):
    stage("ЭТАП 6: Нарезка клипов")
    os.makedirs(out_dir, exist_ok=True)
    paths = []
    for i, (a, b) in enumerate(ranges, 1):
        if b - a < 15:
            continue
        out = os.path.join(out_dir, "%s_%02d.mp4" % (prefix, i))
        info("Клип %02d: %.1f–%.1f мин -> %s", i, a / 60, b / 60, os.path.basename(out))
        r = run_cmd(["ffmpeg", "-y", "-ss", "%.2f" % a, "-to", "%.2f" % b,
                     "-i", src, "-c", "copy", out], capture_output=True)
        if r.returncode != 0:
            warn("ffmpeg упал на клипе %02d:\n%s", i, (r.stderr or "")[-500:])
        else:
            info("Готово: %s (%.1f МБ)", os.path.basename(out), os.path.getsize(out) / 1e6)
            paths.append(out)
    info("Итого клипов: %d", len(paths))
    return paths

# ============================== CLEANUP ==============================

def cleanup(work_dir, clip_dir, sent_clips, kept_clips):
    """Удаляет всё, что участвовало в создании клипов, плюс отправленные клипы."""
    stage("ЭТАП 8: Уборка")
    removed, failed = [], []
    # Важно: чанки аудио лежат прямо в work_dir (work/aud_chunk_XXX.opus),
    # а не в подпапке aud/ — покрываем оба варианта.
    patterns = [
        "stream_*.mkv", "*_fixed.mkv", "chat_*.log", "*_streamlink.log",
        "aud_chunk_*.opus",
        os.path.join("aud", "*_chunk_*.opus"),
    ]
    for pat in patterns:
        full = pat if os.path.isabs(pat) else os.path.join(work_dir, pat)
        for p in glob.glob(full):
            try:
                os.remove(p)
                removed.append(os.path.basename(p))
            except OSError as e:
                failed.append("%s (%s)" % (os.path.basename(p), e))
    # пустую папку aud тоже подчищаем
    aud_dir = os.path.join(work_dir, "aud")
    if os.path.isdir(aud_dir) and not os.listdir(aud_dir):
        try:
            os.rmdir(aud_dir)
        except OSError:
            pass
    for p in sent_clips:
        try:
            os.remove(p)
            removed.append(os.path.basename(p))
        except OSError as e:
            failed.append("%s (%s)" % (os.path.basename(p), e))
    if removed:
        info("[уборка] Удалено файлов: %d", len(removed))
    if kept_clips:
        info("[уборка] Оставлены (не влезли в Telegram): %s",
             ", ".join(os.path.basename(k) for k in kept_clips))
    if failed:
        warn("[уборка] Не удалось удалить: %s", "; ".join(failed))
    if not removed and not kept_clips and not failed:
        info("[уборка] Убирать нечего")

# ============================== PIPELINE ==============================

STATE = {
    "thread": None,
    "stop": threading.Event(),
    "finish": threading.Event(),
    "channel": None,
    "status": "простаивает",
    "lock": threading.Lock(),
}

def _fmt_ts(sec):
    return "%d:%02d" % (int(sec) // 60, int(sec) % 60)

def _clip_caption(idx, total, rng, hit_spikes, hit_llms):
    lines = ["🎬 Клип %d/%d · %s–%s" % (idx, total, _fmt_ts(rng[0]), _fmt_ts(rng[1]))]
    if hit_spikes:
        top = max(hit_spikes, key=lambda s: s["msgs"])
        lines.append("💬 Всплеск в чате: %d сообщений в пике — зрители активно реагировали"
                     % top["msgs"])
    if hit_llms:
        best = max(hit_llms, key=lambda s: s["score"])
        if best.get("reason"):
            lines.append("🧠 Реакция стримера (оценка %.1f/10): %s" % (best["score"], best["reason"]))
        if best.get("quote"):
            lines.append('📌 Яркая реплика: «%s»' % best["quote"][:200])
    if len(lines) == 1:
        lines.append("Интересный момент по совокупности сигналов")
    return "\n".join(lines)[:1000]

def pipeline_run(channel):
    OWNER["chat_id"] = STATE["owner_chat_id"]
    ok_finish = False
    try:
        STATE["status"] = "ожидание стрима"
        if CONFIG["wait_for_stream"]:
            if not wait_for_stream(channel, CONFIG["poll_interval"], STATE["stop"]):
                if STATE["stop"].is_set():
                    warn("Конвейер остановлен до начала записи")
                    return

        stamp = datetime.now().strftime("%Y%m%d_%H%M")
        out_path = os.path.join(CONFIG["work_dir"], "stream_%s.mkv" % stamp)
        chat_log = os.path.join(CONFIG["work_dir"], "chat_%s.log" % stamp)

        q = queue.Queue()
        chat_thread = threading.Thread(target=chat_logger,
                                       args=(channel, chat_log, q, STATE["stop"]),
                                       daemon=True)
        chat_thread.start()
        try:
            src, dur = record_stream(channel, out_path, STATE["stop"], STATE["finish"])
        finally:
            STATE["stop"].set()
            chat_thread.join(timeout=10)
            info("[чат] Поток чата остановлен")
        if not src:
            error("Запись не удалась — выходим.")
            cleanup(CONFIG["work_dir"], CONFIG["clip_dir"], [], [])
            tg_notify("❌ Запись не удалась, рабочие файлы подчищены.")
            return

        STATE["status"] = "анализ чата"
        spikes = chat_spikes(chat_log, dur,
                             CONFIG["chat_window"], CONFIG["chat_z_threshold"],
                             CONFIG["chat_min_msgs"], CONFIG["chat_merge_gap"],
                             CONFIG["chat_pad"])
        STATE["status"] = "подготовка аудио"
        chunks = extract_audio(src, os.path.join(CONFIG["work_dir"], "aud"),
                               CONFIG["audio_chunk_sec"])
        STATE["status"] = "транскрипция"
        segments = transcribe_all(chunks, dur)
        STATE["status"] = "скоринг LLM"
        llm_hits = score_fragments(segments, dur)

        all_ranges = [(s["start"], s["end"]) for s in spikes] + \
                     [(max(0, s["start"] - CONFIG["llm_pad"]),
                       min(dur, s["end"] + CONFIG["llm_pad"])) for s in llm_hits]
        ranges = merge_spikes(all_ranges)
        if not ranges:
            warn("Моментов не найдено — клипы не нарезаны.")
            tg_notify("😕 Моментов не найдено — клипы не нарезаны.")
            cleanup(CONFIG["work_dir"], CONFIG["clip_dir"], [], [])
            tg_notify("🧹 Рабочие файлы удалены.")
            return

        STATE["status"] = "нарезка клипов"
        stage("ИТОГ: %d клипов" % len(ranges))
        clip_paths = cut_clips(src, ranges, CONFIG["clip_dir"], "clip")
        if not clip_paths:
            tg_notify("❌ Нарезка не дала клипов.")
            cleanup(CONFIG["work_dir"], CONFIG["clip_dir"], [], [])
            return

        # ---- отправка клипов с подписями ----
        STATE["status"] = "отправка клипов"
        sent, kept = [], []
        total = len(clip_paths)
        for idx, (path, (a, b)) in enumerate(zip(clip_paths, ranges), 1):
            if os.path.getsize(path) <= MAX_TG_FILE:
                cap = _clip_caption(idx, total, (a, b),
                                    [s for s in spikes if s["start"] < b and s["end"] > a],
                                    [h for h in llm_hits if h["start"] < b and h["end"] > a])
                try:
                    with open(path, "rb") as vid:
                        BOT["instance"].send_video(OWNER["chat_id"], vid, caption=cap,
                                                   supports_streaming=True)
                    sent.append(path)
                    info("Клип %d/%d отправлен", idx, total)
                except Exception as e:
                    warn("Не удалось отправить %s: %s", os.path.basename(path), e)
                    kept.append(path)
            else:
                kept.append(path)
                warn("Клип %02d больше 50 МБ — оставлен на диске: %s",
                     idx, path)

        if kept:
            tg_notify("📦 Не отправлено (%d шт., больше 50 МБ): %s" %
                      (len(kept), ", ".join(os.path.basename(k) for k in kept)))

        # ---- уборка ----
        STATE["status"] = "уборка"
        cleanup(CONFIG["work_dir"], CONFIG["clip_dir"], sent, kept)
        tg_notify("✅ Готово: отправлено %d клипов. 🧹 Рабочие файлы удалены." % len(sent))
        ok_finish = True
    except Exception as e:
        error("Конвейер упал: %r", e)
        tg_notify("❗ Конвейер упал: %s\n🧹 Пробую подчистить рабочие файлы." % e)
        try:
            cleanup(CONFIG["work_dir"], CONFIG["clip_dir"], [], [])
            tg_notify("🧹 Рабочие файлы удалены.")
        except Exception as e2:
            warn("[уборка] Аварийная уборка не удалась: %s", e2)
    finally:
        STATE["status"] = "простаивает"
        STATE["thread"] = None

def start_pipeline(channel, owner_chat_id):
    with STATE["lock"]:
        if STATE["thread"] and STATE["thread"].is_alive():
            return False, "конвейер уже работает"
        STATE["stop"].clear()
        STATE["finish"].clear()
        STATE["channel"] = channel
        STATE["owner_chat_id"] = owner_chat_id
        t = threading.Thread(target=pipeline_run, args=(channel,), daemon=True)
        STATE["thread"] = t
        t.start()
        return True, "конвейер запущен"

# ============================== TELEGRAM BOT ==============================

if not CONFIG["telegram_token"]:
    print("Не задан telegram_token в CONFIG — заполните и перезапустите.")
    sys.exit(1)

bot = telebot.TeleBot(CONFIG["telegram_token"], parse_mode=None)
BOT["instance"] = bot

def authorized(m):
    return m.from_user and m.from_user.id in CONFIG["allowed_ids"]

def auth_denied(m):
    txt = ("⛔ Этот бот в приватном доступе.\n"
           "Ваш Telegram ID: %d\n"
           "Впишите его в CONFIG[\"allowed_ids\"] и перезапустите бота." % m.from_user.id)
    bot.send_message(m.chat.id, txt)
    log.warning("[бот] Попытка доступа от неизвестного ID %d (%s)",
                m.from_user.id, m.from_user.username)

@bot.message_handler(commands=["start"])
def cmd_start(m):
    if not authorized(m):
        auth_denied(m)
        return
    OWNER["chat_id"] = m.chat.id
    bot.send_message(
        m.chat.id,
        "👋 Привет! Я управляю нарезкой стримов.\n\n"
        "/run [канал] — запустить конвейер (спрошу канал, если не указан)\n"
        "/status — что сейчас происходит\n"
        "/finish — остановить запись и перейти к нарезке\n"
        "/stop — полностью остановить всё\n\n"
        "Клипы пришлю сюда с пояснениями, потом подчищу диски."
    )

@bot.message_handler(commands=["run"])
def cmd_run(m):
    if not authorized(m):
        auth_denied(m)
        return
    OWNER["chat_id"] = m.chat.id
    parts = (m.text or "").split(maxsplit=1)
    channel = parts[1].strip().lstrip("@") if len(parts) > 1 else ""
    if channel:
        _launch(m, channel)
    else:
        STATE["awaiting_channel"] = m.chat.id
        bot.send_message(m.chat.id, "Название канала на Twitch? (например: mellstroy)")

def _launch(m, channel):
    if not re.match(r"^[A-Za-z0-9_]{3,25}$", channel):
        bot.send_message(m.chat.id, "Такое имя канала не похоже на Twitch-логин — проверьте.")
        return
    ok, msg = start_pipeline(channel, m.chat.id)
    if ok:
        bot.send_message(m.chat.id, "🚀 Запускаю конвейер для twitch.tv/%s" % channel)
    else:
        bot.send_message(m.chat.id, "❗ %s" % msg)

@bot.message_handler(func=lambda m: STATE.get("awaiting_channel") == m.chat.id
                     and (m.text or "/")[:1] != "/")
def handle_channel_answer(m):
    STATE["awaiting_channel"] = None
    channel = (m.text or "").strip().lstrip("@")
    _launch(m, channel)

@bot.message_handler(commands=["status"])
def cmd_status(m):
    if not authorized(m):
        auth_denied(m)
        return
    th = STATE["thread"]
    alive = bool(th and th.is_alive())
    bot.send_message(m.chat.id,
                     "Состояние: %s\nКанал: %s\nПоток: %s" %
                     (STATE["status"], STATE["channel"] or "—",
                      "работает" if alive else "не запущен"))

@bot.message_handler(commands=["finish"])
def cmd_finish(m):
    if not authorized(m):
        auth_denied(m)
        return
    if STATE["finish"].is_set() or not (STATE["thread"] and STATE["thread"].is_alive()):
        bot.send_message(m.chat.id, "Сейчас нечего завершать — конвейер не активен.")
        return
    STATE["finish"].set()
    bot.send_message(m.chat.id, "⏹ Запись останавливается, идёт обработка до конца —"
                                " потом пришлю клипы.")

@bot.message_handler(commands=["stop"])
def cmd_stop(m):
    if not authorized(m):
        auth_denied(m)
        return
    th = STATE["thread"]
    if not (th and th.is_alive()):
        bot.send_message(m.chat.id, "Конвейер и так не работает.")
        return
    STATE["stop"].set()
    STATE["finish"].set()
    bot.send_message(m.chat.id, "🛑 Останавливаю всё. Рабочие файлы подчищу.")
    th.join(timeout=15)
    cleanup(CONFIG["work_dir"], CONFIG["clip_dir"], [], [])
    bot.send_message(m.chat.id, "🧹 Рабочие файлы удалены.")

@bot.message_handler(func=lambda m: authorized(m))
def fallback(m):
    bot.send_message(m.chat.id, "Не понял команду. Доступно: /run, /status, /finish, /stop")

@bot.message_handler(func=lambda m: True)
def fallback_denied(m):
    auth_denied(m)

def tg_bot_main():
    threading.Thread(target=tg_sender_worker, daemon=True).start()
    log.addHandler(_TGHandler())
    info("[бот] Telegram-бот запущен. Доступ разрешён ID: %s",
         ", ".join(str(i) for i in CONFIG["allowed_ids"]) or "никому (список пуст)")
    if not CONFIG["allowed_ids"]:
        info("[бот] ВНИМАНИЕ: allowed_ids пуст. При /start бот пришлёт ваш ID — "
             "впишите его в CONFIG и перезапустите.")
    bot.infinity_polling(skip_pending=True)

# ============================== CONSOLE MODE ==============================

def console_process(source_path, chat_log_path, dur):
    spikes = chat_spikes(chat_log_path, dur,
                         CONFIG["chat_window"], CONFIG["chat_z_threshold"],
                         CONFIG["chat_min_msgs"], CONFIG["chat_merge_gap"],
                         CONFIG["chat_pad"])
    chunks = extract_audio(source_path,
                           os.path.join(CONFIG["work_dir"], "aud"),
                           CONFIG["audio_chunk_sec"])
    segments = transcribe_all(chunks, dur)
    llm_hits = score_fragments(segments, dur)
    all_ranges = [(s["start"], s["end"]) for s in spikes] + \
                 [(max(0, s["start"] - CONFIG["llm_pad"]),
                   min(dur, s["end"] + CONFIG["llm_pad"])) for s in llm_hits]
    ranges = merge_spikes(all_ranges)
    if not ranges:
        warn("Моментов не найдено — клипы не нарезаны.")
        return
    stage("ИТОГ: %d клипов" % len(ranges))
    cut_clips(source_path, ranges, CONFIG["clip_dir"], "clip")

def console_main():
    missing = [t for t in ("ffmpeg", "ffprobe", "streamlink") if shutil.which(t) is None]
    if missing:
        error("Не найдены инструменты: %s", ", ".join(missing))
        error("Установите: winget install --id Gyan.FFmpeg -e  и  pip install streamlink")
        error("После установки ffmpeg закройте и заново откройте консоль (обновится PATH).")
        return
    os.makedirs(CONFIG["work_dir"], exist_ok=True)
    os.makedirs(CONFIG["clip_dir"], exist_ok=True)
    ch = CONFIG["channel"]

    if "--test" in sys.argv:
        stage("ТЕСТОВЫЙ РЕЖИМ")
        candidates = [f for f in os.listdir(CONFIG["work_dir"]) if f.lower().endswith(".mkv")]
        if not candidates:
            error("В work/ нет MKV-файла. Положите запись и повторите.")
            return
        src = os.path.join(CONFIG["work_dir"], candidates[0])
        info("Тест на файле: %s", src)
        r = run_cmd(["ffprobe", "-v", "error", "-show_entries", "format=duration",
                     "-of", "json", src], capture_output=True)
        try:
            dur = float(json.loads(r.stdout)["format"]["duration"])
        except Exception:
            error("Не удалось получить длительность файла.")
            return
        info("Длительность: %.1f мин", dur / 60)
        chat_log = os.path.join(CONFIG["work_dir"], "chat_test.log")
        console_process(src, chat_log, dur)
        return

    if CONFIG["wait_for_stream"]:
        wait_for_stream(ch, CONFIG["poll_interval"], threading.Event())

    stamp = datetime.now().strftime("%Y%m%d_%H%M")
    out_path = os.path.join(CONFIG["work_dir"], "stream_%s.mkv" % stamp)
    chat_log = os.path.join(CONFIG["work_dir"], "chat_%s.log" % stamp)

    q = queue.Queue()
    stop = threading.Event()
    chat_thread = threading.Thread(target=chat_logger, args=(ch, chat_log, q, stop), daemon=True)
    chat_thread.start()

    try:
        src, dur = record_stream(ch, out_path, stop, threading.Event())
    finally:
        stop.set()
        chat_thread.join(timeout=10)
        info("[чат] Поток чата остановлен")
    if not src:
        error("Запись не удалась — выходим.")
        return
    console_process(src, chat_log, dur)
    stage("ГОТОВО")

# ============================== MAIN ==============================

if __name__ == "__main__":
    if "--console" in sys.argv:
        console_main()
    else:
        tg_bot_main()
