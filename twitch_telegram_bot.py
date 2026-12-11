# -*- coding: utf-8 -*-
# =====================================================================
#  Twitch -> Telegram клип-бот. Итоговая сборка.
#  Новое: трекер этапов — бот сам сообщает, на каком шаге он находится,
#  и если шаг «застрял» — присылает, где именно он завис (стек вызовов).
#
#  Секреты берутся из .env (TELEGRAM_TOKEN, PROXYAPI_KEY, ADMIN_CHAT_ID)
#  или из CONFIG ниже. Зависимости: requirements.txt
# =====================================================================

import os
import sys
import re
import json
import time
import shutil
import socket
import logging
import threading
import traceback
import subprocess
from pathlib import Path

import requests

# ---------- 0. Дополнение PATH (нужно на Windows; на сервере безвредно) ----------
_extra_paths = [
    os.path.join(sys.prefix, "Scripts"),
    os.path.join(os.environ.get("LOCALAPPDATA", ""), "Microsoft", "WinGet", "Links"),
    os.path.join(os.environ.get("SystemRoot", r"C:\Windows"), "System32"),
]
for _p in _extra_paths:
    try:
        if _p and os.path.isdir(_p) and _p not in os.environ.get("PATH", ""):
            os.environ["PATH"] = _p + os.path.pathsep + os.environ.get("PATH", "")
    except Exception:
        pass

# ---------- 1. Загрузка .env ----------
def _load_dotenv(path=".env"):
    p = Path(path)
    if not p.exists():
        return
    for line in p.read_text(encoding="utf-8", errors="ignore").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        os.environ.setdefault(k.strip(), v.strip())

_load_dotenv()

# ---------- 2. Конфигурация ----------
CONFIG = {
    "telegram_token": "",
    "admin_chat_id": 0,
    "proxyapi_key": "",
    "groq_api_key": "",          # совместимость со старым названием
    "llm_api_key": "",
    "llm_base_url": "https://api.proxyapi.ru/openai/v1",
    "llm_model": "deepseek-chat",
    "transcribe_url": "https://api.proxyapi.ru/openai/v1/audio/transcriptions",
    "transcribe_model": "whisper-large-v3-turbo",
    "work_dir": "work",
    "clips_dir": "clips",
    "record_seconds": 120,
    "chat_enabled": True,
    "channels": [],              # каналы по умолчанию (можно вызывать /run без аргумента)
}

CONFIG["telegram_token"] = os.environ.get("TELEGRAM_TOKEN") or CONFIG["telegram_token"]
CONFIG["proxyapi_key"] = os.environ.get("PROXYAPI_KEY") or CONFIG["proxyapi_key"]
CONFIG["groq_api_key"] = os.environ.get("GROQ_API_KEY") or CONFIG["proxyapi_key"] or CONFIG["groq_api_key"]
CONFIG["llm_api_key"] = os.environ.get("LLM_API_KEY") or CONFIG["proxyapi_key"] or CONFIG["llm_api_key"]
try:
    CONFIG["admin_chat_id"] = int(os.environ.get("ADMIN_CHAT_ID") or CONFIG["admin_chat_id"])
except ValueError:
    pass
try:
    CONFIG["record_seconds"] = int(os.environ.get("RECORD_SECONDS") or CONFIG["record_seconds"])
except ValueError:
    pass
if os.environ.get("DEFAULT_CHANNEL"):
    CONFIG["channels"] = [os.environ["DEFAULT_CHANNEL"]]

WORK_DIR = Path(CONFIG["work_dir"])
CLIPS_DIR = Path(CONFIG["clips_dir"])
WORK_DIR.mkdir(exist_ok=True)
CLIPS_DIR.mkdir(exist_ok=True)

# ---------- 3. Логирование + телеграм-хендлер ----------
log = logging.getLogger("clipper")
log.setLevel(logging.INFO)
_ch = logging.StreamHandler(sys.stdout)
_ch.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(message)s", "%H:%M:%S"))
log.addHandler(_ch)


def tg_send(text):
    # Прямая отправка в Telegram, минуя bot.polling (используется из логов и трекера)
    token = CONFIG["telegram_token"]
    chat = CONFIG["admin_chat_id"]
    if not token or not chat:
        return
    try:
        requests.post(
            "https://api.telegram.org/bot%s/sendMessage" % token,
            json={"chat_id": chat, "text": str(text)[:3500]},
            timeout=10,
        )
    except Exception:
        pass  # никогда не роняем поток из-за сети Telegram


class _TGHandler(logging.Handler):
    def emit(self, record):
        try:
            if record.levelno >= logging.WARNING:
                tg_send(self.format(record))
        except Exception:
            pass


_TGH = _TGHandler()
_TGH.setFormatter(logging.Formatter("%(levelname)s | %(message)s"))
log.addHandler(_TGH)


def info(msg, *a):
    log.info(msg, *a)


def warn(msg, *a):
    log.warning(msg, *a)


def error(msg, *a):
    log.error(msg, *a)


def _fmt(sec):
    sec = int(sec)
    if sec >= 60:
        return "%d мин %02d с" % (sec // 60, sec % 60)
    return "%d с" % sec

# ---------- 4. Трекер этапов (главная новинка) ----------
# Порядок и «нормальное» время каждого этапа. Если этап идёт вдвое дольше —
# трекер присылает предупреждение и стек вызовов: видно, где именно завис скрипт.
STAGES = [
    ("Проверка стрима", 30),
    ("Запись стрима", CONFIG["record_seconds"] + 60),
    ("Нарезка аудио", 60),
    ("Транскрипция", 300),
    ("Оценка LLM", 60),
    ("Сборка клипа", 120),
    ("Отправка", 60),
]


class StageTracker:
    def __init__(self):
        self._lock = threading.Lock()
        self._stage = None
        self._start = 0.0
        self._expected = 0
        self._warned_at = 0.0
        self._thread_id = None

    def begin(self, name):
        hints = dict(STAGES)
        expected = hints.get(name, 120)
        with self._lock:
            self._stage = name
            self._start = time.time()
            self._expected = expected
            self._warned_at = 0.0
            self._thread_id = threading.get_ident()
        try:
            idx = [s for s, _ in STAGES].index(name) + 1
        except ValueError:
            idx = "?"
        info("▶️ Этап %s/%s: %s", idx, len(STAGES), name)
        tg_send("▶️ Этап %s/%s: %s (ожидалось ~%s)" % (idx, len(STAGES), name, _fmt(expected)))

    def done(self, ok=True, detail=""):
        with self._lock:
            name = self._stage
            elapsed = time.time() - self._start
            self._stage = None
            self._thread_id = None
        if not name:
            return
        mark = "✅" if ok else "❌"
        line = "%s Этап «%s» — %s" % (mark, name, "завершён за " + _fmt(elapsed) if ok else "УПАЛ")
        if detail:
            line += " · " + detail
        if ok:
            info("%s", line)
        else:
            error("%s", line)
        tg_send(line)

    def status(self):
        with self._lock:
            if not self._stage:
                return "Сейчас конвейер ничего не делает."
            elapsed = time.time() - self._start
            name = self._stage
            expected = self._expected
        return "Текущий этап: «%s», идёт %s (ожидалось ~%s)." % (name, _fmt(elapsed), _fmt(expected))

    def _stack_of_pipeline(self):
        tid = self._thread_id
        if tid is None:
            return ""
        frame = sys._current_frames().get(tid)
        if frame is None:
            return ""
        return "".join(traceback.format_stack(frame)[-8:])

    def watchdog_loop(self, period=30, warn_every=120):
        # Периодически проверяет: не «застрял» ли текущий этап.
        while True:
            time.sleep(period)
            with self._lock:
                if not self._stage:
                    continue
                name = self._stage
                elapsed = time.time() - self._start
                expected = self._expected
                last_warn = self._warned_at
            now = time.time()
            if elapsed > expected * 2 and now - last_warn > warn_every:
                with self._lock:
                    self._warned_at = now
                stack = self._stack_of_pipeline()
                warn("⚠️ Похоже, застрял на этапе «%s» (идёт %s, ожидалось ~%s)", name, _fmt(elapsed), _fmt(expected))
                msg = ("⚠️ Похоже, застрял на этапе «%s».\n"
                       "Идёт %s, ожидалось ~%s.\n\nГде именно (стек):\n%s" % (
                           name, _fmt(elapsed), _fmt(expected), stack or "(стек недоступен)"))
                tg_send(msg)


tracker = StageTracker()


def run_stage(name, fn, *args, **kwargs):
    tracker.begin(name)
    try:
        result = fn(*args, **kwargs)
        tracker.done(ok=True)
        return result
    except Exception:
        tracker.done(ok=False)
        raise

# ---------- 5. Внешние команды и инструменты ----------
def run_cmd(cmd, timeout=None):
    info("$ %s", " ".join(map(str, cmd)))
    return subprocess.run([str(c) for c in cmd], capture_output=True, text=True, timeout=timeout)


def check_tools():
    missing = [t for t in ("ffmpeg", "ffprobe", "streamlink") if shutil.which(t) is None]
    if missing:
        error("Не найдены инструменты: %s", ", ".join(missing))
        error("Установите их и убедитесь, что они доступны в той консоли, где запускается бот (проверка PATH)")
        return False
    info("Инструменты на месте: ffmpeg, ffprobe, streamlink")
    return True


def _kill_old_streamlink():
    try:
        if sys.platform == "win32":
            run_cmd(["taskkill", "/F", "/IM", "streamlink.exe"])
        else:
            run_cmd(["pkill", "-f", "streamlink"])
    except Exception as e:
        info("Не удалось завершить старый streamlink: %r", e)

# ---------- 6. Проверка стрима через GQL ----------
GQL_URL = "https://gql.twitch.tv/gql"
GQL_HEADERS = {"Client-ID": "kimne78kx3ncxok6te25fmc2c4z2zj3"}


def stream_is_live(channel):
    q = {"query": '{ user(login: "%s") { stream { id } } }' % channel}
    r = requests.post(GQL_URL, json=q, headers=GQL_HEADERS, timeout=15)
    r.raise_for_status()
    data = r.json()
    user = ((data.get("data") or {}).get("user")) or {}
    return user.get("stream") is not None

# ---------- 7. Этапы конвейера ----------
def record_stream(channel, seconds):
    _kill_old_streamlink()
    out = WORK_DIR / ("raw_%s.mp4" % datetime.now().strftime("%H%M%S"))
    url = "https://twitch.tv/%s" % channel
    cmd = ["streamlink", "--twitch-disable-ads", url, "best", "-o", str(out)]
    info("$ %s", " ".join(cmd))
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        deadline = time.time() + seconds
        while time.time() < deadline:
            if proc.poll() is not None:
                break  # streamlink завершился сам (стрим кончился или ошибка)
            time.sleep(2)
    finally:
        try:
            proc.terminate()
            proc.wait(timeout=10)
        except Exception:
            try:
                proc.kill()
            except Exception:
                pass
    if not out.exists() or out.stat().st_size < 500_000:
        raise RuntimeError("Запись не удалась: файл пустой или слишком короткий (%s)" % out)
    info("Записано: %s (%s МБ)", out.name, out.stat().st_size // (1024 * 1024))
    return out


def cut_audio(video):
    out = video.with_suffix(".mp3")
    r = run_cmd(["ffmpeg", "-y", "-i", video, "-vn", "-ac", "1", "-ar", "16000", out], timeout=120)
    if r.returncode != 0 or not out.exists():
        raise RuntimeError("ffmpeg не нарезал аудио: %s" % (r.stderr or "")[-500:])
    return out


def transcribe(mp3):
    key = CONFIG["groq_api_key"] or CONFIG["proxyapi_key"]
    if not key:
        raise RuntimeError("Нет ключа транскрипции (PROXYAPI_KEY)")
    with open(mp3, "rb") as fh:
        r = requests.post(
            CONFIG["transcribe_url"],
            headers={"Authorization": "Bearer %s" % key},
            files={"file": (mp3.name, fh, "audio/mpeg")},
            data={"model": CONFIG["transcribe_model"]},
            timeout=300,
        )
    r.raise_for_status()
    text = (r.json() or {}).get("text", "")
    if not text.strip():
        raise RuntimeError("Транскрипция вернула пустой текст")
    info("Транскрипция: %d символов", len(text))
    return text


def _parse_ts(s):
    m = re.match(r"^(?:(\d+):)?(\d{1,2}):(\d{1,2})$", str(s).strip())
    if not m:
        return None
    h, mnt, sec = (int(m.group(1) or 0), int(m.group(2)), int(m.group(3)))
    return h * 3600 + mnt * 60 + sec


def llm_score(text):
    key = CONFIG["llm_api_key"]
    if not key:
        raise RuntimeError("Нет ключа LLM (PROXYAPI_KEY)")
    from openai import OpenAI
    client = OpenAI(api_key=key, base_url=CONFIG["llm_base_url"], timeout=60)
    system = (
        "Ты — редактор стримовых клипов. По расшифровке найди самый смешной/яркий момент. "
        'Ответь строго JSON вида {"start": "мм:сс", "end": "мм:сс", "reason": "кратко почему"} '
        "и не пиши ничего кроме JSON."
    )
    resp = client.chat.completions.create(
        model=CONFIG["llm_model"],
        messages=[
            {"role": "system", "content": system},
            {"role": "user", "content": text[:12000]},
        ],
    )
    raw = resp.choices[0].message.content or ""
    m = re.search(r"\{.*\}", raw, re.S)
    if not m:
        raise RuntimeError("LLM вернула не JSON: %s" % raw[:200])
    data = json.loads(m.group(0))
    t0 = _parse_ts(data.get("start"))
    t1 = _parse_ts(data.get("end"))
    if t0 is None or t1 is None or t1 <= t0:
        t0, t1 = 0, 30  # запасной вариант: первые 30 секунд
    return {"t0": t0, "t1": t1, "reason": data.get("reason", "")[:200]}


def build_clip(video, t0, t1):
    out = CLIPS_DIR / ("clip_%s.mp4" % datetime.now().strftime("%H%M%S"))
    dur = t1 - t0
    r = run_cmd(["ffmpeg", "-y", "-ss", t0, "-i", video, "-t", dur,
                 "-c:v", "copy", "-c:a", "copy", out], timeout=180)
    if r.returncode != 0 or not out.exists():
        raise RuntimeError("ffmpeg не собрал клип: %s" % (r.stderr or "")[-500:])
    return out


def send_clip(bot, chat_id, clip, reason):
    if bot is None or not chat_id:
        info("Клип готов: %s", clip)
        return
    caption = "Клип готов!\n%s" % (reason or "без комментария")
    try:
        with open(clip, "rb") as fh:
            if clip.stat().st_size < 49 * 1024 * 1024:
                bot.send_video(chat_id, fh, caption=caption)
            else:
                bot.send_document(chat_id, fh, caption=caption)
    except Exception:
        log.exception("Не удалось отправить клип видео; пробую как документ")
        with open(clip, "rb") as fh:
            bot.send_document(chat_id, fh, caption=caption)

# ---------- 8. Конвейер ----------
_pipeline_lock = threading.Lock()


def pipeline_run(bot, channel, seconds):
    if not _pipeline_lock.acquire(blocking=False):
        tg_send("Конвейер уже запущен — дождитесь окончания.")
        return
    try:
        if not run_stage("Проверка стрима", stream_is_live, channel):
            raise RuntimeError("Стрим %s не в эфире" % channel)
        video = run_stage("Запись стрима", record_stream, channel, seconds)
        mp3 = run_stage("Нарезка аудио", cut_audio, video)
        text = run_stage("Транскрипция", transcribe, mp3)
        pick = run_stage("Оценка LLM", llm_score, text)
        clip = run_stage("Сборка клипа", build_clip, video, pick["t0"], pick["t1"])
        run_stage("Отправка", send_clip, bot, CONFIG["admin_chat_id"], clip, pick["reason"])
        for f in (video, mp3):
            try:
                f.unlink()
            except OSError:
                pass
        info("Рабочие файлы удалены")
        tg_send("Рабочие файлы удалены")
    except Exception:
        log.exception("Конвейер упал")
        tg_send("❌ Конвейер упал — полный трейсбек в консоли сервера (journalctl -u clipper или tmux)")
    finally:
        _pipeline_lock.release()

# ---------- 9. Twitch-чат (анонимный, без TLS — без WRONG_VERSION_NUMBER) ----------
class ChatReader(threading.Thread):
    def __init__(self, channel):
        super().__init__(daemon=True)
        self.channel = channel
        self._stop = threading.Event()
        self._last_sent = 0.0

    def stop(self):
        self._stop.set()

    def run(self):
        while not self._stop.is_set():
            try:
                sock = socket.create_connection(("irc.chat.twitch.tv", 6667), timeout=30)
                sock.settimeout(300)
                sock.sendall(b"NICK justinfan12345\r\n")
                sock.sendall(("JOIN #%s\r\n" % self.channel).encode())
                info("[чат] подключён к #%s", self.channel)
                buf = b""
                while not self._stop.is_set():
                    try:
                        chunk = sock.recv(4096)
                    except socket.timeout:
                        sock.sendall(b"PING :tmi.twitch.tv\r\n")
                        continue
                    if not chunk:
                        break
                    buf += chunk
                    while b"\r\n" in buf:
                        line, buf = buf.split(b"\r\n", 1)
                        line = line.decode("utf-8", "ignore")
                        if line.startswith("PING"):
                            sock.sendall(b"PONG :tmi.twitch.tv\r\n")
                            continue
                        if "PRIVMSG" in line:
                            nick = line.split("!")[0][1:]
                            body = line.split("PRIVMSG #%s :" % self.channel, 1)[-1]
                            now = time.time()
                            if now - self._last_sent > 2:
                                self._last_sent = now
                                tg_send("[чат] %s: %s" % (nick, body[:300]))
                sock.close()
            except Exception as e:
                info("[чат] переподключение: %r", e)
                time.sleep(10)

_chat_reader = None


def chat_start(channel):
    global _chat_reader
    if _chat_reader is not None:
        _chat_reader.stop()
    _chat_reader = ChatReader(channel)
    _chat_reader.start()


def chat_stop():
    global _chat_reader
    if _chat_reader is not None:
        _chat_reader.stop()
        _chat_reader = None

# ---------- 10. Telegram-бот ----------
import telebot

bot = None


def _require_token():
    if not CONFIG["telegram_token"]:
        error("Нет TELEGRAM_TOKEN (впишите в .env или CONFIG)")
        return False
    return True


def _remember_chat(chat_id):
    if CONFIG["admin_chat_id"] in (0, None):
        CONFIG["admin_chat_id"] = chat_id
        info("Запомнил чат администратора: %s", chat_id)


def _handle_run(message, args):
    _remember_chat(message.chat.id)
    if not args:
        if not CONFIG["channels"]:
            bot.reply_to(message, "Укажите канал: /run <канал> [секунды]")
            return
        channel = CONFIG["channels"][0]
    else:
        channel = args[0].lstrip("@").lower()
    seconds = CONFIG["record_seconds"]
    if len(args) > 1 and args[1].isdigit():
        seconds = min(int(args[1]), 1800)
    threading.Thread(target=pipeline_run, args=(bot, channel, seconds), daemon=True).start()
    bot.reply_to(message, "Запускаю конвейер для %s. О ходе работы буду сообщать: ▶️ этапы, ✅ готово, ⚠️ если где-то застрял." % channel)


def tg_bot_main():
    global bot
    if not _require_token():
        return
    threading.Thread(target=tracker.watchdog_loop, daemon=True).start()
    if not check_tools():
        return  # проверка выполняется один раз при старте
    if CONFIG["chat_enabled"] and CONFIG["channels"]:
        chat_start(CONFIG["channels"][0])
    bot = telebot.TeleBot(CONFIG["telegram_token"], threaded=True)

    @bot.message_handler(commands=["start", "help"])
    def _help(m):
        _remember_chat(m.chat.id)
        bot.reply_to(m, "Команды:\n/run <канал> [секунды] — записать и собрать клип\n"
                        "/status — на каком этапе бот сейчас\n/stop — прервать запись\n"
                        "/chat_on, /chat_off — чат Twitch в Telegram")

    @bot.message_handler(commands=["run"])
    def _run(m):
        _handle_run(m, (m.text or "").split()[1:])

    @bot.message_handler(commands=["status"])
    def _status(m):
        bot.reply_to(m, tracker.status())

    @bot.message_handler(commands=["stop"])
    def _stop(m):
        _kill_old_streamlink()
        bot.reply_to(m, "Запись остановлена (если была).")

    @bot.message_handler(commands=["chat_on"])
    def _chat_on(m):
        _remember_chat(m.chat.id)
        ch = CONFIG["channels"][0] if CONFIG["channels"] else None
        if not ch:
            bot.reply_to(m, "Сначала задайте канал через /run.")
            return
        chat_start(ch)
        bot.reply_to(m, "Чат Twitch включён.")

    @bot.message_handler(commands=["chat_off"])
    def _chat_off(m):
        chat_stop()
        bot.reply_to(m, "Чат Twitch выключен.")

    info("[бот] Telegram-бот запущен")
    bot.infinity_polling(skip_pending=True)


if __name__ == "__main__":
    tg_bot_main()
