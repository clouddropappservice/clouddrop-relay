import asyncio
import os
import re
import shutil
import time
from contextlib import asynccontextmanager
from typing import Dict, Set

import aiofiles
from fastapi import BackgroundTasks, FastAPI, HTTPException, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse

# --- CONFIGURACIÓN DE LÍMITES (OPTIMIZADO PARA 512 MB RAM EN RENDER) ---
MAX_FILE_BYTES = 300 * 1024 * 1024      # 300 MB máximo por archivo en el buzón de respaldo
MAX_GLOBAL_BYTES = 380 * 1024 * 1024    # 380 MB máximo global simultáneo (deja ~130 MB al sistema)
FILE_TTL_SECONDS = 20 * 60              # 20 minutos de vida máxima si nadie descarga
MAX_PEERS_PER_ROOM = 4                  # Máximo de dispositivos por sala WebSocket
ROOM_PATTERN = re.compile(r"^[a-zA-Z0-9_-]{6,64}$")


def select_storage_dir() -> str:
    """Usa /dev/shm si el contenedor asignó >= 1 GB; de lo contrario usa almacenamiento efímero (/tmp)."""
    shm_path = "/dev/shm"
    if os.path.exists(shm_path):
        total_shm = shutil.disk_usage(shm_path).total
        if total_shm >= 1024 * 1024 * 1024:
            target = os.path.join(shm_path, "clouddrop")
            os.makedirs(target, exist_ok=True)
            return target
    target = "/tmp/clouddrop"
    os.makedirs(target, exist_ok=True)
    return target


STORAGE_DIR = select_storage_dir()

# Estado en memoria del servidor
rooms: Dict[str, Set[WebSocket]] = {}
active_files: Dict[str, dict] = {}
total_used_bytes: int = 0
storage_lock = asyncio.Lock()


def validate_room_id(room_id: str) -> None:
    if not ROOM_PATTERN.match(room_id):
        raise HTTPException(status_code=400, detail="Identificador de sala inválido.")


async def delete_file_record(room_id: str) -> None:
    """Elimina físicamente el archivo y libera su cuota en memoria de forma atómica."""
    global total_used_bytes
    async with storage_lock:
        meta = active_files.pop(room_id, None)
        if meta:
            total_used_bytes = max(0, total_used_bytes - meta["size"])
            path = meta["path"]
            if os.path.exists(path):
                try:
                    os.unlink(path)
                except OSError:
                    pass


async def janitor_loop() -> None:
    """Recolector que purga cada 30s los archivos expirados que no se estén descargando."""
    while True:
        await asyncio.sleep(30)
        now = time.time()
        expired_rooms = []
        async with storage_lock:
            for room_id, meta in active_files.items():
                if not meta["downloading"] and now >= meta["expires_at"]:
                    expired_rooms.append(room_id)
        for room_id in expired_rooms:
            await delete_file_record(room_id)


@asynccontextmanager
async def lifespan(app: FastAPI):
    shutil.rmtree(STORAGE_DIR, ignore_errors=True)
    os.makedirs(STORAGE_DIR, exist_ok=True)
    task = asyncio.create_task(janitor_loop())
    yield
    task.cancel()
    shutil.rmtree(STORAGE_DIR, ignore_errors=True)


app = FastAPI(title="CloudDrop Relay", lifespan=lifespan)

# Permitir peticiones desde GitHub Pages y localhost durante desarrollo
app.add_middleware(
    CORSMiddleware,
    allow_origins=["https://clouddropappservice.github.io"],
    allow_credentials=False,
    allow_methods=["GET", "HEAD", "POST", "DELETE", "OPTIONS"],
    allow_headers=["*"],
)


@app.api_route("/", methods=["GET", "HEAD"])
async def health_check():
    """Endpoint de estado para monitoreo (GET/HEAD) y despertar el servidor desde el frontend."""
    return {
        "status": "online",
        "service": "CloudDrop Relay",
        "storage_backend": "RAM (/dev/shm)" if STORAGE_DIR.startswith("/dev/shm") else "Ephemeral Disk (/tmp)",
        "active_rooms": len(rooms),
        "active_drops": len(active_files),
        "used_mb": round(total_used_bytes / (1024 * 1024), 2),
        "capacity_mb": round(MAX_GLOBAL_BYTES / (1024 * 1024), 2),
    }


# --- 1. CENTRALITA DE SEÑALIZACIÓN P2P (WEBSOCKETS) ---
@app.websocket("/ws/{room_id}")
async def signaling_endpoint(websocket: WebSocket, room_id: str):
    if not ROOM_PATTERN.match(room_id):
        await websocket.close(code=1008)
        return

    await websocket.accept()

    if room_id not in rooms:
        rooms[room_id] = set()

    if len(rooms[room_id]) >= MAX_PEERS_PER_ROOM:
        await websocket.send_json({"type": "error", "message": "Sala llena."})
        await websocket.close(code=1008)
        return

    rooms[room_id].add(websocket)
    current_peers = len(rooms[room_id])

    # Confirmar al usuario recién conectado cuántos participantes hay en la sala
    await websocket.send_json({"type": "joined", "peers": current_peers})

    # Notificar a los demás pares en la sala que alguien entró
    for peer in list(rooms[room_id]):
        if peer is not websocket:
            try:
                await peer.send_json({"type": "peer-joined", "peers": current_peers})
            except Exception:
                pass

    try:
        while True:
            data = await websocket.receive_text()
            for peer in list(rooms[room_id]):
                if peer is not websocket:
                    try:
                        await peer.send_text(data)
                    except Exception:
                        pass
    except WebSocketDisconnect:
        pass
    finally:
        if room_id in rooms:
            rooms[room_id].discard(websocket)
            if not rooms[room_id]:
                rooms.pop(room_id, None)
            else:
                for peer in list(rooms[room_id]):
                    try:
                        await peer.send_json({"type": "peer-left"})
                    except Exception:
                        pass


# --- 2. BUZÓN VOLÁTIL POR FLUJOS (STREAMING HTTP) ---
@app.post("/mailbox/{room_id}")
async def upload_to_mailbox(room_id: str, request: Request):
    """Recibe el flujo cifrado en trozos y lo vuelca sin saturar la memoria de Python."""
    global total_used_bytes
    validate_room_id(room_id)

    content_length = request.headers.get("content-length")
    if content_length and int(content_length) > MAX_FILE_BYTES:
        raise HTTPException(status_code=413, detail="El archivo supera el límite de 300 MB del buzón de respaldo.")

    file_path = os.path.join(STORAGE_DIR, f"{room_id}.enc")

    async with storage_lock:
        if room_id in active_files:
            raise HTTPException(status_code=409, detail="Ya existe un archivo activo en esta sala.")
        if content_length and (total_used_bytes + int(content_length) > MAX_GLOBAL_BYTES):
            raise HTTPException(status_code=507, detail="Buzón temporal lleno. Intenta en unos minutos.")
        active_files[room_id] = {
            "path": file_path,
            "size": 0,
            "expires_at": time.time() + FILE_TTL_SECONDS,
            "downloading": False,
        }

    bytes_written = 0
    try:
        async with aiofiles.open(file_path, "wb") as out_file:
            async for chunk in request.stream():
                if not chunk:
                    continue
                chunk_len = len(chunk)

                async with storage_lock:
                    if bytes_written + chunk_len > MAX_FILE_BYTES:
                        raise HTTPException(status_code=413, detail="Límite de 300 MB excedido durante la subida.")
                    if total_used_bytes + chunk_len > MAX_GLOBAL_BYTES:
                        raise HTTPException(status_code=507, detail="Capacidad del servidor alcanzada.")
                    total_used_bytes += chunk_len
                    bytes_written += chunk_len
                    active_files[room_id]["size"] = bytes_written

                await out_file.write(chunk)

        async with storage_lock:
            if room_id in active_files:
                active_files[room_id]["expires_at"] = time.time() + FILE_TTL_SECONDS

        return {
            "status": "stored",
            "room_id": room_id,
            "bytes": bytes_written,
            "ttl_seconds": FILE_TTL_SECONDS,
        }

    except Exception as exc:
        await delete_file_record(room_id)
        if isinstance(exc, HTTPException):
            raise exc
        raise HTTPException(status_code=500, detail="Error al procesar el flujo de subida.")


@app.get("/mailbox/{room_id}")
async def download_from_mailbox(room_id: str, background_tasks: BackgroundTasks):
    """Entrega el archivo cifrado por streaming y programa su autodestrucción al terminar."""
    validate_room_id(room_id)

    async with storage_lock:
        meta = active_files.get(room_id)
        if not meta or not os.path.exists(meta["path"]):
            raise HTTPException(status_code=404, detail="El archivo no existe o ya se autodestruyó.")
        if meta["downloading"]:
            raise HTTPException(status_code=423, detail="El archivo ya está siendo descargado.")
        meta["downloading"] = True

    background_tasks.add_task(delete_file_record, room_id)

    return FileResponse(
        path=meta["path"],
        media_type="application/octet-stream",
        filename=f"clouddrop-{room_id}.enc",
    )


@app.delete("/mailbox/{room_id}")
async def burn_mailbox(room_id: str):
    """Permite al emisor destruir manualmente el archivo antes de que sea descargado."""
    validate_room_id(room_id)
    await delete_file_record(room_id)
    return {"status": "destroyed", "room_id": room_id}
