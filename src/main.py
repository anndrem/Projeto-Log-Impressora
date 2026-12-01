import asyncio
import json
import os
import socket
import struct
import traceback
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime
from pathlib import Path

import httpx
from fastapi import FastAPI, Query
from fastapi.responses import HTMLResponse

BASE_DIR = Path(__file__).resolve().parent

try:
    from dotenv import load_dotenv

    env_path = BASE_DIR / ".env"
    load_dotenv(env_path if env_path.exists() else None)
except ImportError:
    pass


def env_bool(nome: str, padrao: bool = False) -> bool:
    return os.getenv(nome, str(padrao)).strip().lower() in ("1", "true", "sim", "yes")


def para_int(valor, padrao: int = 0) -> int:
    try:
        return int(valor)
    except (TypeError, ValueError):
        return padrao


IMPRESSORA_IP = os.getenv("IMPRESSORA_IP", "").strip()
if not IMPRESSORA_IP:
    raise RuntimeError(
        "Variável IMPRESSORA_IP não configurada. Crie o arquivo src/.env a partir do .env.example."
    )

IMPRESSORA_PORTA = para_int(os.getenv("IMPRESSORA_PORTA", "631"), 631)
IMPRESSORA_CAMINHO = os.getenv("IMPRESSORA_CAMINHO", "/ipp/print").strip() or "/ipp/print"
if not IMPRESSORA_CAMINHO.startswith("/"):
    IMPRESSORA_CAMINHO = f"/{IMPRESSORA_CAMINHO}"

IMPRESSORA_USAR_HTTPS = env_bool("IMPRESSORA_USAR_HTTPS", False)
IPP_VERIFICAR_SSL = env_bool("IPP_VERIFICAR_SSL", True)

SNMP_ATIVO = env_bool("SNMP_ATIVO", True)
SNMP_PORTA = para_int(os.getenv("SNMP_PORTA", "161"), 161)
SNMP_COMMUNITY = os.getenv("SNMP_COMMUNITY", "public").strip() or "public"

EXPOR_ENDERECO_IMPRESSORA = env_bool("EXPOR_ENDERECO_IMPRESSORA", False)
DEBUG_MODE = env_bool("DEBUG_MODE", False)

ARQUIVO_LOG = (BASE_DIR / os.getenv("ARQUIVO_LOG", "logs/impressoes.txt")).resolve()
ARQUIVO_LOG.parent.mkdir(parents=True, exist_ok=True)

MAX_REGISTROS = max(1, para_int(os.getenv("MAX_REGISTROS", "100"), 100))
INTERVALO_SEGUNDOS = float(os.getenv("INTERVALO_SEGUNDOS", "2"))

ESQUEMA_HTTP = "https" if IMPRESSORA_USAR_HTTPS else "http"
IPP_HTTP_URL = f"{ESQUEMA_HTTP}://{IMPRESSORA_IP}:{IMPRESSORA_PORTA}{IMPRESSORA_CAMINHO}"
IPP_PRINTER_URI = f"ipp://{IMPRESSORA_IP}:{IMPRESSORA_PORTA}{IMPRESSORA_CAMINHO}"
IDENTIFICADOR_PUBLICO = IPP_HTTP_URL if EXPOR_ENDERECO_IMPRESSORA else "Impressora de Rede"

OID_CONTADOR_PAGINAS = b"\x2b\x06\x01\x02\x01\x2b\x0a\x02\x01\x04\x01\x01"

JOB_STATES = {
    3: "pending",
    4: "pending-held",
    5: "processing",
    6: "processing-stopped",
    7: "canceled",
    8: "aborted",
    9: "completed",
}

historico: deque[dict] = deque(maxlen=MAX_REGISTROS)
estado_impressora = {
    "contador_fisico_total": None,
}


def _consultar_snmp_sync() -> int | None:
    comm_bytes = SNMP_COMMUNITY.encode("ascii", errors="ignore")
    varbind = (
        b"\x30"
        + bytes([len(OID_CONTADOR_PAGINAS) + 4])
        + b"\x06"
        + bytes([len(OID_CONTADOR_PAGINAS)])
        + OID_CONTADOR_PAGINAS
        + b"\x05\x00"
    )
    varbind_list = b"\x30" + bytes([len(varbind)]) + varbind
    pdu_body = b"\x02\x01\x01\x02\x01\x00\x02\x01\x00" + varbind_list
    pdu = b"\xa0" + bytes([len(pdu_body)]) + pdu_body
    msg_body = b"\x02\x01\x00\x04" + bytes([len(comm_bytes)]) + comm_bytes + pdu
    pkt = b"\x30" + bytes([len(msg_body)]) + msg_body

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(2.5)
            s.sendto(pkt, (IMPRESSORA_IP, SNMP_PORTA))
            resp, _ = s.recvfrom(1024)
    except OSError:
        return None

    idx = resp.find(OID_CONTADOR_PAGINAS)
    if idx == -1:
        return None

    val_pos = idx + len(OID_CONTADOR_PAGINAS)
    # 0x02 = INTEGER, 0x41 = Counter32, 0x42 = Gauge32, 0x46 = Counter64
    if val_pos + 2 > len(resp) or resp[val_pos] not in (0x02, 0x41, 0x42, 0x46):
        return None

    val_len = resp[val_pos + 1]
    if val_pos + 2 + val_len > len(resp):
        return None

    return int.from_bytes(resp[val_pos + 2 : val_pos + 2 + val_len], "big", signed=False)


async def consultar_contador_snmp() -> int | None:
    if not SNMP_ATIVO:
        return None
    return await asyncio.to_thread(_consultar_snmp_sync)


def montar_ipp_get_jobs(which_jobs: str = "completed") -> bytes:
    def attr(tag: int, nome: str, valor: str) -> bytes:
        n, v = nome.encode("utf-8"), valor.encode("utf-8")
        return struct.pack(">BH", tag, len(n)) + n + struct.pack(">H", len(v)) + v

    return (
        b"\x01\x01"
        b"\x00\x0a"
        b"\x00\x00\x00\x01"
        b"\x01"
        + attr(0x47, "attributes-charset", "utf-8")
        + attr(0x48, "attributes-natural-language", "en")
        + attr(0x45, "printer-uri", IPP_PRINTER_URI)
        + attr(0x44, "which-jobs", which_jobs)
        + attr(0x44, "requested-attributes", "all")
        + b"\x03"
    )


def parse_ipp_jobs(data: bytes) -> tuple[int, list[dict]]:
    if len(data) < 8:
        return -1, []

    status_code = struct.unpack_from(">H", data, 2)[0]
    pos = 8
    jobs = []
    current_job = None
    last_name = None
    collection_depth = 0

    while pos < len(data):
        tag = data[pos]
        pos += 1

        if tag == 0x03:
            break

        if tag < 0x10:
            if tag == 0x02:
                current_job = {}
                jobs.append(current_job)
            else:
                current_job = None
            last_name = None
            collection_depth = 0
            continue

        if pos + 2 > len(data):
            break
        name_len = struct.unpack_from(">H", data, pos)[0]
        pos += 2
        name = data[pos : pos + name_len].decode("utf-8", errors="ignore")
        pos += name_len

        if pos + 2 > len(data):
            break
        val_len = struct.unpack_from(">H", data, pos)[0]
        pos += 2
        raw_val = data[pos : pos + val_len]
        pos += val_len

        if name:
            last_name = name

        if tag == 0x34:
            collection_depth += 1
            continue
        if tag == 0x37:
            collection_depth = max(0, collection_depth - 1)
            continue

        if current_job is None or collection_depth > 0 or not last_name:
            continue

        if tag in (0x21, 0x23) and val_len == 4:
            val = struct.unpack(">i", raw_val)[0]
        elif tag == 0x22 and val_len == 1:
            val = raw_val[0] != 0
        elif tag in (0x35, 0x36) and val_len >= 4:
            lang_len = struct.unpack_from(">H", raw_val, 0)[0]
            off = 2 + lang_len
            if off + 2 <= val_len:
                txt_len = struct.unpack_from(">H", raw_val, off)[0]
                val = raw_val[off + 2 : off + 2 + txt_len].decode("utf-8", errors="replace")
            else:
                val = raw_val.decode("utf-8", errors="replace")
        elif tag >= 0x41:
            val = raw_val.decode("utf-8", errors="replace")
        else:
            continue

        if last_name not in current_job:
            current_job[last_name] = val

    return status_code, jobs


def normalizar_job(raw: dict) -> dict:
    folhas = (
        raw.get("job-media-sheets-completed")
        or raw.get("job-impressions-completed")
        or 0
    )
    impressoes = (
        raw.get("job-impressions-completed")
        or raw.get("job-media-sheets-completed")
        or 0
    )
    tamanho_kb = raw.get("job-k-octets-processed") or raw.get("job-k-octets") or 0
    state_code = raw.get("job-state")

    return {
        "id_trabalho": str(raw.get("job-id", "")),
        "protocolo": "IPP",
        "documento": str(raw.get("job-name", "")) or "Documento sem título",
        "usuario": str(raw.get("job-originating-user-name", "")) or "Usuário IPP",
        "status": JOB_STATES.get(state_code, str(state_code or "")),
        "paginas_impressas": para_int(folhas),
        "impressoes_totais": para_int(impressoes),
        "tamanho_kb": para_int(tamanho_kb),
        "tempo_conclusao": para_int(raw.get("time-at-completed", 0)),
    }


def assinatura_job(job: dict) -> tuple:
    return (
        job.get("id_trabalho", ""),
        job.get("documento", ""),
        job.get("usuario", ""),
        job.get("paginas_impressas", 0),
        job.get("tempo_conclusao", 0),
    )


def carregar_arquivo():
    if not ARQUIVO_LOG.exists():
        return
    with ARQUIVO_LOG.open("r", encoding="utf-8") as f:
        for linha in f:
            linha = linha.strip()
            if not linha:
                continue
            try:
                dado = json.loads(linha)
            except json.JSONDecodeError:
                continue

            if isinstance(dado, dict):
                historico.append(dado)
            elif isinstance(dado, list):
                for item in dado:
                    if isinstance(item, dict):
                        historico.append(item)


def salvar_arquivo():
    conteudo = "\n".join(json.dumps(item, ensure_ascii=False) for item in historico)
    ARQUIVO_LOG.write_text(conteudo + ("\n" if conteudo else ""), encoding="utf-8")


async def consultar_ipp(
    client: httpx.AsyncClient, which_jobs: str = "completed"
) -> tuple[int, list[dict]]:
    payload = montar_ipp_get_jobs(which_jobs)
    response = await client.post(
        IPP_HTTP_URL,
        content=payload,
        headers={
            "Content-Type": "application/ipp",
            "Connection": "close",
        },
    )
    response.raise_for_status()
    status_code, raw_jobs = parse_ipp_jobs(response.content)
    return status_code, [normalizar_job(j) for j in raw_jobs]


async def coletor_impressoes():
    impressora_online: bool | None = None
    ultimo_contador_snmp: int | None = None
    paginas_pendentes_snmp = 0
    ciclos_espera_ipp = 0

    async with httpx.AsyncClient(timeout=5.0, verify=IPP_VERIFICAR_SSL) as client:
        while True:
            try:
                contador_atual = await consultar_contador_snmp()
                _, jobs = await consultar_ipp(client, which_jobs="completed")

                if impressora_online is False:
                    print("[OK] Conexão com a impressora restabelecida.")
                impressora_online = True

                recentes = {
                    assinatura_job(item)
                    for item in list(historico)[-30:]
                    if isinstance(item, dict)
                }
                mudou = False
                impressoes_novos_ipp = 0

                jobs_ordenados = sorted(
                    jobs,
                    key=lambda j: (
                        j.get("tempo_conclusao", 0),
                        para_int(j.get("id_trabalho")),
                    ),
                )

                for job in jobs_ordenados:
                    if not job["id_trabalho"]:
                        continue
                    if assinatura_job(job) not in recentes:
                        job["registrado_em"] = datetime.now().isoformat(timespec="seconds")
                        historico.append(job)
                        recentes.add(assinatura_job(job))
                        impressoes_novos_ipp += job.get("impressoes_totais", 0)
                        mudou = True
                        print(
                            f"[IPP] #{job['id_trabalho']} | {job['documento']} "
                            f"({job['paginas_impressas']} fls)"
                        )

                if contador_atual is not None and contador_atual > 0:
                    estado_impressora["contador_fisico_total"] = contador_atual
                    if ultimo_contador_snmp is None:
                        ultimo_contador_snmp = contador_atual
                        print(f"[SNMP] Contador físico inicial: {contador_atual} páginas.")
                    elif contador_atual > ultimo_contador_snmp:
                        paginas_pendentes_snmp += contador_atual - ultimo_contador_snmp
                        ultimo_contador_snmp = contador_atual

                if impressoes_novos_ipp > 0:
                    paginas_pendentes_snmp = max(0, paginas_pendentes_snmp - impressoes_novos_ipp)
                    if paginas_pendentes_snmp == 0:
                        ciclos_espera_ipp = 0

                if paginas_pendentes_snmp > 0:
                    _, fila_ativa = await consultar_ipp(client, which_jobs="not-completed")
                    if len(fila_ativa) > 0:
                        ciclos_espera_ipp = 0
                    else:
                        ciclos_espera_ipp += 1
                        if ciclos_espera_ipp >= 2:
                            registro_tcp = {
                                "id_trabalho": f"TCP-{ultimo_contador_snmp}",
                                "protocolo": "TCP/9100",
                                "documento": "Impressão direta (título oculto pelo TCP/9100)",
                                "usuario": "Estação via IP:Porta (não identificado)",
                                "status": "completed",
                                "paginas_impressas": paginas_pendentes_snmp,
                                "impressoes_totais": paginas_pendentes_snmp,
                                "tamanho_kb": 0,
                                "tempo_conclusao": 0,
                                "registrado_em": datetime.now().isoformat(timespec="seconds"),
                            }
                            historico.append(registro_tcp)
                            mudou = True
                            print(
                                f"[TCP/9100] #{registro_tcp['id_trabalho']} | "
                                f"Impressão direta registrada ({paginas_pendentes_snmp} pág.)"
                            )
                            paginas_pendentes_snmp = 0
                            ciclos_espera_ipp = 0

                if mudou:
                    salvar_arquivo()
            except asyncio.CancelledError:
                break
            except httpx.HTTPError as e:
                if impressora_online is not False:
                    print(
                        f"[AVISO] Impressora sem resposta ({type(e).__name__}: {e}). "
                        "Tentando novamente em segundo plano..."
                    )
                impressora_online = False
            except Exception as e:
                print(f"[ERRO INTERNO] {type(e).__name__}: {e}")
                traceback.print_exc()

            await asyncio.sleep(INTERVALO_SEGUNDOS)


@asynccontextmanager
async def lifespan(app: FastAPI):
    carregar_arquivo()
    task = asyncio.create_task(coletor_impressoes())
    yield
    task.cancel()


app = FastAPI(
    lifespan=lifespan,
    docs_url="/docs" if DEBUG_MODE else None,
    redoc_url="/redoc" if DEBUG_MODE else None,
)


@app.get("/", response_class=HTMLResponse)
def pagina_inicial():
    return (BASE_DIR / "index.html").read_text(encoding="utf-8")


@app.get("/historico-rede")
def obter_historico(limite: int = Query(default=10, ge=1, le=MAX_REGISTROS)):
    trabalhos = list(reversed(historico))[:limite]
    paginas_ipp = sum(
        para_int(t.get("paginas_impressas"))
        for t in historico
        if t.get("protocolo", "IPP") == "IPP"
    )
    paginas_tcp = sum(
        para_int(t.get("paginas_impressas"))
        for t in historico
        if t.get("protocolo") == "TCP/9100"
    )
    return {
        "impressora": IDENTIFICADOR_PUBLICO,
        "contador_fisico_total": estado_impressora["contador_fisico_total"],
        "resumo": {
            "registros_armazenados": len(historico),
            "paginas_ipp": paginas_ipp,
            "paginas_tcp_9100": paginas_tcp,
        },
        "quantidade": len(trabalhos),
        "trabalhos": trabalhos,
    }


@app.get("/fila-rede")
async def obter_fila_ativa():
    try:
        async with httpx.AsyncClient(timeout=5.0, verify=IPP_VERIFICAR_SSL) as client:
            status_ipp, trabalhos = await consultar_ipp(client, which_jobs="not-completed")
        return {
            "online": True,
            "impressora": IDENTIFICADOR_PUBLICO,
            "status_ipp": hex(status_ipp),
            "quantidade_na_fila": len(trabalhos),
            "trabalhos": trabalhos,
        }
    except httpx.HTTPError as e:
        return {
            "online": False,
            "impressora": IDENTIFICADOR_PUBLICO,
            "erro": f"Impressora sem resposta ({type(e).__name__})",
            "quantidade_na_fila": 0,
            "trabalhos": [],
        }
    except Exception as e:
        print(f"[ERRO INTERNO /fila-rede] {type(e).__name__}: {e}")
        traceback.print_exc()
        return {
            "online": False,
            "impressora": IDENTIFICADOR_PUBLICO,
            "erro": f"Erro interno na API ({type(e).__name__})",
            "quantidade_na_fila": 0,
            "trabalhos": [],
        }


if DEBUG_MODE:

    @app.get("/debug-ipp")
    async def debug_ipp():
        try:
            contador_snmp = await consultar_contador_snmp()
            async with httpx.AsyncClient(timeout=5.0, verify=IPP_VERIFICAR_SSL) as client:
                status_ipp, jobs = await consultar_ipp(client, which_jobs="completed")
            return {
                "online": True,
                "ipp_status": hex(status_ipp),
                "contador_paginas_snmp": contador_snmp,
                "quantidade_jobs_ipp": len(jobs),
                "jobs_ipp": jobs[:5],
            }
        except httpx.HTTPError as e:
            return {
                "online": False,
                "erro": f"Falha ao conectar na impressora ({type(e).__name__})",
            }
        except Exception as e:
            traceback.print_exc()
            return {
                "online": False,
                "erro": f"Erro interno ({type(e).__name__}: {e})",
            }