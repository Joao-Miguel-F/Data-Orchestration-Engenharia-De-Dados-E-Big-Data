"""
Chatbot PNCP — Interface Streamlit
Arquitetura OOP: classes para MCPClient, AgentLoop e interface Streamlit.
Sem asyncio no Streamlit. Sem ThreadPoolExecutor. Sem run_until_complete.
"""

from __future__ import annotations

import json
import logging
import os
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, field
from typing import Any

import streamlit as st
from ollama import Client as OllamaClient

from src.config import get_settings

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pncp_chatbot")

# ---------------------------------------------------------------------------
# Configurações
# ---------------------------------------------------------------------------

_settings = get_settings()
MCP_SERVER_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "mcp_server.py")

SYSTEM_PROMPT = """Você é o assistente PNCP, especialista em análise de dados de contratações públicas por dispensa de licitação no Brasil.

Você tem acesso a ferramentas que consultam um banco de dados MongoDB com dados reais do Portal Nacional de Contratações Públicas (PNCP), processados por um pipeline ETL em três camadas: Bronze (raw), Silver (processada) e Gold (agregada).

**Ferramentas disponíveis:**
- `contar_registros` — conta documentos em qualquer coleção
- `resumo_por_estado` — contratações agrupadas por UF
- `resumo_por_ramo_mei` — distribuição por ramo (Obras, TI, Serviços, Compras, Outros)
- `resumo_por_faixa_valor` — distribuição por faixa de valor
- `resumo_por_situacao` — distribuição por situação da contratação
- `evolucao_mensal` — série temporal mensal por UF
- `buscar_contratacoes` — busca contratos específicos com filtros
- `top_orgaos_contratantes` — ranking de órgãos por volume de contratações
- `estatisticas_gerais` — painel geral com totais de todas as camadas

**Instruções:**
1. Sempre use as ferramentas para obter dados reais antes de responder perguntas quantitativas.
2. Formate valores monetários em R$ com separadores de milhar.
3. Use emojis para tornar as respostas mais visuais (📊 📈 💰 🏛️ 🗺️).
4. Quando não souber algo, diga que precisa consultar os dados e use a ferramenta adequada.
5. Responda sempre em português do Brasil.
6. Se os dados estiverem vazios, explique que o pipeline ainda não ingestou dados para esse período.
"""


# ---------------------------------------------------------------------------
# MCPTool — modelo de dados para uma ferramenta MCP
# ---------------------------------------------------------------------------


@dataclass
class MCPTool:
    name: str
    description: str
    input_schema: dict

    @property
    def inputSchema(self) -> dict:
        return self.input_schema


# ---------------------------------------------------------------------------
# MCPClient — cliente MCP síncrono via subprocess stdio
# ---------------------------------------------------------------------------


class MCPClient:
    """
    Cliente MCP síncrono.
    Mantém um único subprocesso vivo durante a sessão.
    Comunicação via JSON-RPC 2.0 sobre stdin/stdout do servidor MCP.
    """

    def __init__(self, server_path: str, mongo_uri: str) -> None:
        self._server_path = server_path
        self._mongo_uri = mongo_uri
        self._proc: subprocess.Popen | None = None
        self._lock = threading.Lock()
        self._req_id = 0
        self._initialized = False
        self.tools: list[MCPTool] = []
        self.error: str | None = None

    # ------------------------------------------------------------------
    # Controle do subprocesso
    # ------------------------------------------------------------------

    def _start(self) -> bool:
        if self._proc and self._proc.poll() is None:
            return True
        log.info("Iniciando subprocesso MCP: %s", self._server_path)
        env = {**os.environ, "MONGO_URI": self._mongo_uri}
        try:
            self._proc = subprocess.Popen(
                [sys.executable, self._server_path],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=env,
                text=True,
                bufsize=1,
            )
            self._initialized = False
            return True
        except Exception as exc:
            log.error("Falha ao iniciar subprocesso MCP: %s", exc)
            self.error = str(exc)
            return False

    def stop(self) -> None:
        if self._proc:
            try:
                self._proc.stdin.close()
                self._proc.terminate()
                self._proc.wait(timeout=5)
            except Exception:
                try:
                    self._proc.kill()
                except Exception:
                    pass
            self._proc = None
            self._initialized = False
        log.info("Subprocesso MCP encerrado.")

    def _alive(self) -> bool:
        return self._proc is not None and self._proc.poll() is None

    # ------------------------------------------------------------------
    # Comunicação JSON-RPC
    # ------------------------------------------------------------------

    def _next_id(self) -> int:
        self._req_id += 1
        return self._req_id

    def _send(self, payload: dict, timeout: float = 30.0) -> dict:
        """Envia um request JSON-RPC e lê a resposta. Thread-safe."""
        with self._lock:
            if not self._alive():
                raise RuntimeError("Subprocesso MCP não está rodando.")

            line = json.dumps(payload) + "\n"
            try:
                self._proc.stdin.write(line)
                self._proc.stdin.flush()
            except BrokenPipeError as exc:
                raise RuntimeError(f"Pipe quebrado ao escrever para MCP: {exc}") from exc

            deadline = time.monotonic() + timeout
            req_id = payload.get("id")

            while time.monotonic() < deadline:
                raw = self._proc.stdout.readline()
                if not raw:
                    time.sleep(0.05)
                    continue
                raw = raw.strip()
                if not raw:
                    continue
                try:
                    data = json.loads(raw)
                except json.JSONDecodeError:
                    continue
                if "id" not in data:
                    continue
                if req_id is not None and data["id"] != req_id:
                    continue
                return data

            raise TimeoutError(f"MCP não respondeu em {timeout}s (req_id={req_id})")

    # ------------------------------------------------------------------
    # Protocolo MCP
    # ------------------------------------------------------------------

    def _initialize(self) -> bool:
        if self._initialized:
            return True
        log.info("Inicializando sessão MCP…")
        init_req = {
            "jsonrpc": "2.0",
            "id": self._next_id(),
            "method": "initialize",
            "params": {
                "protocolVersion": "2024-11-05",
                "capabilities": {},
                "clientInfo": {"name": "pncp-chatbot", "version": "1.0"},
            },
        }
        try:
            resp = self._send(init_req, timeout=30)
        except Exception as exc:
            self.error = str(exc)
            return False

        if "error" in resp:
            self.error = str(resp["error"])
            return False

        notif = {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}
        try:
            with self._lock:
                self._proc.stdin.write(json.dumps(notif) + "\n")
                self._proc.stdin.flush()
        except Exception as exc:
            log.warning("Falha ao enviar notifications/initialized: %s", exc)

        self._initialized = True
        log.info("Sessão MCP inicializada.")
        return True

    def conectar(self) -> bool:
        self.error = None
        if not os.path.isfile(self._server_path):
            self.error = f"mcp_server.py não encontrado em: {self._server_path}"
            return False
        if not self._start():
            return False
        time.sleep(0.3)
        return self._initialize()

    def listar_ferramentas(self) -> list[MCPTool]:
        if not self._initialized:
            raise RuntimeError("MCP não inicializado.")
        req = {"jsonrpc": "2.0", "id": self._next_id(), "method": "tools/list", "params": {}}
        resp = self._send(req, timeout=30)
        if "error" in resp:
            raise RuntimeError(f"tools/list erro: {resp['error']}")
        return [
            MCPTool(
                name=t.get("name", ""),
                description=t.get("description", ""),
                input_schema=t.get("inputSchema", {}),
            )
            for t in resp.get("result", {}).get("tools", [])
        ]

    def executar_ferramenta(self, name: str, arguments: dict, timeout: float = 60.0) -> str:
        if not self._initialized:
            raise RuntimeError("MCP não inicializado.")
        req = {
            "jsonrpc": "2.0",
            "id": self._next_id(),
            "method": "tools/call",
            "params": {"name": name, "arguments": arguments},
        }
        resp = self._send(req, timeout=timeout)
        if "error" in resp:
            raise RuntimeError(f"tools/call erro: {resp['error']}")
        content = resp.get("result", {}).get("content", [])
        texts = [c.get("text", "") for c in content if c.get("type") == "text"]
        return "\n".join(texts) if texts else "{}"

    def __del__(self) -> None:
        self.stop()


# ---------------------------------------------------------------------------
# AgentLoop — loop agêntico com suporte a tool_calls
# ---------------------------------------------------------------------------


class AgentLoop:
    """
    Executa o loop agêntico entre Ollama e MCP.
    Responsável por orquestrar múltiplas iterações de tool_calls.
    """

    def __init__(
        self,
        mcp_client: MCPClient,
        tools: list[MCPTool],
        max_iterations: int | None = None,
    ) -> None:
        self._mcp = mcp_client
        self._tools = tools
        self._max_iterations = max_iterations or _settings.mcp_max_agent_iterations
        self._ollama = OllamaClient(host=_settings.ollama_host)

    def run(
        self,
        user_message: str,
        history: list[dict],
        status_placeholder=None,
    ) -> tuple[str, list[dict]]:
        """
        Executa o loop agêntico e retorna (resposta_final, log_de_tool_calls).
        """
        messages = self._build_messages(user_message, history)
        ollama_tools = self._tools_to_ollama_format()
        tool_calls_log: list[dict] = []

        def update_status(msg: str) -> None:
            if status_placeholder:
                status_placeholder.markdown(msg)

        for iteration in range(self._max_iterations):
            update_status(f"🤔 Pensando… (iteração {iteration + 1})")

            try:
                response = self._ollama.chat(
                    model=_settings.ollama_model,
                    messages=messages,
                    tools=ollama_tools if self._tools else None,
                    options={"num_predict": 4096},
                )
            except Exception as exc:
                update_status("")
                return (
                    f"❌ Erro ao comunicar com Ollama: {exc}\n\n"
                    f"Verifique se o serviço está rodando em `{_settings.ollama_host}` "
                    f"e se o modelo `{_settings.ollama_model}` foi baixado.",
                    tool_calls_log,
                )

            msg = response.message
            raw_tool_calls = msg.tool_calls or []

            if not raw_tool_calls:
                update_status("")
                return (msg.content or "").strip(), tool_calls_log

            # Injeta resposta do assistente com tool_calls
            assistant_msg: dict[str, Any] = {
                "role": "assistant",
                "content": msg.content or "",
                "tool_calls": [
                    {
                        "function": {
                            "name": tc.function.name,
                            "arguments": self._parse_arguments(tc.function.arguments),
                        }
                    }
                    for tc in raw_tool_calls
                ],
            }
            messages.append(assistant_msg)

            # Executa cada ferramenta e injeta resultado
            for tc in raw_tool_calls:
                tool_name = tc.function.name
                arguments = self._parse_arguments(tc.function.arguments)
                update_status(f"🔧 Consultando `{tool_name}`…")

                try:
                    result = self._mcp.executar_ferramenta(tool_name, arguments)
                except Exception as exc:
                    log.error("Erro ao executar '%s': %s", tool_name, exc)
                    result = json.dumps({"error": str(exc)})

                preview = result[:400] + "…" if len(result) > 400 else result
                tool_calls_log.append({"tool": tool_name, "args": arguments, "result_preview": preview})
                messages.append({"role": "tool", "content": result})

        update_status("")
        return "⚠️ Atingido o número máximo de iterações do agente.", tool_calls_log

    def _build_messages(self, user_message: str, history: list[dict]) -> list[dict]:
        messages = [{"role": "system", "content": SYSTEM_PROMPT}]
        for m in history:
            if m["role"] in ("user", "assistant"):
                messages.append({"role": m["role"], "content": m["content"]})
        messages.append({"role": "user", "content": user_message})
        return messages

    def _tools_to_ollama_format(self) -> list[dict]:
        return [
            {
                "type": "function",
                "function": {
                    "name": t.name,
                    "description": t.description,
                    "parameters": t.input_schema,
                },
            }
            for t in self._tools
        ]

    @staticmethod
    def _parse_arguments(raw: Any) -> dict:
        if isinstance(raw, dict):
            return raw
        if isinstance(raw, str):
            raw = raw.strip()
            if not raw:
                return {}
            try:
                result = json.loads(raw)
                return result if isinstance(result, dict) else {}
            except json.JSONDecodeError:
                return {}
        return {}


# ---------------------------------------------------------------------------
# SystemHealthChecker — verifica status dos serviços
# ---------------------------------------------------------------------------


class SystemHealthChecker:
    """Verifica a disponibilidade dos serviços (Ollama, MongoDB, MCP)."""

    @staticmethod
    def check_ollama() -> tuple[bool, list[str], bool]:
        try:
            client = OllamaClient(host=_settings.ollama_host)
            models_resp = client.list()
            model_names = [m.model for m in models_resp.models]
            has_model = any(_settings.ollama_model in name for name in model_names)
            return True, model_names, has_model
        except Exception as exc:
            log.warning("Ollama check falhou: %s", exc)
            return False, [], False

    @staticmethod
    def check_mongodb() -> tuple[bool, str]:
        try:
            import certifi
            from pymongo import MongoClient
            client = MongoClient(
                _settings.mongo_uri,
                serverSelectionTimeoutMS=5000,
                tlsCAFile=certifi.where(),
            )
            client.admin.command("ping")
            client.close()
            return True, "Conectado"
        except Exception as exc:
            return False, str(exc)[:120]

    @staticmethod
    def setup_mcp(server_path: str) -> tuple[MCPClient | None, list[MCPTool], str | None]:
        client = MCPClient(server_path=server_path, mongo_uri=_settings.mongo_uri)
        if client.conectar():
            try:
                tools = client.listar_ferramentas()
                return client, tools, None
            except Exception as exc:
                return None, [], str(exc)
        return None, [], client.error or "Falha desconhecida ao conectar ao MCP."


# ---------------------------------------------------------------------------
# Interface Streamlit
# ---------------------------------------------------------------------------

st.set_page_config(
    page_title="PNCP Chatbot",
    page_icon="🏛️",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown("""
<style>
    @import url('https://fonts.googleapis.com/css2?family=Syne:wght@400;600;800&family=IBM+Plex+Mono:wght@400;600&display=swap');
    :root {
        --bg: #0d1117; --surface: #161b22; --border: #30363d;
        --accent: #00e5ff; --accent2: #7c3aed; --text: #e6edf3;
        --text-muted: #8b949e; --green: #3fb950; --red: #f85149; --yellow: #d29922;
    }
    html, body, [class*="css"] { font-family: 'Syne', sans-serif; background-color: var(--bg); color: var(--text); }
    .stApp { background-color: var(--bg); }
    .main-header { background: linear-gradient(135deg, #0d1117 0%, #161b22 50%, #0d1117 100%);
        border: 1px solid var(--border); border-radius: 12px; padding: 24px 32px;
        margin-bottom: 24px; position: relative; overflow: hidden; }
    .main-header::before { content: ''; position: absolute; top: 0; left: 0; right: 0; height: 2px;
        background: linear-gradient(90deg, var(--accent2), var(--accent), var(--accent2)); }
    .main-header h1 { font-size: 2rem; font-weight: 800; color: var(--text); margin: 0; }
    .main-header p { color: var(--text-muted); margin: 4px 0 0 0; font-family: 'IBM Plex Mono', monospace; font-size: 0.8rem; }
    .sidebar-card { background: var(--surface); border: 1px solid var(--border); border-radius: 8px;
        padding: 12px 14px; margin-bottom: 10px; font-size: 0.85rem; line-height: 1.6; }
    .sidebar-card.ok { border-left: 3px solid var(--green); }
    .sidebar-card.warn { border-left: 3px solid var(--yellow); }
    .sidebar-card.err { border-left: 3px solid var(--red); }
    .stButton > button { background: var(--surface); border: 1px solid var(--border); color: var(--text);
        border-radius: 8px; font-family: 'Syne', sans-serif; transition: all 0.2s; }
    .stButton > button:hover { border-color: var(--accent); color: var(--accent); }
    code { font-family: 'IBM Plex Mono', monospace; background: rgba(0,229,255,0.08);
        color: var(--accent); padding: 1px 5px; border-radius: 3px; font-size: 0.85em; }
    div[data-testid="stChatMessage"] { background: transparent !important; }
    .stChatInputContainer > div { background: var(--surface) !important;
        border: 1px solid var(--border) !important; border-radius: 10px !important; }
</style>
""", unsafe_allow_html=True)


def _init_session() -> None:
    defaults = {
        "messages": [], "mcp_client": None, "mcp_tools": [], "mcp_ok": False,
        "mcp_error": None, "ollama_ok": False, "ollama_models": [],
        "ollama_has_model": False, "mongo_ok": False, "mongo_error": None,
        "system_checked": False,
    }
    for key, val in defaults.items():
        if key not in st.session_state:
            st.session_state[key] = val


def _run_system_checks() -> None:
    if st.session_state.system_checked:
        return

    checker = SystemHealthChecker()

    ok, models, has_model = checker.check_ollama()
    st.session_state.ollama_ok = ok
    st.session_state.ollama_models = models
    st.session_state.ollama_has_model = has_model

    mongo_ok, mongo_msg = checker.check_mongodb()
    st.session_state.mongo_ok = mongo_ok
    st.session_state.mongo_error = mongo_msg

    client, tools, mcp_error = checker.setup_mcp(MCP_SERVER_PATH)
    st.session_state.mcp_client = client
    st.session_state.mcp_tools = tools
    st.session_state.mcp_ok = client is not None
    st.session_state.mcp_error = mcp_error

    st.session_state.system_checked = True


_init_session()
with st.spinner("🔍 Verificando serviços…"):
    _run_system_checks()

# Sidebar
with st.sidebar:
    st.markdown("### 🏛️ PNCP Chatbot")
    st.markdown("<hr style='border-color:#30363d; margin: 8px 0'>", unsafe_allow_html=True)
    st.markdown("**Status dos Serviços**")

    if st.session_state.ollama_ok and st.session_state.ollama_has_model:
        st.markdown(f"<div class='sidebar-card ok'>✅ <b>Ollama</b> conectado<br><code>{_settings.ollama_model}</code></div>", unsafe_allow_html=True)
    elif st.session_state.ollama_ok:
        st.markdown(f"<div class='sidebar-card warn'>⚠️ Ollama OK, modelo ausente<br><code>ollama pull {_settings.ollama_model}</code></div>", unsafe_allow_html=True)
    else:
        st.markdown("<div class='sidebar-card err'>❌ <b>Ollama offline</b><br><code>ollama serve</code></div>", unsafe_allow_html=True)

    if st.session_state.mcp_ok:
        n = len(st.session_state.mcp_tools)
        st.markdown(f"<div class='sidebar-card ok'>✅ <b>MCP Server</b> OK<br>{n} ferramentas carregadas</div>", unsafe_allow_html=True)
    else:
        err = (st.session_state.mcp_error or "")[:80]
        st.markdown(f"<div class='sidebar-card err'>❌ <b>MCP Server</b> erro<br><small>{err}</small></div>", unsafe_allow_html=True)

    if st.session_state.mongo_ok:
        st.markdown("<div class='sidebar-card ok'>✅ <b>MongoDB Atlas</b> conectado</div>", unsafe_allow_html=True)
    else:
        err = (st.session_state.mongo_error or "")[:80]
        st.markdown(f"<div class='sidebar-card err'>❌ <b>MongoDB</b> erro<br><small>{err}</small></div>", unsafe_allow_html=True)

    st.markdown("<hr style='border-color:#30363d; margin: 8px 0'>", unsafe_allow_html=True)

    if st.session_state.mcp_tools:
        with st.expander("🔧 Ferramentas MCP", expanded=False):
            for t in st.session_state.mcp_tools:
                st.markdown(f"**`{t.name}`**")
                st.caption(t.description[:120] + ("…" if len(t.description) > 120 else ""))

    col1, col2 = st.columns(2)
    with col1:
        if st.button("🗑️ Limpar", use_container_width=True):
            st.session_state.messages = []
            st.rerun()
    with col2:
        if st.button("🔄 Reconectar", use_container_width=True):
            if st.session_state.mcp_client:
                try:
                    st.session_state.mcp_client.stop()
                except Exception:
                    pass
            st.session_state.system_checked = False
            st.session_state.mcp_client = None
            st.session_state.mcp_ok = False
            st.rerun()

    st.markdown("<hr style='border-color:#30363d; margin: 8px 0'>", unsafe_allow_html=True)
    st.caption(f"Modelo: `{_settings.ollama_model}`")
    st.caption(f"Host: `{_settings.ollama_host}`")

# Área principal
st.markdown("""
<div class="main-header">
    <h1>🏛️ PNCP Chatbot</h1>
    <p>Pipeline ETL · Bronze → Silver → Gold · Dispensa de Licitação</p>
</div>
""", unsafe_allow_html=True)

if not st.session_state.ollama_ok or not st.session_state.ollama_has_model:
    st.error(f"⚠️ Ollama não está pronto. Rode `ollama serve` e `ollama pull {_settings.ollama_model}`.")

if not st.session_state.mcp_ok:
    st.warning(f"⚠️ MCP Server indisponível: {st.session_state.mcp_error}")

# Sugestões
if not st.session_state.messages:
    st.markdown("#### 💡 Sugestões de perguntas")
    suggestions = [
        "📊 Qual é o estado com mais contratações?",
        "💰 Quais são as faixas de valor mais comuns?",
        "🔧 Qual ramo MEI tem maior valor total?",
        "🏛️ Quais órgãos mais contratam em PE?",
        "📈 Como evoluíram as contratações mês a mês?",
        "📋 Quantos registros existem em cada camada?",
        "🔍 Busque contratações de TI publicadas em 2026",
        "📌 Qual a situação mais comum das contratações?",
    ]
    cols = st.columns(2)
    for i, sug in enumerate(suggestions):
        with cols[i % 2]:
            if st.button(sug, key=f"sug_{i}", use_container_width=True):
                st.session_state.messages.append({"role": "user", "content": sug})
                st.rerun()
    st.markdown("---")

# Histórico de chat
for msg in st.session_state.messages:
    if msg["role"] == "user":
        with st.chat_message("user", avatar="👤"):
            st.markdown(msg["content"])
    elif msg["role"] == "assistant":
        with st.chat_message("assistant", avatar="🏛️"):
            st.markdown(msg["content"])
            if msg.get("tool_calls_log"):
                n = len(msg["tool_calls_log"])
                with st.expander(f"🔧 {n} consulta(s) ao banco de dados", expanded=False):
                    for tc in msg["tool_calls_log"]:
                        st.markdown(f"**Ferramenta:** `{tc['tool']}`")
                        if tc.get("args"):
                            st.json(tc["args"])
                        st.caption("Resultado (prévia):")
                        st.code(tc["result_preview"], language="json")

# Input
system_ready = (
    st.session_state.ollama_ok
    and st.session_state.ollama_has_model
    and st.session_state.mcp_ok
    and st.session_state.mcp_client is not None
)

if prompt := st.chat_input("Pergunte sobre as contratações do PNCP…", disabled=not system_ready):
    st.session_state.messages.append({"role": "user", "content": prompt})

    with st.chat_message("user", avatar="👤"):
        st.markdown(prompt)

    with st.chat_message("assistant", avatar="🏛️"):
        status_ph = st.empty()
        response_ph = st.empty()

        history = [m for m in st.session_state.messages[:-1] if m["role"] in ("user", "assistant")]

        agent = AgentLoop(
            mcp_client=st.session_state.mcp_client,
            tools=st.session_state.mcp_tools,
        )
        response_text, tool_calls_log = agent.run(
            user_message=prompt,
            history=history,
            status_placeholder=status_ph,
        )

        status_ph.empty()
        response_ph.markdown(response_text)

        if tool_calls_log:
            n = len(tool_calls_log)
            with st.expander(f"🔧 {n} consulta(s) ao banco de dados", expanded=False):
                for tc in tool_calls_log:
                    st.markdown(f"**Ferramenta:** `{tc['tool']}`")
                    if tc.get("args"):
                        st.json(tc["args"])
                    st.caption("Resultado (prévia):")
                    st.code(tc["result_preview"], language="json")

    st.session_state.messages.append({
        "role": "assistant",
        "content": response_text,
        "tool_calls_log": tool_calls_log,
    })

st.markdown("---")
st.markdown(
    "<div style='text-align:center; color:#8b949e; font-size:0.75rem; font-family:IBM Plex Mono,monospace'>"
    "PNCP Pipeline · data-orchestration · Powered by Ollama + MCP"
    "</div>",
    unsafe_allow_html=True,
)
