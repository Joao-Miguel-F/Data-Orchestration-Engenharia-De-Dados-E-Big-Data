"""
Módulo de ingestão de dados da API PNCP.
Implementado com classe orientada a objetos e validação Pydantic.
"""

from __future__ import annotations

import logging
import time
from typing import Iterator

import requests

from src.config import Settings, get_settings
from src.models import ContratacaoRaw, PaginaAPI

log = logging.getLogger(__name__)


class PNCPIngestionClient:
    """
    Cliente HTTP para coleta paginada da API PNCP.

    Responsabilidades:
    - Construir parâmetros de requisição
    - Executar requisições com retry automático
    - Iterar sobre todas as páginas de um período
    - Validar e retornar modelos Pydantic
    """

    def __init__(self, settings: Settings | None = None) -> None:
        self._settings = settings or get_settings()
        self._session = requests.Session()
        self._session.headers.update({"Accept": "application/json"})

    # ------------------------------------------------------------------
    # Interface pública
    # ------------------------------------------------------------------

    def iter_pages(
        self,
        data_inicial: str,
        data_final: str,
        uf: str | None = None,
    ) -> Iterator[tuple[int, int, list[ContratacaoRaw]]]:
        """
        Itera sobre todas as páginas da API para o período informado.

        Yields:
            (pagina_atual, total_paginas, lista_de_registros)
        """
        s = self._settings

        primeira = self._fetch_page(
            data_inicial=data_inicial,
            data_final=data_final,
            uf=uf,
            pagina=1,
        )
        if primeira is None:
            log.warning("Nenhum dado retornado na primeira página.")
            return

        log.info(
            "Total de registros: %d | Total de páginas: %d",
            primeira.total_registros,
            primeira.total_paginas,
        )

        yield 1, primeira.total_paginas, self._parse_records(primeira.data)

        for pagina in range(2, primeira.total_paginas + 1):
            time.sleep(s.pncp_delay_segundos)
            resultado = self._fetch_page(
                data_inicial=data_inicial,
                data_final=data_final,
                uf=uf,
                pagina=pagina,
            )
            records = self._parse_records(resultado.data) if resultado else []
            yield pagina, primeira.total_paginas, records

    def close(self) -> None:
        """Fecha a sessão HTTP."""
        self._session.close()

    def __enter__(self) -> "PNCPIngestionClient":
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    # ------------------------------------------------------------------
    # Métodos privados
    # ------------------------------------------------------------------

    def _build_params(
        self,
        data_inicial: str,
        data_final: str,
        pagina: int,
        uf: str | None,
    ) -> dict:
        s = self._settings
        params: dict = {
            "dataInicial": data_inicial,
            "dataFinal": data_final,
            "codigoModalidadeContratacao": s.pncp_modalidade,
            "pagina": pagina,
            "tamanhoPagina": s.pncp_tamanho_pagina,
        }
        if uf:
            params["uf"] = uf.upper()
        return params

    def _fetch_page(
        self,
        data_inicial: str,
        data_final: str,
        pagina: int,
        uf: str | None = None,
    ) -> PaginaAPI | None:
        """Busca uma página com retry automático. Retorna None em caso de falha total."""
        s = self._settings
        params = self._build_params(data_inicial, data_final, pagina, uf)

        for tentativa in range(1, s.pncp_tentativas + 1):
            try:
                response = self._session.get(
                    s.pncp_base_url,
                    params=params,
                    timeout=s.pncp_timeout,
                )
                response.raise_for_status()

                try:
                    raw_json = response.json()
                except ValueError:
                    log.debug("Resposta vazia na página %d — sem dados para o período.", pagina)
                    return None

                return PaginaAPI.model_validate(raw_json)

            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
                log.warning(
                    "[TIMEOUT/REDE] página %d (tentativa %d/%d): %s",
                    pagina, tentativa, s.pncp_tentativas, exc,
                )
                if tentativa < s.pncp_tentativas:
                    espera = 10 * tentativa
                    log.info("Aguardando %ds antes de tentar novamente…", espera)
                    time.sleep(espera)

            except requests.exceptions.HTTPError as exc:
                status = exc.response.status_code if exc.response is not None else 0
                if status < 500:
                    log.debug("HTTP %d na página %d — sem dados.", status, pagina)
                    return None
                log.warning("[ERRO HTTP %d] página %d: %s", status, pagina, exc)
                if tentativa < s.pncp_tentativas:
                    time.sleep(10 * tentativa)

            except requests.exceptions.RequestException as exc:
                log.warning(
                    "[ERRO REDE] página %d (tentativa %d/%d): %s",
                    pagina, tentativa, s.pncp_tentativas, exc,
                )
                if tentativa < s.pncp_tentativas:
                    time.sleep(5 * tentativa)

        log.error("Falha definitiva ao buscar página %d após %d tentativas.", pagina, s.pncp_tentativas)
        return None

    @staticmethod
    def _parse_records(raw_list: list[dict]) -> list[ContratacaoRaw]:
        """Valida e converte uma lista de dicionários em modelos Pydantic."""
        records: list[ContratacaoRaw] = []
        for item in raw_list:
            try:
                records.append(ContratacaoRaw.model_validate(item))
            except Exception as exc:
                log.debug("Registro inválido ignorado: %s — %s", item.get("numeroControlePNCP"), exc)
        return records
