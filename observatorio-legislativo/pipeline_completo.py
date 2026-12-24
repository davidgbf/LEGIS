# LEGIS 2.0 - Pipeline completo de coleta, classificação e exportação de dados legislativos
# pip install requests pandas google-genai python-dotenv -q

import hashlib
import io
import json
import os
import re
import sqlite3
import time
import unicodedata
from datetime import date, datetime
from pathlib import Path

import pandas as pd
import requests

from dotenv import load_dotenv
load_dotenv()

BASE_ARQUIVOS = "https://dadosabertos.camara.leg.br/arquivos"
BASE_API = "https://dadosabertos.camara.leg.br/api/v2"

ROOT_DIR = Path(".")
DATA_DIR = ROOT_DIR / "dados_legislativo"
DB_PATH = DATA_DIR / "legislativo.db"
ESPECTRO_PATH = ROOT_DIR / "espectro_partidos.json"
SITE_DATA_PATH = ROOT_DIR / "site" / "dados.json"

# 57ª Legislatura (2023–2026)
ID_LEGISLATURA = 57
ANOS = [2023, 2024, 2025, 2026]
TIPOS_PROPOSICAO = {"PL"}

# Config LLM (opcional): defina USAR_LLM=1 e GEMINI_API_KEY=... no ambiente
USAR_LLM = os.getenv("USAR_LLM", "0") == "1"
LLM_MODELO = os.getenv("LLM_MODELO", "gemini-3.5-flash-lite")
LLM_LIMITE_POR_EXECUCAO = int(os.getenv("LLM_LIMITE", "200"))
PROMPT_VERSAO = "v1.0-neutra"

STATUS_MAP = {
    1140: "aprovado",       # Transformado em Norma Jurídica
    1150: "avancado",       # Aguardando Sanção
    1160: "avancado",       # Aguardando Remessa à Sanção
    926:  "avancado",       # Aguardando Apreciação pelo Senado Federal
    929:  "avancado",       # Aguardando Redação Final
    924:  "em_tramitacao",  # Pronta para Pauta
    925:  "em_tramitacao",  # Tramitando em Conjunto
    923:  "arquivado",      # Arquivada
    930:  "arquivado",      # Enviada ao Arquivo
    937:  "arquivado",      # Vetado totalmente
    950:  "arquivado",      # Retirado pelo(a) Autor(a)
}

MACROTEMAS_RULES = {
    "Saúde": ["saude", "sus", "medicament", "hospital", "vacin", "doenc"],
    "Educação": ["educac", "ensino", "escola", "universidad", "professor", "mec", "fundeb"],
    "Segurança Pública": ["seguranca publica", "polici", "crime", "pena", "penal", "prision", "arma"],
    "Emprego e Trabalho": ["trabalho", "emprego", "clt", "salario", "trabalhador", "previdenc", "aposentad"],
    "Economia e Tributação": ["econom", "tribut", "impost", "fiscal", "financas", "orcament"],
    "Meio Ambiente": ["meio ambiente", "ambient", "florest", "clim", "sustentab", "desmatament"],
    "Direitos Humanos e Social": ["direitos humanos", "assistencia social", "crianca", "idoso", "mulher", "deficienc"],
    "Infraestrutura e Mobilidade": ["transport", "rodovi", "ferrovi", "energia", "saneament", "habitac", "telecom"],
}

PADROES_SIMBOLICOS = re.compile(
    r"\b("
    r"institui o dia (nacional|do|da|dos|das)|"
    r"inclui no calendario oficial|"
    r"confere o titulo de capital nacional|"
    r"denomina (a |o )?(rodovia|ponte|viaduto|aeroporto|estacao|trecho)|"
    r"inscreve o nome .* no livro dos herois|"
    r"declara .* patrimonio cultural imaterial|"
    r"concede o titulo de patrono"
    r")\b"
)

PADROES_TRIBUTARIO = re.compile(r"\b(isencao|aliquota|tributo|imposto|credito presumido|contribuicao social|orcamento)\b")
PADROES_PENAL = re.compile(r"\b(codigo penal|reclusao|detencao|tipifica|crime hediondo|pena de|aumento de pena|prisao)\b")

# Padroniza grafias de siglas entre arquivos da Câmara e espectro_partidos.json
NORMALIZA_SIGLA = {
    "UNIAO": "UNIÃO",
    "PCDOB": "PCdoB",
    "PROGRE": "PP",
    "REP": "REPUBLICANOS",
    "SDD": "SOLIDARIEDADE",
    "CDD": "CIDADANIA",
    "MISSAO": "MISSÃO",
}


def normalizar_texto(texto: str) -> str:
    if not isinstance(texto, str):
        return ""
    texto = unicodedata.normalize("NFKD", texto)
    texto = "".join(c for c in texto if not unicodedata.combining(c))
    return re.sub(r"\s+", " ", texto.lower()).strip()


def normalizar_sigla(sigla: str) -> str:
    if not isinstance(sigla, str) or not sigla.strip():
        return "SEM_PARTIDO"
    limpa = sigla.strip()
    chave = normalizar_texto(limpa).upper().replace(" ", "")
    return NORMALIZA_SIGLA.get(chave, limpa.upper())


def hash_classificacao(ementa: str, keywords: str) -> str:
    base = f"{PROMPT_VERSAO}|{LLM_MODELO}|{normalizar_texto(ementa)}|{normalizar_texto(keywords)}"
    return hashlib.sha256(base.encode("utf-8")).hexdigest()


def init_db(conn: sqlite3.Connection):
    conn.execute("""
        CREATE TABLE IF NOT EXISTS llm_cache (
            content_hash TEXT PRIMARY KEY,
            modelo TEXT,
            prompt_versao TEXT,
            natureza TEXT,
            abrangencia TEXT,
            resumo_simples TEXT,
            atualizado_em TEXT
        )
    """)
    conn.execute("""
        CREATE TABLE IF NOT EXISTS historico_deputados_cache (
            id_deputado INTEGER PRIMARY KEY,
            payload_json TEXT,
            atualizado_em TEXT
        )
    """)
    conn.commit()


def baixar_csv_camara(conjunto: str, ano: int, tentativas: int = 5) -> pd.DataFrame:
    url = f"{BASE_ARQUIVOS}/{conjunto}/csv/{conjunto}-{ano}.csv"
    raw_dir = DATA_DIR / "raw"
    raw_dir.mkdir(parents=True, exist_ok=True)
    destino = raw_dir / f"{conjunto}-{ano}.csv"
    parcial = raw_dir / f"{conjunto}-{ano}.csv.part"

    headers = {
        "User-Agent": "ObservatorioLegislativo/1.0 (https://dadosabertos.camara.leg.br)",
        "Accept-Encoding": "gzip, deflate",
        "Connection": "close",
    }

    ultimo_erro = None
    for tentativa in range(1, tentativas + 1):
        try:
            print(f"Baixando {url} (tentativa {tentativa}/{tentativas})...")
            with requests.get(
                url,
                headers=headers,
                stream=True,
                timeout=(20, 180),
            ) as resp:
                resp.raise_for_status()
                with open(parcial, "wb") as f:
                    for chunk in resp.iter_content(chunk_size=1024 * 256):
                        if chunk:
                            f.write(chunk)
            parcial.replace(destino)
            return pd.read_csv(
                destino,
                sep=";",
                encoding="utf-8-sig",
                low_memory=False,
                dtype=str,
            )
        except Exception as err:
            ultimo_erro = err
            if parcial.exists():
                parcial.unlink(missing_ok=True)
            espera = min(5 * (2 ** (tentativa - 1)), 45)
            print(f"  Falha ao baixar {conjunto}-{ano}.csv ({err}). Nova tentativa em {espera}s...")
            time.sleep(espera)

    raise RuntimeError(f"Não foi possível baixar {url} após {tentativas} tentativas: {ultimo_erro}")


def mapear_macrotemas(temas_lista: list[str], ementa: str) -> list[str]:
    texto_base = normalizar_texto(" ".join(temas_lista)) or normalizar_texto(ementa)
    encontrados = [
        macro for macro, palavras in MACROTEMAS_RULES.items()
        if any(p in texto_base for p in palavras)
    ]
    return encontrados or ["Outros"]


def classificar_heuristica(ementa: str) -> tuple[str, str]:
    norm = normalizar_texto(ementa)
    if PADROES_SIMBOLICOS.search(norm):
        return "homenagem_ou_simbolico", "regra_heuristica"
    if PADROES_PENAL.search(norm):
        return "penal_seguranca", "regra_heuristica"
    if PADROES_TRIBUTARIO.search(norm):
        return "tributario_orcamentario", "regra_heuristica"
    return "politica_publica_ou_regulacao", "regra_heuristica"


def coletar_proposicoes(anos: list[int]) -> tuple[pd.DataFrame, pd.DataFrame]:
    props_list, aut_list, tem_list = [], [], []
    for ano in anos:
        p = baixar_csv_camara("proposicoes", ano)
        a = baixar_csv_camara("proposicoesAutores", ano)
        t = baixar_csv_camara("proposicoesTemas", ano)

        p = p[p["siglaTipo"].isin(TIPOS_PROPOSICAO)].copy()
        ids = set(p["id"])
        a = a[a["idProposicao"].isin(ids)].copy()

        if "idProposicao" not in t.columns and "uriProposicao" in t.columns:
            t["idProposicao"] = t["uriProposicao"].str.rstrip("/").str.split("/").str[-1]
        t = t[t["idProposicao"].isin(ids)].copy()

        props_list.append(p)
        aut_list.append(a)
        tem_list.append(t)

    df_props = pd.concat(props_list, ignore_index=True).drop_duplicates(subset=["id"])
    df_autores = pd.concat(aut_list, ignore_index=True)
    df_temas = pd.concat(tem_list, ignore_index=True)

    # Apenas autores Deputados(as) e apenas autor principal para evitar dupla contagem
    mask_dep = df_autores["tipoAutor"].str.contains("deputado", case=False, na=False)
    mask_princ = (df_autores["proponente"] == "1") | (df_autores["ordemAssinatura"] == "1")
    df_princ = (
        df_autores[mask_dep & mask_princ]
        .sort_values(["idProposicao", "ordemAssinatura"])
        .drop_duplicates(subset=["idProposicao"])
        .copy()
    )
    df_princ["partido"] = df_princ["siglaPartidoAutor"].apply(normalizar_sigla)
    df_princ["uf"] = df_princ["siglaUFAutor"].fillna("ND").str.upper().str.strip()

    # Junta proposições com seu autor principal
    df = df_props.merge(
        df_princ[["idProposicao", "nomeAutor", "partido", "uf"]],
        left_on="id",
        right_on="idProposicao",
        how="inner",
    )

    df["ano_num"] = pd.to_numeric(df["ano"], errors="coerce").fillna(0).astype(int)
    df["cod_situacao"] = pd.to_numeric(df.get("ultimoStatus_idSituacao"), errors="coerce").fillna(0).astype(int)
    df["estagio"] = df["cod_situacao"].map(lambda c: STATUS_MAP.get(c, "em_tramitacao"))
    df["keywords"] = df.get("keywords", "").fillna("")

    temas_por_pl = (
        df_temas.groupby("idProposicao")["tema"]
        .apply(lambda s: sorted(set(s.dropna().astype(str))))
        .to_dict()
    )
    df["macrotemas_list"] = df.apply(
        lambda r: mapear_macrotemas(temas_por_pl.get(r["id"], []), r.get("ementa", "")),
        axis=1,
    )
    return df, df_temas


def aplicar_classificacao_com_cache(conn: sqlite3.Connection, df: pd.DataFrame) -> pd.DataFrame:
    """
    Aplica cache permanente do SQLite (hash SHA-256).
    - Se USAR_LLM=1 e GEMINI_API_KEY estiver definida, classifica itens inéditos (até LLM_LIMITE).
    - Caso contrário, usa as regras heurísticas transparentes (custo zero).
    """
    df = df.copy()
    df["content_hash"] = [hash_classificacao(e, k) for e, k in zip(df["ementa"], df["keywords"])]

    cache_df = pd.read_sql_query(
        "SELECT content_hash, natureza, abrangencia, resumo_simples FROM llm_cache", conn
    )
    cache_map = {
        r["content_hash"]: (r["natureza"], r["abrangencia"], r["resumo_simples"])
        for _, r in cache_df.iterrows()
    }

    if USAR_LLM and os.getenv("GEMINI_API_KEY"):
        from google import genai
        client = genai.Client(api_key=os.getenv("GEMINI_API_KEY"))

        hashes_ineditos = [
            (h, e, k) for h, e, k in zip(df["content_hash"], df["ementa"], df["keywords"])
            if h not in cache_map
        ]
        # Remove duplicatas e respeita o limite por execução
        vistos, lote = set(), []
        for item in hashes_ineditos:
            if item[0] not in vistos:
                vistos.add(item[0])
                lote.append(item)
            if len(lote) >= LLM_LIMITE_POR_EXECUCAO:
                break

        print(f"Classificando {len(lote)} PLs inéditos via {LLM_MODELO} (com cache SQLite)...")
        for h, ementa, kw in lote:
            prompt = f"""Classifique o projeto de lei abaixo de forma técnica, neutra e exclusivamente com base na ementa.
Responda APENAS um objeto JSON válido com as chaves:
- "natureza": uma entre ["politica_publica_ou_regulacao", "penal_seguranca", "tributario_orcamentario", "homenagem_ou_simbolico", "administrativo_outros"]
- "abrangencia": uma entre ["nacional", "setorial", "regional_ou_local"]
- "resumo_simples": frase objetiva e neutra (máx. 140 caracteres)

Ementa: {ementa}
Palavras-chave: {kw}"""
            try:
                resp = client.models.generate_content(
                    model=LLM_MODELO,
                    contents=prompt,
                    config={"response_mime_type": "application/json"},
                )
                parsed = json.loads(resp.text)
                nat = str(parsed.get("natureza", "administrativo_outros"))
                abr = str(parsed.get("abrangencia", "nacional"))
                res = str(parsed.get("resumo_simples", ""))[:160]
                conn.execute(
                    """INSERT OR REPLACE INTO llm_cache
                       (content_hash, modelo, prompt_versao, natureza, abrangencia, resumo_simples, atualizado_em)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (h, LLM_MODELO, PROMPT_VERSAO, nat, abr, res, datetime.utcnow().isoformat()),
                )
                conn.commit()
                cache_map[h] = (nat, abr, res)
            except Exception as err:
                print(f"Aviso: falha LLM para hash {h[:8]} ({err})")
            time.sleep(0.15)

    naturezas, fontes = [], []
    for h, ementa in zip(df["content_hash"], df["ementa"]):
        if h in cache_map:
            naturezas.append(cache_map[h][0])
            fontes.append(f"llm:{LLM_MODELO}")
        else:
            nat, fnt = classificar_heuristica(ementa)
            naturezas.append(nat)
            fontes.append(fnt)

    df["natureza"] = naturezas
    df["natureza_fonte"] = fontes
    return df


def listar_deputados_legislatura(id_leg: int) -> list[int]:
    ids = set()
    pagina = 1
    while True:
        resp = requests.get(
            f"{BASE_API}/deputados",
            params={"idLegislatura": id_leg, "itens": 100, "pagina": pagina},
            timeout=30,
        )
        resp.raise_for_status()
        dados = resp.json().get("dados", [])
        if not dados:
            break
        for d in dados:
            if d.get("id"):
                ids.add(int(d["id"]))
        if len(dados) < 100:
            break
        pagina += 1
    return sorted(ids)


def calcular_exposicao_deputados_mes(conn: sqlite3.Connection, anos: list[int]) -> dict[str, float]:
    """
    Calcula deputados-mês em exercício por (ano, partido, uf) usando /deputados/{id}/historico.
    Cacheia o JSON de cada deputado por 7 dias no SQLite para execuções rápidas.
    """
    ids_deps = listar_deputados_legislatura(ID_LEGISLATURA)
    print(f"Calculando tempo em exercício para {len(ids_deps)} deputados da {ID_LEGISLATURA}ª legislatura...")

    hoje = date.today()
    exposicao_dias: dict[tuple[int, str, str], float] = {}

    for idx, dep_id in enumerate(ids_deps, start=1):
        row = conn.execute(
            "SELECT payload_json, atualizado_em FROM historico_deputados_cache WHERE id_deputado = ?",
            (dep_id,),
        ).fetchone()

        eventos = None
        if row:
            atualizado = datetime.fromisoformat(row[1]).date()
            if (hoje - atualizado).days < 7:
                eventos = json.loads(row[0])

        if eventos is None:
            try:
                resp = requests.get(f"{BASE_API}/deputados/{dep_id}/historico", timeout=25)
                resp.raise_for_status()
                eventos = resp.json().get("dados", [])
                conn.execute(
                    "INSERT OR REPLACE INTO historico_deputados_cache VALUES (?, ?, ?)",
                    (dep_id, json.dumps(eventos, ensure_ascii=False), datetime.utcnow().isoformat()),
                )
                if idx % 25 == 0:
                    conn.commit()
                time.sleep(0.05)
            except Exception as err:
                print(f"Aviso: histórico indisponível para dep {dep_id}: {err}")
                continue

        # Filtra eventos da legislatura alvo e ordena cronologicamente
        evs = sorted(
            [e for e in eventos if e.get("idLegislatura") == ID_LEGISLATURA and e.get("dataHora")],
            key=lambda e: e["dataHora"],
        )
        em_exercicio = False
        for i, ev in enumerate(evs):
            sit_raw = (ev.get("situacao") or "").strip()
            # Quando 'situacao' vem vazio (ex.: registro de nome/partido no início
            # da legislatura ou mudança de partido), mantém o estado anterior!
            if sit_raw:
                em_exercicio = "exerc" in normalizar_texto(sit_raw)

            if not em_exercicio:
                continue

            dt_ini = datetime.fromisoformat(ev["dataHora"].replace("Z", "")).date()
            if i + 1 < len(evs):
                dt_fim = datetime.fromisoformat(evs[i + 1]["dataHora"].replace("Z", "")).date()
            else:
                dt_fim = hoje

            dt_fim = min(dt_fim, hoje)
            if dt_fim <= dt_ini:
                continue

            partido = normalizar_sigla(ev.get("siglaPartido", ""))
            uf = (ev.get("siglaUf") or "ND").upper().strip()

            for ano in anos:
                a_ini = max(dt_ini, date(ano, 1, 1))
                a_fim = min(dt_fim, date(ano, 12, 31))
                if a_fim > a_ini:
                    dias = (a_fim - a_ini).days
                    exp_part_uf[(ano, partido, uf)] = exp_part_uf.get((ano, partido, uf), 0.0) + dias
                    exp_dep_ano[(dep_id_str, ano)] = exp_dep_ano.get((dep_id_str, ano), 0.0) + dias

    conn.commit()
    return {
        f"{ano}|{partido}|{uf}": round(dias / 30.4375, 2)
        for (ano, partido, uf), dias in exposicao_dias.items()
    }


def exportar_dados_site(df: pd.DataFrame, exposicao: dict[str, float]):
    espectro = json.loads(ESPECTRO_PATH.read_text(encoding="utf-8"))

    # 1. Cubo base (1 PL = 1 contagem; evita dupla contagem com múltiplos temas)
    g_base = (
        df.groupby(["ano_num", "partido", "uf", "estagio", "natureza"], dropna=False)["id"]
        .nunique()
        .reset_index(name="qtd")
    )
    pls_base = g_base.values.tolist()

    # 2. Cubo por macrotema (usado quando o usuário filtra ou vê o gráfico de temas)
    df_t = df[["id", "ano_num", "partido", "uf", "macrotemas_list", "estagio", "natureza"]].explode("macrotemas_list")
    g_tema = (
        df_t.groupby(["ano_num", "partido", "uf", "macrotemas_list", "estagio", "natureza"], dropna=False)["id"]
        .nunique()
        .reset_index(name="qtd")
    )
    pls_tema = g_tema.values.tolist()

    # 3. Amostra auditável (até 250 PLs priorizando aprovados/avançados e mais recentes)
    prioridade = {"aprovado": 0, "avancado": 1, "em_tramitacao": 2, "arquivado": 3}
    df_amostra = df.copy()
    df_amostra["_prio"] = df_amostra["estagio"].map(lambda s: prioridade.get(s, 9))
    df_amostra = df_amostra.sort_values(["_prio", "ano_num"], ascending=[True, False]).head(250)

    amostra_pls = [
        {
            "id": str(r["id"]),
            "numero": f"PL {r.get('numero', '')}/{r['ano_num']}",
            "ano": int(r["ano_num"]),
            "autor": str(r.get("nomeAutor", "")),
            "partido": str(r["partido"]),
            "uf": str(r["uf"]),
            "estagio": str(r["estagio"]),
            "natureza": str(r["natureza"]),
            "temas": r["macrotemas_list"],
            "ementa": str(r.get("ementa", ""))[:260],
            "url": str(r.get("urlInteiroTeor") or f"https://www.camara.leg.br/propostas-legislativas/{r['id']}"),
        }
        for _, r in df_amostra.iterrows()
    ]

    payload = {
        "meta": {
            "atualizado_em": datetime.now().strftime("%Y-%m-%d %H:%M"),
            "legislatura": ID_LEGISLATURA,
            "anos": sorted(df["ano_num"].unique().tolist()),
            "total_pls": int(df["id"].nunique()),
            "classificacao_modo": f"llm:{LLM_MODELO} + cache + heurística" if (USAR_LLM and os.getenv("GEMINI_API_KEY")) else "regras heurísticas (LLM opcional)",
            "espectro_meta": espectro["meta"],
        },
        "partidos_meta": espectro["partidos"],
        "exposicao_dep_mes": exposicao,
        "pls_base_cols": ["ano", "partido", "uf", "estagio", "natureza", "qtd"],
        "pls_base": pls_base,
        "pls_tema_cols": ["ano", "partido", "uf", "tema", "estagio", "natureza", "qtd"],
        "pls_tema": pls_tema,
        "amostra_pls": amostra_pls,
    }

    SITE_DATA_PATH.parent.mkdir(parents=True, exist_ok=True)
    SITE_DATA_PATH.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    print(f"Exportado com sucesso: {SITE_DATA_PATH.resolve()} ({SITE_DATA_PATH.stat().st_size / 1024:.1f} KB)")


def main():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(DB_PATH) as conn:
        init_db(conn)
        df, _ = coletar_proposicoes(ANOS)
        print(f"PLs únicos de deputados (autor principal): {df['id'].nunique()}")
        df = aplicar_classificacao_com_cache(conn, df)
        exposicao = calcular_exposicao_deputados_mes(conn, ANOS)
        exportar_dados_site(df, exposicao)


if __name__ == "__main__":
    main()
