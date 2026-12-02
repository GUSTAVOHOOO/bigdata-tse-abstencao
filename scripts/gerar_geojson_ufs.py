"""Gera `app/dados/ufs.geojson`: a malha das 27 UFs simplificada, para o mapa coroplético do painel.

Lê a malha de 2020 já baixada pela Parte 1 (`data/bronze/geo/ufs_2020.parquet`, do geobr), simplifica as
fronteiras e grava um GeoJSON pequeno (menos de 2 MB) com a sigla da UF em `properties.sg_uf`.

Uso: .venv/Scripts/python.exe scripts/gerar_geojson_ufs.py
"""
from __future__ import annotations

import json
from pathlib import Path

import geopandas as gpd

RAIZ = Path(__file__).resolve().parent.parent
ENTRADA = RAIZ / "data" / "bronze" / "geo" / "ufs_2020.parquet"
SAIDA = RAIZ / "app" / "dados" / "ufs.geojson"
TOLERANCIA_GRAUS = 0.02  # cerca de 2 km: some o detalhe da costa, a forma de cada estado continua reconhecível
LIMITE_BYTES = 2_000_000
SIGLAS = {11: "RO", 12: "AC", 13: "AM", 14: "RR", 15: "PA", 16: "AP", 17: "TO", 21: "MA", 22: "PI", 23: "CE",
          24: "RN", 25: "PB", 26: "PE", 27: "AL", 28: "SE", 29: "BA", 31: "MG", 32: "ES", 33: "RJ", 35: "SP",
          41: "PR", 42: "SC", 43: "RS", 50: "MS", 51: "MT", 52: "GO", 53: "DF"}


def main() -> None:
    g = gpd.read_parquet(ENTRADA).to_crs("EPSG:4326")
    g["sg_uf"] = g["cd_uf"].astype(int).map(SIGLAS)
    assert g["sg_uf"].notna().all() and len(g) == 27, "a malha precisa ter as 27 UFs"
    g["geometry"] = g.geometry.simplify(TOLERANCIA_GRAUS, preserve_topology=True)
    g = g[["sg_uf", "geometry"]]
    SAIDA.parent.mkdir(parents=True, exist_ok=True)
    texto = g.to_json(drop_id=True)
    dados = json.loads(texto)
    for f in dados["features"]:  # 4 casas decimais (cerca de 10 m) bastam e deixam o arquivo menor
        f["geometry"]["coordinates"] = _arredondar(f["geometry"]["coordinates"])
    SAIDA.write_text(json.dumps(dados, separators=(",", ":")), encoding="utf-8")
    tamanho = SAIDA.stat().st_size
    assert tamanho < LIMITE_BYTES, f"{tamanho} bytes passa do limite"
    print(f"{SAIDA.relative_to(RAIZ)}: {tamanho / 1e3:.0f} kB, {len(g)} UFs")


def _arredondar(coords):
    if isinstance(coords[0], (int, float)):
        return [round(coords[0], 4), round(coords[1], 4)]
    return [_arredondar(c) for c in coords]


if __name__ == "__main__":
    main()
