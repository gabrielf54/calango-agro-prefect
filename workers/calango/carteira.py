import csv
from pathlib import Path


def ler(caminho: Path) -> list[dict]:
    with open(caminho, encoding="utf-8", newline="") as arquivo:
        apolices = []
        for linha in csv.DictReader(arquivo):
            apolices.append({
                "apolice": linha["apolice"],
                "municipio": linha["municipio"],
                "uf": linha["uf"],
                "latitude": float(linha["latitude"]),
                "longitude": float(linha["longitude"]),
                "cultura": linha["cultura"],
                "limite_chuva_mm": float(linha["limite_chuva_mm"]),
                "valor_segurado": float(linha["valor_segurado"]),
                "fator": float(linha["fator"]),
            })
    return apolices


def chave(registro: dict) -> str:
    return f"{registro['municipio']}/{registro['uf']}"


def municipios(apolices: list[dict]) -> list[dict]:
    """Um item por município, mesmo que ele tenha várias apólices."""
    unicos = {}
    for a in apolices:
        unicos.setdefault(chave(a), {
            "municipio": a["municipio"],
            "uf": a["uf"],
            "latitude": a["latitude"],
            "longitude": a["longitude"],
        })
    return list(unicos.values())
