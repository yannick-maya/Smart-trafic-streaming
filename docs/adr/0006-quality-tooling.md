# ADR 0006 — Outillage qualité Python : ruff et pytest

- Statut : accepté
- Date : 2026-12-04

## Contexte

Les phases 0 à 2 laissaient `make lint` et `make test` sans effet réel : aucun `pyproject.toml`, aucune configuration de formatage, aucun test exécutable en dehors de `unittest`. La phase 3 ajoute un paquet Python substantiel et doit fournir une base de qualité vérifiable localement et, plus tard, en CI.

## Décision

- **Un seul outil de lint et de formatage** : `ruff` (règles `E`, `F`, `I`, `UP`, `B`, `SIM`, `RUF`), configuré dans `pyproject.toml`, longueur de ligne 100, cible Python 3.11. `make lint` exécute `ruff check .` puis `ruff format --check .`; `make format` applique les corrections sûres.
- **Tests avec pytest** : `pytest` découvre `tests/`, avec `pythonpath = ["."]`. Les tests historiques en `unittest` restent compatibles et sont exécutés par pytest. Aucun test n'appelle d'API externe : les fixtures météo et le snapshot OSM sont commités.
- **Dépendances épinglées** : les dépendances d'exécution et de développement sont déclarées dans `[project]` et `[project.optional-dependencies].dev`, avec versions exactes vérifiées sur PyPI au moment de la phase 3. `make install` installe le paquet en mode éditable avec les outils de développement.
- **CI** : le workflow GitHub Actions complet (lint, tests, `docker compose config`, SQL) reste planifié en phase 10, conformément au découpage du projet. En phase 3, la vérification est locale et le sera à nouveau en phase 10 sur un runner.

## Conséquences

- Un contributeur dispose d'une commande unique pour vérifier le style et les tests.
- Le choix de `ruff` remplace `black` + `isort` + `flake8` par un seul binaire rapide, ce qui simplifie l'installation sous Windows et en CI.
- La CI n'étant pas encore branchée, une régression peut passer si `make lint test` n'est pas lancé localement; la phase 10 doit combler ce point et ajouter le badge de statut.
