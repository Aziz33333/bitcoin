# AML-Chain : détection de transactions Bitcoin illicites

Projet capstone Spark. Détection de transactions illicites sur le jeu Elliptic
(203 769 transactions, 234 355 flux, 49 pas de temps), avec mesure de l'apport
des variables de graphe, puis scoring en continu.

## Prérequis
- Windows 10/11 (ou WSL2), Python 3.11, Java JDK 17
- Spark 3.5.5 (via `pyspark`), GraphFrames 0.8.4-spark3.5-s_2.12
- Compte Kaggle pour télécharger le jeu de données

## Installation
```powershell
.\.venv\Scripts\Activate.ps1(Set-ExecutionPolicy -Scope Process -ExecutionPolicy RemoteSigned) ; (& c:\Users\chihe\OneDrive\Desktop\bitcoin\.venv\Scripts\Activate.ps1)
pip install -r requirements.txt
```

## Données
Télécharger depuis https://www.kaggle.com/datasets/ellipticco/ellipticdata-set
et placer dans `data/bronze/` :
- elliptic_txs_features.csv
- elliptic_txs_classes.csv
- elliptic_txs_edgelist.csv

## Architecture
- `data/bronze` : données brutes
- `data/silver` : données nettoyées et jointes
- `data/gold` : table de variables prête pour la modélisation (Parquet)
- `src/` : ingestion, features, training, streaming
- `models/` : PipelineModel sauvegardés
- `experiments/experiments_log.csv` : suivi des expériences
- `reports/` : rapport d'analyse et note de synthèse

Configuration unique et graine globale (42) : `src/config.py`.

## Rejouer chaque étape
| Étape | Commande |
|---|---|
| 0. Vérifier l'environnement | `python -m src.check_env` |
| 1. Ingestion et Spark SQL | à compléter |
| 2. Variables de graphe | à compléter |
| 3. Entraînement | à compléter |
| 4. Streaming | à compléter |

## Résultats
À compléter.