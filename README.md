# Genie Code Workshop — Crystal

Workshop práctico que enseña a los equipos de datos y analítica de Crystal cómo usar **Genie Code dentro de Databricks** para acelerar el trabajo diario en cuatro tracks:

- ⚙️ **Data Engineering** — pipelines, migraciones desde ADF/Synapse, reconciliaciones, Lakeflow Jobs
- 📊 **BI & Analytics** — SQL desde lenguaje natural, Metric Views, Genie Spaces, AI/BI Dashboards
- 🧠 **Data Science & ML** — EDA, feature engineering, MLflow, Model Serving, applyInPandas
- 🛡️ **Data Governance** — framework de data quality, CLS/RLS, Data Academy

Todo el contenido está en español y contextualizado a operaciones retail de Crystal (tiendas, ventas, programa de lealtad, promociones, KPIs) a través de sus marcas **Punto Blanco**, **Gef**, **Baby Fresh**, **Galax**, **Casino** y la franquicia **Parfois**.

Adaptado del [genie-code-workshop](https://github.com/boniche-cR/genie-code-workshop) de Marco Boniche (originalmente construido para Arcos Dorados).

## Estructura

| Archivo / Carpeta | Propósito |
|---|---|
| `generate_workshop_data.py` | Notebook Databricks que crea 5 tablas retail en `workshop.gold` con ~360 defectos de calidad intencionales. Ejecutar antes del workshop. |
| `data/tracks.json` | Todo el contenido de los tracks — 4 tracks × 8 pasos con prompts contextualizados a Crystal. |
| `main.py` | Backend FastAPI que sirve `/api/tracks` y el frontend estático. |
| `frontend/index.html` | SPA con branding de Crystal (DM Sans, azul navy Crystal, acento estilo cristal). |
| `frontend/img/` | Íconos de tracks, logotipo Crystal, símbolo Databricks. |
| `app.yaml` | Configuración para Databricks Apps (uvicorn en puerto 8000). |
| `requirements.txt` | FastAPI + uvicorn. |

## Dataset sintético

`workshop.gold` se puebla con `generate_workshop_data.py` y contiene 5 tablas distribuidas en 6 mercados (COL, AND, CAM, SAM, CAR, MEX):

| Tabla | Descripción |
|---|---|
| `dim_stores` | ~54 tiendas con códigos de tienda, brand (Punto Blanco/Gef/Baby Fresh/Galax/Casino/Parfois), market, ciudad, país, formato (Flagship/Mall/Street/Outlet/Franchise), staff y target de tráfico |
| `fact_daily_sales` | Ventas diarias por tienda — transacciones, unidades vendidas, ticket promedio, revenue, accesorios, COGS, conversion rate, on-shelf availability |
| `fact_loyalty_activity` | 200K transacciones del programa de lealtad Crystal Rewards — tier, brand, categoría de producto, puntos ganados/redimidos, canal |
| `fact_promotions` | ~150 promociones entre 2024 y 2026 — Black Friday, Día de la Madre, Vuelta al Cole, Hot Sale, etc. |
| `fact_daily_kpis` | KPIs diarios pre-agregados por mercado — revenue, transacciones, unidades, conversion, on-shelf availability, crecimiento YoY |

Cada tabla incluye defectos de calidad intencionales (NULLs, duplicados, inconsistencias de capitalización, rupturas de integridad referencial, valores fuera de rango) que se usan en el track de Governance.

## Ejecutar localmente

```bash
pip install -r requirements.txt
uvicorn main:app --host 0.0.0.0 --port 8000
```

Abre http://localhost:8000.

## Desplegar como Databricks App

El `app.yaml` está configurado para Databricks Apps. Despliega con:

```bash
databricks apps deploy <app-name> --source-code-path /Workspace/Users/<tú>/crystal_geniecode
```

## Generar los datos del workshop

1. Sube `generate_workshop_data.py` a un workspace de Databricks.
2. Ábrelo como notebook (Databricks detecta automáticamente el header `# Databricks notebook source`).
3. Adjunta cualquier cluster serverless o compartido.
4. Ejecuta todas las celdas. El script es idempotente — seguro de re-ejecutar.

## Branding

| Token | Hex |
|---|---|
| Azul Navy Crystal | `#1B3A6B` |
| Azul Crystal | `#0072CE` |
| Azul Crystal suave | `#E8F1FC` |
| Negro | `#1A1A1A` |

Fuente: DM Sans (con DM Mono para bloques de código).

## Créditos

- Fuente: [boniche-cR/genie-code-workshop](https://github.com/boniche-cR/genie-code-workshop) por Marco Boniche (Databricks).
- Adaptación a Crystal: David Cascante (Solution Architect, MCA North).
