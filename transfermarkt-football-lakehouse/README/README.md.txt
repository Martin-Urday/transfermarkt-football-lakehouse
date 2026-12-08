# Transfermarkt Football Lakehouse — Pipeline Batch End-to-End (Azure Databricks & Power BI)

Pipeline batch de ingeniería y analítica de datos construido de extremo a extremo sobre datos históricos de **Transfermarkt** (temporadas **2016–2018**), utilizando **Microsoft Azure**, **Azure Databricks** (PySpark, SQL, Delta Lake y Unity Catalog) y **Power BI Desktop** bajo una arquitectura **Medallion** (`Bronze`, `Silver`, `Gold`).

---

## 🎯 Propósito y Valor de Negocio

Este proyecto demuestra cómo llevar información cruda a métricas listas para la toma de decisiones de forma ordenada, gobernada y escalable:

- **Escalabilidad y rendimiento:** procesar y particionar datos por temporada (`P_season`) sobre **Delta Lake** permite escalar desde cientos de miles hasta **millones de filas** manteniendo consultas ágiles.
- **Idempotencia y control de calidad:** el uso de `MERGE`, tipado explícito, deduplicación y columnas de auditoría (`ingestion_date`, `data_source`) evita duplicados y facilita el reproceso seguro.
- **Puente entre ingeniería y BI:** separar la transformación de datos en Databricks, el consumo analítico con **SQL Warehouse** y la visualización ejecutiva en **Power BI** entrega indicadores claros sin mezclar cargas operativas y analíticas.

---

## 🏗️ Arquitectura e Infraestructura

1. **Infraestructura en Azure:**
   - **Resource Group** y **Azure Data Lake Storage Gen2 (ADLS Gen2)** para el almacenamiento de capas y volúmenes.
   - **Access Connector / Managed Identity** y permisos **RBAC** para conectar servicios de forma segura sin credenciales hardcodeadas en el código.
   - **SQL Warehouse** para consultas analíticas y conexión de BI.
2. **Gobierno de Datos en Unity Catalog:**
   - Catálogo `dbw_footballskillers` con esquemas separados por capa (`bronze_skillers`, `silver_skillers`, `gold_skillers`, entre otros), **External Locations** y **Volumes**.
3. **Arquitectura Medallion (`PySpark` + `SQL` + `Delta Lake`):**
   - **Bronze (`Bronze/`):** ingesta cruda con esquemas explícitos (`StructType`), parametrización por temporada (`P_season`), metadatos de ingesta y escritura idempotente con `MERGE` (`merge_delta_partition`).
   - **Silver (`Silver/`):** limpieza, normalización de tipos, deduplicación, cruces y preparación de datos confiables.
   - **Gold (`Gold/`):** agregaciones y tablas de negocio (`player_season_stats`, `top5_valuable_players`, entre otras) listas para consumo analítico.
4. **Visualización Ejecutiva (`Power Bi/`):**
   - Limpieza y modelado en **Power Query** y tablero interactivo filtrable por temporada (`2016`, `2017`, `2018`) con KPI de **Valor de Mercado Promedio (€)**, **Top 10 Jugadores Más Valiosos**, **Goles por Posición**, **Goles por Temporada** y **Minutos Jugados vs. Goles**.

---

## 📁 Estructura del Repositorio

```text
transfermark-football-lakehouse/
├── Assets/        # Capturas de pantalla del tablero, código, Unity Catalog y Azure
├── Bronze/        # Notebooks de ingesta cruda parametrizados y carga Delta/MERGE
├── Gold/          # Notebooks y consultas de agregación y métricas de negocio
├── Includes/      # Configuraciones compartidas y funciones reutilizables (ej. merge_delta_partition)
├── Power Bi/      # Archivo del tablero interactivo (.pbix)
├── Silver/        # Notebooks de limpieza, tipado, deduplicación y enriquecimiento
└── README.md      # Documentación general del proyecto