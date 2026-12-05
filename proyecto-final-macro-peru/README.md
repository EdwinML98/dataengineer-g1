# Termómetro Macroeconómico y de Commodities Mineros del Perú

Pipeline de datos bajo arquitectura **Medallion (Bronze → Silver → Gold → BI)** desarrollado con **PySpark, Delta Lake y Databricks** que extrae diariamente y mensualmente indicadores financieros del **Banco Central de Reserva del Perú (BCRP)** y benchmarks anuales del **Banco Mundial**, los limpia, valida su calidad y construye un modelo estrella para análisis económico.

> **En 30 segundos:** las decisiones financieras y mineras en el Perú dependen del cruce entre metales internacionales (cobre, oro), el tipo de cambio (USD/PEN), la inflación y la tasa de referencia, pero estos datos vienen en APIs distintas, con fechas en texto en español, feriados `"n.d."` y frecuencias mezcladas. Este pipeline automatiza su extracción, limpieza, control de calidad y modelado dimensional para responder con consultas SQL simples cómo reacciona el sol peruano ante el cobre, qué semanas tuvieron mayor volatilidad cambiaria y cómo se posiciona el Perú frente a la región.

**Autor:** Anthony Edwin Mamani Lopez

**Datos cargados:** **1,284 días hábiles** de mercado (2022-01-03 → 2026-12-03), **59 meses** de política monetaria e inflación, y **55 registros país-año** de 5 economías latinoamericanas (2015–2025). **191 registros `"n.d."`** aislados en cuarentena (0.00% de errores graves).

---

## Índice

- [Preguntas y resultados](#preguntas-y-resultados)
  - [1. ¿Qué tan fuerte es la correlación entre el cobre y el dólar (USD/PEN)?](#1-qué-tan-fuerte-es-la-correlación-entre-el-cobre-y-el-dólar-usdpen)
  - [2. ¿Cuáles fueron las semanas de mayor volatilidad cambiaria?](#2-cuáles-fueron-las-semanas-de-mayor-volatilidad-cambiaria)
  - [3. ¿Cómo evolucionan la inflación a 12 meses y la tasa de referencia del BCRP?](#3-cómo-evolucionan-la-inflación-a-12-meses-y-la-tasa-de-referencia-del-bcrp)
  - [4. ¿Cómo se compara el desempeño macroeconómico del Perú frente a la región?](#4-cómo-se-compara-el-desempeño-macroeconómico-del-perú-frente-a-la-región)
- [Arquitectura y flujo del dato](#arquitectura-y-flujo-del-dato)
- [Capas y modelo de datos](#capas-y-modelo-de-datos)
- [Calidad de datos y problemas encontrados](#calidad-de-datos-y-problemas-encontrados)
- [Pruebas realizadas](#pruebas-realizadas)
- [Orquestación en Databricks Workflows](#orquestación-en-databricks-workflows)
- [Cómo levantarlo en local y Databricks](#cómo-levantarlo-en-local-y-databricks)
- [Estructura del repositorio](#estructura-del-repositorio)
- [Qué salió mal y qué aprendimos](#qué-salió-mal-y-qué-aprendimos)

---

## Preguntas y resultados

Todas las respuestas se consultan directamente sobre las vistas semánticas de la capa final (`bi.*` en [`sql/04_analytical_queries.sql`](sql/04_analytical_queries.sql)).

### 1. ¿Qué tan fuerte es la correlación entre el cobre y el dólar (USD/PEN)?

(Se evalúa la correlación de Pearson tanto en niveles diarios con *forward-fill* en feriados como en variaciones porcentuales diarias sobre 1,284 días hábiles.)

| Días analizados | Correlación en niveles (`cobre` vs `tc_venta`) | Correlación variaciones diarias |
| --------------: | ---------------------------------------------: | ------------------------------: |
|           1,284 |                                    **-0.8422** |                         -0.2391 |

**Conclusión:** Existe una **fuerte correlación negativa (-0.84)** entre la cotización internacional del cobre y el tipo de cambio en el Perú: los ciclos de alza en el precio del metal presionan a la baja el precio del dólar (apreciación del sol peruano) por mayor ingreso de divisas mineras.

### 2. ¿Cuáles fueron las semanas de mayor volatilidad cambiaria?

(Volatilidad = desviación estándar móvil de 7 días hábiles de la variación porcentual diaria del tipo de cambio venta.)

| Año  | Semana ISO | Inicio de semana | Volatilidad máx. 7d (%) | Amplitud semanal (S/) |
| ---- | ---------: | ---------------- | ----------------------: | --------------------: |
| 2026 |         24 | 2026-06-08       |              **1.6443** |                0.1192 |
| 2026 |         25 | 2026-06-15       |                  1.6371 |                0.0060 |
| 2022 |          9 | 2022-02-28       |                  1.1497 |                0.0630 |
| 2022 |          8 | 2022-02-21       |                  1.0892 |                0.0752 |
| 2026 |         11 | 2026-03-09       |                  1.0289 |                0.0666 |

**Conclusión:** Los mayores picos de turbulencia cambiaria se concentraron en junio de 2026 (volatilidad móvil superior al 1.64% y un rango intrasemanal de casi 12 céntimos) y a finales de febrero de 2022 (inicio del conflicto geopolítico global y choque de materias primas).

### 3. ¿Cómo evolucionan la inflación a 12 meses y la tasa de referencia del BCRP?

(Cruce mensual de la variación del IPC Lima `PN01273PM`, la tasa de política monetaria `PD04722MM`, el precio promedio del cobre y el tipo de cambio promedio en los últimos 6 meses disponibles.)

| Periodo (`anio_mes`) | Variación IPC (%) | Inflación 12M (%) | Tasa Referencia (%) | Tasa Real Ex-Post (%) | Cobre Prom. (cUS$/lb) | TC Venta Prom. (S/) |
| -------------------- | ----------------: | ----------------: | ------------------: | --------------------: | --------------------: | ------------------: |
| 2026-11              |              6.27 |             56.49 |                NULL |                  NULL |                597.19 |              3.4417 |
| 2026-10              |              5.25 |             49.27 |                4.25 |                -45.02 |                659.18 |              3.4428 |
| 2026-09              |              4.55 |             43.74 |                4.25 |                -39.49 |                656.96 |              3.3797 |
| 2026-08              |              4.44 |             39.35 |                4.25 |                -35.10 |                651.45 |              3.3637 |
| 2026-07              |              4.07 |             34.91 |                4.25 |                -30.66 |                613.49 |              3.4012 |
| 2026-06              |              4.01 |             31.83 |                4.25 |                -27.58 |                615.72 |              3.4057 |

**Conclusión:** Entre junio y noviembre de 2026, la tasa de referencia del BCRP se mantuvo estable en **4.25%** (con el dato de cierre de noviembre pendiente de publicación en fuente, reflejado como `NULL` sin romper el pipeline), mientras el tipo de cambio promedio se sostuvo estable alrededor de **S/ 3.36 – S/ 3.44** acompañado de cotizaciones altas del cobre superiores a los **597 cUS$/lb**.

### 4. ¿Cómo se compara el desempeño macroeconómico del Perú frente a la región?

(Benchmark anual sobre Perú, Chile, Colombia, México y Brasil utilizando los indicadores oficiales del Banco Mundial para el último año reportado, 2025.)

| País     | Crecimiento PBI (%) | Inflación anual (%) | Exportaciones (% PBI) |
| -------- | ------------------: | ------------------: | --------------------: |
| **Perú** |            **3.43** |            **1.53** |                 29.97 |
| Colombia |                2.64 |                5.14 |                 14.98 |
| Chile    |                2.46 |                4.21 |                 34.56 |
| Brasil   |                2.29 |                5.02 |                 17.82 |
| México   |                0.56 |                3.81 |                 39.65 |

**Conclusión:** En 2025, **Perú lideró el crecimiento económico (3.43%)** del bloque comparable y mantuvo la **inflación más baja de la región (1.53%)**, respaldado por un sólido componente exportador (~30% del PBI).

---

## Arquitectura y flujo del dato

```mermaid
flowchart LR
    bcrp["API BCRP<br/>(9 series D/M)"] -->|"HTTPS + Retries"| bronze[("Capa Bronze<br/>Delta appendOnly")]
    wb["API Banco Mundial<br/>(4 indicadores / 5 países)"] -->|"HTTPS + Retries"| bronze
    backup["Respaldo JSON<br/>(Plan B offline)"] -.->|"source_mode=backup"| bronze
    bronze -->|"PySpark + Reglas Calidad"| silver[("Capa Silver<br/>MERGE SHA-256")]
    silver -.->|"Filas inválidas / n.d."| q[("Quarantine<br/>+ Quality Gate 5%")]
    silver -->|"Modelado Estrella"| gold[("Capa Gold<br/>Dimensiones & Hechos")]
    gold -->|"Vistas desacopladas"| bi["Capa BI (bi.*)<br/>Databricks SQL / Power BI"]
```

---

## Capas y modelo de datos

Todas las tablas y vistas se encuentran exportadas en formato CSV navegable dentro de [`data/tablas_github/`](data/tablas_github/).

| Capa   | Tabla / Vista                   | Formato / Estrategia     | Grano (¿Qué representa una fila?)                         |
| ------ | ------------------------------- | ------------------------ | --------------------------------------------------------- |
| Bronze | `bronze.bcrp_series_raw`        | Delta (`appendOnly=true`)| Una respuesta JSON cruda de una serie BCRP por lote       |
| Bronze | `bronze.worldbank_series_raw`   | Delta (`appendOnly=true`)| Una respuesta JSON cruda de un indicador del Banco Mundial|
| Silver | `silver.market_daily_clean`     | Delta (`MERGE` SHA-256)  | Una cotización diaria limpia (`fecha` × `serie_id`)       |
| Silver | `silver.macro_monthly_clean`    | Delta (`MERGE` SHA-256)  | Un indicador mensual limpio (`periodo_fecha` × `serie_id`)|
| Silver | `silver.regional_annual_clean`  | Delta (`MERGE` SHA-256)  | Un indicador anual por país (`pais_id` × `anio` × `ind`)  |
| Silver | `silver.data_quality_quarantine`| Delta (`OVERWRITE`)      | Registro rechazado con motivo y `batch_id`                |
| Gold   | `gold.dim_fecha`                | Delta (`OVERWRITE`)      | Un día calendario continuo entre 2022 y 2026 (1,796 filas)|
| Gold   | `gold.dim_serie` / `dim_pais`   | Delta (`OVERWRITE`)      | Catálogo maestro de 13 series y 5 países                  |
| Gold   | `gold.fact_mercado_diario`      | Delta (`OVERWRITE`)      | **Un día hábil** con metales, TC, *ffill* y volatilidad 7d|
| Gold   | `gold.fact_macro_mensual`       | Delta (`OVERWRITE`)      | **Un mes** con inflación 12M, tasa ref. y promedio cobre  |
| Gold   | `gold.fact_regional_anual`      | Delta (`OVERWRITE`)      | **Un país en un año** con PBI, inflación y exportaciones  |
| BI     | `bi.vw_*` (3 vistas en español) | Vistas SQL               | Contrato desacoplado sin columnas de auditoría técnica    |

---

## Calidad de datos y problemas encontrados

### Reglas automáticas y Quality Gate
1. **Validación de contrato API al aterrizar:** Verifica estructura JSON y presencia de datos antes de escribir en Bronze.
2. **Cuarentena en Silver:** Evalúa nulidad de claves, formato de fecha, valores `"n.d."`, casteo numérico seguro y rangos físicos definidos en `config/series_catalog.json`.
3. **Quality Gate (umbral 5%):** Si los errores graves superan el 5% del lote, el pipeline lanza `RuntimeError` y bloquea la actualización de Gold.
4. **7 tests automáticos sobre Gold (`src/bi.py`):** Valida unicidad de claves primarias (`unique`), no nulidad (`not_null`), integridad referencial (`relationships` contra `dim_fecha` y `dim_pais`) y positividad del tipo de cambio.

### Problemas reales encontrados en las fuentes y cómo se resolvieron

| Anomalía encontrada en la fuente                                     | Solución implementada en el pipeline                                                        |
| -------------------------------------------------------------------- | ------------------------------------------------------------------------------------------- |
| Serie `PN01288PM` devolvió HTTP 200 con `"periods": []` vacío        | Bloqueada por el validador de contrato; la inflación 12M se calcula geométricamente en Gold |
| Meses abreviados en español (`"03.Ene.22"`, `"15.Set.24"` con `"Set"`) | Normalización explícita de meses en español a número (`01..12`) y validación regex previa   |
| Feriados sin cotización marcados como string `"n.d."`                | Separados en `data_quality_quarantine` (191 filas) sin disparar falsos positivos en el Gate |
| Desfase de calendarios (1,283 días en metales vs. 1,224 días en TC)  | Cálculo de columnas `*_ffill` con `last(..., ignorenulls=True)` en Gold para cruces diarios |

---

## Pruebas realizadas

- **Pruebas unitarias sin red (`uv run pytest`):** 4/4 pruebas aprobadas (validación de catálogo y contratos API).
- **Idempotencia en Silver:** Segunda ejecución consecutiva sobre el mismo lote devuelve `{'inserted': 0, 'updated': 0}` en todas las tablas mediante `MERGE` por `row_hash` SHA-256.
- **Prueba de dato saboteado (`uv run python scripts/demo_dato_saboteado.py`):** Inyección controlada de 8 registros con `TC = -99.9 S/`; el *Quality Gate* detecta 100% de invalidez (>5%) y detiene el pipeline.
- **Ejecución completa de punta a punta (`run_local.py` y Databricks Job):** Bronze → Silver → Gold → BI completado en ~157 s en local y **2m 05s** en Databricks Serverless con 7/7 tests de integridad en verde.

---

## Orquestación en Databricks Workflows

El pipeline se orquesta mediante el Job **`macro_peru_medallion_pipeline`** en Databricks Free Edition con 2 reintentos automáticos por tarea y parámetros configurables para *backfill* o modo sin red:

`00_setup_catalog` → `01_bronze_ingestion` → `02_silver_transform_quality` → `03_gold_star_schema` → `04_bi_views_and_checks`

Parámetros del Job: `catalog` (`workspace`), `start_date` (`2022-01-01`), `end_date` (`2026-12-04`), `source_mode` (`auto | api | backup`), `max_reject_pct` (`5.0`).

---

## Cómo levantarlo en local y Databricks

> Para ver el instructivo detallado paso a paso con capturas y parámetros, revisar **[`GUIA_DESPLIEGUE.md`](GUIA_DESPLIEGUE.md)**.

### Ejecución en Local (Windows / Linux / Mac)

```powershell
# 1. Instalar dependencias fijadas con uv
uv sync

# 2. (Solo Windows) Descargar OpenJDK 21 y winutils.exe aislados en .java/
uv run python tools/setup_java.py

# 3. Ejecutar pipeline completo (o usar MACRO_SOURCE_MODE="backup" para correr sin internet)
uv run python run_local.py

# 4. Ejecutar pruebas unitarias y prueba de Quality Gate
uv run pytest
uv run python scripts/demo_dato_saboteado.py
```

### Ejecución en Databricks Free Edition
1. En **Workspace → Create → Git folder**, clonar este repositorio de GitHub (`[https://github.com/EdwinML98/dataengineer-g1](https://github.com/EdwinML98/dataengineer-g1)`).
2. En **Jobs & Pipelines → Create job**, encadenar los 5 notebooks de `notebooks_databricks/` (`00` al `04`) usando cómputo **Serverless** y definir los parámetros del Job (`catalog = workspace`, `source_mode = auto`).
3. Ejecutar **Run now** (si la red saliente está restringida, `source_mode = auto` o `backup` leerá automáticamente desde `data/backup/`).

---

## Estructura del repositorio

```text
proyecto-final-macro-peru/
├── config/series_catalog.json       # Catálogo de series BCRP/BM y rangos físicos válidos
├── data/
│   ├── backup/                      # 13 payloads JSON reales para ejecución offline (Plan B)
│   └── tablas_github/               # Tablas Bronze, Silver, Gold y BI exportadas en CSV
├── docs/evidencias/                 # Capturas del Job en Databricks, SQL, gráficos y tests
├── notebooks_databricks/            # 5 notebooks Databricks (00_setup a 04_bi_views)
├── scripts/
│   ├── demo_dato_saboteado.py       # Prueba de bloqueo ante datos corruptos
│   └── exportar_tablas_github.py    # Exportador de tablas Delta a CSV para GitHub
├── sql/04_analytical_queries.sql    # Consultas SQL de respuesta a las 4 preguntas
├── src/                             # Código fuente modular (config, api_client, bronze, silver, gold, bi)
├── tests/test_pipeline.py           # Pruebas unitarias con pytest
├── tools/setup_java.py              # Instalador portátil de JDK 21 + winutils para Windows
├── GUIA_DESPLIEGUE.md               # Tutorial paso a paso para el evaluador
├── run_local.py                     # Orquestador local de punta a punta
├── pyproject.toml                   # Dependencias fijadas (PySpark 4.0.1, Delta 4.0.0)
└── README.md
```

---

## Qué salió mal y qué aprendimos

- **Serie `PN01288PM` vacía en la API del BCRP:** Al ejecutar la ingesta inicial, el BCRP devolvió HTTP 200 con `periods: []` para esa serie. Aprendimos que un código HTTP 200 no garantiza datos válidos; validar el contrato antes de escribir en Bronze evitó guardar payloads vacíos.
- **Compatibilidad entre Databricks Serverless y Spark local:** En Databricks Serverless el sistema de archivos público DBFS (`/tmp/...`) está deshabilitado y `SPARK_CONNECT_MODE_ENABLED` reemplaza la detección clásica; adaptamos `src/config.py` y `src/bronze.py` para crear los DataFrames en memoria en la nube y vía archivos temporales en Windows.
- **Persistencia de catálogo entre procesos locales:** Sin metastore configurado, Spark olvidaba las tablas Delta entre scripts separados; habilitar `metastore_db` local replicó el comportamiento persistente de Unity Catalog.