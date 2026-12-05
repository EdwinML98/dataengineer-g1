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