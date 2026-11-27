import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo as mo  # Relevante para usar .py como .ipynb
    import polars as pl
    import datetime as dt
    import matplotlib.pyplot as plt
    from IPython.display import display
    from pathlib import Path

    return Path, display, dt, mo, pl, plt


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    # Reporte de visualizaciones y concurrencia por plan

    Este reporte replica la lógica de `dsports.py`, con tres diferencias:

    1. Las visualizaciones y la concurrencia se separan por **`Nombre_Plan`** (no por señal).
    2. **No hay reescalado**: los eventos de `streaming_data` se cruzan con
       `Master_Actives` por `SubscriberID` ↔ `Subscriber_ID` y se cuenta tal cual.
    3. Se agrega el campo **`Nombre_Plan_Agrupado`** al master, construido a partir
       del diccionario `PLAN_GROUPS`. Los gráficos de comparación y apilado usan
       ese campo agrupado.

    La reportería de sesiones se mantiene igual: sesión de 20 minutos para LIVE,
    vistas únicas por día, concurrencia con ventana rodante y exportación de PNG.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 1. Configuración

    ### Diccionario de agrupación de planes

    Edita `PLAN_GROUPS` con la llave igual al valor exacto de `Nombre_Plan` en
    `Master_Actives` y el valor igual al nombre agrupado que quieres ver en los
    gráficos.

    Los valores que no estén en el diccionario se clasifican automáticamente:

    - Nombre vacío o suscriptor que no está en el master → **`Sin plan`**
    - Nombres de partidos/eventos (Liga, Copa, Supercopa, etc.) → **`Eventos / PPV`**
    - Cualquier otro valor → **`Otros planes`**
    """)
    return


@app.cell
def _(Path, dt):
    # =====================================================================
    # Diccionario de agrupación de planes
    # =====================================================================
    # Llave: valor exacto de `Nombre_Plan` en Master_Actives.
    # Valor: nombre agrupado que se usará en `Nombre_Plan_Agrupado`.
    PLAN_GROUPS = {
        # --- Planes propios -------------------------------------------------
        'Plan Estándar': 'Plan Estándar, Lite y Familiar',
        'Plan Estándar Internacional': 'Plan Estándar, Lite y Familiar',
        'Plan Estándar Trimestral': 'Plan Estándar, Lite y Familiar',
        'Plan Estándar Semestral': 'Plan Estándar, Lite y Familiar',
        'Plan Estándar + Serie Santa Fe, Garra y Corazón': 'Plan Estándar, Lite y Familiar',
        'Plan Familiar': 'Plan Estándar, Lite y Familiar',
        'Plan Familiar Internacional': 'Plan Estándar, Lite y Familiar',
        'Plan Familiar Trimestral': 'Plan Estándar, Lite y Familiar',
        'Plan Familiar Semestral': 'Plan Estándar, Lite y Familiar',
        'Plan Win Lite': 'Plan Estándar, Lite y Familiar',
        'Plan Win Lite Internacional': 'Plan Estándar, Lite y Familiar',
        # --- Claro prepago --------------------------------------------------
        'SKU_WIN_CLA_PREPAGO_7D': 'Claro',
        'SKU_WIN_CLA_PREPAGO_10D': 'Claro',
        'SKU_WIN_CLA_PREPAGO_15D': 'Claro',
        'SKU_WIN_CLA_PREPAGO_20D': 'Claro',
        'SKU_WIN_CLA_PREPAGO_30D': 'Claro',
        # --- App Win por operador ------------------------------------------
        'SKU_APPWIN_PREMIUM_TIGO': 'Tigo',
        'SKU_APPWIN_TIGO': 'Tigo',
        'SKU_APPWIN_CLARO': 'Claro',
        'SKU_APPWIN_ETB': 'ETB',
        # --- Movistar / Winplay --------------------------------------------
        'SKU_MOVISTAR_WINPLAY_7D': 'Movistar',
        'SKU_MOVISTAR_WINPLAY_30D': 'Movistar',
        'WINPLAY_INCLUIDO_FULL': 'Movistar',
        'WINPLAY_INCLUIDO_LITE': 'Movistar',
        'WINPLAY_STANDALONE_FULL': 'Movistar',
        # --- Gratuito y sin plan -------------------------------------------
        'Contenido Gratuito': 'Contenido Gratuito',
        '': 'Otros planes',
    }

    # Regex para reconocer compras de eventos sueltos (PPV) que llegan en
    # `Nombre_Plan` y no son planes de suscripción.
    PATRON_EVENTO = (
        r'(?i)(liga|betplay|dimayor|copa|superliga|supercopa|recopa|'
        r'libertadores|sudamericana|torneo|mundial|amistoso|eliminatorias|'
        r'clasico|playoff|final|semifinal|cuartos|octavos)'
    )

    # =====================================================================
    # Periodo del reporte
    # =====================================================================
    DATE_REPORT_INI = dt.date(2026, 10, 1)
    DATE_REPORT_END = dt.date(2026, 10, 31)  # fecha del snapshot del master

    # Activar para restringir el reporte a una franja horaria en cada día.
    IS_HOUR = False
    TIME_REPORT_MIN = dt.time(12, 0)     # Hora militar HH:MM
    TIME_REPORT_MAX = dt.time(20, 0, 0)  # Hora militar HH:MM:SS

    # =====================================================================
    # Sesiones y concurrencia
    # =====================================================================
    # Ventana de sesión para LIVE: 20 minutos.
    SESSION_HOURS = 20 / 60
    # Ventana rodante de concurrencia (minutos).
    WINDOW_MINUTES = 25
    # Resolución de la serie de concurrencia. Se usa 1 minuto para que la
    # suma por plan coincida exactamente con la serie general (sin reescalado).
    CONCURRENCY_FREQ = '1T'

    # =====================================================================
    # Columnas base
    # =====================================================================
    DEVICE_UNIQUE_COLS = [
        'Date',
        'SubscriberID',
        'Title',
        'SeriesTitle',
        'DeviceType',
        'deviceDescription',
    ]
    PLAN_COLS = ['Nombre_Plan', 'Nombre_Plan_Agrupado']
    EVENT_COLS = DEVICE_UNIQUE_COLS + PLAN_COLS

    # =====================================================================
    # Grupos incluidos en los gráficos
    # =====================================================================
    # Si la lista está vacía, se usan todos los grupos con datos, ordenados
    # por vistas. Para excluir "Sin plan" o "Eventos / PPV", por ejemplo,
    # lístalos aquí explícitamente.
    PLANES_REPORTE = []

    # =====================================================================
    # Colores por grupo de plan
    # =====================================================================
    COLORES_PLANES = {
        'Plan Estándar': '#ff5500',
        'Plan Estándar, Lite y Familiar': '#ff5500',
        'Plan Familiar': '#d839ff',
        'Plan Win Lite': '#6e8680',
        'Claro': '#0ba4e5',
        'App Win Claro': '#1070a0',
        'Tigo': '#e91e63',
        'ETB': '#86c186',
        'Movistar': '#f9a825',
        'Winplay Incluido': '#ef6c00',
        'Winplay Standalone': '#33691e',
        'Contenido Gratuito': '#ad1457',
        'Eventos / PPV': '#4527a0',
        'Sin plan': '#9e9e9e',
        'Otros planes': '#6d4c41',
    }
    PALETA_FALLBACK = [
        '#00897b',
        '#5e35b1',
        '#37474f',
        '#c62828',
        '#2e7d32',
        '#6a1b9a',
        '#00838f',
        '#f57f17',
    ]

    # =====================================================================
    # Rutas del proyecto
    # =====================================================================
    # Funciona si el notebook se ejecuta desde la raíz del repo o desde
    # el directorio padre (por ejemplo, /home/ochux/Desktop/Marimo).
    _cwd = Path.cwd()
    BASE_DIR = _cwd if (_cwd / 'streaming_data').exists() else _cwd / 'win-work-reports'
    return (
        BASE_DIR,
        COLORES_PLANES,
        CONCURRENCY_FREQ,
        DATE_REPORT_END,
        DATE_REPORT_INI,
        EVENT_COLS,
        IS_HOUR,
        PALETA_FALLBACK,
        PATRON_EVENTO,
        PLANES_REPORTE,
        PLAN_GROUPS,
        SESSION_HOURS,
        TIME_REPORT_MAX,
        TIME_REPORT_MIN,
        WINDOW_MINUTES,
    )


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 2. Importar datos

    Se cargan los dos meses de `streaming_data` y el `Master_Actives` del CRM.
    """)
    return


@app.cell
def _(BASE_DIR, pl):
    df_streaming = pl.concat(
        [
            pl.read_parquet(BASE_DIR / 'streaming_data' / 'LIVE_2026-10.parquet'),
            pl.read_parquet(BASE_DIR / 'streaming_data' / 'LIVE_2026-11.parquet'),
        ],
        how='vertical',
    )
    return (df_streaming,)


@app.cell
def _(BASE_DIR, PATRON_EVENTO, PLAN_GROUPS, display, pl):
    def agregar_plan_agrupado(df: pl.DataFrame) -> pl.DataFrame:
        """Agrega `Nombre_Plan_Agrupado` al master a partir de `PLAN_GROUPS`.

        - Los valores del diccionario se aplican primero.
        - Los nombres vacíos se etiquetan como `Sin plan`.
        - Los nombres de eventos/PPV se etiquetan como `Eventos / PPV`.
        - Cualquier valor restante se etiqueta como `Otros planes`.
        """
        if 'Nombre_Plan_Agrupado' in df.columns:
            df = df.drop('Nombre_Plan_Agrupado')

        _mapping = pl.DataFrame(
            {
                '_plan_key': list(PLAN_GROUPS.keys()),
                'Nombre_Plan_Agrupado': list(PLAN_GROUPS.values()),
            }
        )
        _key = (
            pl.col('Nombre_Plan')
            .fill_null('')
            .cast(pl.String)
            .str.strip_chars()
        )
        return (
            df.with_columns(_key.alias('_plan_key'))
            .join(_mapping, on='_plan_key', how='left')
            .with_columns(
                pl.when(pl.col('_plan_key') == '')
                .then(pl.lit('Otros planes'))
                .when(pl.col('Nombre_Plan_Agrupado').is_not_null())
                .then(pl.col('Nombre_Plan_Agrupado'))
                .when(pl.col('_plan_key').str.contains(PATRON_EVENTO))
                .then(pl.lit('Eventos / PPV'))
                .otherwise(pl.lit('Otros planes'))
                .alias('Nombre_Plan_Agrupado')
            )
            .drop('_plan_key')
        )

    df_master = pl.read_csv(
        BASE_DIR / 'data' / 'crm' / 'Master_Actives_2026_11_15.csv',
        infer_schema_length=10000,
    )
    df_master = agregar_plan_agrupado(df_master)

    # Si quieres persistir el campo en un CSV nuevo:
    # df_master.write_csv(
    #     BASE_DIR / 'data' / 'crm' / 'Master_Actives_2026_11_15_con_agrupado.csv'
    # )

    df_mapping = (
        pl.DataFrame(
            {
                'Nombre_Plan (base)': list(PLAN_GROUPS.keys()),
                'Nombre_Plan_Agrupado': list(PLAN_GROUPS.values()),
            }
        )
        .sort(['Nombre_Plan_Agrupado', 'Nombre_Plan (base)'])
    )

    df_master_resumen = (
        df_master.group_by('Nombre_Plan_Agrupado')
        .agg(
            pl.len().alias('Usuarios'),
            pl.col('Esta_Activo').eq('ACTIVE').sum().alias('Activos'),
        )
        .with_columns(
            (pl.col('Activos') / pl.col('Usuarios') * 100).round(2).alias('% Activos')
        )
        .sort('Usuarios', descending=True)
    )

    display(df_mapping)
    display(df_master_resumen)
    display(
        df_master.select(
            'Subscriber_ID',
            'Nombre_Plan',
            'Nombre_Plan_Agrupado',
            'Esta_Activo',
        ).head(10)
    )
    return (df_master,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Join streaming ↔ master

    Se filtra el periodo del reporte y se cruza cada evento con el plan del
    suscriptor:

    - `streaming_data.SubscriberID`
    - `Master_Actives.Subscriber_ID`

    Los eventos cuyo suscriptor no aparece en el master se conservan y se
    etiquetan como `Sin plan`, para que el total de vistas no cambie.
    """)
    return


@app.cell
def _(
    DATE_REPORT_END,
    DATE_REPORT_INI,
    IS_HOUR,
    TIME_REPORT_MAX,
    TIME_REPORT_MIN,
    df_master,
    df_streaming,
    display,
    pl,
):
    # Base común del reporte: fechas y, opcionalmente, franja horaria diaria.
    if df_streaming.schema['Date'] == pl.String:
        _df = df_streaming.with_columns(
            pl.col('Date').str.to_datetime(strict=False).alias('_report_datetime')
        )
    else:
        _df = df_streaming.with_columns(
            pl.col('Date').cast(pl.Datetime, strict=False).alias('_report_datetime')
        )

    _df = _df.filter(
        pl.col('_report_datetime').dt.date().is_between(
            DATE_REPORT_INI,
            DATE_REPORT_END,
            closed='both',
        )
    )
    if IS_HOUR:
        _df = _df.filter(
            pl.col('_report_datetime').dt.time().is_between(
                TIME_REPORT_MIN,
                TIME_REPORT_MAX,
                closed='both',
            )
        )
    _df = _df.drop('_report_datetime')

    df_report_filter = (
        _df.join(
            df_master.select(
                pl.col('Subscriber_ID').alias('SubscriberID'),
                'Nombre_Plan',
                'Nombre_Plan_Agrupado',
                'Esta_Activo',
            ),
            on='SubscriberID',
            how='left',
        )
        .with_columns(
            pl.col('Esta_Activo').is_not_null().alias('En_Master'),
            pl.col('Nombre_Plan').fill_null('Otros planes'),
            pl.col('Nombre_Plan_Agrupado').fill_null('Otros planes'),
        )
    )

    _resumen_join = pl.DataFrame(
        {
            'Métrica': [
                'Eventos en el periodo',
                'Eventos con plan en master',
                'Eventos otros planes',
                '% match con master',
            ],
            'Valor': [
                float(df_report_filter.height),
                float(df_report_filter.filter(pl.col('En_Master')).height),
                float(df_report_filter.filter(~pl.col('En_Master')).height),
                round(
                    100
                    * df_report_filter.filter(pl.col('En_Master')).height
                    / max(df_report_filter.height, 1),
                    2,
                ),
            ],
        }
    )

    display(df_report_filter.head())
    display(_resumen_join)
    return (df_report_filter,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 3. Normalizar información (vistas por plan)

    Se conserva la misma lógica de sesiones de `dsports.py`: se identifica una
    visualización única por usuario, título, serie y dispositivo, y se agrupan
    eventos consecutivos separados por menos de 20 minutos (LIVE).

    La diferencia es que ahora cada evento lleva `Nombre_Plan` y
    `Nombre_Plan_Agrupado` desde el join, y las vistas se cuentan directamente
    por ese campo. No se reescala nada.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Función para reconocer usuarios
    """)
    return


@app.cell
def _(pl):
    def _empty_pl_df(columns: list[str]) -> pl.DataFrame:
        return pl.DataFrame({col: [] for col in columns})

    def device_unique_per_user(
        df: pl.DataFrame,
        cols: list[str],
        hours_diff: int = 24,
    ) -> pl.DataFrame:
        """Devuelve una fila por visualización única de usuario.

        La sesión se corta cuando pasan más de `hours_diff` horas entre dos
        eventos del mismo `id_unique_visual_by_user`.
        """
        expected_base_cols = [c for c in cols if isinstance(c, str) and c.strip()]
        if df is None or df.is_empty():
            return _empty_pl_df(
                expected_base_cols + ['id_unique_visual_by_user', 'UserUniqueID']
            )

        missing_cols = [c for c in expected_base_cols if c not in df.columns]
        if missing_cols:
            raise ValueError(
                f'Faltan columnas requeridas para las vistas: {missing_cols}'
            )

        df = df.select(expected_base_cols)
        df = df.with_columns(
            pl.when(
                pl.col('SeriesTitle').is_null()
                | (
                    pl.col('SeriesTitle').cast(pl.Utf8, strict=False).str.strip_chars()
                    == ''
                )
            )
            .then(pl.lit('Sin programa'))
            .otherwise(
                pl.col('SeriesTitle').cast(pl.Utf8, strict=False).str.strip_chars()
            )
            .alias('SeriesTitle'),
            pl.col('deviceDescription').fill_null('UnknownDevice'),
        )

        df = df.with_columns(
            pl.concat_str(
                [
                    pl.col('SubscriberID').cast(pl.Utf8, strict=False).fill_null('nan'),
                    pl.col('Title').cast(pl.Utf8, strict=False).fill_null('nan'),
                    pl.col('SeriesTitle')
                    .cast(pl.Utf8, strict=False)
                    .fill_null('Sin programa'),
                    pl.col('deviceDescription')
                    .cast(pl.Utf8, strict=False)
                    .fill_null('UnknownDevice'),
                ],
                separator='_',
            ).alias('id_unique_visual_by_user')
        )

        if df.schema['Date'] == pl.String:
            df = df.with_columns(pl.col('Date').str.to_datetime(strict=False))
        else:
            df = df.with_columns(pl.col('Date').cast(pl.Datetime, strict=False))
        df = df.filter(pl.col('Date').is_not_null())
        df = df.sort(['id_unique_visual_by_user', 'Date'])

        time_diff = pl.col('Date').diff().over('id_unique_visual_by_user')
        is_new_visualization = time_diff.is_null() | (
            time_diff > pl.duration(hours=hours_diff)
        )
        df = df.with_columns(is_new_visualization.alias('is_new_visualization'))
        df = df.with_columns(
            pl.col('is_new_visualization')
            .cast(pl.Int64)
            .cum_sum()
            .over('id_unique_visual_by_user')
            .alias('visualization_session')
        )
        df = df.with_columns(
            pl.concat_str(
                [
                    pl.col('id_unique_visual_by_user'),
                    pl.col('visualization_session').cast(pl.Utf8, strict=False),
                ],
                separator='_',
            ).alias('visualization_id_24h')
        )

        df_unique = df.unique(subset=['visualization_id_24h'], keep='first')
        df_unique = df_unique.drop(
            ['is_new_visualization', 'visualization_session', 'visualization_id_24h']
        )
        df_unique = df_unique.sort(['SubscriberID', 'Date'])
        df_unique = df_unique.with_columns(
            pl.col('SubscriberID').cum_count().over('SubscriberID').alias('_user_rank')
        )
        df_unique = df_unique.with_columns(
            pl.when(pl.col('_user_rank') == 1)
            .then(
                pl.concat_str(
                    [
                        pl.col('SubscriberID').cast(pl.Utf8, strict=False).fill_null('nan'),
                        pl.lit('--1'),
                    ],
                    separator='',
                )
            )
            .otherwise(None)
            .alias('UserUniqueID')
        ).drop('_user_rank')

        return df_unique

    return (device_unique_per_user,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Función para vistas por día y por plan

    Se calcula una sola vez la sesión de cada día y de ahí salen dos tablas:

    - `df_views`: total de vistas por día.
    - `df_views_plan_detalle`: vistas por día, plan base y plan agrupado.
    """)
    return


@app.cell
def _(EVENT_COLS, device_unique_per_user, pl):
    def views_per_day_by_plan(
        events_df: pl.DataFrame | pl.LazyFrame,
        hours_diff: float = 24,
    ) -> tuple[pl.DataFrame, pl.DataFrame]:
        """Vistas por día y por plan, sin reescalado.

        Devuelve:
        - `df_total`: ['Date', 'Total views']
        - `df_plan`: ['Date', 'Nombre_Plan', 'Nombre_Plan_Agrupado', 'Total views']
        """
        empty_total = pl.DataFrame(
            schema={'Date': pl.Date, 'Total views': pl.Int64}
        )
        empty_plan = pl.DataFrame(
            schema={
                'Date': pl.Date,
                'Nombre_Plan': pl.String,
                'Nombre_Plan_Agrupado': pl.String,
                'Total views': pl.Int64,
            }
        )

        if isinstance(events_df, pl.LazyFrame):
            events_df = events_df.collect(engine='streaming')
        if events_df is None or events_df.is_empty():
            return empty_total, empty_plan

        missing = [c for c in EVENT_COLS if c not in events_df.columns]
        if missing:
            raise ValueError(f'La base no tiene las columnas requeridas: {missing}')

        df = events_df.select(EVENT_COLS)
        if df.schema['Date'] == pl.String:
            df = df.with_columns(pl.col('Date').str.to_datetime(strict=False))
        else:
            df = df.with_columns(pl.col('Date').cast(pl.Datetime, strict=False))
        df = df.filter(pl.col('Date').is_not_null())
        df = df.with_columns(pl.col('Date').dt.date().alias('_day'))

        total_rows: list[dict] = []
        plan_rows: list[pl.DataFrame] = []

        for key, day_df in df.partition_by('_day', as_dict=True).items():
            day = key[0] if isinstance(key, tuple) else key
            df_unique = device_unique_per_user(
                day_df,
                EVENT_COLS,
                hours_diff=hours_diff,
            )
            if df_unique.is_empty():
                continue

            total_rows.append({'Date': day, 'Total views': df_unique.height})

            counts = (
                df_unique
                .group_by(['Nombre_Plan', 'Nombre_Plan_Agrupado'])
                .agg(pl.len().cast(pl.Int64).alias('Total views'))
                .with_columns(pl.lit(day).alias('Date'))
                .select(
                    ['Date', 'Nombre_Plan', 'Nombre_Plan_Agrupado', 'Total views']
                )
            )
            plan_rows.append(counts)

        df_total = (
            pl.DataFrame(total_rows).sort('Date') if total_rows else empty_total
        )
        df_plan = (
            pl.concat(plan_rows).sort(['Date', 'Nombre_Plan_Agrupado'])
            if plan_rows
            else empty_plan
        )
        return df_total, df_plan

    return (views_per_day_by_plan,)


@app.cell
def _(SESSION_HOURS, df_report_filter, display, pl, views_per_day_by_plan):
    df_views, df_views_plan_detalle = views_per_day_by_plan(
        df_report_filter,
        hours_diff=SESSION_HOURS,
    )

    # Agregación al campo personalizado que usan los gráficos.
    df_views_plan = (
        df_views_plan_detalle
        .group_by(['Date', 'Nombre_Plan_Agrupado'])
        .agg(pl.col('Total views').sum().alias('Total views'))
        .with_columns(
            (
                pl.col('Total views')
                / pl.col('Total views').sum().over('Date')
                * 100
            )
            .round(2)
            .alias('% del día')
        )
        .sort(['Date', 'Nombre_Plan_Agrupado'])
    )

    # Reconciliación: la suma por plan debe ser el total diario.
    _recon = (
        df_views
        .join(
            df_views_plan.group_by('Date').agg(
                pl.col('Total views').sum().alias('Suma por plan')
            ),
            on='Date',
            how='left',
        )
        .with_columns(
            (pl.col('Total views') - pl.col('Suma por plan')).alias('Diferencia')
        )
    )

    display(df_views.head())
    display(df_views_plan.head())
    display(_recon.head())
    print(
        'Diferencia máxima (total vs suma por plan):',
        _recon['Diferencia'].abs().max(),
    )
    return df_views_plan, df_views_plan_detalle


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 4. Normalizar información (concurrencia de reproducción)

    La concurrencia general conserva la misma metodología de `dsports.py`:
    ventana rodante de `WINDOW_MINUTES` sobre streams únicos
    (`SubscriberID`, `Title`, `deviceDescription`).

    La concurrencia por plan se calcula directamente agrupando esos streams
    por `Nombre_Plan_Agrupado`. **No se reescala**: la suma de las series por
    plan es igual a la serie general.
    """)
    return


@app.cell
def _(WINDOW_MINUTES, pl, plt):
    def _to_utc_datetime(df: pl.DataFrame, col: str) -> pl.DataFrame:
        dtype = df.schema.get(col)
        if dtype is None or not isinstance(dtype, pl.Datetime):
            return df.with_columns(
                pl.col(col)
                .cast(pl.Utf8, strict=False)
                .str.strptime(pl.Datetime, format='%Y-%m-%d %H:%M:%S', strict=False)
                .dt.replace_time_zone('UTC')
                .alias(col)
            )
        if getattr(dtype, 'time_zone', None) is None:
            return df.with_columns(pl.col(col).dt.replace_time_zone('UTC').alias(col))
        return df

    def _coerce_to_utc(value):
        if isinstance(value, pl.Expr):
            return value.dt.replace_time_zone('UTC')
        return pl.lit(value).dt.replace_time_zone('UTC')

    def _freq_to_seconds(freq: str) -> int:
        digits = ''.join(c for c in freq if c.isdigit()) or '1'
        unit = freq[-1].lower() if freq and freq[-1].isalpha() else 'm'
        return int(digits) * {
            'm': 60,
            't': 60,
            'h': 3600,
            'd': 86400,
            'w': 604800,
        }.get(unit, 60)

    def plot_concurrent_users_chart(
        events_df: pl.DataFrame,
        freq: str = '1T',
        title: str = 'Concurrencia de streams',
        line_color: str = '#ff5500',
        fill_alpha: float = 0.2,
        start_datetime=None,
        end_datetime=None,
        window_minutes: int = WINDOW_MINUTES,
        figsize: tuple = (12, 4),
    ):
        """Grafica concurrencia de streams usando ventana rodante."""
        if events_df is None or events_df.is_empty():
            print('No hay datos de eventos para mostrar la concurrencia.')
            return None, None

        required = ['Date', 'SubscriberID', 'Title', 'deviceDescription']
        missing = [c for c in required if c not in events_df.columns]
        if missing:
            print(f'Faltan columnas requeridas para calcular la concurrencia: {missing}')
            return None, None

        events_df = _to_utc_datetime(events_df, 'Date')
        if start_datetime is None:
            start_datetime = events_df.select(pl.col('Date').min()).item()
        if end_datetime is None:
            end_datetime = events_df.select(pl.col('Date').max()).item()

        start_utc = _coerce_to_utc(start_datetime)
        end_utc = _coerce_to_utc(end_datetime)
        extended_start_utc = start_utc - pl.duration(minutes=window_minutes)
        events_in_range = events_df.filter(
            (pl.col('Date') >= extended_start_utc) & (pl.col('Date') <= end_utc)
        )
        if events_in_range.is_empty():
            print('No hay eventos en el rango seleccionado.')
            return None, None

        unique_pairs = (
            events_in_range
            .with_columns(pl.col('Date').dt.truncate('1m').alias('_minute'))
            .select(
                [
                    '_minute',
                    pl.struct(['SubscriberID', 'Title', 'deviceDescription']).alias(
                        '_stream'
                    ),
                ]
            )
            .unique()
        )
        if unique_pairs.is_empty():
            print('No hay eventos validos para calcular la concurrencia.')
            return None, None

        active_per_minute = (
            unique_pairs
            .with_columns(
                (pl.col('_minute') + pl.duration(minutes=window_minutes - 1)).alias(
                    '_window_time'
                )
            )
            .sort('_window_time')
            .group_by_dynamic(
                index_column='_window_time',
                every='1m',
                period=f'{window_minutes}m',
                offset=f'-{window_minutes - 1}m',
                closed='left',
                label='left',
            )
            .agg(pl.col('_stream').n_unique().cast(pl.Int64).alias('active_streams'))
            .rename({'_window_time': 'ts'})
            .filter((pl.col('ts') >= start_utc) & (pl.col('ts') <= end_utc))
            .sort('ts')
        )
        if active_per_minute.is_empty():
            print('No hay minutos con streams activos en el rango seleccionado.')
            return None, None

        bucket_seconds = _freq_to_seconds(freq)
        if bucket_seconds >= 60:
            bucket_minutes = max(1, bucket_seconds // 60)
            bucket_label = (
                f'{bucket_minutes // 60}h'
                if bucket_minutes >= 60 and bucket_minutes % 60 == 0
                else f'{bucket_minutes}m'
            )
            active_per_minute = (
                active_per_minute
                .with_columns(pl.col('ts').dt.truncate(bucket_label).alias('_bucket'))
                .group_by('_bucket')
                .agg(pl.col('active_streams').max().alias('active_streams'))
                .rename({'_bucket': 'ts'})
                .sort('ts')
            )

        ts = active_per_minute.get_column('ts').to_list()
        values = active_per_minute.get_column('active_streams').to_list()
        fig, ax = plt.subplots(figsize=figsize)
        fig.patch.set_alpha(0)
        ax.patch.set_alpha(0)
        ax.plot(ts, values, color=line_color, linewidth=1.5)
        ax.fill_between(ts, values, 0, color=line_color, alpha=fill_alpha)
        ax.set_title(title)
        ax.set_xlabel('Tiempo')
        ax.set_ylabel('Reproducciones')
        ax.grid(True, alpha=0.2, axis='y')
        fig.autofmt_xdate()
        fig.tight_layout()
        for spine in ax.spines.values():
            spine.set_visible(False)
        return fig, ax

    return (plot_concurrent_users_chart,)


@app.cell
def _(CONCURRENCY_FREQ, df_report_filter, plot_concurrent_users_chart):
    general_streaming_fig, _ = plot_concurrent_users_chart(
        events_df=df_report_filter,
        freq=CONCURRENCY_FREQ,
        title='Concurrencia de reproducción',
    )
    general_streaming_fig
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Separación por plan

    Se calcula la serie general y la serie por `Nombre_Plan_Agrupado` con la
    misma ventana rodante. La suma de las series por plan debe coincidir con
    la serie general en cada minuto.
    """)
    return


@app.cell
def _(WINDOW_MINUTES, pl):
    def _serie_to_utc(frame, col):
        dtype = frame.schema.get(col)
        if dtype is None or not isinstance(dtype, pl.Datetime):
            return frame.with_columns(
                pl.col(col)
                .cast(pl.Utf8, strict=False)
                .str.strptime(pl.Datetime, format='%Y-%m-%d %H:%M:%S', strict=False)
                .dt.replace_time_zone('UTC')
                .alias(col)
            )
        if getattr(dtype, 'time_zone', None) is None:
            return frame.with_columns(pl.col(col).dt.replace_time_zone('UTC').alias(col))
        return frame

    def _serie_as_utc(value):
        if isinstance(value, pl.Expr):
            return value.dt.replace_time_zone('UTC')
        return pl.lit(value).dt.replace_time_zone('UTC')

    def _serie_freq_to_seconds(freq):
        digits = ''.join(c for c in freq if c.isdigit()) or '1'
        unit = freq[-1].lower() if freq and freq[-1].isalpha() else 'm'
        return int(digits) * {
            'm': 60,
            't': 60,
            'h': 3600,
            'd': 86400,
            'w': 604800,
        }.get(unit, 60)

    def _bucket_label(freq):
        seconds = _serie_freq_to_seconds(freq)
        if seconds < 60:
            return None
        minutes = max(1, seconds // 60)
        return (
            f'{minutes // 60}h'
            if minutes >= 60 and minutes % 60 == 0
            else f'{minutes}m'
        )

    def concurrency_series(
        events_df,
        freq='1T',
        window_minutes=WINDOW_MINUTES,
    ):
        """Serie general de concurrencia [ts, active_streams]."""
        empty_series = pl.DataFrame(
            schema={
                'ts': pl.Datetime(time_zone='UTC'),
                'active_streams': pl.Int64,
            }
        )
        if events_df is None or events_df.is_empty():
            return empty_series

        events_df = _serie_to_utc(events_df, 'Date')
        start_utc = _serie_as_utc(events_df.select(pl.col('Date').min()).item())
        end_utc = _serie_as_utc(events_df.select(pl.col('Date').max()).item())
        extended_start_utc = start_utc - pl.duration(minutes=window_minutes)
        events_in_range = events_df.filter(
            (pl.col('Date') >= extended_start_utc) & (pl.col('Date') <= end_utc)
        )
        unique_pairs = (
            events_in_range
            .with_columns(pl.col('Date').dt.truncate('1m').alias('_minute'))
            .select(
                '_minute',
                pl.struct(['SubscriberID', 'Title', 'deviceDescription']).alias(
                    '_stream'
                ),
            )
            .unique()
        )
        active_per_minute = (
            unique_pairs
            .with_columns(
                (pl.col('_minute') + pl.duration(minutes=window_minutes - 1)).alias(
                    '_window_time'
                )
            )
            .sort('_window_time')
            .group_by_dynamic(
                index_column='_window_time',
                every='1m',
                period=f'{window_minutes}m',
                offset=f'-{window_minutes - 1}m',
                closed='left',
                label='left',
            )
            .agg(pl.col('_stream').n_unique().cast(pl.Int64).alias('active_streams'))
            .rename({'_window_time': 'ts'})
            .filter((pl.col('ts') >= start_utc) & (pl.col('ts') <= end_utc))
            .sort('ts')
        )
        if active_per_minute.is_empty():
            return empty_series

        bucket_label = _bucket_label(freq)
        if bucket_label:
            active_per_minute = (
                active_per_minute
                .with_columns(pl.col('ts').dt.truncate(bucket_label).alias('_bucket'))
                .group_by('_bucket')
                .agg(pl.col('active_streams').max().alias('active_streams'))
                .rename({'_bucket': 'ts'})
                .sort('ts')
            )
        return active_per_minute

    def concurrency_series_by_plan(
        events_df,
        freq='1T',
        window_minutes=WINDOW_MINUTES,
    ):
        """Serie de concurrencia por `Nombre_Plan_Agrupado`.

        Devuelve ['ts', 'Nombre_Plan_Agrupado', 'active_streams'].
        """
        empty_series = pl.DataFrame(
            schema={
                'ts': pl.Datetime(time_zone='UTC'),
                'Nombre_Plan_Agrupado': pl.String,
                'active_streams': pl.Int64,
            }
        )
        if events_df is None or events_df.is_empty():
            return empty_series

        events_df = _serie_to_utc(events_df, 'Date')
        start_utc = _serie_as_utc(events_df.select(pl.col('Date').min()).item())
        end_utc = _serie_as_utc(events_df.select(pl.col('Date').max()).item())
        extended_start_utc = start_utc - pl.duration(minutes=window_minutes)
        events_in_range = events_df.filter(
            (pl.col('Date') >= extended_start_utc) & (pl.col('Date') <= end_utc)
        )
        unique_pairs = (
            events_in_range
            .with_columns(pl.col('Date').dt.truncate('1m').alias('_minute'))
            .select(
                '_minute',
                'Nombre_Plan_Agrupado',
                pl.struct(['SubscriberID', 'Title', 'deviceDescription']).alias(
                    '_stream'
                ),
            )
            .unique()
        )
        active_per_minute = (
            unique_pairs
            .with_columns(
                (pl.col('_minute') + pl.duration(minutes=window_minutes - 1)).alias(
                    '_window_time'
                )
            )
            .sort(['Nombre_Plan_Agrupado', '_window_time'])
            .group_by_dynamic(
                index_column='_window_time',
                every='1m',
                period=f'{window_minutes}m',
                offset=f'-{window_minutes - 1}m',
                closed='left',
                label='left',
                group_by='Nombre_Plan_Agrupado',
            )
            .agg(pl.col('_stream').n_unique().cast(pl.Int64).alias('active_streams'))
            .rename({'_window_time': 'ts'})
            .filter((pl.col('ts') >= start_utc) & (pl.col('ts') <= end_utc))
            .sort(['ts', 'Nombre_Plan_Agrupado'])
        )
        if active_per_minute.is_empty():
            return empty_series

        bucket_label = _bucket_label(freq)
        if bucket_label:
            active_per_minute = (
                active_per_minute
                .with_columns(pl.col('ts').dt.truncate(bucket_label).alias('_bucket'))
                .group_by(['_bucket', 'Nombre_Plan_Agrupado'])
                .agg(pl.col('active_streams').max().alias('active_streams'))
                .rename({'_bucket': 'ts'})
                .sort(['ts', 'Nombre_Plan_Agrupado'])
            )
        return active_per_minute

    return concurrency_series, concurrency_series_by_plan


@app.cell
def _(
    CONCURRENCY_FREQ,
    concurrency_series,
    concurrency_series_by_plan,
    df_report_filter,
    display,
    pl,
):
    general_concurrency = concurrency_series(
        df_report_filter,
        freq=CONCURRENCY_FREQ,
    )
    df_concurrencia_plan = concurrency_series_by_plan(
        df_report_filter,
        freq=CONCURRENCY_FREQ,
    )

    _suma_plan = (
        df_concurrencia_plan
        .group_by('ts')
        .agg(pl.col('active_streams').sum().alias('Suma por plan'))
    )
    _cmp = (
        general_concurrency
        .join(_suma_plan, on='ts', how='left')
        .with_columns(
            (
                pl.col('active_streams')
                - pl.col('Suma por plan').fill_null(0)
            ).alias('Diferencia')
        )
    )

    display(general_concurrency.head())
    display(df_concurrencia_plan.head())
    print(
        'Diferencia máxima (concurrencia general vs suma por plan):',
        _cmp['Diferencia'].abs().max(),
    )
    return df_concurrencia_plan, general_concurrency


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Catálogo de planes para los gráficos

    Los gráficos usan `Nombre_Plan_Agrupado`. Si `PLANES_REPORTE` está vacío,
    se incluyen todos los grupos con datos, ordenados por vistas. Si quieres
    excluir grupos residuales, agrégalos a `PLANES_REPORTE` en la configuración.

    Ten en cuenta que, si excluyes grupos, el gráfico apilado dejará de sumar
    exactamente la concurrencia general (la serie general sí sigue completa).
    """)
    return


@app.cell
def _(
    COLORES_PLANES,
    PALETA_FALLBACK,
    PLANES_REPORTE,
    df_concurrencia_plan,
    df_views_plan,
    pl,
):
    _totales = (
        df_views_plan
        .group_by('Nombre_Plan_Agrupado')
        .agg(pl.col('Total views').sum().alias('Total vistas'))
        .sort('Total vistas', descending=True)
    )
    _planes_presentes = _totales['Nombre_Plan_Agrupado'].to_list()

    if PLANES_REPORTE:
        _planes = [p for p in PLANES_REPORTE if p in _planes_presentes]
    else:
        _planes = _planes_presentes

    PLANES_SERIES = []
    for _i, _plan in enumerate(_planes):
        _serie = (
            df_concurrencia_plan
            .filter(pl.col('Nombre_Plan_Agrupado') == _plan)
            .select('ts', pl.col('active_streams').alias('Concurrencia'))
            .sort('ts')
        )
        if _serie.is_empty():
            continue
        _color = COLORES_PLANES.get(
            _plan,
            PALETA_FALLBACK[_i % len(PALETA_FALLBACK)],
        )
        PLANES_SERIES.append((_plan, _serie, _color))
    return (PLANES_SERIES,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 5. Graficar toda la información

    ### KPIs por plan

    Totales de vistas por `Nombre_Plan_Agrupado` en todo el periodo. La columna
    `% del total` es descriptiva: no se usa para reescalar.
    """)
    return


@app.cell
def _(df_views_plan, mo, pl):
    df_kpi_por_plan = (
        df_views_plan
        .group_by('Nombre_Plan_Agrupado')
        .agg(
            pl.col('Total views').sum().alias('Total vistas'),
            pl.col('Date').min().alias('Fecha min'),
            pl.col('Date').max().alias('Fecha max'),
        )
        .with_columns(
            (
                pl.col('Total vistas')
                / pl.col('Total vistas').sum()
                * 100
            )
            .round(2)
            .alias('% del total')
        )
        .sort('Total vistas', descending=True)
    )

    def kpi_card_plan(plan, total, fecha_min, fecha_max, color):
        """Tarjeta KPI con el total de vistas de un plan agrupado."""
        if fecha_min is not None and fecha_max is not None:
            rango_fechas = (
                f'Vistas totales desde {fecha_min:%d/%m/%Y} '
                f'hasta {fecha_max:%d/%m/%Y}'
            )
        else:
            rango_fechas = 'Sin vistas en el periodo del reporte'

        return mo.Html(
            f"""
            <div style="
                height: 100%;
                display: flex;
                flex-direction: column;
                justify-content: center;
                gap: 6px;
                padding: 20px 18px;
                border-radius: 14px;
                background: rgba(127, 127, 127, 0.08);
                border-left: 6px solid {color};
                box-shadow: 0 4px 14px rgba(0, 0, 0, 0.10);
            ">
                <div style="
                    font-size: 0.85rem;
                    font-weight: 700;
                    letter-spacing: 1.5px;
                    text-transform: uppercase;
                    color: {color};
                ">
                    {plan}
                </div>
                <div style="font-size: 2.2rem; font-weight: 800; line-height: 1.05; color: {color};">
                    {total:,}
                </div>
                <div style="
                    font-size: 0.7rem;
                    text-transform: uppercase;
                    letter-spacing: 1px;
                    opacity: 0.7;
                ">
                    Total views
                </div>
                <div style="font-size: 0.7rem; opacity: 0.7;">
                    {rango_fechas}
                </div>
            </div>
            """
        )

    return df_kpi_por_plan, kpi_card_plan


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Gráfico 1

    Concurrencia por plan agrupado junto a su tarjeta KPI de vistas totales.
    """)
    return


@app.cell
def _(plt):
    def plot_concurrencia_plan(
        plan_df,
        title,
        color='#ff5500',
        figsize=(12, 4),
    ):
        fig, ax = plt.subplots(figsize=figsize)
        fig.patch.set_alpha(0)
        ax.patch.set_alpha(0)

        if plan_df is None or plan_df.is_empty():
            ax.text(
                0.5,
                0.5,
                'Sin datos de concurrencia para este plan',
                ha='center',
                va='center',
                transform=ax.transAxes,
            )
            ax.set_title(title, color=color, fontweight='bold')
            ax.set_ylabel('Reproducciones')
            for spine in ax.spines.values():
                spine.set_visible(False)
            fig.tight_layout()
            return fig

        ts = plan_df['ts'].to_list()
        valores = plan_df['Concurrencia'].to_list()
        ax.plot(ts, valores, color=color, linewidth=1.5)
        ax.fill_between(ts, valores, 0, color=color, alpha=0.2)
        ax.set_title(title, color=color, fontweight='bold')
        ax.set_ylabel('Reproducciones')
        ax.grid(True, alpha=0.2, axis='y')
        fig.autofmt_xdate()
        fig.tight_layout()
        for spine in ax.spines.values():
            spine.set_visible(False)
        return fig

    return (plot_concurrencia_plan,)


@app.cell(expand_output=True)
def _(
    PLANES_SERIES,
    df_kpi_por_plan,
    kpi_card_plan,
    mo,
    pl,
    plot_concurrencia_plan,
):
    if not PLANES_SERIES:
        _contenido = mo.md(
            'No hay datos de concurrencia por plan en el periodo seleccionado.'
        )
    else:
        _filas_planes = []
        for _plan, _serie, _color in PLANES_SERIES:
            _fila_kpi = df_kpi_por_plan.filter(
                pl.col('Nombre_Plan_Agrupado') == _plan
            )
            _total = int(_fila_kpi['Total vistas'][0]) if _fila_kpi.height else 0
            _fmin = _fila_kpi['Fecha min'][0] if _fila_kpi.height else None
            _fmax = _fila_kpi['Fecha max'][0] if _fila_kpi.height else None
            _filas_planes.append(
                mo.hstack(
                    [
                        plot_concurrencia_plan(_serie, _plan, color=_color),
                        kpi_card_plan(_plan, _total, _fmin, _fmax, _color),
                    ],
                    gap=2,
                    align='stretch',
                    widths=[3, 1],
                )
            )
        _contenido = mo.vstack(_filas_planes, gap=2.5)
    _contenido
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Gráfico 2

    Concurrencia general segmentada por `Nombre_Plan_Agrupado`. Al no haber
    reescalado, cada franja es el conteo directo de streams de ese plan.
    """)
    return


@app.cell
def _(dt, pl, plt):
    # Abreviaturas de meses en español para el título del eje X
    _MESES_ABREV = {
        1: 'ene',
        2: 'feb',
        3: 'mar',
        4: 'abr',
        5: 'may',
        6: 'jun',
        7: 'jul',
        8: 'ago',
        9: 'sep',
        10: 'oct',
        11: 'nov',
        12: 'dic',
    }

    def _fmt_fecha_esp(fecha):
        """Formatea una fecha/datetime como '3 oct', '4 sep', '15 ene', etc."""
        if fecha is None:
            return ''
        if isinstance(fecha, str):
            fecha = dt.date.fromisoformat(fecha[:10])
        if isinstance(fecha, dt.datetime):
            fecha = fecha.date()
        return f'{fecha.day} {_MESES_ABREV[fecha.month]}'

    def plot_concurrencia_multi_plan(
        series,
        base_ts=None,
        title='Concurrencia de reproducción apilada por plan',
        figsize=(13, 5),
        fill_alpha=0.9,
        date_ini=None,
        date_end=None,
    ):
        """Concurrencia apilada por plan; los planes sin dato aportan cero.

        `base_ts` permite usar los timestamps de la serie general para que
        todos los planes compartan el mismo eje temporal y la suma cuadre.
        """
        labels = [label for label, _, _ in series]
        colors = [color for _, _, color in series]

        fig, ax = plt.subplots(figsize=figsize)
        fig.patch.set_alpha(0)
        ax.patch.set_alpha(0)
        ax.set_title(title, fontweight='bold')
        ax.set_ylabel('Reproducciones')
        ax.grid(True, alpha=0.2, axis='y')

        if not series:
            ax.text(
                0.5,
                0.5,
                'Sin eventos en el rango de fechas seleccionado',
                ha='center',
                va='center',
                transform=ax.transAxes,
            )
            ax.set_xlabel('Tiempo')
            for spine in ax.spines.values():
                spine.set_visible(False)
            fig.tight_layout()
            return fig

        if base_ts is not None and not base_ts.is_empty():
            frame = base_ts.select('ts').unique().sort('ts')
        else:
            frame = (
                pl.concat([serie.select('ts') for _, serie, _ in series])
                .unique()
                .sort('ts')
            )

        for label, serie, _ in series:
            bloque = serie.select(
                'ts',
                pl.col('Concurrencia').fill_null(0).cast(pl.Float64).alias(label),
            )
            frame = frame.join(bloque, on='ts', how='left')

        frame = (
            frame
            .with_columns([pl.col(label).fill_null(0) for label in labels])
            .sort('ts')
        )
        if frame.is_empty():
            ax.text(
                0.5,
                0.5,
                'Sin eventos en el rango de fechas seleccionado',
                ha='center',
                va='center',
                transform=ax.transAxes,
            )
            ax.set_xlabel('Tiempo')
            for spine in ax.spines.values():
                spine.set_visible(False)
            fig.tight_layout()
            return fig

        ts = frame['ts'].to_list()
        values = [frame[label].to_list() for label in labels]

        if date_ini is None:
            date_ini = frame['ts'].min()
        if date_end is None:
            date_end = frame['ts'].max()
        xlabel = (
            f'Tiempo desde {_fmt_fecha_esp(date_ini)} '
            f'hasta {_fmt_fecha_esp(date_end)}'
        )

        ax.stackplot(
            ts,
            *values,
            labels=labels,
            colors=colors,
            alpha=fill_alpha,
            linewidth=0,
        )
        ax.set_xlabel(xlabel, fontweight='bold')

        leyenda_fuera = len(labels) > 8
        if leyenda_fuera:
            ax.legend(
                loc='center left',
                bbox_to_anchor=(1.01, 0.5),
                frameon=False,
                ncol=1,
                fontsize=8,
                title='Planes',
            )
        else:
            ax.legend(loc='upper left', frameon=False, ncol=2, fontsize=9)

        fig.autofmt_xdate()
        fig.tight_layout()
        if leyenda_fuera:
            fig.subplots_adjust(right=0.76)
        for spine in ax.spines.values():
            spine.set_visible(False)
        return fig

    return (plot_concurrencia_multi_plan,)


@app.cell
def _(PLANES_SERIES, general_concurrency, plot_concurrencia_multi_plan):
    plot_concurrencia_multi_plan(
        PLANES_SERIES,
        base_ts=general_concurrency,
    )
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## 6. Tablas y descargas

    - **Vistas por día y plan agrupado**: tabla pivote con el total diario.
    - **KPIs por plan**: total del periodo, rango de fechas y participación.
    - **Detalle por plan base**: cómo se reparten los `Nombre_Plan` crudos
      dentro de cada grupo.
    """)
    return


@app.cell
def _(df_kpi_por_plan, df_views_plan, df_views_plan_detalle, display, pl):
    if df_views_plan.is_empty():
        print('Sin datos de vistas en el periodo seleccionado.')
    else:
        _planes_en_pivot = df_views_plan['Nombre_Plan_Agrupado'].unique().to_list()
        _orden = ['Date'] + [
            _p
            for _p in df_kpi_por_plan['Nombre_Plan_Agrupado'].to_list()
            if _p in _planes_en_pivot
        ]
        df_views_pivot = (
            df_views_plan
            .pivot(
                on='Nombre_Plan_Agrupado',
                index='Date',
                values='Total views',
                aggregate_function='sum',
            )
            .fill_null(0)
            .sort('Date')
            .select(_orden)
        )
        display(df_views_pivot)

    display(df_kpi_por_plan)

    _detalle = (
        df_views_plan_detalle
        .group_by(['Nombre_Plan', 'Nombre_Plan_Agrupado'])
        .agg(pl.col('Total views').sum().alias('Total vistas'))
        .sort('Total vistas', descending=True)
    )
    display(_detalle)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Descarga de gráficas y tabla

    Los PNG se generan con fondo blanco y tema claro para que se vean bien
    fuera de marimo. La tabla de vistas se descarga en CSV.
    """)
    return


@app.cell
def _(PLANES_SERIES, df_kpi_por_plan, pl, plt):
    import io
    from matplotlib.patches import FancyBboxPatch, Rectangle
    from matplotlib.colors import to_rgba

    def render_plan_on_ax(ax, plan_df, title, color):
        """Dibuja la concurrencia de un plan con el estilo del gráfico 1."""
        ts = plan_df['ts'].to_list()
        valores = plan_df['Concurrencia'].to_list()
        ax.patch.set_alpha(0)
        ax.plot(ts, valores, color=color, linewidth=1.5)
        ax.fill_between(ts, valores, 0, color=color, alpha=0.2)
        ax.set_title(title, color=color, fontweight='bold')
        ax.set_ylabel('Reproducciones')
        ax.grid(True, alpha=0.2, axis='y')
        for spine in ax.spines.values():
            spine.set_visible(False)

    def render_kpi_on_ax(ax, plan, total, fecha_min, fecha_max, color):
        """Dibuja la tarjeta KPI (equivalente a `kpi_card_plan`) sobre un axes."""
        ax.set_xlim(0, 1)
        ax.set_ylim(0, 1)
        ax.axis('off')

        ax.add_patch(
            FancyBboxPatch(
                (0.03, 0.04),
                0.94,
                0.92,
                boxstyle='round,pad=0.004,rounding_size=0.05',
                facecolor='0.55',
                alpha=0.15,
                edgecolor='none',
                clip_on=False,
            )
        )
        ax.add_patch(
            Rectangle(
                (0.03, 0.04),
                0.045,
                0.92,
                facecolor=color,
                edgecolor='none',
                clip_on=False,
            )
        )

        if fecha_min is not None and fecha_max is not None:
            rango = (
                f'Vistas totales\n'
                f'desde {fecha_min:%d/%m/%Y}\n'
                f'hasta {fecha_max:%d/%m/%Y}'
            )
        else:
            rango = 'Sin vistas en el\nperiodo del reporte'

        ax.text(
            0.13,
            0.82,
            plan.upper(),
            fontsize=9,
            fontweight='bold',
            color=color,
            va='top',
        )
        ax.text(
            0.13,
            0.63,
            f'{total:,}',
            fontsize=20,
            fontweight='bold',
            color=color,
            va='top',
        )
        ax.text(
            0.13,
            0.42,
            'TOTAL VIEWS',
            fontsize=7.5,
            color='#666666',
            va='top',
        )
        ax.text(
            0.13,
            0.30,
            rango,
            fontsize=7.5,
            color='#666666',
            va='top',
            linespacing=1.4,
        )

    def build_figura_comparacion():
        """Reconstruye el gráfico 1 (una fila por plan: concurrencia + KPI)."""
        if not PLANES_SERIES:
            fig, ax = plt.subplots(figsize=(15, 3))
            ax.text(
                0.5,
                0.5,
                'Sin datos de concurrencia por plan',
                ha='center',
                va='center',
                transform=ax.transAxes,
            )
            ax.axis('off')
            return fig

        filas = len(PLANES_SERIES)
        fig, axes = plt.subplots(
            filas,
            2,
            figsize=(15, 3.0 * filas),
            gridspec_kw={'width_ratios': [3, 1], 'hspace': 0.45, 'wspace': 0.05},
        )
        if filas == 1:
            axes = axes.reshape(1, -1)

        for i, (plan, plan_df, color) in enumerate(PLANES_SERIES):
            fila_kpi = df_kpi_por_plan.filter(
                pl.col('Nombre_Plan_Agrupado') == plan
            )
            total = int(fila_kpi['Total vistas'][0]) if fila_kpi.height else 0
            fmin = fila_kpi['Fecha min'][0] if fila_kpi.height else None
            fmax = fila_kpi['Fecha max'][0] if fila_kpi.height else None
            render_plan_on_ax(axes[i, 0], plan_df, plan, color)
            render_kpi_on_ax(axes[i, 1], plan, total, fmin, fmax, color)

        fig.autofmt_xdate()
        return fig

    # --- Exportación a PNG (tema claro) -----------------------------------
    # marimo, en modo oscuro, deja matplotlib con texto, ejes, ticks y rejilla
    # en blanco. Las figuras del notebook se dibujan con fondo transparente,
    # así que al volcarlas a un PNG de fondo blanco los textos desaparecen.
    # Por eso la exportación se hace siempre con este tema claro.
    EXPORT_TEXTO = '#1a1a1a'
    EXPORT_RC = {
        'figure.facecolor': 'white',
        'savefig.facecolor': 'white',
        'axes.facecolor': 'white',
        'text.color': EXPORT_TEXTO,
        'axes.labelcolor': EXPORT_TEXTO,
        'axes.titlecolor': EXPORT_TEXTO,
        'xtick.color': EXPORT_TEXTO,
        'ytick.color': EXPORT_TEXTO,
        'axes.edgecolor': EXPORT_TEXTO,
        'grid.color': EXPORT_TEXTO,
        'legend.labelcolor': EXPORT_TEXTO,
        'legend.edgecolor': EXPORT_TEXTO,
    }

    def _es_color_claro(color):
        """True si el color es casi blanco (texto heredado del tema oscuro)."""
        try:
            r, g, b, _ = to_rgba(color)
        except (ValueError, TypeError):
            return False
        return (r + g + b) / 3 >= 0.85

    def tema_claro_figura(fig):
        """Fondo blanco y textos oscuros en una figura ya construida."""
        fig.patch.set_facecolor('white')
        fig.patch.set_alpha(1)
        for ax in fig.get_axes():
            ax.set_facecolor('white')
            ax.patch.set_alpha(0)
            if _es_color_claro(ax.title.get_color()):
                ax.title.set_color(EXPORT_TEXTO)
            for eje in (ax.xaxis, ax.yaxis):
                if _es_color_claro(eje.label.get_color()):
                    eje.label.set_color(EXPORT_TEXTO)
                for tick in eje.get_major_ticks() + eje.get_minor_ticks():
                    tick.label1.set_color(EXPORT_TEXTO)
                    tick.label2.set_color(EXPORT_TEXTO)
            leg = ax.get_legend()
            if leg is not None:
                for txt in leg.get_texts():
                    if _es_color_claro(txt.get_color()):
                        txt.set_color(EXPORT_TEXTO)
                marco = leg.get_frame()
                marco.set_edgecolor(EXPORT_TEXTO)
                if _es_color_claro(marco.get_facecolor()):
                    marco.set_facecolor('white')
        return fig

    def figura_a_png_bytes(fig_o_builder, dpi=200):
        """Serializa a PNG una figura o una función que la construye."""
        with plt.rc_context(EXPORT_RC):
            fig = fig_o_builder() if callable(fig_o_builder) else fig_o_builder
            fig = tema_claro_figura(fig)
            buffer = io.BytesIO()
            fig.savefig(
                buffer,
                format='png',
                dpi=dpi,
                facecolor='white',
                bbox_inches='tight',
            )
            plt.close(fig)
        return buffer.getvalue()

    return build_figura_comparacion, figura_a_png_bytes


@app.cell
def _(
    DATE_REPORT_END,
    DATE_REPORT_INI,
    PLANES_SERIES,
    build_figura_comparacion,
    df_views_plan,
    figura_a_png_bytes,
    general_concurrency,
    mo,
    plot_concurrencia_multi_plan,
):
    _periodo = mo.md(
        f'Descargas del reporte: **{DATE_REPORT_INI:%d/%m/%Y} – {DATE_REPORT_END:%d/%m/%Y}**'
    )
    _sufijo = f'{DATE_REPORT_INI:%Y%m%d}-{DATE_REPORT_END:%Y%m%d}'

    # Comparación planes: mismo render que el Gráfico 1.
    _img_comparacion = figura_a_png_bytes(build_figura_comparacion)

    # Concurrencia apilada: mismo render que el Gráfico 2.
    _img_apilada = figura_a_png_bytes(
        lambda: plot_concurrencia_multi_plan(
            PLANES_SERIES,
            base_ts=general_concurrency,
        )
    )

    btn_comparacion = mo.download(
        _img_comparacion,
        filename=f'comparacion_planes_{_sufijo}.png',
        mimetype='image/png',
        label='Comparación planes',
    )

    btn_apilada = mo.download(
        _img_apilada,
        filename=f'concurrencia_apilada_planes_{_sufijo}.png',
        mimetype='image/png',
        label='Concurrencia apilada',
    )

    btn_vistas = mo.download(
        df_views_plan.write_csv().encode('utf-8'),
        filename=f'vistas_por_plan_{_sufijo}.csv',
        mimetype='text/csv',
        label='Vistas por plan y día',
    )

    mo.vstack([
        _periodo,
        mo.hstack([btn_comparacion, btn_apilada, btn_vistas], gap=1),
    ])
    return


if __name__ == "__main__":
    app.run()
