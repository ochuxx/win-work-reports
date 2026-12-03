import marimo

__generated_with = "0.25.2"
app = marimo.App(width="medium")


@app.cell
def _():
    import marimo as mo # Relevante para usar .py como .ipynb
    import polars as pl
    import datetime as dt
    import seaborn as sns
    import matplotlib.pyplot as plt
    import plotly.graph_objects as go
    from IPython.display import display

    return display, dt, mo, pl, plt


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Importar datos
    """)
    return


@app.cell
def _(pl):
    df_sep = pl.read_parquet('./win-work-reports/streaming_data/LIVE_2026-11.parquet')
    df_oct = pl.read_parquet('./win-work-reports/streaming_data/LIVE_2026-12.parquet')
    return df_oct, df_sep


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Mergear información de ambos meses
    """)
    return


@app.cell
def _(df_oct, df_sep, pl):
    df = pl.concat([df_sep, df_oct], how='vertical')
    return (df,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Verificación
    """)
    return


@app.cell
def _(df, display):
    display(df.head())
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Normalizar información (Vistas por señal)

    Se normaliza la info para guardar correctamente el conteo de views y la concurrencia de reproducción.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Función para reconocer usuarios
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Inicialmente las funciones para extraer la información única por usuario.
    """)
    return


@app.cell
def _(dt):
    # Columnas para identificar visualizaciones únicas por usuario.
    DEVICE_UNIQUE_COLS = [
        'Date',
        'SubscriberID',
        'Title',
        'SeriesTitle',
        'DeviceType',
        'deviceDescription',
    ]

    # Renombres opcionales para señales/eventos. Las claves deben coincidir con
    # SeriesTitle; las categorías no incluidas conservan su nombre original.
    RENOMBRE_SENALES = {
        'WIN PLAY EVENTOS 1': 'BRASILEIRAO: CRUZEIRO VS. INTERNACIONAL',
        'WIN PLAY EVENTOS 9': 'BRASILEIRAO: GREMIO VS. MIRASSOL',
        'WIN PLAY EVENTOS 4': 'CONMEBOL LIBERTADORES FÚTBOL PLAYA',
    }

    # Constantes del periodo del reporte.
    DATE_REPORT_INI = dt.date(2026, 12, 2)
    DATE_REPORT_END = dt.date(2026, 12, 2)

    # Activar para restringir el reporte a una franja horaria en cada día del rango.
    IS_HOUR = False
    TIME_REPORT_MIN = dt.time(12, 0)
    TIME_REPORT_MAX = dt.time(17, 45, 0)
    return (
        DATE_REPORT_END,
        DATE_REPORT_INI,
        DEVICE_UNIQUE_COLS,
        IS_HOUR,
        RENOMBRE_SENALES,
        TIME_REPORT_MAX,
        TIME_REPORT_MIN,
    )


@app.cell
def _(
    DATE_REPORT_END,
    DATE_REPORT_INI,
    IS_HOUR,
    RENOMBRE_SENALES,
    TIME_REPORT_MAX,
    TIME_REPORT_MIN,
    df,
    pl,
):
    # Base común: fechas, horario opcional y normalización de señales desde SeriesTitle.
    _df_con_fecha_reporte = df.with_columns(
        pl.col('Date').str.to_datetime(strict=False).alias('_report_datetime'),
        pl.when(
            pl.col('SeriesTitle').is_null()
            | (pl.col('SeriesTitle').cast(pl.Utf8, strict=False).str.strip_chars() == '')
        )
        .then(pl.lit('SEÑAL DESCONOCIDA'))
        .otherwise(pl.col('SeriesTitle').cast(pl.Utf8, strict=False).str.strip_chars())
        .alias('SeriesTitle'),
    ).with_columns(
        pl.col('SeriesTitle')
        .replace(RENOMBRE_SENALES)
        .alias('SeriesTitle')
    )
    df_report_filter = (
        _df_con_fecha_reporte
        .filter(
            pl.col('_report_datetime').dt.date().is_between(
                DATE_REPORT_INI,
                DATE_REPORT_END,
                closed='both',
            )
        )
    )
    if IS_HOUR:
        df_report_filter = df_report_filter.filter(
            pl.col('_report_datetime').dt.time().is_between(
                TIME_REPORT_MIN,
                TIME_REPORT_MAX,
                closed='both',
            )
        )
    df_report_filter = df_report_filter.drop('_report_datetime')
    return (df_report_filter,)


@app.cell
def _(pl):
    def _empty_pl_df(columns: list[str]) -> pl.DataFrame:
        return pl.DataFrame({col: [] for col in columns})


    def device_unique_per_user(df: pl.DataFrame, cols: list[str], hours_diff: int = 24) -> pl.DataFrame:
        expected_base_cols = [c for c in cols if isinstance(c, str) and c.strip()]
        if df is None or df.is_empty():
            return _empty_pl_df(expected_base_cols + ['id_unique_visual_by_user', 'UserUniqueID'])

        try:
            missing_cols = [c for c in expected_base_cols if c not in df.columns]
            if missing_cols:
                print(f"Error al procesar la información: faltan columnas requeridas: {missing_cols}")
                return _empty_pl_df(expected_base_cols + ['id_unique_visual_by_user', 'UserUniqueID'])

            df = df.select(expected_base_cols)
            df = df.with_columns(
                pl.when(
                    pl.col('SeriesTitle').is_null()
                    | (pl.col('SeriesTitle').cast(pl.Utf8, strict=False).str.strip_chars() == '')
                )
                .then(pl.lit('SEÑAL DESCONOCIDA'))
                .otherwise(pl.col('SeriesTitle').cast(pl.Utf8, strict=False).str.strip_chars())
                .alias('SeriesTitle'),
                pl.col('deviceDescription').fill_null('UnknownDevice'),
            )

            df = df.with_columns(
                pl.concat_str(
                    [
                        pl.col('SubscriberID').cast(pl.Utf8, strict=False).fill_null('nan'),
                        pl.col('Title').cast(pl.Utf8, strict=False).fill_null('nan'),
                        pl.col('SeriesTitle').cast(pl.Utf8, strict=False).fill_null('SEÑAL DESCONOCIDA'),
                        pl.col('deviceDescription').cast(pl.Utf8, strict=False).fill_null('UnknownDevice'),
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
            is_new_visualization = time_diff.is_null() | (time_diff > pl.duration(hours=hours_diff))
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
            df_unique = df_unique.drop(['is_new_visualization', 'visualization_session', 'visualization_id_24h'])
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

        except Exception as e:
            print(f"Error al procesar la información: {e}")
            return _empty_pl_df(expected_base_cols + ['id_unique_visual_by_user', 'UserUniqueID'])

        return df_unique

    return (device_unique_per_user,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Función para views per user (por día y serie)
    """)
    return


@app.cell
def _(DEVICE_UNIQUE_COLS, device_unique_per_user, pl):
    def total_views_per_day(
        events_df: pl.DataFrame | pl.LazyFrame,
        hours_diff: float = 24,
    ) -> pl.DataFrame:
        """Devuelve las vistas únicas totales por día."""
        if isinstance(events_df, pl.LazyFrame):
            events_df = events_df.collect(engine='streaming')
        if events_df is None or events_df.is_empty():
            return pl.DataFrame({'Date': [], 'Total views': []})

        missing = [c for c in DEVICE_UNIQUE_COLS if c not in events_df.columns]
        if missing:
            raise ValueError(f'La base no tiene las columnas requeridas: {missing}')

        frame = events_df.select(DEVICE_UNIQUE_COLS)
        if frame.schema['Date'] == pl.String:
            frame = frame.with_columns(pl.col('Date').str.to_datetime(strict=False))
        else:
            frame = frame.with_columns(pl.col('Date').cast(pl.Datetime, strict=False))
        frame = frame.filter(pl.col('Date').is_not_null()).with_columns(
            pl.col('Date').dt.date().alias('_day')
        )

        rows = []
        for key, day_df in frame.partition_by('_day', as_dict=True).items():
            day = key[0] if isinstance(key, tuple) else key
            unique_df = device_unique_per_user(day_df, DEVICE_UNIQUE_COLS, hours_diff=hours_diff)
            total = (
                int(unique_df.select(pl.col('id_unique_visual_by_user').count()).item())
                if 'id_unique_visual_by_user' in unique_df.columns
                else unique_df.height
            )
            rows.append({'Date': day, 'Total views': total})

        return pl.DataFrame(rows).sort('Date') if rows else pl.DataFrame({'Date': [], 'Total views': []})


    def total_views_per_day_series(
        events_df: pl.DataFrame | pl.LazyFrame,
        hours_diff: float = 24,
    ) -> pl.DataFrame:
        """Devuelve vistas únicas directas por día y SeriesTitle, sin reescalado."""
        empty = pl.DataFrame({'Date': [], 'SeriesTitle': [], 'Total views': []})
        if isinstance(events_df, pl.LazyFrame):
            events_df = events_df.collect(engine='streaming')
        if events_df is None or events_df.is_empty():
            return empty

        missing = [c for c in DEVICE_UNIQUE_COLS if c not in events_df.columns]
        if missing:
            raise ValueError(f'La base no tiene las columnas requeridas: {missing}')

        frame = events_df.select(DEVICE_UNIQUE_COLS)
        if frame.schema['Date'] == pl.String:
            frame = frame.with_columns(pl.col('Date').str.to_datetime(strict=False))
        else:
            frame = frame.with_columns(pl.col('Date').cast(pl.Datetime, strict=False))
        frame = frame.filter(pl.col('Date').is_not_null()).with_columns(
            pl.col('Date').dt.date().alias('_day')
        )

        rows = []
        for key, day_df in frame.partition_by('_day', as_dict=True).items():
            day = key[0] if isinstance(key, tuple) else key
            unique_df = device_unique_per_user(day_df, DEVICE_UNIQUE_COLS, hours_diff=hours_diff)
            if unique_df.is_empty():
                continue
            counts = (
                unique_df
                .group_by('SeriesTitle')
                .agg(pl.len().cast(pl.Int64).alias('Total views'))
                .with_columns(pl.lit(day).alias('Date'))
                .select(['Date', 'SeriesTitle', 'Total views'])
            )
            rows.append(counts)

        return pl.concat(rows).sort(['Date', 'SeriesTitle']) if rows else empty

    return total_views_per_day, total_views_per_day_series


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Ahora verificar información de views de usuarios.
    """)
    return


@app.cell
def _(
    df_report_filter,
    display,
    total_views_per_day,
    total_views_per_day_series,
):
    df_views = total_views_per_day(events_df=df_report_filter, hours_diff=20 /60)
    df_views_title = total_views_per_day_series(events_df=df_report_filter, hours_diff=20 /60)
    display(df_views.head())
    print('-'*25)
    display(df_views_title.head())
    return df_views, df_views_title


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Visualizaciones por señal

    Las vistas se agrupan directamente por `SeriesTitle`. No se filtran señales ni se aplica reescalado.
    """)
    return


@app.cell
def _():
    # La lista SIGNALS se configura junto a DEVICE_UNIQUE_COLS al inicio del notebook.
    return


@app.cell
def _(df_report_filter, pl):
    # Resumen de eventos por SeriesTitle en el rango del reporte.
    _chk_senales_base = (
        df_report_filter
        .group_by('SeriesTitle')
        .agg(
            pl.len().alias('Eventos'),
            pl.col('Date').str.to_datetime(strict=False).dt.date().min().alias('Desde'),
            pl.col('Date').str.to_datetime(strict=False).dt.date().max().alias('Hasta'),
        )
        .sort(['Eventos', 'SeriesTitle'], descending=[True, False])
    )
    _chk_senales_base
    return


@app.cell
def _(DATE_REPORT_END, DATE_REPORT_INI, df_views, df_views_title, display, pl):
    # Totales diarios y vistas directas por señal para el periodo seleccionado.
    df_views_filt = df_views.filter(
        pl.col('Date').dt.date().is_between(DATE_REPORT_INI, DATE_REPORT_END)
    )
    df_views_por_senal = df_views_title.filter(
        pl.col('Date').dt.date().is_between(DATE_REPORT_INI, DATE_REPORT_END)
    )

    display(df_views_filt.head())
    display(df_views_por_senal.head())
    return (df_views_por_senal,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    La tabla contiene el conteo directo de vistas únicas por señal y día, agrupado desde `SeriesTitle`.
    """)
    return


@app.cell
def _(df_views_por_senal, display):
    display(df_views_por_senal)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Normalizar información (Concurrencia de reproducción)

    Se normaliza la info para guardar correctamente el conteo de views y la concurrencia de reproducción.
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Inicialmente se crea el plot para graficar la concurrencia verificando con el dataset original entre los meses seleccionados inicialmente en el `df`.
    """)
    return


@app.cell
def _():
    WINDOW_MINUTES = 25
    return (WINDOW_MINUTES,)


@app.cell
def _(WINDOW_MINUTES, df_report_filter, pl, plt):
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
      return int(digits) * {'m': 60, 't': 60, 'h': 3600, 'd': 86400, 'w': 604800}.get(unit, 60)


    def plot_concurrent_users_chart(
      events_df: pl.DataFrame,
      freq: str = '5T',
      title: str = 'Concurrencia de streams',
      line_color: str = '#ff5500',
      fill_alpha: float = 0.2,
      start_datetime=None,
      end_datetime=None,
      window_minutes: int = WINDOW_MINUTES,
      figsize: tuple = (12, 4),
      show: bool = True,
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
        .select([
          '_minute',
          pl.struct(['SubscriberID', 'Title', 'deviceDescription']).alias('_stream'),
        ])
        .unique()
      )
      if unique_pairs.is_empty():
        print('No hay eventos validos para calcular la concurrencia.')
        return None, None

      active_per_minute = (
        unique_pairs
        .with_columns(
          (pl.col('_minute') + pl.duration(minutes=window_minutes - 1)).alias('_window_time')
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
          f'{bucket_minutes // 60}h' if bucket_minutes >= 60 and bucket_minutes % 60 == 0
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


    df_dates_filter = df_report_filter

    general_streaming_plot = plot_concurrent_users_chart(
        events_df=df_dates_filter,
        title='Concurrencia de reproducción'
    )

    general_streaming_plot
    return (df_dates_filter,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Concurrencia por señal

    La concurrencia se calcula directamente a partir de los eventos de cada `SeriesTitle`, sin repartir la concurrencia general por porcentajes.
    """)
    return


@app.cell
def _(
    DATE_REPORT_END,
    DATE_REPORT_INI,
    IS_HOUR,
    TIME_REPORT_MAX,
    TIME_REPORT_MIN,
    df_dates_filter,
    dt,
):
    # Rango temporal común para alinear todas las señales en el gráfico 1.
    if IS_HOUR:
        REPORT_RANGE_START = dt.datetime.combine(DATE_REPORT_INI, TIME_REPORT_MIN)
        REPORT_RANGE_END = dt.datetime.combine(DATE_REPORT_END, TIME_REPORT_MAX)
    else:
        REPORT_RANGE_START = dt.datetime.combine(DATE_REPORT_INI, dt.time.min)
        REPORT_RANGE_END = dt.datetime.combine(DATE_REPORT_END, dt.time(23, 59))

    # Categorías de señal detectadas en los eventos filtrados.
    SENALES_DETECTADAS = (
        df_dates_filter.get_column('SeriesTitle').drop_nulls().unique().sort().to_list()
    )
    return (SENALES_DETECTADAS,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Cálculo directo de concurrencia por cada señal detectada.
    """)
    return


@app.cell
def _(
    DATE_REPORT_END,
    DATE_REPORT_INI,
    IS_HOUR,
    SENALES_DETECTADAS,
    TIME_REPORT_MAX,
    TIME_REPORT_MIN,
    WINDOW_MINUTES,
    df_dates_filter,
    dt,
    pl,
):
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
        return int(digits) * {'m': 60, 't': 60, 'h': 3600, 'd': 86400, 'w': 604800}.get(unit, 60)


    def concurrency_series(events_df, freq='5T', window_minutes=WINDOW_MINUTES):
        """Devuelve la concurrencia directa de los eventos recibidos."""
        empty_series = pl.DataFrame(
            schema={
                'ts': pl.Datetime(time_zone='UTC'),
                'Concurrencia': pl.Int64,
            }
        )
        if events_df is None or events_df.is_empty():
            return empty_series

        required = ['Date', 'SubscriberID', 'Title', 'deviceDescription']
        missing = [col for col in required if col not in events_df.columns]
        if missing:
            raise ValueError(f'La base no tiene las columnas requeridas: {missing}')

        events_df = _serie_to_utc(events_df, 'Date')
        events_df = events_df.filter(pl.col('Date').is_not_null())
        if events_df.is_empty():
            return empty_series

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
                pl.struct(['SubscriberID', 'Title', 'deviceDescription']).alias('_stream'),
            )
            .unique()
        )
        active_per_minute = (
            unique_pairs
            .with_columns(
                (pl.col('_minute') + pl.duration(minutes=window_minutes - 1)).alias('_window_time')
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
            .agg(pl.col('_stream').n_unique().cast(pl.Int64).alias('Concurrencia'))
            .rename({'_window_time': 'ts'})
            .filter((pl.col('ts') >= start_utc) & (pl.col('ts') <= end_utc))
            .sort('ts')
        )
        if active_per_minute.is_empty():
            return empty_series

        bucket_seconds = _serie_freq_to_seconds(freq)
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
                .agg(pl.col('Concurrencia').max().alias('Concurrencia'))
                .rename({'_bucket': 'ts'})
                .sort('ts')
            )
        return active_per_minute


    # Cuadrícula común de cinco minutos alineada al filtro aplicado.
    _timeline_values = []
    _current_day = DATE_REPORT_INI
    while _current_day <= DATE_REPORT_END:
        if IS_HOUR:
            _day_start = dt.datetime.combine(_current_day, TIME_REPORT_MIN)
            _day_end = dt.datetime.combine(_current_day, TIME_REPORT_MAX)
        else:
            _day_start = dt.datetime.combine(_current_day, dt.time.min)
            _day_end = dt.datetime.combine(_current_day, dt.time(23, 59))

        _day_start = _day_start.replace(
            minute=(_day_start.minute // 5) * 5,
            second=0,
            microsecond=0,
        )
        _day_end = _day_end.replace(
            minute=(_day_end.minute // 5) * 5,
            second=0,
            microsecond=0,
        )
        _current_time = _day_start
        while _current_time <= _day_end:
            _timeline_values.append(_current_time.replace(tzinfo=dt.timezone.utc))
            _current_time += dt.timedelta(minutes=5)
        _current_day += dt.timedelta(days=1)

    _timeline_concurrencia = pl.DataFrame(
        {'ts': pl.Series('ts', _timeline_values)},
    )


    def _alinear_concurrencia(senal_df):
        return (
            _timeline_concurrencia
            .join(senal_df, on='ts', how='left')
            .with_columns(pl.col('Concurrencia').fill_null(0).cast(pl.Int64))
        )


    # Cada señal se calcula directamente y se completa con cero en los intervalos
    # donde no registró reproducciones.
    concurrencia_por_senal = {
        signal: _alinear_concurrencia(
            concurrency_series(df_dates_filter.filter(pl.col('SeriesTitle') == signal))
        )
        for signal in SENALES_DETECTADAS
    }
    return (concurrencia_por_senal,)


@app.cell
def _(SENALES_DETECTADAS, concurrencia_por_senal):
    # Colores base para señales conocidas y paleta automática para cualquier otra categoría.
    COLORES_DISPONIBLES = {
        'WIN+FUTBOL': '#ff5500',
        'WIN SPORTS': '#d839ff',
        'WIN AUDIO': '#6e8680',
        'DSPORTS': '#0ba4e5',
        'DSPORTS 2': '#1070a0',
        'TYC': '#86c186',
        'WIN PLAY EVENTOS 1': '#f9a825',
        'WIN PLAY EVENTOS 2': '#ef6c00',
        'WIN PLAY EVENTOS 3': '#33691e',
        'WIN PLAY EVENTOS 4': '#ad1457',
        'WIN PLAY EVENTOS 5': '#4527a0',
        'WIN PLAY EVENTOS 6': '#6d4c41',
        'WIN PLAY EVENTOS 7': '#00897b',
        'WIN PLAY EVENTOS 8': '#5e35b1',
        'WIN PLAY EVENTOS 9': '#37474f',
        'SEÑAL DESCONOCIDA': '#757575',
    }
    _COLORES_EXTRA = [
        '#7b1fa2', '#00838f', '#c62828', '#558b2f', '#283593',
        '#ef6c00', '#6d4c41', '#0277bd', '#ad1457', '#455a64',
    ]
    COLORES_SENALES = {
        signal: COLORES_DISPONIBLES.get(
            signal,
            _COLORES_EXTRA[index % len(_COLORES_EXTRA)],
        )
        for index, signal in enumerate(SENALES_DETECTADAS)
    }
    SENALES_SERIES = [
        (signal, concurrencia_por_senal[signal], COLORES_SENALES[signal])
        for signal in SENALES_DETECTADAS
    ]
    NOMBRES_SENALES = SENALES_DETECTADAS
    return (SENALES_SERIES,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    Función para crear plot de concurrencia por señal seleccionada
    """)
    return


@app.cell
def _(plt):
    def plot_concurrencia_senal(senal_df, title, color='#ff5500', figsize=(12, 4)):
        ts = senal_df['ts'].to_list()
        valores = senal_df['Concurrencia'].to_list()
        fig, ax = plt.subplots(figsize=figsize)
        fig.patch.set_alpha(0)
        ax.patch.set_alpha(0)
        ax.plot(ts, valores, color=color, linewidth=1.5)
        ax.fill_between(ts, valores, 0, color=color, alpha=0.2)
        ax.set_title(title, color=color, fontweight='bold')
        ax.set_ylabel(f'Reproducciones')
        ax.grid(True, alpha=0.2, axis='y')
        fig.autofmt_xdate()
        fig.tight_layout()
        for spine in ax.spines.values():
            spine.set_visible(False)
        return fig

    return (plot_concurrencia_senal,)


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Graficar toda la información
    """)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    KPIs de vistas directas por señal (sin reescalado).
    """)
    return


@app.cell
def _(df_views_por_senal, mo, pl):
    # Totales directos de vistas por señal (sumando los días del periodo).
    df_kpi_por_senal = (
        df_views_por_senal
        .group_by('SeriesTitle')
        .agg(
            pl.col('Total views').sum().alias('Total vistas'),
            pl.col('Date').min().alias('Fecha min'),
            pl.col('Date').max().alias('Fecha max'),
        )
    )


    def kpi_card_senal(signal, total, fecha_min, fecha_max, color):
        """Tarjeta de KPI con vistas directas para una señal."""
        if fecha_min is not None and fecha_max is not None:
            rango_fechas = (
                f'Vistas totales desde {fecha_min:%d/%m/%Y} hasta {fecha_max:%d/%m/%Y}'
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
                    {signal}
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

    return df_kpi_por_senal, kpi_card_senal


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Gráfico 1

    Concurrencia directa por señal junto a sus vistas totales del periodo.
    """)
    return


@app.cell(expand_output=True)
def _(
    SENALES_SERIES,
    df_kpi_por_senal,
    kpi_card_senal,
    mo,
    pl,
    plot_concurrencia_senal,
):
    _senales_ordenadas_vistas = (
        df_kpi_por_senal
        .sort('Total vistas', descending=True)
        .get_column('SeriesTitle')
        .to_list()
    )
    _senales_por_nombre = {
        signal: (senal_df, color)
        for signal, senal_df, color in SENALES_SERIES
    }

    _filas_senales = []
    for _signal in _senales_ordenadas_vistas:
        _senal_df, _color = _senales_por_nombre[_signal]
        _fila_kpi = df_kpi_por_senal.filter(pl.col('SeriesTitle') == _signal)
        _total = int(_fila_kpi['Total vistas'][0]) if _fila_kpi.height else 0
        _fmin = _fila_kpi['Fecha min'][0] if _fila_kpi.height else None
        _fmax = _fila_kpi['Fecha max'][0] if _fila_kpi.height else None
        _filas_senales.append(
            mo.hstack(
                [
                    plot_concurrencia_senal(_senal_df, _signal, color=_color),
                    kpi_card_senal(_signal, _total, _fmin, _fmax, _color),
                ],
                gap=2,
                align='stretch',
                widths=[3, 1],
            )
        )

    mo.vstack(_filas_senales, gap=2.5)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ### Gráfico 2

    Concurrencia general segmentada directamente por señal.
    """)
    return


@app.cell
def _(dt, pl, plt):
    # Abreviaturas de meses en español para el título del eje X
    _MESES_ABREV = {
        1: 'ene', 2: 'feb', 3: 'mar', 4: 'abr', 5: 'may', 6: 'jun',
        7: 'jul', 8: 'ago', 9: 'sep', 10: 'oct', 11: 'nov', 12: 'dic',
    }


    def _fmt_fecha_esp(fecha):
        """Formatea una fecha/datetime como '3 oct', '4 sep', etc."""
        if fecha is None:
            return ''
        if isinstance(fecha, str):
            fecha = dt.date.fromisoformat(fecha[:10])
        if isinstance(fecha, dt.datetime):
            fecha = fecha.date()
        return f'{fecha.day} {_MESES_ABREV[fecha.month]}'


    def plot_concurrencia_multi_senal(
        series,
        title='Concurrencia de reproducción apilada por señal',
        figsize=(13, 5),
        fill_alpha=0.9,
        date_ini=None,
        date_end=None,
    ):
        """Concurrencia apilada por señal; las señales inexistentes aportan cero."""
        labels = [label for label, _, _ in series]
        colors = [color for _, _, color in series]

        frame = None
        for label, senal_df, _ in series:
            bloque = senal_df.select(
                'ts',
                pl.col('Concurrencia').fill_null(0).cast(pl.Float64).alias(label),
            )
            frame = bloque if frame is None else frame.join(bloque, on='ts', how='full', coalesce=True)

        fig, ax = plt.subplots(figsize=figsize)
        fig.patch.set_alpha(0)
        ax.patch.set_alpha(0)
        ax.set_title(title, fontweight='bold')
        ax.set_ylabel('Reproducciones')
        ax.grid(True, alpha=0.2, axis='y')

        if frame is None or frame.is_empty():
            ax.text(
                0.5, 0.5,
                'Sin eventos en el rango de fechas seleccionado',
                ha='center', va='center',
                transform=ax.transAxes,
            )
            ax.set_xlabel('Tiempo')
            for spine in ax.spines.values():
                spine.set_visible(False)
            fig.tight_layout()
            return fig

        frame = frame.sort('ts').with_columns([pl.col(label).fill_null(0) for label in labels])
        ts = frame['ts'].to_list()
        values = [frame[label].to_list() for label in labels]

        if date_ini is None:
            date_ini = frame['ts'].min()
        if date_end is None:
            date_end = frame['ts'].max()
        xlabel = f'Tiempo desde {_fmt_fecha_esp(date_ini)} hasta {_fmt_fecha_esp(date_end)}'

        ax.stackplot(ts, *values, labels=labels, colors=colors, alpha=fill_alpha, linewidth=0)
        ax.set_xlabel(xlabel, fontweight='bold')

        leyenda_fuera = len(labels) > 8
        if leyenda_fuera:
            ax.legend(
                loc='center left',
                bbox_to_anchor=(1.01, 0.5),
                frameon=False,
                ncol=1,
                fontsize=8,
                title='Señales',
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

    return (plot_concurrencia_multi_senal,)


@app.cell
def _(SENALES_SERIES, plot_concurrencia_multi_senal):
    plot_concurrencia_multi_senal(SENALES_SERIES)
    return


@app.cell(hide_code=True)
def _(mo):
    mo.md(r"""
    ## Descarga de gráficas

    Descarga los gráficos del reporte y la tabla de visualizaciones por señal y día.
    """)
    return


@app.cell
def _(SENALES_SERIES, df_kpi_por_senal, pl, plt):
    import io
    from matplotlib.patches import FancyBboxPatch, Rectangle
    from matplotlib.colors import to_rgba


    def render_senal_on_ax(ax, senal_df, title, color):
        """Dibuja la concurrencia directa de una señal."""
        ts = senal_df['ts'].to_list()
        valores = senal_df['Concurrencia'].to_list()
        ax.patch.set_alpha(0)
        ax.plot(ts, valores, color=color, linewidth=1.5)
        ax.fill_between(ts, valores, 0, color=color, alpha=0.2)
        ax.set_title(title, color=color, fontweight='bold')
        ax.set_ylabel('Reproducciones')
        ax.grid(True, alpha=0.2, axis='y')
        for spine in ax.spines.values():
            spine.set_visible(False)


    def render_kpi_on_ax(ax, signal, total, fecha_min, fecha_max, color):
        """Dibuja la tarjeta KPI sobre un axes."""
        ax.set_xlim(0, 1)
        ax.set_ylim(0, 1)
        ax.axis('off')

        ax.add_patch(FancyBboxPatch(
            (0.03, 0.04), 0.94, 0.92,
            boxstyle='round,pad=0.004,rounding_size=0.05',
            facecolor='0.55', alpha=0.15, edgecolor='none', clip_on=False,
        ))
        ax.add_patch(Rectangle(
            (0.03, 0.04), 0.045, 0.92,
            facecolor=color, edgecolor='none', clip_on=False,
        ))

        if fecha_min is not None and fecha_max is not None:
            rango = f'Vistas totales\ndesde {fecha_min:%d/%m/%Y}\nhasta {fecha_max:%d/%m/%Y}'
        else:
            rango = 'Sin vistas en el\nperiodo del reporte'

        ax.text(0.13, 0.82, signal.upper(), fontsize=9, fontweight='bold', color=color, va='top')
        ax.text(0.13, 0.63, f'{total:,}', fontsize=20, fontweight='bold', color=color, va='top')
        ax.text(0.13, 0.42, 'TOTAL VIEWS', fontsize=7.5, color='#666666', va='top')
        ax.text(0.13, 0.30, rango, fontsize=7.5, color='#666666', va='top', linespacing=1.4)


    def build_figura_comparacion():
        """Reconstruye el gráfico 1 ordenado por total de vistas descendente."""
        senales_ordenadas = (
            df_kpi_por_senal
            .sort('Total vistas', descending=True)
            .get_column('SeriesTitle')
            .to_list()
        )
        senales_por_nombre = {
            signal: (senal_df, color)
            for signal, senal_df, color in SENALES_SERIES
        }
        filas = len(senales_ordenadas)
        if filas == 0:
            fig, ax = plt.subplots(figsize=(10, 3))
            ax.text(0.5, 0.5, 'Sin señales en el rango seleccionado', ha='center', va='center')
            ax.axis('off')
            return fig

        fig, axes = plt.subplots(
            filas, 2,
            figsize=(15, 3.4 * filas),
            gridspec_kw={'width_ratios': [3, 1], 'hspace': 0.45, 'wspace': 0.05},
        )
        if filas == 1:
            axes = axes.reshape(1, -1)

        for i, signal in enumerate(senales_ordenadas):
            senal_df, color = senales_por_nombre[signal]
            fila_kpi = df_kpi_por_senal.filter(pl.col('SeriesTitle') == signal)
            total = int(fila_kpi['Total vistas'][0]) if fila_kpi.height else 0
            fmin = fila_kpi['Fecha min'][0] if fila_kpi.height else None
            fmax = fila_kpi['Fecha max'][0] if fila_kpi.height else None
            render_senal_on_ax(axes[i, 0], senal_df, signal, color)
            render_kpi_on_ax(axes[i, 1], signal, total, fmin, fmax, color)

        fig.autofmt_xdate()
        return fig


    # Exportación PNG con fondo claro y textos oscuros.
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
    SENALES_SERIES,
    build_figura_comparacion,
    df_views_por_senal,
    figura_a_png_bytes,
    mo,
    plot_concurrencia_multi_senal,
):
    _periodo = mo.md(
        f'Descargas del reporte: **{DATE_REPORT_INI:%d/%m/%Y} – {DATE_REPORT_END:%d/%m/%Y}**'
    )
    _sufijo = f'{DATE_REPORT_INI:%Y%m%d}-{DATE_REPORT_END:%Y%m%d}'

    _img_comparacion = figura_a_png_bytes(build_figura_comparacion)
    _img_apilada = figura_a_png_bytes(
        lambda: plot_concurrencia_multi_senal(SENALES_SERIES)
    )

    btn_comparacion = mo.download(
        _img_comparacion,
        filename=f'comparacion_senales_{_sufijo}.png',
        mimetype='image/png',
        label='Comparación señales',
    )

    btn_apilada = mo.download(
        _img_apilada,
        filename=f'concurrencia_apilada_{_sufijo}.png',
        mimetype='image/png',
        label='Concurrencia apilada',
    )

    btn_visualizaciones = mo.download(
        df_views_por_senal.write_csv().encode('utf-8'),
        filename=f'visualizaciones_por_senal_por_dia_{_sufijo}.csv',
        mimetype='text/csv',
        label='Descargar visualizaciones por señal y día',
    )

    mo.vstack([
        _periodo,
        mo.hstack([btn_comparacion, btn_apilada, btn_visualizaciones], gap=1),
    ])
    return


if __name__ == "__main__":
    app.run()
