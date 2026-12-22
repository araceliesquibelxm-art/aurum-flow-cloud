# AURUM FLOW 1.1 — nube gratuita sin tarjeta

**Objetivo:** mantener los datos y el panel en la nube. El ordenador del usuario solo abre el navegador; no se utiliza como servidor ni como almacenamiento de datos.

## Arquitectura

- **GitHub Actions (repositorio público):** ejecuta las descargas y el procesamiento pesado en una máquina temporal alojada por GitHub.
- **Google Apps Script:** recibe los archivos procesados por partes, controla el acceso al panel y permite consultar los manifiestos.
- **Google Drive privado:** almacena los ZIP/CSV originales divididos en partes, los CSV comprimidos derivados y el JSON del panel.
- **Panel web Apps Script:** presenta métricas, gráficos intradía, estado de fuentes, histórico diario y enlaces a los archivos originales.

No se requiere tarjeta ni se configura facturación. Las ejecuciones estándar de GitHub Actions son gratuitas en repositorios públicos. El código del repositorio es público, pero los datos de Drive permanecen privados en la cuenta Google que despliega Apps Script.

## Qué descarga y analiza

| Fuente | Datos | Método |
|---|---|---|
| Bybit | XAUUSDT Time & Sales diario | CSV.GZ público |
| Bybit / quote-saver | XAUUSDT Orderbook 200 diario | ZIP JSONL; reconstrucción de snapshots y deltas |
| Bybit API V5 | Funding histórico | Consulta pública por intervalo UTC |
| Bybit API V5 | Open Interest 5m | Consulta pública con paginación |
| CFTC | Legacy Futures Only, filtro GOLD / COMEX | API pública Socrata |

**No se presenta como histórico lo que no existe:** liquidaciones no se incluyen como serie histórica porque no se ha conectado un archivo público histórico equivalente. El colector tampoco afirma que una reducción de tamaño en el libro sea necesariamente una ejecución: puede ser una cancelación o una ejecución. Las grandes operaciones se etiquetan por percentil de tamaño, no como operaciones institucionales identificadas.

## Instalación — una sola vez

### 1. Crear el almacenamiento privado en Google Drive

1. Abre [Google Apps Script](https://script.google.com/home) con la cuenta Google donde guardarás AURUM FLOW.
2. Crea un proyecto y llámalo `AURUM FLOW`.
3. En el archivo `Code.gs`, reemplaza el contenido por `apps_script/Code.gs` de este paquete.
4. Añade un archivo de tipo **HTML** llamado exactamente `Index` y pega `apps_script/Index.html`.
5. En la configuración del proyecto, activa la visualización del archivo de manifiesto `appsscript.json` y reemplázalo por `apps_script/appsscript.json`.
6. Selecciona la función `setupAurumFlow` y pulsa **Ejecutar**. Autoriza el acceso a Drive. Si Google muestra el aviso de aplicación no verificada para este proyecto que acabas de crear tú, revisa que el código sea el de este paquete y continúa mediante las opciones avanzadas de autorización.
7. Abre el **Registro de ejecución**. Copia los dos valores que imprime:
   - `AFLOW_UPLOAD_TOKEN`: secreto de carga para GitHub.
   - `AFLOW_ACCESS_PIN`: PIN privado para entrar al panel.
   No los publiques ni los envíes a otras personas.
8. Pulsa **Implementar → Nueva implementación → Aplicación web**. Configura:
   - Ejecutar como: **tu cuenta**.
   - Quién tiene acceso: **Cualquier usuario** (la interfaz está protegida por PIN y las cargas requieren un token distinto).
9. Implementa y copia la URL que termina en `/exec`.

La función de configuración crea la carpeta privada `AURUM_FLOW_DATA` en tu Drive. No compartas esa carpeta.

### 2. Crear el recolector automático en GitHub

1. Abre [GitHub](https://github.com/) y crea un repositorio nuevo llamado `aurum-flow-cloud`.
2. Selecciona **Public**. Es necesario para utilizar sin costo los ejecutores estándar alojados por GitHub sin consumir minutos de un repositorio privado. El código será visible públicamente; no subas contraseñas, tokens, archivos de mercado ni datos de Drive al repositorio.
3. Sube el contenido de este paquete, manteniendo las carpetas y sus rutas (`collector`, `apps_script`, `.github/workflows`).
4. En el repositorio, entra a **Settings → Secrets and variables → Actions → New repository secret** y crea:
   - `AFLOW_WEBAPP_URL` = URL `/exec` de Apps Script.
   - `AFLOW_UPLOAD_TOKEN` = valor que imprimió `setupAurumFlow`.
5. Entra a **Actions** y habilita los workflows si GitHub lo solicita.
6. Abre **AURUM FLOW - Descarga y procesamiento diario → Run workflow**. Para cargar tu histórico inicial, puedes especificar un rango UTC, por ejemplo `2026-12-14` a `2026-12-17`. Para la primera prueba, conviene comenzar por un solo día, el 15 de diciembre de 2026.

### 3. Abrir la plataforma

Abre la URL `/exec` que generaste en Apps Script e introduce `AFLOW_ACCESS_PIN`. Selecciona la fecha UTC que quieras consultar.

El workflow se ejecuta automáticamente cada día a las **09:20 UTC** y vuelve a comprobar los últimos 14 días. Así recoge los archivos que se publiquen con retraso. También puedes ejecutar manualmente un rango histórico desde GitHub Actions.

## Archivos que conserva

Cada día se organiza en una carpeta `YYYY-MM-DD` dentro de `AURUM_FLOW_DATA`. Los originales grandes se dividen en fragmentos de 4 MiB porque se transfieren mediante solicitudes pequeñas; el manifiesto registra el orden, tamaño y SHA-256 para reconstrucción exacta. Los derivados son CSV.GZ y JSON.

Los tipos guardados son `trades_raw`, `orderbook_raw`, `trades_1m`, `large_trades`, `price_profile`, `orderbook_1m`, `inventory`, `cot_gold` y `dashboard`.

### Reconstruir un archivo original (solo si algún día decides exportarlo)

Descarga todas las partes de un mismo archivo desde los enlaces del panel, guárdalas en una carpeta y utiliza:

```bash
python tools/rebuild_parts.py --input-folder ./partes --prefix trades_raw --output XAUUSDT2026-12-15.csv.gz
```

La reconstrucción local es opcional. El colector diario no necesita guardar datos en tu ordenador.

## Límites reales del plan gratuito

- Una cuenta Google personal incluye **hasta 15 GB compartidos** entre Drive, Gmail y Google Photos. El espacio disponible real puede ser menor si ya guardas otros archivos.
- Tus archivos del 15 de diciembre ocupan aproximadamente 82 MB en conjunto (Time & Sales + ZIP de Orderbook 200). A ese ritmo, 15 GB equivaldrían a unos 180 días en el caso ideal de una cuenta vacía, antes de derivados y otros archivos. No es almacenamiento ilimitado.
- El cargador se detiene antes del límite estimado de Drive para evitar llenar la cuenta por completo. El panel muestra el uso aproximado.
- Apps Script tiene cuotas y límites de ejecución que Google puede modificar. El trabajo pesado se ejecuta en GitHub; Apps Script solo recibe fragmentos y sirve el panel.
- GitHub puede retrasar un workflow programado. La comprobación móvil de los últimos 14 días y la ejecución manual permiten reintentar.
- La disponibilidad del archivo diario depende de Bybit/quote-saver. Si no se publica o el proveedor devuelve 403/404, se deja como pendiente y se vuelve a comprobar.
- Para mantener GitHub Actions sin costo, el repositorio debe ser público. Los datos guardados en Google Drive no se hacen públicos.

## Validación realizada con los archivos ya aportados

Se ejecutó localmente el procesamiento (solo como prueba de desarrollo, no como configuración de almacenamiento):

- Time & Sales del 15-12-2026: **252.183 ejecuciones**; volumen total aproximado 49.592,531 XAU; delta comprador neto 126,845 XAU; volumen RPI 6.511,037 XAU.
- Orderbook 200 del 15-12-2026: **2 snapshots y 666.382 deltas**; se reconstruyeron 1.440 barras de características de libro de un minuto.

La plataforma de producción guardará los datos en Drive. La prueba anterior solo confirma que el procesador lee los formatos de tus archivos.

## Seguridad

- `AFLOW_UPLOAD_TOKEN` solo se guarda en Script Properties y GitHub Actions Secrets.
- `AFLOW_ACCESS_PIN` solo se guarda en Script Properties y se introduce en el panel.
- La carpeta `AURUM_FLOW_DATA` no se comparte públicamente.
- No uses `git add` para incluir archivos `.csv.gz`, `.zip`, JSON reales de inventario, tokens o credenciales.

## Qué no es

AURUM FLOW es una plataforma de investigación de flujo y liquidez. No es una señal infalible, no identifica cuentas detrás de las ejecuciones y no garantiza resultados financieros. Bybit XAUUSDT es una fuente específica de una plataforma y no equivale al libro completo de COMEX ni al mercado OTC mundial de oro.
